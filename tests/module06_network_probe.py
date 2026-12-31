"""Bounded, test-only RPC for the isolated Compose probe container."""
import hashlib
import json
import re
import socket
import sys
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from module06_compose_guard import SCALERS, STATISTICS, sha, validate_artifacts
from module06_evidence_collectors import ConflictingEvidence, IncompleteEvidence, _parse
from module06_hosted_readers import compare_direct_prediction, isolated_clients, read_phase_sources

MODEL = '/model/lstm_raw_20260626T082955Z.pt'


def handle(request, *, clients=isolated_clients, producer=None, infer=None,
           artifact_check=validate_artifacts, artifact_hash=sha,
           read=read_phase_sources, hostname=socket.gethostname):
    from ml.config import ALL_COLUMNS

    run, group, probe = (request[k] for k in ('run','group','probe'))
    if (not re.fullmatch(r'[A-Za-z0-9_-]{1,64}',run)
            or not re.fullmatch(r'm6-acceptance-[0-9]+-[0-9]+',group)
            or probe != hostname()):
        raise ConflictingEvidence('isolated probe identity mismatch')
    phase, boundary, operation = (request[k] for k in ('phase','boundary','operation'))
    if (phase,boundary) not in {('startup',0),('first',1),('warmup',29),('prediction',30),('shutdown',1)}:
        raise ConflictingEvidence('unsupported phase boundary')
    if operation not in ('publish','observe'):
        raise ConflictingEvidence('unsupported operation')
    paths = [MODEL, '/scalers/preprocessing_manifest.json',
             *(f'/scalers/scaler_{fd}{suffix}' for fd in SCALERS for suffix in ('.pkl','_stats.json'))]
    artifact_check(MODEL,'/scalers')
    digests = {p:artifact_hash(p) for p in paths}
    if digests != request['artifacts']:
        raise ConflictingEvidence('runtime artifact bytes disagree')
    manifest = _parse(Path('/scalers/preprocessing_manifest.json').read_bytes())
    order = list(ALL_COLUMNS[2:])
    version = manifest['artifact_version']
    stamp = datetime.now(timezone.utc).isoformat()
    result = dict(run=run, group=group, probe=probe, phase=phase,boundary=boundary,
                  operation=operation, collected_at=stamp, artifacts=digests)
    if operation == 'publish':
        first = request['first']
        if (phase,first,boundary) not in {('first',1,1),('warmup',2,29),('prediction',30,30)}:
            raise ConflictingEvidence('unapproved record range')
        if producer is None:
            from kafka import KafkaProducer
            producer = KafkaProducer
        receipts = []
        with closing(producer(bootstrap_servers='kafka:9092',acks='all',
                              request_timeout_ms=5000,max_block_ms=5000,
                              api_version_auto_timeout_ms=5000)) as out:
            for cycle in range(first,boundary+1):
                record = dict(dataset_id='FD001',unit_id=1,run_id=run,cycle=cycle,
                              feature_order=order,features=[0.25]*24,
                              preprocessing_artifact_version=version,
                              timestamp=(datetime(2026,1,1,tzinfo=timezone.utc)+timedelta(seconds=cycle)).isoformat())
                raw = json.dumps(record,sort_keys=True,separators=(',',':')).encode()
                ack = out.send('m6-test-input',value=raw).get(timeout=5)
                if (ack.topic,ack.partition,ack.offset) != ('m6-test-input',0,cycle-1):
                    raise ConflictingEvidence('unexpected producer acknowledgement')
                receipts.append(dict(topic=ack.topic,partition=ack.partition,offset=ack.offset,
                                     key=None,payload_hash=hashlib.sha256(raw).hexdigest()))
        return dict(result, receipts=receipts)
    stack,kafka,influx = clients(broker_identity=group)
    with stack:
        group_state = kafka.group_state(group)
        if boundary == 0:
            from kafka.structs import TopicPartition
            part = TopicPartition('m6-test-input',0)
            if kafka.metadata(part.topic,0)['partition'] != 0:
                raise ConflictingEvidence('unexpected broker partition')
            beginning = kafka.consumer.beginning_offsets([part])[part]
            end = kafka.consumer.end_offsets([part])[part]
            committed = kafka.committed(group,'m6-test-input',0)
            if (beginning,end,committed) != (0,0,None):
                raise ConflictingEvidence('broker is not fresh')
            return dict(result, group_state=group_state, begin=beginning,end=end,committed=committed)
        committed = kafka.committed(group,'m6-test-input',0)
        if committed is None or committed < boundary:
            raise IncompleteEvidence('phase checkpoint barrier pending')
        if committed != boundary:
            raise ConflictingEvidence('phase checkpoint barrier crossed')
        observed = read(kafka,influx,'/checkpoint/state.sqlite',group=group,
                        expected_identity={'dataset_id':'FD001','unit_id':'1','run_id':run},timeout_ms=1000)
    if observed['committed_offset'] != boundary:
        raise ConflictingEvidence('observation escaped phase boundary')
    direct = []
    if boundary < 30 and (observed['outputs'] or observed['points']):
        raise ConflictingEvidence('prediction observed during warmup')
    if boundary == 30:
        if not observed['outputs'] or not observed['points']:
            raise IncompleteEvidence('prediction or point not yet observed')
        if len(observed['outputs']) != 1 or len(observed['points']) != 1:
            raise ConflictingEvidence('unexpected prediction count')
        if infer is None:
            import numpy as np
            from ml.models.inference import RULInferenceEngine
            engine = RULInferenceEngine(MODEL,device='cpu')
            infer = lambda rows:engine.predict(np.asarray(rows,dtype=np.float32))
        direct.append(compare_direct_prediction([r['payload'] for r in observed['inputs']],
                                               observed['outputs'][0]['payload'],feature_order=order,predict=infer))
    return dict(result, group_state=group_state, observed=observed,direct_predictions=direct)


def main():
    try:
        request = _parse(sys.stdin.buffer.read(16385))
        result = handle(request)
        data = json.dumps(result,allow_nan=False,separators=(',',':')).encode()
        if len(data)>95000:
            raise IncompleteEvidence('probe response too large')
        sys.stdout.buffer.write(data+b'\n')
    except Exception as exc:
        # Exception text can include endpoints, payloads and credentials.
        print(json.dumps({'status':'FAIL' if isinstance(exc,ConflictingEvidence) else 'INCOMPLETE',
                          'error':type(exc).__name__}))




class NetworkProbe:
    """Drive the approved probe container by ID and retain phase-bound source reads."""

    def __init__(self, session, directory):
        self.session, self.directory = session, directory
        self.group = session.project.replace('pms-m6-', 'm6-acceptance-', 1)
        self.receipts, self.snapshots = [], {}
        self.inspection = None
        self.probe = session.owned['container',session.project+'-probe-1']
        session.verify_current()
        session.command('start', self.probe)

    def command(self, operation, phase, boundary, **extra):
        from datetime import datetime, timezone
        session = self.session
        session.verify_current()
        identity = dict(run=session.run_id,group=self.group,probe=self.probe[:12],
                        operation=operation,phase=phase,boundary=boundary,artifacts=session.artifacts)
        started = datetime.now(timezone.utc)
        reply = session.command('exec','-i',self.probe,'python','/app/tests/module06_network_probe.py',
                                stdin=json.dumps(dict(identity,**extra)))
        data = _parse(reply.stdout.encode())
        if not isinstance(data,dict):
            raise ConflictingEvidence('probe response is not an object')
        if data.get('status')=='FAIL':
            raise ConflictingEvidence('probe reported contradiction')
        if data.get('status')=='INCOMPLETE':
            raise IncompleteEvidence('probe observation unavailable')
        if any(data.get(k)!=v for k,v in identity.items()):
            raise ConflictingEvidence('probe response identity mismatch')
        from module06_evidence_contract import timestamp_utc
        stamp = datetime.fromisoformat(timestamp_utc(data.get('collected_at')).replace('Z','+00:00'))
        if not started <= stamp <= datetime.now(timezone.utc):
            raise ConflictingEvidence('probe response timestamp stale')
        return data

    def publish(self, lo, hi, *, timeout):
        if (lo,hi)==(1,29):
            self.publish(1,1,timeout=timeout)
            self.snapshot('first',1,timeout)
            lo=2
        phase = {1:'first',29:'warmup',30:'prediction'}[hi]
        reply = self.command('publish',phase,hi,first=lo)
        receipts = reply.get('receipts')
        if not isinstance(receipts,list) or [x.get('offset') for x in receipts]!=list(range(lo-1,hi)):
            raise ConflictingEvidence('inconsistent producer receipt range')
        self.receipts.extend(receipts)

    def snapshot(self, phase, boundary, timeout):
        import time
        if phase in self.snapshots:
            return self.snapshots[phase]
        limit = min(self.session.deadline,self.session.clock()+timeout)
        while self.session.clock()<limit:
            try:
                captured = self.command('observe',phase,boundary)
            except IncompleteEvidence:
                time.sleep(0.05)
                continue
            # Preserve source projection prior to teardown, withholding opaque wire bytes.
            from module06_evidence_collectors import redact
            safe = redact(captured,opaque_fields=('value_hex','key_hex'))
            with (self.directory.path/f'probe-{phase}.json').open('x',encoding='utf-8') as out:
                json.dump(safe,out,allow_nan=False)
            self.snapshots[phase]=captured
            return captured
        raise IncompleteEvidence('probe phase timeout')

    def wait_checkpoint(self, boundary, *, timeout):
        self.snapshot('first',boundary,timeout)

    def observe(self, phase, scenario, boundary, *, timeout):
        actual = 'prediction' if phase in ('kafka','influx','checkpoint') else phase
        snap = self.snapshot(actual,boundary,timeout)
        identity = dict(run=self.session.run_id,phase=phase,scenario=scenario,boundary=boundary)
        values = snap.get('observed',{})
        if phase == 'startup':
            sources = {'worker':self.startup,'broker':{k:snap[k] for k in ('begin','end','committed')},
                       'sqlite':{'status':'missing'}}
        elif phase == 'warmup':
            sources = {'kafka':values['inputs'],'sqlite':values['checkpoint']}
        elif phase == 'prediction':
            sources = {'kafka':values['outputs'],'inference':snap['direct_predictions']}
        elif phase == 'kafka':
            sources = {'kafka':values['outputs']}
        elif phase == 'influx':
            sources = {'influx':values['points']}
        else:
            sources = {'sqlite':values['checkpoint'],'broker':values['committed_offset']}
        return dict(identity, collected_at=snap['collected_at'],artifacts=self.session.artifacts,
                    sources={name:dict(identity,source=name,receipt=f'{phase}-{name}',payload=payload)
                             for name,payload in sources.items()})

    def finalize(self, signal):
        if signal:
            self.snapshot('shutdown',1,10)
        self.inspection = self.session.verify_current()['container'][self.session.project+'-worker-1']

    def canonical_bundle(self, number, report):
        from module06_evidence_collectors import collect, CollectedEvidence
        phase = {1:'first',2:'warmup',3:'prediction',5:'prediction',6:'prediction',7:'prediction',8:'shutdown'}[number]
        if self.inspection is None or phase not in self.snapshots:
            raise IncompleteEvidence('phase or worker final state missing')
        if number==8 and not report.get('signal_receipt'):
            raise IncompleteEvidence('signal receipt missing')
        snap = self.snapshots[phase]
        data = snap['observed']
        cp = data['checkpoint']
        inputs, outputs = data['inputs'], data['outputs']
        if not inputs:
            raise IncompleteEvidence('phase input missing')
        details = {}
        if number==1:
            details['initial_position']=self.startup['position']
        if number==8:
            details['shutdown_signal']=report['signal_receipt']['signal']
        if number in (3,5,6,7):
            details['direct_predictions']=snap['direct_predictions']
        messages = []
        for output in outputs:
            if output['key_hex'] is None:
                raise ConflictingEvidence('prediction key absent')
            payload=output['payload']
            messages.append(dict(output,key=bytes.fromhex(output['key_hex']).decode(),
                                 payload_hash=hashlib.sha256(json.dumps(payload,sort_keys=True,
                                                    separators=(',',':')).encode()).hexdigest()))
        state=self.inspection['State']
        mounts=[dict(target=m['Destination'],source=m.get('Name',m['Source']),read_only=not m['RW'])
                for m in self.inspection['Mounts']]
        from ml.config import ALL_COLUMNS
        payloads = {'kafka':dict(topic='m6-test-input',partition=0, group=self.group,
                                 group_state=snap['group_state'],committed_offset=data['committed_offset'],
                                 produced_records=self.receipts[:len(inputs)],records=inputs,
                                 outputs=messages,last_record=inputs[-1]['payload'],details=details),
                    'sqlite':cp,'influx':{'records':data['points']},
                    'docker':dict(project=self.session.project,group=self.group,container_id=self.session.worker(),
                                  image=self.inspection['Image'],command=self.session.config['services']['worker']['command'],
                                  state=state['Status'],exit_code=state['ExitCode'],
                                  log=json.dumps(report.get('logs',{})),cleanup_ok=report['cleanup']=='verified absent',
                                  mounts=mounts),
                    'artifacts':dict(model_sha256=snap['artifacts'][MODEL],
                                     scalers={fd:snap['artifacts'][f'/scalers/scaler_{fd}.pkl'] for fd in SCALERS},
                                     statistics=STATISTICS,feature_count=24,feature_order=list(ALL_COLUMNS[2:]),
                                     artifact_version=cp['identity']['artifact_version'],
                                     manifest_identity=snap['artifacts']['/scalers/preprocessing_manifest.json'])}
        sources = dict(kafka='m6-test-input:0',sqlite='/checkpoint/state.sqlite',influx='m6-test-bucket',
                       docker=self.session.project,artifacts='raw-24')
        return CollectedEvidence(**{kind:collect(kind,lambda:json.dumps(payload).encode(),
                            run_id=self.session.run_id,scenario_id=number,source_identity=sources[kind],
                            collected_at=snap['collected_at'],environment='isolated-module06',
                            origin=report.get('origin','synthetic'),
                            reviewed_commit=report['revision']) for kind,payload in payloads.items()})


if __name__=='__main__':
    main()
