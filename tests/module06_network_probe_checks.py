import hashlib
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import module06_action_adapter as adapter
import module06_hosted_readers as readers
from module06_action_adapter_checks import setup, rendered
from module06_checkpoint_observer import record_hash
from module06_compose_guard import CHECKPOINT_HASH, SCALERS, STATISTICS
from module06_execution_infrastructure import ProcessResult
from module06_hosted_entry import run_injected_prefix
from module06_network_probe import MODEL, handle
from module06_scenario_probe import prediction_identity


@pytest.mark.parametrize('trial',[None,'SIGTERM','SIGINT','missing','wrong_run','phase','digest','offset','service','malformed','missing_final'])
def test_network_probe_path(setup, monkeypatch, trial):
    docker,_,root=setup
    settings=json.loads(json.dumps(docker.config))
    docker.config['services']['worker']['environment']['M6_OBSERVATION_RUN']='trial'
    docker.config['services']['probe']['command']=['python','-c','import time; time.sleep(300)']
    from ml.config import ALL_COLUMNS
    order=list(ALL_COLUMNS[2:])
    artifacts={f'/scalers/scaler_{fd}.pkl':digest for fd,digest in SCALERS.items()}
    artifacts.update({f'/scalers/scaler_{fd}_stats.json':digest for fd,digest in STATISTICS.items()})
    artifacts.update({MODEL:CHECKPOINT_HASH,'/scalers/preprocessing_manifest.json':'a'*64})
    by_name={Path(k).name:v for k,v in artifacts.items()}
    monkeypatch.setattr(adapter,'sha',lambda p:by_name.get(Path(p).name,CHECKPOINT_HASH))
    original_read=Path.read_bytes
    monkeypatch.setattr(Path,'read_bytes',lambda p: (
        b'{"artifact_version":"v"}' if p==Path('/scalers/preprocessing_manifest.json') else original_read(p)))
    records=[]
    closed=[]
    inferred=[]
    operations=[]

    def prediction():
        source=records[-1]
        item={k:source[k] for k in ('dataset_id','unit_id','run_id','cycle','preprocessing_artifact_version')}
        item.update(source_timestamp=source['timestamp'],rul=3.0,window_size=30,model_version='raw')
        item['prediction_id']=prediction_identity(item)
        return item

    class Producer:
        def __init__(self,**config):
            assert config['bootstrap_servers']=='kafka:9092'
        def send(self,topic,value):
            assert topic=='m6-test-input'
            offset=len(records)
            records.append(json.loads(value))
            return SimpleNamespace(get=lambda **_:SimpleNamespace(topic=topic,partition=0,offset=offset))
        def close(self):
            closed.append('producer')

    def consumer(**config):
        assert config['group_id'] is None and not config['enable_auto_commit']
        class Reader:
            def partitions_for_topic(self,topic): return {0}
            def assign(self,parts): self.part=parts[0]
            def seek(self,*args): pass
            def beginning_offsets(self,parts): return {parts[0]:0}
            def end_offsets(self,parts):
                return {parts[0]:len(records) if parts[0].topic=='m6-test-input' else int(len(records)==30)}
            def poll(self,**kwargs):
                topic=self.part.topic
                values=records if topic=='m6-test-input' else [prediction()] if len(records)==30 else []
                return {self.part:[SimpleNamespace(topic=topic,partition=0,offset=i,
                    value=json.dumps(row,sort_keys=True,separators=(',',':')).encode(),
                    key=row.get('prediction_id','').encode() if 'prediction_id' in row else None)
                    for i,row in enumerate(values)]}
            def close(self): closed.append('consumer')
        reader=Reader()
        reader.config=config
        return reader

    def admin(**config):
        from kafka.structs import TopicPartition
        return SimpleNamespace(config=config,close=lambda:closed.append('admin'),
            describe_consumer_groups=lambda _: [SimpleNamespace(state='Stable')],
            list_consumer_group_offsets=lambda _: {TopicPartition('m6-test-input',0):SimpleNamespace(offset=len(records))}
                                                    if records else {})

    def influx(**config):
        def stream(*a,**kw):
            if len(records)!=30:
                return iter([])
            pred=prediction()
            return iter(SimpleNamespace(values=dict(_measurement='rul_predictions',
                _time=pred['source_timestamp'],dataset_id='FD001',unit_id='1',run_id='trial',
                _field=k,_value=pred[k])) for k in ('rul','cycle','window_size','model_version','preprocessing_artifact_version'))
        return SimpleNamespace(close=lambda:closed.append('influx'),
                               query_api=lambda:SimpleNamespace(query_stream=stream))

    def sqlite(path):
        assert path=='/checkpoint/state.sqlite'
        n=len(records)
        offset=n-2 if trial=='offset' else n-1
        return {'checkpoint':dict(schema_version=1,partition=0,offset=offset,
            record_sha256=record_hash(records[-1]),windows={'FD001:1:trial':[[0.25]*24]*n},
            last_cycles={'FD001:1:trial':n},last_metadata={'FD001:1:trial':records[-1]},
            identity=dict(consumer_group='m6-acceptance-42-1',topic='m6-test-input',
                          output_topic='m6-test-output',model_sha256=CHECKPOINT_HASH,artifact_version='v',
                          artifact_sha256={fd:{'scaler':SCALERS[fd],'statistics':STATISTICS[fd]} for fd in SCALERS}))}
    monkeypatch.setattr(readers,'sqlite_observe',sqlite)

    def predict(vectors):
        inferred.append(vectors)
        return 3.0

    def clients(**kwargs):
        if trial=='service':
            raise OSError('unavailable fixture')
        return readers.isolated_clients(kafka_consumer=consumer,kafka_admin=admin,influx_client=influx,**kwargs)

    sig=trial if trial in ('SIGTERM','SIGINT') else 'SIGTERM' if trial=='missing_final' else None
    def process(argv,*,timeout,max_bytes,stdin,env):
        assert argv[1:3]==['--context','pms-m6-ci']
        args=tuple(argv[3:])
        if args[0]=='logs':
            from module06_closure_checks import receipt
            worker=docker.worker()['Id'][:12]
            log=receipt(worker=worker)
            if sig and any(c[:2]==('kill','--signal') for c in docker.commands):
                log+='\nINFO:root:M6_SIGNAL_RECEIPT='+json.dumps(dict(run='trial',worker=worker,signal=sig))
            return ProcessResult(0,'',log,False,'none')
        if args[:2]==('start',docker.resources['container'].get(docker.project+'-probe-1',{}).get('Id')):
            return ProcessResult(0,'','',False,'none')
        if args[:2]==('exec','-i'):
            assert args[2]==docker.resources['container'][docker.project+'-probe-1']['Id']
            request=json.loads(stdin)
            operations.append((request['operation'],request['phase']))
            if (trial=='missing' and request['phase']=='startup') or (trial=='missing_final' and request['phase']=='shutdown'):
                return ProcessResult(1,'','',False,'none')
            if trial=='malformed':
                return ProcessResult(0,'[','',False,'none')
            try:
                if trial=='digest':
                    request['artifacts'][MODEL]='f'*64
                result=handle(request,clients=clients,producer=Producer,infer=predict,
                              artifact_check=lambda *_:None,artifact_hash=artifacts.__getitem__,
                              hostname=lambda:args[2][:12])
                if trial=='wrong_run':
                    result['run']='other'
                if trial=='phase':
                    result['phase']='other'
            except Exception as exc:
                from module06_evidence_collectors import ConflictingEvidence
                # A failed fixture transport avoids waiting on repeated unavailable observations.
                if isinstance(exc,OSError):
                    return ProcessResult(1,'','',False,'none')
                result={'status':'FAIL' if isinstance(exc,ConflictingEvidence) else 'INCOMPLETE'}
            return ProcessResult(0,json.dumps(result),'',False,'none')
        return docker.simulate(adapter.Command(('docker',*args),timeout,max_bytes,stdin.decode() if stdin else None))
    process.offline_test_double=True
    result=run_injected_prefix(authorization=lambda *a:True,revision='a'*40,project=docker.project,
        run_id='trial',context='pms-m6-ci',config=settings,bundle=root/'fixture',
        repo=settings['services']['worker']['build']['context'], images=docker.pins,executor=process,
        docker_binary=sys.executable,probe_factory=None,evidence_root=root/'evidence',preflight=lambda:None,signal=sig)
    assert result['cleanup']=='verified absent',repr(result)
    expected_status='FAIL' if trial in ('wrong_run','phase','digest','offset','malformed') else 'INCOMPLETE'
    assert result['status']==expected_status,repr(result)
    if trial in (None,'SIGTERM','SIGINT'):
        ids=(8,) if sig else (1,2,3,5,6,7)
        assert result.get('verdicts')==dict.fromkeys(ids,'INCOMPLETE'),repr(result)
        assert all(list((root/'evidence').rglob(f'canonical/scenario-{n:02d}/kafka.json')) for n in ids)
        assert bool(inferred) == (sig is None)
        assert ('observe','shutdown' if sig else 'prediction') in operations
        assert {'consumer','admin','influx','producer'} <= set(closed)
    if trial=='missing_final':
        assert not list((root/'evidence').rglob('canonical/scenario-08/kafka.json'))
