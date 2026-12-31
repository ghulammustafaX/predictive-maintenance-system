import json
import sys
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from module06_action_adapter import Command
from module06_action_adapter_checks import setup, rendered
from module06_evidence_collectors import ConflictingEvidence, IncompleteEvidence
from module06_hosted_entry import run_injected_prefix
from module06_hosted_readers import initial_receipt, isolated_clients


def receipt(run='trial',worker='worker',end=0,when=None):
    now=when or datetime.now(timezone.utc)
    return 'INFO:root:M6_INITIAL_POSITION='+json.dumps(dict(run=run,worker=worker,
        assignment=[['m6-test-input',0]],position=0,committed=None,begin=0,end=end,
        collected_at=now.isoformat()))


@pytest.mark.parametrize('case', ['ok','missing','malformed','stale','other','fetched'])
def test_receipt_requires_empty_topic(case):
    now=datetime.now(timezone.utc)
    from datetime import timedelta
    log={'missing':'','malformed':'INFO:root:M6_INITIAL_POSITION={',
         'stale':receipt(when=now-timedelta(minutes=1)), 'other':receipt(run='other'),
         'fetched':receipt(end=1)}.get(case,receipt(when=now))
    if case=='ok':
        assert initial_receipt(log,run='trial',worker='worker',earliest=now,latest=now)['committed'] is None
    else:
        with pytest.raises(IncompleteEvidence if case=='missing' else ConflictingEvidence):
            initial_receipt(log,run='trial',worker='worker',earliest=now,latest=now)


def test_isolated_readers_client_configuration_and_cleanup():
    closed=[]
    def consumer(**config):
        assert config['bootstrap_servers']=='kafka:9092' and not config['enable_auto_commit'] and config['group_id'] is None
        return SimpleNamespace(config=config,close=lambda:closed.append('consumer'))
    def admin(**config):
        assert config['bootstrap_servers']=='kafka:9092'
        return SimpleNamespace(config=config,close=lambda:closed.append('admin'))
    def influx(**config):
        assert config['url']=='http://influx:8086' and config['timeout']==5000
        return SimpleNamespace(close=lambda:closed.append('influx'),query_api=lambda:object())
    stack,kafka,points=isolated_clients(kafka_consumer=consumer,kafka_admin=admin,
                                        influx_client=influx,broker_identity='broker')
    with stack:
        assert kafka.broker_identity=='broker' and points.request_timeout_ms==5000
    assert closed==['influx','admin','consumer']


@pytest.mark.parametrize('signal', [None,'SIGTERM','SIGINT'])
def test_executable_path_and_canonical_dispatch(setup,signal):
    docker,_,root=setup
    # Replay expects the validated Compose object plus the observation flag.
    docker.config['services']['worker']['environment']['M6_OBSERVATION_RUN']='trial'
    config=json.loads(json.dumps(docker.config))
    del config['services']['worker']['environment']['M6_OBSERVATION_RUN']
    calls=[]
    def process(argv, *, timeout,max_bytes,stdin,env):
        assert argv[:3]==[str(__import__('pathlib').Path(sys.executable).resolve()),'--context','pms-m6-ci']
        args=tuple(argv[3:])
        if args[0]=='logs':
            from module06_execution_infrastructure import ProcessResult
            worker=docker.worker()['Id'][:12]
            logs=receipt(worker=worker)
            if signal and any(c[:2]==('kill','--signal') for c in docker.commands):
                logs+='\nINFO:root:M6_SIGNAL_RECEIPT='+json.dumps(dict(run='trial',worker=worker,signal=signal))
            return ProcessResult(0,'',logs,False,'none')
        return docker.simulate(Command(('docker',*args),timeout,max_bytes,stdin.decode() if stdin else None))
    process.offline_test_double=True
    class Probe:
        def __init__(self,session):
            self.session=session
        def publish(self,first,last,*,timeout):
            calls.append((first,last))
        def wait_checkpoint(self,next_offset,*,timeout):
            assert next_offset==1
        def observe(self,phase,scenario,boundary,*,timeout):
            sources={'startup':('worker','broker','sqlite'),'warmup':('kafka','sqlite'),
                     'prediction':('kafka','inference'),'kafka':('kafka',),
                     'influx':('influx',),'checkpoint':('sqlite','broker')}[phase]
            ident=dict(run='trial',phase=phase,scenario=scenario,boundary=boundary)
            return dict(ident,artifacts=self.session.artifacts,collected_at=datetime.now(timezone.utc).isoformat(),
                        sources={s:dict(ident,source=s,receipt=s+phase,payload={}) for s in sources})
        def canonical_bundle(self,number,report):
            assert report['cleanup']=='verified absent'
            calls.append(number)
            return None
    result=run_injected_prefix(authorization=lambda *args:True,revision='a'*40,project=docker.project,
        run_id='trial',context='pms-m6-ci',config=config,bundle=root/'fixture',
        repo=config['services']['worker']['build']['context'],images=docker.pins,executor=process,
        probe_factory=Probe,evidence_root=root/'evidence',preflight=lambda:None,
        docker_binary=sys.executable,signal=signal)
    expected=(8,) if signal else (1,2,3,5,6,7)
    assert result.get('verdicts')==dict.fromkeys(expected,'INCOMPLETE'), repr(result)
    assert result['initial_position']['position']==0 and result['cleanup']=='verified absent'
    assert ('kill','--signal',signal or 'SIGTERM',result['observation']['worker']) in docker.commands
    assert calls == ([(1,1),8] if signal else [(1,29),(30,30),*expected])
