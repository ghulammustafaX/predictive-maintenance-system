"""Offline checks for the optional owner-thread observation and hosted seam."""
from types import SimpleNamespace

import pytest

from kafka.structs import TopicPartition
from ml.prediction.service import _observe_initial_position
from module06_action_adapter import Command
from module06_action_adapter_checks import setup, rendered
from module06_first_trial import PHASES
from module06_hosted_entry import run_injected_prefix
from module06_hosted_readers import compare_direct_prediction


@pytest.mark.parametrize('fail', [False,True])
def test_initial_poll_preserves_returned_records(fail):
    part=TopicPartition('m6-test-input',0)
    records={part:[object(),object()]}
    calls=[]
    consumer=SimpleNamespace(
        poll=lambda **kw:records, assignment=lambda:{part},
        position=lambda p,*,timeout_ms:0, committed=lambda p,*,timeout_ms:None,
        beginning_offsets=lambda ps:{part:0},end_offsets=lambda ps:{part:2})
    original=consumer.poll
    def emit(receipt):
        calls.append(receipt)
        if fail:
            raise OSError('injected instrumentation failure')
    _observe_initial_position(consumer,'m6-test-input',emit)
    if fail:
        with pytest.raises(OSError):
            consumer.poll(update_offsets=False)
    else:
        assert consumer.poll(update_offsets=False) is records
        assert consumer.poll is original
    assert calls[0]['position']==0 and calls[0]['committed'] is None
    assert calls[0]['assignment']==[['m6-test-input',0]]


def test_direct_inference_uses_streamed_features_without_rescaling():
    from ml.config import ALL_COLUMNS
    from module06_evidence_collectors import ConflictingEvidence
    order=list(ALL_COLUMNS[2:])
    records=[dict(cycle=i,dataset_id='FD001',unit_id=1,run_id='trial',
                  preprocessing_artifact_version='v1',features=[0.5]*24,
                  feature_order=order,timestamp=str(i)) for i in range(1,31)]
    streamed=dict(records[-1],rul=2.0,source_timestamp='30')
    def predict(rows):
        assert rows==[[0.5]*24]*30
        return 2.0
    assert compare_direct_prediction(records,streamed,feature_order=order,predict=predict)==2.0
    with pytest.raises(ConflictingEvidence):
        compare_direct_prediction(records,dict(streamed,rul=3),feature_order=order,predict=predict)


@pytest.mark.parametrize('mode',['complete','startup','unauthorized'])
def test_isolated_lifecycle_uses_restricted_transport(setup,mode):
    docker,_,root=setup
    if mode=='startup':
        docker.fault='startup'
    actions=[]
    def executor(argv,*,timeout,max_bytes,stdin):
        assert argv[:3]==['docker','--context','pms-m6-ci']
        return docker.simulate(Command(('docker',*argv[3:]),timeout,max_bytes,
                                      stdin.decode() if stdin else None))
    executor.offline_test_double=True
    class Probe:
        def __init__(self,session):
            self.session=session
        def publish(self, lo, hi, *, timeout):
            actions.append((lo,hi))
        def observe(self,phase,scenario,boundary,*,timeout):
            sources={'startup':('worker','broker','sqlite'),'warmup':('kafka','sqlite'),
                     'prediction':('kafka','inference'),'kafka':('kafka',),
                     'influx':('influx',),'checkpoint':('sqlite','broker')}[phase]
            identity=dict(run='trial',phase=phase,scenario=scenario,boundary=boundary)
            return {**identity,'artifacts':self.session.artifacts,'collected_at':'2026-01-01T00:00:00Z',
                    'sources':{s:dict(identity,source=s,receipt=phase+s,payload={}) for s in sources}}
    def run():
        return run_injected_prefix(authorization=lambda *a:mode!='unauthorized',revision='a'*40,
            project=docker.project,run_id='trial',context='pms-m6-ci',config=docker.config,
            bundle=root/'fixture',repo=docker.config['services']['worker']['build']['context'],
            images=docker.pins,executor=executor,probe_factory=Probe,evidence_root=root/'prefix',
            preflight=lambda:None)
    if mode=='unauthorized':
        with pytest.raises(PermissionError):
            run()
        assert not docker.commands
    else:
        result=run()
        assert result['status']=='INCOMPLETE' and result['cleanup']=='verified absent'
        assert actions==([(1,29),(30,30)] if mode=='complete' else [])
        if mode=='complete':
            assert len(list((root/'prefix').rglob('??-*.json')))==len(PHASES)
        else:
            assert result['error']=='BoundaryError'
