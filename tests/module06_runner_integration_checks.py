"""Offline injected runner checks; no Docker, Kafka, InfluxDB or real cleanup."""
import json

import pytest

from module06_execution_infrastructure import DockerInspector, ProcessResult, collect_exit_status
from module06_scenario_runner import STAGES, collect_injected_evidence, run_offline_lifecycle
from module06_scenario_verifier_checks import fixture
from module06_evidence_collector_checks import bundle


class Adapter:
    offline_test_double = True
    def __init__(self, number, fail=None):
        self.number, self.fail, self.calls = number, fail, []
    def run_stage(self, stage, number, timeout, dependencies):
        self.calls.append(stage)
        assert number == self.number and timeout > 0
        assert set(dependencies) == {'process','docker','artifacts'}
        if stage == self.fail: raise TimeoutError('test interruption')
        return {'status':'PASS', 'evidence':fixture(number) if stage == 'OBSERVE' else {}}


def dependencies():
    def fake_exec(*args, **kwargs): return ProcessResult(0, '{}', '', False, 'none')
    return {'process':fake_exec, 'docker':DockerInspector(fake_exec), 'artifacts':lambda: None}


@pytest.mark.parametrize('number', range(1,16))
def test_offline_lifecycle_verifies_without_real_pass(number, tmp_path):
    adapter = Adapter(number)
    result = run_offline_lifecycle(number, adapter, dependencies(), tmp_path)
    assert result['status'] == 'INCOMPLETE'
    assert adapter.calls == list(STAGES)
    root = tmp_path / f'scenario-{number:02d}'
    assert len(list(root.iterdir())) == 9
    assert json.loads((root / 'verification.json').read_text())['origin'] == 'mock'


@pytest.mark.parametrize('failure', ['EXECUTE','OBSERVE','CLEANUP'])
def test_interrupted_lifecycle_retains_partial_evidence_and_runs_cleanup(failure, tmp_path):
    adapter = Adapter(3, fail=failure)
    result = run_offline_lifecycle(3, adapter, dependencies(), tmp_path)
    assert result['status'] == 'INCOMPLETE'
    assert 'CLEANUP' in adapter.calls
    assert (tmp_path / 'scenario-03' / 'execution.json').is_file()


def test_typed_collector_bundle_is_verified_and_preserved(tmp_path):
    adapter = Adapter(3)
    adapter.collected_evidence = bundle(3, origin='mock')
    result = run_offline_lifecycle(3, adapter, dependencies(), tmp_path)
    assert result['status'] == 'INCOMPLETE'
    root = tmp_path / 'collected' / 'scenario-03'
    assert (root / 'provenance.json').is_file()
    assert json.loads((root / 'verification.json').read_text())['status'] == 'INCOMPLETE'


def test_injected_collection_preserves_partial_evidence(tmp_path):
    item = bundle(3, origin='mock')
    adapters = {kind:(lambda env=getattr(item, kind):env.raw) for kind in ('kafka','sqlite','influx','docker','artifacts')}
    adapters['influx'] = lambda: (_ for _ in ()).throw(TimeoutError('synthetic'))
    result = collect_injected_evidence(3, adapters, project='pms-m6-42-1', run_id='42',
        collected_at='2026-01-01T00:00:00Z', environment='isolated-test', origin='mock', evidence_root=tmp_path)
    assert result['status'] == result['authenticity'] == 'INCOMPLETE'
    assert result['errors'] == {'influx':'TimeoutError'}
    assert (tmp_path / 'scenario-03' / 'kafka.json').is_file()


@pytest.mark.parametrize(('kw','expected'), [
    ({'started':False},'not_started'), ({'started':True},'missing_container'),
    ({'started':True,'inspection_error':True},'inspection_unavailable'),
    ({'started':True,'inspection':{'State':{'Running':True}}},'running'),
    ({'started':True,'inspection':{'State':{'Running':False,'ExitCode':0}}},'exit_zero'),
    ({'started':True,'inspection':{'State':{'Running':False,'ExitCode':2}}},'exit_nonzero'),
    ({'started':True,'inspection':{'State':{'Running':True}},'timed_out':True},'timeout'),
    ({'started':True,'inspection':{'State':{'Running':False,'ExitCode':137}},'forced':True},'forced_termination'),
])
def test_exit_collector_does_not_infer_from_logs(kw, expected):
    assert collect_exit_status(**kw)['state'] == expected
