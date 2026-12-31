"""Offline tests for the disabled-by-default acceptance runner."""
import copy
import subprocess

import pytest

from module06_scenario_runner import (COMMON, SCENARIOS, STAGES, bounded_command, classify, main,
    resource_preflight, scenario_expectations, simulate_lifecycle, validate_continuation, validate_operator_artifacts,
    validate_mock_preconditions, verify_simulated_observations)
from module06_compose_guard_checks import rendered


def inventory(project='pms-m6-42-1'):
    return {'containers':[{'name':f'{project}-{name}-1', 'project':project, 'service':name}
                          for name in ('zookeeper', 'kafka', 'topic-init', 'influx', 'worker', 'probe')],
            'volumes':[{'name':f'{project}_{name}', 'project':project} for name in ('checkpoint','influx-data','influx-config')],
            'networks':[{'name':f'{project}_default', 'project':project}]}


def test_catalog_contains_exactly_fifteen_complete_independent_entries():
    assert len(SCENARIOS) == 15
    assert {x.number for x in SCENARIOS} == set(range(1, 16))
    assert len({x.name for x in SCENARIOS}) == 15
    for entry in SCENARIOS:
        assert all((entry.preconditions, entry.setup, entry.execution, entry.expected, entry.evidence))
        assert 0 < entry.timeout_seconds <= 180


def test_dry_run_does_not_call_subprocess(monkeypatch, capsys):
    monkeypatch.setattr(subprocess, 'run', lambda *a, **k: pytest.fail('must not execute'))
    main([])
    assert 'INCOMPLETE' in capsys.readouterr().out


def test_execution_fails_closed_without_starting_services(monkeypatch):
    monkeypatch.setattr(subprocess, 'run', lambda *a, **k: pytest.fail('must not execute'))
    with pytest.raises(SystemExit) as exc:
        main(['--execute'])
    assert exc.value.code == 2


def test_missing_or_unverified_evidence_cannot_pass():
    assert classify({}, {}) == 'INCOMPLETE'
    assert classify({x:'value' for x in COMMON}, {'check':True}) == 'INCOMPLETE'
    assert classify({x:'value' for x in COMMON}, {'check':False}) == 'FAIL'


@pytest.mark.parametrize('cpu,ram,disk', [(1,8,20), (2,3,20), (2,8,9)])
def test_resource_gate_fails_closed(cpu, ram, disk):
    with pytest.raises(ValueError): resource_preflight(cpu, ram * 1024**3, disk * 1024**3)


def test_resource_gate_accepts_reference_threshold():
    resource_preflight(2, 4 * 1024**3, 10 * 1024**3)


def test_command_is_bounded_and_uses_no_shell(monkeypatch):
    calls = []
    monkeypatch.setattr(subprocess, 'run', lambda *args, **kwargs: calls.append((args, kwargs)))
    bounded_command(['docker', 'version'], timeout=10)
    assert calls[0][1]['timeout'] == 10 and calls[0][1]['shell'] is False
    with pytest.raises(ValueError): bounded_command('docker version')
    with pytest.raises(ValueError): bounded_command(['docker'], timeout=181)


def test_artifacts_require_explicit_directory_and_pinned_guard(tmp_path, monkeypatch):
    import module06_compose_guard
    seen = []
    monkeypatch.setattr(module06_compose_guard, 'validate_artifacts', lambda model, scalers: seen.append((model, scalers)))
    model, scalers = validate_operator_artifacts(tmp_path)
    assert seen == [(model, scalers)]
    with pytest.raises(FileNotFoundError): validate_operator_artifacts(tmp_path / 'missing')


def test_mock_docker_precheck_applies_existing_guard_and_collision_checks(rendered):
    value = {'containers':[], 'volumes':[], 'networks':[]}
    resources = {'cpu':2, 'available_ram':4*1024**3, 'free_disk':10*1024**3}
    assert validate_mock_preconditions(*rendered, value, resources)
    value['volumes'].append({'name':'pms-m6-123-1_checkpoint', 'project':'pms-m6-123-1'})
    with pytest.raises(ValueError, match='existing'): validate_mock_preconditions(*rendered, value, resources)


def test_continuation_accepts_exact_snapshot():
    assert validate_continuation('pms-m6-42-1', inventory())


@pytest.mark.parametrize('case', ['project', 'missing', 'foreign', 'extra_volume', 'wrong_service', 'network', 'duplicate'])
def test_continuation_rejects_unexpected_or_foreign_resources(case):
    value = copy.deepcopy(inventory())
    project = 'pms-m6-42-1'
    if case == 'project': project = 'production'
    elif case == 'missing': value['containers'].pop()
    elif case == 'foreign': value['containers'][0]['project'] = 'production'
    elif case == 'extra_volume': value['volumes'].append({'name':'production', 'project':project})
    elif case == 'wrong_service': value['containers'][0]['service'] = 'other'
    elif case == 'network': value['networks'][0]['name'] = 'production'
    elif case == 'duplicate': value['containers'].append(copy.deepcopy(value['containers'][0]))
    with pytest.raises(ValueError): validate_continuation(project, value)


def mock_evidence(number):
    plan = scenario_expectations(number)
    return {'worker_logs':'synthetic log', 'container_inspection':{'exit_code':1 if plan['exit'] == 'nonzero' else plan['exit']},
            'checkpoint':{'offset':plan['checkpoint_offset']}, 'kafka_offsets':{'committed':plan['committed_offset']},
            'influx':[], 'verification':{'cycles':plan['cycles'], 'outputs':1 if plan['outputs'] == 'at_least_one' else plan['outputs'],
                                        'initial_position':0, 'scenario_details_verified':True}, 'cleanup':{'owned':True}}


class MockAdapter:
    offline_test_double = True
    def __init__(self, number, fail_stage=None):
        self.evidence = mock_evidence(number)
        self.fail_stage = fail_stage
        self.calls = []
    def run_stage(self, stage, number, timeout):
        self.calls.append((stage, number, timeout))
        if stage == self.fail_stage:
            raise TimeoutError('simulated')
        return {'status':'PASS'}


@pytest.mark.parametrize('number', range(1,16))
def test_each_scenario_has_bounded_mock_lifecycle(number, tmp_path):
    adapter = MockAdapter(number)
    result = simulate_lifecycle(number, adapter, tmp_path)
    assert result['status'] == 'INCOMPLETE'  # Never real-broker acceptance.
    assert result['simulation_status'] == 'PASS'
    assert [x[0] for x in adapter.calls] == list(STAGES)
    assert all(0 < call[2] <= 180 for call in adapter.calls)
    assert (tmp_path / f'scenario-{number:02d}' / 'checkpoint.json').is_file()
    assert (tmp_path / f'scenario-{number:02d}' / 'cleanup.json').is_file()


@pytest.mark.parametrize('stage', ['PRECHECK','VALIDATE','PREPARE','EXECUTE','OBSERVE','VERIFY','COLLECT_EVIDENCE','CLEANUP'])
def test_stage_timeout_preserves_evidence_and_is_incomplete(stage, tmp_path):
    adapter = MockAdapter(3, fail_stage=stage)
    result = simulate_lifecycle(3, adapter, tmp_path)
    assert result['status'] == result['simulation_status'] == 'INCOMPLETE'
    assert (tmp_path / 'scenario-03' / 'scenario.json').is_file()
    assert 'CLEANUP' in result['stages']


def test_invalid_config_and_real_adapter_rejected(tmp_path):
    with pytest.raises(ValueError): scenario_expectations(16)
    with pytest.raises(ValueError): simulate_lifecycle(1, object(), tmp_path)


def test_missing_evidence_wrong_exit_and_cleanup_are_not_pass():
    value = mock_evidence(3)
    value.pop('checkpoint')
    assert verify_simulated_observations(3, value) == 'INCOMPLETE'
    value = mock_evidence(3)
    value['container_inspection']['exit_code'] = 1
    assert verify_simulated_observations(3, value) == 'FAIL'
    value = mock_evidence(3)
    value['cleanup']['owned'] = False
    assert verify_simulated_observations(3, value) == 'FAIL'
