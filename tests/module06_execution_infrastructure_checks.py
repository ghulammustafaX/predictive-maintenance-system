"""Controlled-process and fake-Docker checks; never invoke the Docker daemon."""
import json
import sys

import pytest

from module06_execution_infrastructure import (DockerInspector, EvidenceDirectory, ProcessResult,
    execute_process, validate_artifact_bundle_strict, verify_scenario)
from module06_scenario_runner import scenario_expectations


def test_process_captures_nonzero_and_both_streams():
    result = execute_process([sys.executable, '-c', 'import sys; print("out"); print("err", file=sys.stderr); sys.exit(7)'], timeout=10)
    assert result.exit_code == 7 and 'out' in result.stdout and 'err' in result.stderr and not result.timed_out


def test_process_timeout_terminates_child():
    result = execute_process([sys.executable, '-c', 'import time; time.sleep(30)'], timeout=0.2, grace=2)
    assert result.timed_out and result.termination in ('terminated', 'killed') and result.exit_code is not None


def test_process_missing_binary_is_structured():
    result = execute_process(['nonexistent-m6-executable-12946'], timeout=1)
    assert result.exit_code is None and result.termination == 'not-started'


def test_docker_uses_only_injected_executor():
    calls = []
    def executor(args, timeout):
        calls.append(args)
        output = '[{"State":{"Running":false,"ExitCode":3}}]' if args[1] == 'inspect' else '{"Name":"test"}\n'
        return ProcessResult(0, output, '', False, 'none')
    docker = DockerInspector(executor)
    assert docker.inventory('containers') == [{'Name':'test'}]
    assert docker.inventory('volumes') == [{'Name':'test'}]
    assert docker.inventory('networks') == [{'Name':'test'}]
    assert docker.exit_code(docker.inspect('pms-m6-1-1-worker-1')) == 3
    assert docker.logs('pms-m6-1-1-worker-1')
    assert docker.availability()
    assert all(call[1] not in ('run', 'start', 'stop', 'rm') for call in calls)


def test_docker_failures_and_invalid_json_fail_closed():
    docker = DockerInspector(lambda *a, **k: ProcessResult(1, '', 'error', False, 'none'))
    with pytest.raises(RuntimeError): docker.inventory('containers')
    docker = DockerInspector(lambda *a, **k: ProcessResult(0, 'not-json', '', False, 'none'))
    with pytest.raises(ValueError): docker.inventory('volumes')
    with pytest.raises(ValueError): docker.inspect('worker')
    with pytest.raises(ValueError): docker.inspect('../production')
    with pytest.raises(ValueError): DockerInspector.exit_code({'State':{'Running':True,'ExitCode':0}})


def test_evidence_files_are_exclusive_and_origins_explicit(tmp_path):
    directory = EvidenceDirectory(tmp_path, 1)
    directory.write('scenario.json', {'case':1}, 'mock')
    assert json.loads((directory.path / 'scenario.json').read_text())['origin'] == 'mock'
    with pytest.raises(FileExistsError): directory.write('scenario.json', {}, 'observed')
    with pytest.raises(ValueError): directory.write('../bad', {}, 'observed')
    with pytest.raises(ValueError): directory.write('cleanup.json', {}, 'other')


@pytest.mark.parametrize('number', range(1, 16))
def test_all_scenario_verifiers_never_promote_mock_evidence(number):
    plan = scenario_expectations(number)
    outputs = 1 if plan['outputs'] == 'at_least_one' else plan['outputs']
    evidence = {'origin':'mock', 'checkpoint':{'offset':plan['checkpoint_offset']},
                'kafka_offsets':{'committed':plan['committed_offset']}, 'kafka_outputs':[{}] * outputs,
                'influx':[], 'worker_exit':1 if plan['exit'] == 'nonzero' else plan['exit'], 'cleanup':{'success':True}}
    assert verify_scenario(number, evidence) == 'INCOMPLETE'
    evidence['worker_exit'] = 0 if plan['exit'] == 'nonzero' else 1
    assert verify_scenario(number, evidence) == 'FAIL'


def test_missing_evidence_and_failed_cleanup_do_not_pass():
    assert verify_scenario(1, {}) == 'INCOMPLETE'
    evidence = {'origin':'observed','checkpoint':{'offset':0},'kafka_offsets':{'committed':1},
                'kafka_outputs':[],'influx':[],'worker_exit':0,'cleanup':{'success':False}}
    assert verify_scenario(1, evidence) == 'FAIL'


def test_artifact_bundle_rejects_extra_entries_before_hashing(tmp_path):
    (tmp_path / 'unexpected').write_text('x')
    with pytest.raises(ValueError): validate_artifact_bundle_strict(tmp_path)
