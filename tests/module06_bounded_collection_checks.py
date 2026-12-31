"""Resource-limit tests use controlled Python subprocesses only."""
import sys
import json
from dataclasses import replace

from module06_execution_infrastructure import execute_limited_process
from module06_evidence_collectors import collect, preserve
from module06_evidence_collector_checks import bundle


def test_output_limit_marks_observation_incomplete():
    result = execute_limited_process([sys.executable, '-c', 'import sys; sys.stdout.write("x"*100000); sys.stdout.flush()'],
                                     timeout=10, grace=2, max_bytes=1000)
    assert result.timed_out and result.error == 'output_limit'
    assert len(result.stdout.encode()) <= 1000


def test_timeout_terminates_direct_child():
    result = execute_limited_process([sys.executable, '-c', 'import time; time.sleep(30)'], timeout=.2, grace=2, max_bytes=1000)
    assert result.timed_out and result.termination in ('terminated', 'killed')


def test_oversized_persisted_evidence_is_withheld_and_incomplete(tmp_path):
    raw = json.dumps({'data':'x' * 1_100_000}).encode()
    env = collect('kafka', lambda:raw, run_id='run42', scenario_id=3, source_identity='m6-test-input:0',
                  collected_at='2026-01-01T00:00:00Z', environment='isolated-test', origin='mock')
    root = preserve(tmp_path, 3, replace(bundle(), kafka=env), 'PASS')
    assert (root / 'kafka.json').stat().st_size < 2_000_000
    assert 'withheld' in (root / 'kafka.json').read_text()
    assert json.loads((root / 'verification.json').read_text())['status'] == 'INCOMPLETE'
