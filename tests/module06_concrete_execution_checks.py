import os
import sys
from types import SimpleNamespace

import pytest

from module06_evidence_collectors import IncompleteEvidence
from module06_hosted_entry import BoundedExecutable, DockerExecutable, main
from module06_hosted_readers import read_phase_sources


@pytest.fixture
def python():
    return BoundedExecutable(sys.executable, environment={
        key:value for key,value in os.environ.items() if key.upper() in {'SYSTEMROOT','WINDIR','TEMP','TMP'}
    })


@pytest.mark.parametrize('script, timeout, expected', [
    ('print("ok")', 5, 'success'),
    ('raise SystemExit(7)', 5, 'failure'),
    ('import time; time.sleep(20)', 0.25, 'timeout'),
    ('import sys; sys.stderr.write("x"*1000000)', 5, 'overflow'),
])
def test_actual_bounded_process(python, script, timeout, expected):
    result=python.run(['-I','-B','-c',script],timeout=timeout,max_bytes=100)
    assert len(result.stdout.encode())<=100 and len(result.stderr.encode())<=100
    if expected=='timeout':
        assert result.timed_out and result.exit_code is not None
    elif expected=='overflow':
        assert result.error=='output_limit'
    else:
        assert result.exit_code==(0 if expected=='success' else 7) and not result.timed_out


def test_invalid_arguments_and_context(python):
    with pytest.raises(ValueError):
        python.run(['unsafe\x00'],timeout=1,max_bytes=100)
    backend=DockerExecutable(sys.executable,context='pms-m6-fixture',environment={})
    with pytest.raises(ValueError):
        backend(['docker','--context','default','version'],timeout=1,max_bytes=100)


def test_reader_missing_commit_and_connection_error():
    kafka=SimpleNamespace(committed=lambda *args:None)
    inputs=dict(kafka=kafka,influx=None,checkpoint_path=None,group='m6-acceptance-2-1',
                expected_identity={},timeout_ms=100)
    with pytest.raises(IncompleteEvidence):
        read_phase_sources(**inputs)
    def unavailable(*args):
        raise TimeoutError('fixture unavailable')
    kafka.committed=unavailable
    with pytest.raises(TimeoutError):
        read_phase_sources(**inputs)


def test_hosted_entry_is_closed():
    with pytest.raises(SystemExit) as error:
        main(['--execute'])
    assert error.value.code==2
