"""Synthetic lifecycle regressions. Clients are never constructed by their libraries."""
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest
from kafka.structs import TopicPartition

import module06_integration_worker as entry
import ml.prediction.service as production
from test_prediction_checkpoint import configured, feature


@pytest.mark.parametrize('case', ['flush', 'pending', 'consumer', 'multiple', 'primary', 'clean'])
def test_owned_cleanup_and_worker_outcome(case, monkeypatch, caplog):
    worker = configured()
    worker._consumer_ready = threading.Event()
    worker._consumer_error = 'obsolete failure'
    worker.kafka_servers = 'unused'
    worker.influx, worker.influx_write = Mock(), Mock()
    consumer, producer, checkpoint = MagicMock(), Mock(), Mock()
    checkpoint.load.return_value = None
    producer.flush.return_value = 3 if case == 'pending' else 0
    partition = TopicPartition(worker.input_topic, 0)
    consumer.partitions_for_topic.return_value = {0}
    consumer.assignment.return_value = {partition}
    consumer.committed.return_value = None
    secret = 'secret-test-payload'

    def messages():
        if case == 'primary':
            yield SimpleNamespace(topic=worker.input_topic, partition=0, offset=0, value=feature(1))
            pytest.fail('read beyond failed input')
        worker._stop.set()

    consumer.__iter__.side_effect = messages
    def fail(record):
        worker._stop.set()
        raise ValueError(secret)
    worker.process_record = fail
    if case in ('flush', 'multiple', 'primary'):
        producer.flush.side_effect = TimeoutError(secret)
    if case in ('consumer', 'multiple', 'primary'):
        consumer.close.side_effect = OSError(secret)
    if case in ('multiple', 'primary'):
        producer.close.side_effect = RuntimeError(secret)
        worker.influx.close.side_effect = RuntimeError(secret)
        checkpoint.close.side_effect = OSError(secret)
    monkeypatch.setenv('PREDICTION_CHECKPOINT_PATH', 'unused-by-fake')
    monkeypatch.setattr(production, 'PredictionCheckpoint', lambda *a, **kw: checkpoint)
    monkeypatch.setattr(production, 'KafkaConsumer', lambda **kw: consumer)
    monkeypatch.setattr(production, 'KafkaProducer', lambda **kw: producer)
    monkeypatch.setattr(entry, 'PredictionService', lambda: worker)
    monkeypatch.setattr(entry, 'install_stop_handlers', lambda service: None)
    if case == 'clean':
        assert entry.main() == 0
        assert worker._consumer_error is None
    else:
        with pytest.raises(RuntimeError, match='worker stopped'):
            entry.main()
        assert secret not in worker._consumer_error
        assert secret not in caplog.text
        first = {'primary': 'process record: ValueError', 'pending': 'producer.flush',
                 'consumer': 'consumer.close'}.get(case, 'producer.flush')
        assert first in worker._consumer_error
        if case in ('multiple', 'primary'):
            for operation in ('producer.flush','producer.close','consumer.close','influx.close','checkpoint.close'):
                assert operation in caplog.text
    producer.flush.assert_called_once_with(timeout=10)
    producer.close.assert_called_once_with(timeout=10)
    consumer.close.assert_called_once()
    worker.influx.close.assert_called_once()
    checkpoint.close.assert_called_once()
    checkpoint.save.assert_not_called()
    consumer.commit.assert_not_called()
    worker.influx_write.close.assert_not_called()


def test_direct_close_reports_all_failures_without_closing_writer():
    worker = configured()
    worker._stop = threading.Event()
    worker.producer, worker.consumer, worker.influx = Mock(), Mock(), Mock()
    worker.influx_write = Mock()
    worker.producer.flush.return_value = 4
    worker.consumer.close.side_effect = OSError('private connection data')
    with pytest.raises(RuntimeError) as failure:
        worker.close()
    assert str(failure.value) == 'producer.flush: unresolved flush result, consumer.close: OSError'
    worker.producer.close.assert_called_once_with(timeout=10)
    worker.influx.close.assert_called_once()
    worker.influx_write.close.assert_not_called()


@pytest.mark.parametrize('recorded,expected', [(None, 0), ('', 1)])
def test_worker_script_status_with_synthetic_service(recorded, expected):
    import subprocess
    import sys
    from pathlib import Path

    # Replace construction before executing the actual script and its SystemExit.
    script = """
import runpy
import sys
from types import SimpleNamespace
import ml.prediction.service as production
state = None if sys.argv[2] == 'absent' else ''
production.PredictionService = lambda: SimpleNamespace(_consumer_error=state, start_consumer=lambda: None)
runpy.run_path(sys.argv[1], run_name='__main__')
"""
    result = subprocess.run(
        [sys.executable, '-B', '-c', script, str(Path(entry.__file__).resolve()),
         'absent' if recorded is None else 'present'],
        capture_output=True, text=True, timeout=60, check=False,
    )
    assert result.returncode == expected, result.stderr
    assert f'M6_WORKER_EXIT_STATUS={expected}' in result.stderr
