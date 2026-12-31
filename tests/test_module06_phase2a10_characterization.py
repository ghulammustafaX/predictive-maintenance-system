"""Characterize V1 with fake transports and a temporary local SQLite database."""
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from kafka.structs import TopicPartition

import module06_integration_worker as entry
import ml.prediction.service as production
from ml.prediction.checkpoint import PredictionCheckpoint
from test_prediction_checkpoint import configured, feature


@pytest.mark.parametrize('case', ['cooperate', 'processing', 'stop_and_failure', 'cleanup', 'two_partitions', 'empty_error'])
def test_worker_exit_and_durable_boundary(case, monkeypatch, tmp_path):
    """A clean cooperative stop is the only successful worker outcome here."""
    service = configured()
    service.kafka_servers = 'unused'
    service._consumer_ready = threading.Event()
    service.influx, service.influx_write = None, object()
    partition = TopicPartition(service.input_topic, 0)
    message = SimpleNamespace(topic=service.input_topic, partition=0, offset=0, value=feature(1))
    process = Mock()

    class Consumer:
        def __iter__(self):
            if case == 'cooperate':
                service._stop.set()
                return
            yield message
            pytest.fail('advanced after failure')

        subscribe = Mock()
        close = Mock()
        commit = Mock()
        committed = Mock(return_value=None)
        assignment = Mock(return_value={partition})
        partitions_for_topic = Mock(return_value={0, 1} if case == 'two_partitions' else {0})

    def fail(record):
        if case in ('stop_and_failure', 'cleanup'):
            service._stop.set()
        raise RuntimeError() if case == 'empty_error' else RuntimeError('processing failed')

    process.side_effect = fail
    service.process_record = process
    consumer, producer = Consumer(), Mock()
    producer.flush.return_value = None
    if case == 'cleanup':
        producer.flush.side_effect = OSError('cleanup failed')
    path = str(tmp_path / 'audit.sqlite')
    monkeypatch.setenv('PREDICTION_CHECKPOINT_PATH', path)
    monkeypatch.setattr('ml.prediction.checkpoint._persistent_mount', lambda directory: True)
    monkeypatch.setattr(production, 'KafkaConsumer', lambda **kwargs: consumer)
    monkeypatch.setattr(production, 'KafkaProducer', lambda **kwargs: producer)
    monkeypatch.setattr(entry, 'PredictionService', lambda: service)
    monkeypatch.setattr(entry, 'install_stop_handlers', lambda worker: None)
    if case == 'cooperate':
        assert entry.main() == 0
        assert service._consumer_error is None
    else:
        with pytest.raises(RuntimeError, match='worker stopped'):
            entry.main()
        if case == 'two_partitions':
            assert 'exactly one' in service._consumer_error
        else:
            assert service._consumer_error == 'process record: RuntimeError'
        if case == 'cleanup':
            consumer.close.assert_called_once()
    assert process.call_count == int(case not in ('two_partitions', 'cooperate'))
    consumer.commit.assert_not_called()
    producer.send.assert_not_called()
    assert not service._consumer_ready.is_set()
    store = PredictionCheckpoint(path)
    try:
        assert store.load() is None
    finally:
        store.close()


def test_restored_metadata_and_physical_duplicate_hash_have_different_scope():
    service = configured()
    for cycle in (1, 2):
        service.process_record(feature(cycle))
    changed = dict(feature(2), features=[9.0]*24, timestamp='2026-01-02T00:00:00Z', note='changed')
    assert service.process_record(changed) is None
    snapshot = service._checkpoint_snapshot(SimpleNamespace(partition=0, offset=2, value=changed))
    assert snapshot['record_sha256'] == service._record_hash(changed)
    restored = configured()
    restored._restore_checkpoint(snapshot)
    for delivery in (feature(2), changed, dict(feature(1), note='older')):
        assert restored.process_record(delivery) is None
    with pytest.raises(ValueError):
        restored.process_record(dict(changed, features=[]))
    key = 'FD001:1:one'
    assert restored.last_metadata[key] == feature(2)
    assert [row.tolist() for row in restored.windows[key]] == [feature(i)['features'] for i in (1, 2)]


@pytest.mark.parametrize('boundary', ['kafka', 'influx'])
def test_ack_loss_after_fake_sink_effect(boundary):
    worker = configured()
    kafka_rows, points = [], []
    def send(topic, key, value):
        kafka_rows.append((key, dict(value)))
        future = Mock()
        if boundary == 'kafka':
            future.get.side_effect = TimeoutError('ack lost')
        return future
    def write(payload):
        points.append(dict(payload))
        raise TimeoutError('ack lost')
    worker.producer = Mock(send=send)
    worker._write_prediction = write
    payload = dict(dataset_id='FD001', unit_id=1, run_id='one', cycle=30,
                   source_timestamp=feature(30)['timestamp'], model_version='raw',
                   preprocessing_artifact_version='a1-v2', rul=1.0, window_size=30)
    with pytest.raises(TimeoutError, match='ack lost'):
        production.PredictionService.publish_prediction(worker, payload)
    assert kafka_rows == [(payload['prediction_id'].encode(), payload)]
    assert points == ([payload] if boundary == 'influx' else [])
