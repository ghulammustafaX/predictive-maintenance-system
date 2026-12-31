"""Characterize existing recovery and shutdown behavior without changing it."""
import threading
from types import SimpleNamespace
from unittest.mock import patch

from kafka.structs import TopicPartition

from ml.prediction.checkpoint import PredictionCheckpoint
from test_prediction_checkpoint import configured, feature


class Producer:
    def flush(self, timeout=None): pass
    def close(self, timeout=None): pass


def run_worker(tmp_path, worker, consumer):
    worker.kafka_servers = 'unused'
    worker._consumer_ready, worker._stop = threading.Event(), threading.Event()
    worker.influx, worker.influx_write = None, object()
    with patch.dict('os.environ', {'PREDICTION_CHECKPOINT_PATH': str(tmp_path / 'state.sqlite')}), \
         patch('ml.prediction.checkpoint._persistent_mount', return_value=True), \
         patch('ml.prediction.service.KafkaConsumer', return_value=consumer), \
         patch('ml.prediction.service.KafkaProducer', return_value=Producer()):
        worker.start_consumer()


def test_first_checkpoint_without_committed_offset_fails_closed(tmp_path):
    item = feature(1)
    original = configured()
    original.process_record(item)
    snapshot = original._checkpoint_snapshot(SimpleNamespace(partition=0, offset=0, value=item))
    store = PredictionCheckpoint(str(tmp_path / 'state.sqlite'))
    store.save(snapshot)
    store.close()
    partition = TopicPartition('test-topic', 0)
    class Consumer:
        commits = []
        def subscribe(self, topics, listener): pass
        def __iter__(self): yield SimpleNamespace(topic='test-topic', partition=0, offset=0, value=item)
        def assignment(self): return {partition}
        def partitions_for_topic(self, topic): return {0}
        def committed(self, part): return None
        def commit(self, offsets): self.commits.append(offsets)
        def close(self): pass
    worker, consumer = configured(), Consumer()
    run_worker(tmp_path, worker, consumer)
    assert 'checkpoint and committed offset do not agree' in worker._consumer_error
    assert consumer.commits == []
    store = PredictionCheckpoint(str(tmp_path / 'state.sqlite'))
    assert store.load() == snapshot
    store.close()


def test_processing_error_during_stop_sets_consumer_error(tmp_path, caplog):
    partition = TopicPartition('test-topic', 0)
    class Consumer:
        commits = []
        def subscribe(self, topics, listener): pass
        def __iter__(self): yield SimpleNamespace(topic='test-topic', partition=0, offset=0, value=feature(1))
        def assignment(self): return {partition}
        def partitions_for_topic(self, topic): return {0}
        def committed(self, part): return None
        def commit(self, offsets): self.commits.append(offsets)
        def close(self): pass
    worker, consumer = configured(), Consumer()
    def fail_during_stop(value):
        worker._stop.set()
        raise RuntimeError('diagnostic processing failure')
    worker.process_record = fail_during_stop
    run_worker(tmp_path, worker, consumer)
    assert worker._consumer_error == 'process record: RuntimeError'
    assert worker._consumer_error in caplog.text
    assert consumer.commits == []
