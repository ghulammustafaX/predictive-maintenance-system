"""Service-client bindings exercised only with fakes and temporary data."""
from types import SimpleNamespace

import pytest
from kafka.structs import TopicPartition

from module06_evidence_collectors import ConflictingEvidence, IncompleteEvidence
from module06_service_adapters import InfluxReadOnlyAdapter, KafkaReadOnlyAdapter


class Consumer:
    config = {'group_id':None, 'enable_auto_commit':False, 'request_timeout_ms':5000, 'bootstrap_servers':'kafka:9092'}
    def partitions_for_topic(self, topic): return {0}
    def assign(self, partitions): self.assigned = partitions
    def beginning_offsets(self, parts): return {parts[0]:0}
    def end_offsets(self, parts): return {parts[0]:1}
    def seek(self, part, offset): self.position = offset
    def poll(self, timeout_ms, max_records):
        p = TopicPartition('m6-test-input',0)
        return {p:[SimpleNamespace(topic=p.topic,partition=0,offset=0,key=b'k',value=b'v')]}


class Admin:
    config = {'request_timeout_ms':5000, 'bootstrap_servers':'kafka:9092'}
    def describe_consumer_groups(self, groups): return [SimpleNamespace(state='Stable')]
    def list_consumer_group_offsets(self, group): return {TopicPartition('m6-test-input',0):SimpleNamespace(offset=1)}


def test_kafka_client_binding_has_no_publish_or_commit():
    observer = KafkaReadOnlyAdapter(Consumer(), Admin(), broker_identity='unverified-test-broker')
    assert observer.metadata('m6-test-input',0)['partition'] == 0
    assert observer.group_state('m6-acceptance-1-1') == 'Stable'
    assert observer.committed('m6-acceptance-1-1','m6-test-input',0) == 1
    assert observer.read_records('m6-test-input',0,10,100)[0]['value'] == b'v'
    assert not hasattr(observer, 'commit') and not hasattr(observer, 'send')


def test_kafka_missing_partitions_truncation_and_bad_offsets():
    consumer = Consumer(); observer = KafkaReadOnlyAdapter(consumer, Admin(), broker_identity='test')
    consumer.partitions_for_topic = lambda _: None
    with pytest.raises(IncompleteEvidence): observer.metadata('m6-test-input',0)
    consumer.end_offsets = lambda parts:{parts[0]:101}
    with pytest.raises(IncompleteEvidence): observer.read_records('m6-test-input',0,10,100)
    observer.admin.list_consumer_group_offsets = lambda _: {TopicPartition('m6-test-input',0):SimpleNamespace(offset=-9)}
    with pytest.raises(ConflictingEvidence): observer.committed('m6-acceptance-1-1','m6-test-input',0)


def test_kafka_record_offset_mismatch_is_rejected():
    consumer = Consumer()
    part = TopicPartition('m6-test-input', 0)
    consumer.poll = lambda **kwargs:{part:[SimpleNamespace(topic=part.topic, partition=0, offset=7, key=b'k', value=b'v')]}
    with pytest.raises(ConflictingEvidence):
        KafkaReadOnlyAdapter(consumer, Admin(), broker_identity='test').read_records('m6-test-input',0,10,100)


def test_kafka_rejects_grouped_or_autocommitting_observer():
    consumer = Consumer(); consumer.config = {**consumer.config, 'group_id':'production'}
    with pytest.raises(ValueError): KafkaReadOnlyAdapter(consumer, Admin(), broker_identity='test')
    consumer = Consumer(); consumer.config = {**consumer.config, 'bootstrap_servers':'production:9092'}
    with pytest.raises(ValueError): KafkaReadOnlyAdapter(consumer, Admin(), broker_identity='test')


def test_influx_normalization_and_query_failure():
    row = {'_measurement':'rul_predictions','_time':'2026-01-01T00:00:00Z','_field':'rul','_value':1.0,
           'dataset_id':'FD001','unit_id':'1','run_id':'r'}
    api = SimpleNamespace(query_stream=lambda query, org:iter([SimpleNamespace(values=row)]))
    observer = InfluxReadOnlyAdapter(api, max_records=3, request_timeout_ms=1000, endpoint='http://influx:8086')
    assert observer.query('from(bucket: "m6-test-bucket")', org='m6-test-org')[0]['fields']['rul'] == 1.0
    api.query_stream = lambda *a, **k: (_ for _ in ()).throw(TimeoutError('fake'))
    with pytest.raises(TimeoutError): observer.query('from(bucket: "m6-test-bucket")', org='m6-test-org')


def test_influx_limits_and_unapproved_bucket():
    row = {'_measurement':'rul_predictions','_time':'t','_field':'rul','_value':1.0,'dataset_id':'FD001','unit_id':'1','run_id':'r'}
    api = SimpleNamespace(query_stream=lambda *a, **k:iter([SimpleNamespace(values={**row, '_field':str(i)}) for i in range(3)]))
    observer = InfluxReadOnlyAdapter(api, max_records=2, request_timeout_ms=1000, endpoint='http://influx:8086')
    with pytest.raises(IncompleteEvidence): observer.query('from(bucket: "m6-test-bucket")', org='m6-test-org')
    with pytest.raises(ValueError): observer.query('production', org='production')
