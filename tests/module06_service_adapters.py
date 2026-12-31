"""Read-only bindings for injected clients; constructors make no connections.

The runner's real execution entry point remains disabled. Isolation and
transport-level timeouts must be checked before supplying any client.
"""
from kafka.structs import TopicPartition
import re

from module06_evidence_collectors import ConflictingEvidence, IncompleteEvidence


class KafkaReadOnlyAdapter:
    """Adapt kafka-python consumer/admin objects without publishing or commits."""
    def __init__(self, consumer, admin, *, broker_identity):
        config = getattr(consumer, 'config', {})
        admin_config = getattr(admin, 'config', {})
        if (not isinstance(config, dict) or config.get('group_id') is not None
                or config.get('enable_auto_commit') is not False
                or config.get('bootstrap_servers') not in ('kafka:9092', ['kafka:9092'])
                or not isinstance(config.get('request_timeout_ms'), int)
                or not 0 < config['request_timeout_ms'] <= 10000
                or not isinstance(admin_config, dict) or admin_config.get('bootstrap_servers') not in ('kafka:9092', ['kafka:9092'])
                or not isinstance(admin_config.get('request_timeout_ms'), int)
                or not 0 < admin_config['request_timeout_ms'] <= 10000):
            raise ValueError('Kafka observer requires ungrouped, noncommitting, bounded client')
        if not broker_identity: raise ValueError('broker identity required')
        self.consumer, self.admin, self.broker_identity = consumer, admin, broker_identity

    def metadata(self, topic, partition):
        if topic not in ('m6-test-input', 'm6-test-output') or partition != 0: raise ValueError('unapproved topic')
        partitions = self.consumer.partitions_for_topic(topic)
        if partitions is None or partition not in partitions: raise IncompleteEvidence('partition unavailable')
        return {'broker_id':self.broker_identity, 'topic':topic, 'partition':partition}

    def group_state(self, group):
        if not isinstance(group, str) or not re.fullmatch(r'm6-acceptance-[0-9]+-[0-9]+', group):
            raise ValueError('unapproved group')
        result = self.admin.describe_consumer_groups([group])
        if not isinstance(result, list) or len(result) != 1 or not isinstance(getattr(result[0], 'state', None), str):
            raise ConflictingEvidence('invalid group response')
        return result[0].state

    def committed(self, group, topic, partition):
        if (not isinstance(group, str) or not re.fullmatch(r'm6-acceptance-[0-9]+-[0-9]+', group)
                or topic not in ('m6-test-input','m6-test-output') or partition != 0):
            raise ValueError('unapproved group or partition')
        offsets = self.admin.list_consumer_group_offsets(group)
        if not isinstance(offsets, dict): raise ConflictingEvidence('invalid offset response')
        value = offsets.get(TopicPartition(topic, partition))
        if value is None: return None
        offset = getattr(value, 'offset', None)
        if type(offset) is not int or offset < -1: raise ConflictingEvidence('invalid committed offset')
        return None if offset == -1 else offset

    def read_records(self, topic, partition, limit, timeout_ms):
        if topic not in ('m6-test-input','m6-test-output') or partition != 0 or not 1 <= limit <= 1000 or not 1 <= timeout_ms <= 10000:
            raise ValueError('invalid bounded inspection')
        part = TopicPartition(topic, partition)
        self.consumer.assign([part])
        beginning = self.consumer.beginning_offsets([part]).get(part)
        end = self.consumer.end_offsets([part]).get(part)
        if type(beginning) is not int or type(end) is not int or beginning < 0 or end < beginning:
            raise ConflictingEvidence('invalid Kafka bounds')
        if end - beginning > limit:
            raise IncompleteEvidence('Kafka inspection would truncate records')
        self.consumer.seek(part, beginning)
        batches = self.consumer.poll(timeout_ms=timeout_ms, max_records=max(1, limit))
        if not isinstance(batches, dict) or set(batches) - {part}:
            raise ConflictingEvidence('unexpected Kafka batch')
        records = batches.get(part, [])
        if len(records) > limit or len(records) != end - beginning:
            raise IncompleteEvidence('Kafka record observation incomplete')
        if ([getattr(r, 'offset', None) for r in records] != list(range(beginning, end))
                or any(getattr(r, 'topic', None) != topic or getattr(r, 'partition', None) != partition for r in records)):
            raise ConflictingEvidence('Kafka record positions mismatch')
        return [{'topic':r.topic, 'partition':r.partition, 'offset':r.offset, 'key':r.key, 'value':r.value} for r in records]


class InfluxReadOnlyAdapter:
    """Normalize injected influxdb-client query_api results; no writes."""
    def __init__(self, query_api, *, max_records=200, request_timeout_ms, endpoint):
        if endpoint != 'http://influx:8086' or not 1 <= max_records <= 1000 or not 0 < request_timeout_ms <= 10000:
            raise ValueError('invalid Influx bounds')
        self.query_api, self.max_records = query_api, max_records
        # Endpoint and timeout are caller assertions, not proof of actual transport settings.
        self.request_timeout_ms = request_timeout_ms

    def query(self, query, *, org):
        if query != 'from(bucket: "m6-test-bucket")' or org != 'm6-test-org':
            raise ValueError('unapproved Influx query')
        flux = ('from(bucket: "m6-test-bucket") |> range(start: 2026-01-01T00:00:00Z, '
                'stop: 2026-01-02T00:00:00Z) |> filter(fn: (r) => r._measurement == "rul_predictions") '
                f'|> limit(n: {self.max_records + 1})')
        stream = self.query_api.query_stream(flux, org=org)
        points = {}
        try:
            for index, record in enumerate(stream):
                if index >= self.max_records: raise IncompleteEvidence('Influx observation truncated')
                row = getattr(record, 'values', None)
                if not isinstance(row, dict) or any(k not in row for k in ('_measurement','_time','_field','_value','dataset_id','unit_id','run_id')):
                    raise ConflictingEvidence('invalid Influx query record')
                timestamp = row['_time'].isoformat() if hasattr(row['_time'], 'isoformat') else str(row['_time'])
                key = (row['_measurement'], row['dataset_id'], row['unit_id'], row['run_id'], timestamp)
                point = points.setdefault(key, {'measurement':key[0], 'tags':{'dataset_id':key[1], 'unit_id':key[2], 'run_id':key[3]},
                                                'timestamp':timestamp, 'fields':{}})
                if row['_field'] in point['fields']: raise ConflictingEvidence('duplicate Influx field observation')
                point['fields'][row['_field']] = row['_value']
        finally:
            close = getattr(stream, 'close', None)
            if close is not None: close()
        return list(points.values())
