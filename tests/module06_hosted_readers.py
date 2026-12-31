"""Read isolated sources through the existing Kafka, SQLite and Influx adapters."""
import hashlib
import json

from module06_evidence_collectors import ConflictingEvidence, IncompleteEvidence
from module06_live_collectors import influx_observe, sqlite_observe


def read_phase_sources(kafka, influx, checkpoint_path, *, group, expected_identity, timeout_ms):
    """Return a validated projection for the phase journal, with raw wire identity in memory."""
    if type(timeout_ms) is not int or not 1 <= timeout_ms <= 10000:
        raise ValueError('invalid reader timeout')
    committed = kafka.committed(group, 'm6-test-input', 0)
    if committed is None:
        raise IncompleteEvidence('committed next offset unavailable')
    records = {}
    for topic in ('m6-test-input','m6-test-output'):
        items = kafka.read_records(topic, 0, 31, timeout_ms)
        if len(items) > 31:
            raise IncompleteEvidence('record window exceeded')
        normalized = []
        for item in items:
            if (item.get('topic') != topic or item.get('partition') != 0
                    or not isinstance(item.get('value'),bytes)
                    or (item.get('key') is not None and not isinstance(item['key'],bytes))):
                raise ConflictingEvidence('invalid readback identity')
            raw = item['value']
            if len(raw) > 16000:
                raise IncompleteEvidence('wire record exceeds bound')
            try:
                payload=json.loads(raw)
            except (ValueError, UnicodeError) as exc:
                raise ConflictingEvidence('invalid record JSON') from exc
            if not isinstance(payload,dict):
                raise ConflictingEvidence('expected record object')
            normalized.append(dict(topic=topic, partition=0, offset=item['offset'],
                                   payload=payload, payload_sha256=hashlib.sha256(raw).hexdigest(),
                                   value_hex=raw.hex(), key_hex=None if item['key'] is None else item['key'].hex()))
        records[topic]=normalized
    checkpoint = sqlite_observe(checkpoint_path)['checkpoint']
    points = influx_observe(influx, query='from(bucket: "m6-test-bucket")',
                            org='m6-test-org', expected_identity=expected_identity)['records']
    if kafka.committed(group, 'm6-test-input', 0) != committed:
        raise IncompleteEvidence('group changed during collection')
    if checkpoint['offset'] + 1 != committed:
        raise ConflictingEvidence('checkpoint and group differ at phase barrier')
    return {'inputs':records['m6-test-input'], 'outputs':records['m6-test-output'],
            'checkpoint':checkpoint, 'committed_offset':committed, 'points':points}


def compare_direct_prediction(records, streamed, *, feature_order, predict):
    """Compare the exact streamed preprocessed vectors, without rescaling them."""
    import math
    from ml.config import ALL_COLUMNS

    if list(feature_order) != list(ALL_COLUMNS[2:]) or len(records) != 30:
        raise IncompleteEvidence('approved input window unavailable')
    if any(not isinstance(r,dict) or any(k not in r for k in
           ('cycle','dataset_id','unit_id','run_id','feature_order','features','timestamp',
            'preprocessing_artifact_version')) for r in records):
        raise IncompleteEvidence('source window incomplete')
    identity = ('dataset_id','unit_id','run_id','preprocessing_artifact_version')
    if [r['cycle'] for r in records] != list(range(1,31)) or any(
            any(r[k] != records[-1][k] for k in identity) or r['feature_order'] != list(feature_order)
            for r in records):
        raise ConflictingEvidence('source window identity or feature order differs')
    vectors = [r['features'] for r in records]
    if any(not isinstance(row,list) or len(row)!=24 or any(
            type(x) not in (float,int) or not math.isfinite(x) for x in row) for row in vectors):
        raise ConflictingEvidence('invalid source vectors')
    if any(k not in streamed for k in (*identity,'cycle','source_timestamp','rul')):
        raise IncompleteEvidence('prediction fields unavailable')
    if any(streamed[k] != records[-1][k] for k in identity) or streamed['cycle'] != 30 or (
            streamed['source_timestamp'] != records[-1]['timestamp']):
        raise ConflictingEvidence('prediction refers to another source')
    result = streamed['rul']
    direct = float(predict(vectors))
    if type(result) not in (int,float) or not math.isfinite(result) or not math.isfinite(direct) or abs(result-direct)>1e-5:
        raise ConflictingEvidence('direct prediction mismatch')
    return direct


def initial_receipt(log, *, run, worker, earliest, latest):
    """Read a bounded startup receipt and require a demonstrably empty input topic."""
    from datetime import datetime
    from module06_evidence_collectors import _parse
    from module06_evidence_contract import timestamp_utc
    from module06_first_trial import position_observation

    if not isinstance(log,str) or len(log.encode()) > 100_000:
        raise IncompleteEvidence('worker logs unavailable')
    prefix = 'INFO:root:M6_INITIAL_POSITION='
    rows = [line[len(prefix):] for line in log.splitlines() if line.startswith(prefix)]
    if not rows:
        raise IncompleteEvidence('initial position receipt missing')
    if len(rows)!=1:
        raise ConflictingEvidence('multiple startup receipts')
    row = _parse(rows[0].encode())
    if not isinstance(row,dict) or row.get('run') != run or row.get('worker') != worker:
        raise ConflictingEvidence('startup receipt identity mismatch')
    stamp = datetime.fromisoformat(timestamp_utc(row.get('collected_at')).replace('Z','+00:00'))
    if not earliest <= stamp <= latest:
        raise ConflictingEvidence('stale startup receipt')
    result = position_observation(row,row,{'offset':None})
    # The iterator can already have fetched a batch. A zero broker end proves
    # that no offset has yet been appended on this fresh, validated topic.
    if result['end'] != 0:
        raise ConflictingEvidence('empty pre-delivery boundary violated')
    if result['begin'] != 0 or result['position'] != 0 or result['committed'] is not None:
        raise ConflictingEvidence('unexpected fresh startup offsets')
    return dict(result, run=run, worker=worker, collected_at=stamp.isoformat())


def isolated_clients(*, kafka_consumer=None, kafka_admin=None, influx_client=None, broker_identity):
    """Construct inside the validated isolated network; the ExitStack owns the clients."""
    from contextlib import ExitStack
    from module06_service_adapters import KafkaReadOnlyAdapter, InfluxReadOnlyAdapter
    if kafka_consumer is None or kafka_admin is None or influx_client is None:
        from kafka import KafkaConsumer
        from kafka.admin import KafkaAdminClient
        from influxdb_client import InfluxDBClient
        kafka_consumer = kafka_consumer or KafkaConsumer
        kafka_admin = kafka_admin or KafkaAdminClient
        influx_client = influx_client or InfluxDBClient
    with ExitStack() as construction:
        consumer = kafka_consumer(bootstrap_servers='kafka:9092',group_id=None,
                                  enable_auto_commit=False,request_timeout_ms=5000,session_timeout_ms=3000,heartbeat_interval_ms=1000)
        construction.callback(consumer.close)
        admin = kafka_admin(bootstrap_servers='kafka:9092',request_timeout_ms=5000,api_version_auto_timeout_ms=5000)
        construction.callback(admin.close)
        client = influx_client(url='http://influx:8086',token='m6-test-token-only',org='m6-test-org',timeout=5000)
        construction.callback(client.close)
        kafka = KafkaReadOnlyAdapter(consumer,admin,broker_identity=broker_identity)
        influx = InfluxReadOnlyAdapter(client.query_api(),endpoint='http://influx:8086',request_timeout_ms=5000)
        return construction.pop_all(), kafka, influx

def signal_receipt(log, *, run, worker, expected):
    from module06_evidence_collectors import _parse
    if not isinstance(log,str) or len(log.encode()) > 100_000:
        raise IncompleteEvidence('signal logs unavailable')
    prefix = 'INFO:root:M6_SIGNAL_RECEIPT='
    rows = [line[len(prefix):] for line in log.splitlines() if line.startswith(prefix)]
    if not rows:
        raise IncompleteEvidence('worker signal receipt missing')
    if len(rows)!=1 or _parse(rows[0].encode()) != dict(run=run,worker=worker,signal=expected):
        raise ConflictingEvidence('worker signal receipt disagrees')
    return {'worker':worker,'signal':expected,'run':run}
