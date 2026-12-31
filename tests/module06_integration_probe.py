"""Bounded synthetic happy-path probe for the isolated Module 06 stack only.

This is not a complete streaming acceptance suite; see the integration plan.
"""
import json
import hashlib
import math
import os
import re
import time
from datetime import datetime, timedelta, timezone

import numpy as np
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient
from kafka.structs import TopicPartition
from influxdb_client import InfluxDBClient
from module06_checkpoint_observer import wait_for_checkpoint

from ml.models.compatibility import FEATURE_COLUMNS, validate_model_artifacts
from ml.models.inference import RULInferenceEngine

group = os.environ['M6_GROUP']
if not re.fullmatch(r'm6-acceptance-[0-9]+-[0-9]+', group):
    raise ValueError('unexpected integration group')
model_path = '/model/lstm_raw_20260626T082955Z.pt'
report = validate_model_artifacts(model_path, '/scalers')
engine = RULInferenceEngine(model_path, device='cpu')
admin = KafkaAdminClient(bootstrap_servers='kafka:9092', request_timeout_ms=10000)
deadline = time.monotonic() + 90
while True:
    state = admin.describe_consumer_groups([group])[0]
    if state.members and state.state == 'Stable':
        break
    if time.monotonic() >= deadline:
        raise TimeoutError('prediction group did not become ready')
    time.sleep(1)
admin.close()
producer = KafkaProducer(bootstrap_servers='kafka:9092', acks='all',
                         value_serializer=lambda value: json.dumps(value, allow_nan=False).encode())
output = KafkaConsumer(bootstrap_servers='kafka:9092', group_id=None, enable_auto_commit=False,
                       value_deserializer=lambda value: json.loads(value.decode()))
output.assign([TopicPartition('m6-test-output', 0)])
output.seek_to_beginning()
offsets = KafkaConsumer(bootstrap_servers='kafka:9092', group_id=group, enable_auto_commit=False)
input_partition = TopicPartition('m6-test-input', 0)
influx = InfluxDBClient(url=os.environ['INFLUXDB_URL'], token=os.environ['INFLUXDB_TOKEN'],
                        org=os.environ['INFLUXDB_ORG'], timeout=10000)
identity = {'consumer_group': group, 'topic': 'm6-test-input', 'output_topic': 'm6-test-output',
            'model_sha256': report['checkpoint_sha256'], 'artifact_version': report['artifact_version'],
            'artifact_sha256': report['artifact_sha256']}
def record(cycle):
    return {'dataset_id': 'FD001', 'unit_id': 1, 'run_id': 'm6-synthetic', 'cycle': cycle,
            'timestamp': (datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=cycle)).isoformat().replace('+00:00', 'Z'), 'features': [0.25] * len(FEATURE_COLUMNS),
            'feature_order': list(FEATURE_COLUMNS), 'preprocessing_artifact_version': report['artifact_version']}

def wait_for_offset(expected):
    deadline = time.monotonic() + 90
    while offsets.committed(input_partition) != expected:
        if time.monotonic() >= deadline:
            raise TimeoutError(f'worker did not commit offset {expected}')
        time.sleep(1)

try:
    for cycle in range(1, 30):
        producer.send('m6-test-input', record(cycle)).get(timeout=10)
    wait_for_offset(29)
    wait_for_checkpoint('/checkpoint/state.sqlite', identity, record(29), 28, 29)
    if output.poll(timeout_ms=1000):
        raise AssertionError('prediction produced before 30 cycles')
    producer.send('m6-test-input', record(30)).get(timeout=10)
    deadline = time.monotonic() + 90
    found = []
    while not found and time.monotonic() < deadline:
        for messages in output.poll(timeout_ms=1000).values():
            found.extend(messages)
    if len(found) != 1:
        raise AssertionError(f'expected one prediction, got {len(found)}')
    message = found[0]
    prediction = message.value
    expected = engine.predict(np.full((30, 24), .25, dtype=np.float32))
    prediction_id = hashlib.sha256(json.dumps(['FD001', '1', 'm6-synthetic', 30,
        'lstm_raw_20260626T082955Z', report['artifact_version']], separators=(',', ':')).encode()).hexdigest()
    if (not math.isfinite(prediction['rul']) or abs(prediction['rul'] - expected) > 1e-5
            or prediction['dataset_id'] != 'FD001' or prediction['unit_id'] != 1
            or prediction['run_id'] != 'm6-synthetic' or prediction['cycle'] != 30
            or prediction['preprocessing_artifact_version'] != report['artifact_version']
            or prediction['model_version'] != 'lstm_raw_20260626T082955Z'
            or prediction['window_size'] != 30 or prediction['source_timestamp'] != record(30)['timestamp']
            or prediction['prediction_id'] != prediction_id or message.key != prediction_id.encode()):
        raise AssertionError('prediction does not match verified direct inference or metadata')
    wait_for_offset(30)
    wait_for_checkpoint('/checkpoint/state.sqlite', identity, record(30), 29, 30)
    if output.poll(timeout_ms=3000):
        raise AssertionError('unexpected duplicate output during observation period')
    query = '''from(bucket: "m6-test-bucket")
      |> range(start: 2026-01-01T00:00:00Z, stop: 2026-01-01T00:01:00Z)
      |> filter(fn: (r) => r._measurement == "rul_predictions" and r.dataset_id == "FD001" and r.unit_id == "1" and r.run_id == "m6-synthetic")'''
    rows = [row for table in influx.query_api().query(query, org=os.environ['INFLUXDB_ORG']) for row in table.records]
    fields = {row.get_field(): row.get_value() for row in rows}
    expected_fields = {'cycle': 30, 'window_size': 30, 'model_version': prediction['model_version'],
                       'preprocessing_artifact_version': report['artifact_version']}
    if (len(rows) != 5 or any(fields.get(k) != v for k, v in expected_fields.items())
            or not isinstance(fields.get('rul'), (int, float)) or not math.isfinite(fields['rul'])
            or abs(fields['rul'] - expected) > 1e-5
            or any(row.get_time() != datetime.fromisoformat(record(30)['timestamp'].replace('Z', '+00:00')) for row in rows)):
        raise AssertionError('InfluxDB prediction fields or timestamp mismatch')
    print('PASS: checkpoints and committed offsets 28/29 and 29/30; Kafka and Influx prediction verified')
finally:
    producer.close()
    output.close()
    offsets.close()
    influx.close()
