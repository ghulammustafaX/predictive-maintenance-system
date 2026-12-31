"""Synthetic dispatch and broker correlation checks."""
import hashlib
import json

import pytest

from module06_checkpoint_observer import record_hash
from module06_evidence_collector_checks import bundle, change_payload
from module06_scenario_runner import SCENARIOS, dispatch_offline
from module06_scenario_verifiers import verify_collected


@pytest.mark.parametrize('case', SCENARIOS)
def test_dispatch(case, tmp_path):
    item = bundle(case.number)
    calls = []
    def act(self, plan, project, run_id):
        calls.append(plan)
        return {'passed': True}
    adapter = type('Actions', (), {'offline_test_double': True, case.name: act})()
    observers = {kind: (lambda value=value: value.raw) for kind, value in vars(item).items()}
    args = dict(project='pms-m6-42-1', run_id='run42', collected_at='2026-01-01T00:00:00Z',
                evidence_root=tmp_path)
    assert dispatch_offline(case.number, adapter, {}, **args)['status'] == 'INCOMPLETE'
    assert dispatch_offline(case.number, object(), observers, **args)['status'] == 'INCOMPLETE'
    delattr(type(adapter), case.name)
    assert dispatch_offline(case.number, adapter, observers, **args)['reason'] == 'unsupported scenario action'
    setattr(type(adapter), case.name, act)
    result = dispatch_offline(case.number, adapter, observers, **args)
    assert calls == [case]
    assert result['handler'] == case.name
    assert result['status'] == 'INCOMPLETE'
    assert result['errors'] == {}


def observed_prefix():
    item = bundle()
    def add_reads(kafka):
        receipts, records = [], []
        for offset in range(30):
            source = dict(kafka['last_record'], cycle=offset + 1, timestamp='2026-01-01T00:00:30Z')
            wire = json.dumps(source).encode()
            digest = hashlib.sha256(wire).hexdigest()
            position = dict(topic=kafka['topic'], partition=0, offset=offset)
            receipts.append(dict(position, key=None, payload_hash=digest))
            records.append(dict(position, value_hex=wire.hex(), payload_sha256=digest))
        kafka.update(produced_records=receipts, records=records, last_record=source)
        output = kafka['outputs'][0]
        output.update(value_hex=json.dumps(output['payload']).encode().hex(), key_hex=output['key'].encode().hex())
        kafka['outputs'][0].update(topic='m6-test-output', partition=0, offset=0)
    item = change_payload(item, 'kafka', add_reads)
    source = json.loads(item.kafka.raw)['last_record']
    return change_payload(item, 'sqlite', lambda cp: cp.update(record_sha256=record_hash(source)))


@pytest.mark.parametrize('mutation,expected', [
    (lambda k: None, 'INCOMPLETE'),
    (lambda k: k['records'].pop(1), 'INCOMPLETE'),
    (lambda k: k['records'][1].update(offset=0), 'FAIL'),
    (lambda k: k['produced_records'][1].update(offset=-1), 'FAIL'),
    (lambda k: k['produced_records'].reverse(), 'FAIL'),
    (lambda k: k['records'][2].update(payload_sha256='0'*64), 'FAIL'),
    (lambda k: k['outputs'][0].pop('offset'), 'INCOMPLETE'),
    (lambda k: k['outputs'][0].update(topic='wrong'), 'FAIL'),
])
def test_observed_prefix(mutation, expected):
    assert verify_collected(3, change_payload(observed_prefix(), 'kafka', mutation)) == expected

def test_self_consistent_prediction_and_point_disagree_with_broker_input():
    item = observed_prefix()
    changed_time = '2026-01-01T00:00:31Z'
    def move_output(kafka):
        output = kafka['outputs'][0]
        output['payload']['source_timestamp'] = changed_time
        wire = json.dumps(output['payload'], sort_keys=True, separators=(',', ':')).encode()
        output.update(payload_hash=hashlib.sha256(wire).hexdigest(), value_hex=wire.hex())
    item = change_payload(item, 'kafka', move_output)
    item = change_payload(item, 'influx', lambda influx: influx['records'][0].update(timestamp=changed_time))
    assert verify_collected(3, item) == 'FAIL'
