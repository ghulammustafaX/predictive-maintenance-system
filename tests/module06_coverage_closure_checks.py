"""Synthetic Phase 2A.9 fixtures. No clients, processes or service connections."""
import hashlib
import json

import pytest

from module06_checkpoint_observer import record_hash
from module06_dispatch_checks import observed_prefix
from module06_evidence_collector_checks import bundle, change_payload
from module06_failure_cases import CASES, check_failure, verify_failure
from module06_scenario_probe import prediction_identity
from module06_scenario_verifiers import verify_collected, verify_skipped_deliveries
from module06_scenario_verifier_checks import fixture
from module06_scenario_verifiers import verify_15


def skipped():
    item = bundle(12)
    records = []
    for cycle, feature in [(1, 1), (2, 2), (2, 2), (2, 9), (1, 1)]:
        records.append(dict(dataset_id='FD001', unit_id=1, run_id='test', cycle=cycle,
                            features=[feature] * 24))
    def kafka(k):
        k.update(last_record=records[-1], records=[], produced_records=[], committed_offset=5,
                 commits_after_delivery=[2, 3, 4, 5])
        for offset, record in enumerate(records):
            raw = json.dumps(record).encode()
            digest = hashlib.sha256(raw).hexdigest()
            pos = dict(topic=k['topic'], partition=0, offset=offset)
            k['records'].append(dict(pos, value_hex=raw.hex(), payload_sha256=digest))
            k['produced_records'].append(dict(pos, key=None, payload_hash=digest))
    def sqlite(cp):
        key = 'FD001:1:test'
        cp.update(windows={key: [r['features'] for r in records[:2]]}, last_cycles={key: 2},
                  last_metadata={key: records[1]})
        phases = [dict(cp, offset=n, record_sha256=record_hash(records[n])) for n in range(1, 5)]
        cp.update(phases[-1], delivery_snapshots=phases[:-1])
    return change_payload(change_payload(item, 'kafka', kafka), 'sqlite', sqlite)


def test_skipped_deliveries_complete_synthetic_assertions():
    item = skipped()
    k, cp = json.loads(item.kafka.raw), json.loads(item.sqlite.raw)
    verify_skipped_deliveries(k, dict(checkpoint=cp, committed_offset=k['committed_offset'],
                                      outputs=[], influx=[], worker_exit=0))
    assert verify_collected(12, item) == 'INCOMPLETE'


@pytest.mark.parametrize('source,mutation,expected', [
    ('sqlite', lambda s: s['delivery_snapshots'][1]['windows'].clear(), 'FAIL'),
    ('sqlite', lambda s: s['delivery_snapshots'][2].update(record_sha256='0'*64), 'FAIL'),
    ('sqlite', lambda s: s['last_cycles'].clear(), 'FAIL'),
    ('sqlite', lambda s: s.pop('delivery_snapshots'), 'INCOMPLETE'),
    ('kafka', lambda k: k['commits_after_delivery'].__setitem__(2, 3), 'FAIL'),
    ('kafka', lambda k: k.update(outputs=json.loads(bundle(3).kafka.raw)['outputs']), 'FAIL'),
    ('influx', lambda i: i.update(records=json.loads(bundle(3).influx.raw)['records']), 'FAIL'),
])
def test_skipped_delivery_contradictions(source, mutation, expected):
    assert verify_collected(12, change_payload(skipped(), source, mutation)) == expected


@pytest.mark.parametrize('cycle,recompute', [(29, True), (29, False)])
def test_matching_sinks_with_wrong_cycle_or_reused_prediction_id(cycle, recompute):
    def move(k):
        output = k['outputs'][0]
        payload = output['payload']
        payload['cycle'] = cycle
        if recompute:
            output['key'] = payload['prediction_id'] = prediction_identity(payload)
        wire = json.dumps(payload, sort_keys=True, separators=(',', ':')).encode()
        output.update(payload_hash=hashlib.sha256(wire).hexdigest(), value_hex=wire.hex(),
                      key_hex=output['key'].encode().hex())
    item = change_payload(observed_prefix(), 'kafka', move)
    item = change_payload(item, 'influx', lambda i: i['records'][0].update(cycle=cycle))
    assert verify_collected(3, item) == 'FAIL'


def test_two_physical_replay_outputs_one_point():
    d = fixture(15)
    d['direct_predictions'] *= 2
    original = d['outputs'][0]
    verify_15(d, [dict(original, offset=0), dict(original, offset=1)], d['influx'])


def observations(name):
    # Independent literal fixture expectations for the state after cycle 30 fails.
    c, k, messages, points = {
        'consume': (28, 29, 0, 0), 'publish': (28, 29, 0, 0),
        'influx': (28, 29, 1, 0), 'checkpoint': (28, 29, 1, 1),
        'commit': (29, 29, 1, 1), 'assignment': (28, 29, 0, 0),
        'shutdown': (28, 29, 0, 0),
    }[name]
    observed = dict(before_sqlite={'offset': 28}, before_group={'next': 29},
                fault=dict(operation=CASES[name].operation, partition=0, input_offset=29, effect='before'),
                consumer={'assignment': [0, 1]}, other_group={'before_next': 0, 'after_next': 0},
                worker=dict(exit_code=1, signal='SIGTERM'), sqlite={'offset': c}, group={'next': k},
                output_reader=dict(begin=0, end=messages, offsets=list(range(messages))),
                influx_reader=dict(measurement='rul_predictions', row_count=points),
                restart_sqlite={'offset': c}, restart_group={'next': k},
                recovery=dict(first_read_offset=29, first_processed_offset=30 if name=='commit' else 29))

    source = dict(dataset_id='FD001', unit_id=1, run_id='test', cycle=30, timestamp='2026-01-01T00:00:30Z',
                  preprocessing_artifact_version='v')
    expected_id = prediction_identity(dict(source, model_version='raw'))
    observed['before_sqlite']['record_sha256'] = record_hash(dict(source, cycle=29))
    observed['sqlite']['record_sha256'] = record_hash(source if c == 29 else dict(source, cycle=29))
    observed.update(input_reader=dict(payload=source, previous_payload=dict(source, cycle=29), previous_offset=28, position=['m6-test-input', 0, 29]),
                    producer=dict(payload_hash=record_hash(source)), artifact_reader=dict(model_version='raw'),
                    recovery_sqlite=dict(offset_after_reconciliation=29),
                    recovery_group=dict(next_after_reconciliation=30))
    observed['output_reader']['ids'] = [expected_id] * messages
    total = messages + int(name != 'commit')
    observed['recovery_output'] = dict(ids=[expected_id]*total, offsets=list(range(total)))
    scope = dict(engine=['FD001','1','test'], query_timestamp=source['timestamp'])
    observed['influx_reader'].update(scope, timestamps=[source['timestamp']] * points)
    observed['recovery_influx'] = dict(scope, timestamps=[source['timestamp']])
    return observed


@pytest.mark.parametrize('name', CASES)
def test_supplemental_offline_case(name):
    observed = observations(name)
    assert check_failure(name, observed) == 'PASS'
    assert verify_failure(name, observed) == 'INCOMPLETE'
    observed['restart_group']['next'] = 31
    assert verify_failure(name, observed) == 'FAIL'


@pytest.mark.parametrize('section', ['fault', 'influx_reader', 'output_reader', 'restart_sqlite'])
def test_success_and_authenticity_flags_cannot_replace_observations(section):
    observed = observations('publish')
    observed[section] = {'passed': True, 'authenticated': True}
    assert check_failure('publish', observed) == 'INCOMPLETE'


def test_shutdown_failure_with_zero_exit():
    observed = observations('shutdown')
    observed['worker']['exit_code'] = 0
    assert verify_failure('shutdown', observed) == 'FAIL'


def test_duplicate_replay_requires_distinct_physical_positions():
    observed = observations('checkpoint')
    assert observed['recovery_output']['ids'][0] == observed['recovery_output']['ids'][1]
    observed['recovery_output']['offsets'] = [0, 0]
    assert verify_failure('checkpoint', observed) == 'FAIL'


def test_empty_rows_without_query_scope_are_insufficient():
    observed = observations('consume')
    del observed['influx_reader']['query_timestamp']
    assert check_failure('consume', observed) == 'INCOMPLETE'


def test_skips_use_real_processor_with_in_memory_engine_and_sinks():
    from test_prediction_contiguity import service, record
    worker = service()
    published = []
    worker.publish_prediction = published.append
    for cycle in range(1, 30):
        worker.process_record(record(cycle))
    key = 'FD001:1:run'
    original = [v.tolist() for v in worker.windows[key]]
    for delivery in [record(29), dict(record(29), features=[-2.0]*24), record(1)]:
        assert worker.process_record(delivery) is None
        assert [v.tolist() for v in worker.windows[key]] == original
        assert worker.last_cycles[key] == 29
        assert worker.last_metadata[key] == record(29)
    assert not worker.engine.windows and not published


@pytest.mark.parametrize('source,mutation,expected', [
    ('kafka', lambda k: k['records'].pop(10), 'INCOMPLETE'),
    ('kafka', lambda k: k['produced_records'][12].update(payload_hash='f'*64), 'FAIL'),
    ('sqlite', lambda cp: cp.update(offset=28), 'FAIL'),
])
def test_prefix_and_checkpoint_attacks(source, mutation, expected):
    assert verify_collected(3, change_payload(observed_prefix(), source, mutation)) == expected


def test_warmup_output_even_when_other_sink_is_empty():
    observed = change_payload(bundle(2), 'kafka',
                              lambda k: k.update(outputs=json.loads(bundle(3).kafka.raw)['outputs']))
    assert verify_collected(2, observed) == 'FAIL'


@pytest.mark.parametrize('kind,field', [('kafka','outputs'), ('influx','records')])
def test_empty_unbounded_sink_response_is_incomplete(kind, field):
    observed = change_payload(observed_prefix(), kind, lambda source: source.update({field: [], 'passed': True}))
    assert verify_collected(3, observed) == 'INCOMPLETE'
