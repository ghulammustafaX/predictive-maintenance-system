"""Offline V1 evidence consistency checks, never a real-broker trust authority.

Evidence must be independently collected in a future isolated execution. A
caller-provided `origin` string is not proof of such provenance, so consistent
evidence remains INCOMPLETE until trusted collection is implemented.
"""
import math

from module06_checkpoint_observer import record_hash
from module06_scenario_probe import prediction_identity
from module06_scenario_runner import scenario_expectations


class MissingEvidence(Exception): pass
class Contradiction(Exception): pass


def need(mapping, key):
    if not isinstance(mapping, dict) or key not in mapping: raise MissingEvidence(key)
    return mapping[key]


def same(actual, expected):
    if actual != expected: raise Contradiction('unexpected observation')


def common(number, data):
    plan = scenario_expectations(number)
    if need(data, 'origin') not in ('mock', 'synthetic', 'observed'): raise MissingEvidence('origin')
    cp, record = need(data, 'checkpoint'), need(data, 'last_record')
    same(need(cp, 'schema_version'), 1)
    same(need(cp, 'partition'), 0)
    same(need(cp, 'offset'), plan['checkpoint_offset'])
    same(need(cp, 'record_sha256'), record_hash(record))
    same(need(data, 'committed_offset'), plan['committed_offset'])
    status = need(data, 'worker_exit')
    if type(status) is not int: raise MissingEvidence('worker exit status')
    if (status == 0) == (plan['exit'] == 'nonzero'): raise Contradiction('worker exit status')
    same(need(data, 'cleanup_ok'), True)
    outputs, influx = need(data, 'outputs'), need(data, 'influx')
    if not isinstance(outputs, list) or not isinstance(influx, list): raise MissingEvidence('output observations')
    minimum = 1 if plan['outputs'] == 'at_least_one' else plan['outputs']
    if data.get('typed_observation') and len(outputs) < minimum:
        raise MissingEvidence('bounded broker output read')
    if plan['outputs'] == 'at_least_one':
        if not outputs: raise Contradiction('missing output')
    else: same(len(outputs), plan['outputs'])
    return outputs, influx


def window(data, cycle, length):
    cp = need(data, 'checkpoint')
    windows, cycles, meta = need(cp, 'windows'), need(cp, 'last_cycles'), need(cp, 'last_metadata')
    record = need(data, 'last_record')
    key = f"{need(record, 'dataset_id')}:{need(record, 'unit_id')}:{need(record, 'run_id')}"
    rows = need(windows, key)
    if not isinstance(rows, list): raise MissingEvidence('window')
    same(len(rows), length)
    same(need(cycles, key), cycle)
    same(need(need(meta, key), 'cycle'), cycle)
    for row in rows:
        if not isinstance(row, list) or len(row) != 24 or any(type(x) not in (float, int) or not math.isfinite(x) for x in row):
            raise Contradiction('invalid window vector')


def outputs_checked(data, outputs, influx):
    expected = need(data, 'direct_predictions')
    if not isinstance(expected, list) or len(expected) != len(outputs): raise MissingEvidence('direct predictions')
    if data.get('typed_observation') and len(influx) < len(outputs):
        raise MissingEvidence('bounded Influx query result')
    if len(influx) != len(outputs): raise Contradiction('missing or unexpected Influx point')
    for message, point, direct in zip(outputs, influx, expected):
        payload, key = need(message, 'payload'), need(message, 'key')
        try: identity = prediction_identity(payload)
        except (KeyError, TypeError) as exc: raise MissingEvidence('prediction identity') from exc
        same(need(payload, 'prediction_id'), identity)
        same(key, identity)
        value = need(payload, 'rul')
        if type(value) not in (int,float) or not math.isfinite(value) or type(direct) not in (int,float) or not math.isfinite(direct):
            raise Contradiction('non-finite prediction')
        if abs(value-direct) > 1e-5: raise Contradiction('direct inference mismatch')
        same(need(payload, 'window_size'), 30)
        same(need(point, 'measurement'), 'rul_predictions')
        same(need(point, 'window_size'), 30)
        for name in ('dataset_id', 'unit_id', 'run_id', 'cycle', 'model_version', 'preprocessing_artifact_version'):
            left, right = need(point, name), need(payload, name)
            # Influx stores unit_id as a tag string; the Kafka payload can use an integer.
            if name == 'unit_id':
                if type(left) not in (str,int) or type(right) not in (str,int): raise Contradiction('invalid unit identity')
                same(str(left), str(right))
            else:
                same(left, right)
        same(need(point, 'timestamp'), need(payload, 'source_timestamp'))
        same(need(point, 'rul'), value)


def verify_01(d, o, i): same(need(d, 'initial_position'), 0); window(d, 1, 1); same(i, [])
def verify_02(d, o, i): window(d, 29, 29); same(i, [])
def verify_03(d, o, i): window(d, 30, 30); outputs_checked(d, o, i)
def verify_04(d, o, i):
    window(d, 32, 30); outputs_checked(d, o, i)
    same([need(need(x, 'payload'), 'cycle') for x in o], [30,31,32])
    if len({need(need(x, 'payload'), 'source_timestamp') for x in o}) != 3: raise Contradiction('duplicate timestamps')
def verify_05(d, o, i): window(d, 30, 30); outputs_checked(d, o, i)
def verify_06(d, o, i): window(d, 30, 30); outputs_checked(d, o, i)
def verify_07(d, o, i): window(d, 30, 30); outputs_checked(d, o, i)
def verify_08(d, o, i): window(d, 1, 1); same(i, []); same(need(d, 'shutdown_signal') in ('SIGTERM', 'SIGINT'), True)
def verify_09(d, o, i):
    window(d, 31, 30); outputs_checked(d, o, i)
    same(need(d, 'first_worker_exit'), 0); same(need(d, 'same_group_and_checkpoint'), True)
def verify_10(d, o, i): window(d, 1, 1); same(i, []); same(need(d, 'failure_kind'), 'malformed_features')
def verify_11(d, o, i): window(d, 29, 29); same(i, []); same(need(d, 'failure_kind'), 'invalid_model_output')
def verify_12(d, o, i): window(d, 1, 1); same(i, []); same(need(d, 'last_record_cycle'), 1)
def verify_13(d, o, i): window(d, 3, 1); same(i, [])
def verify_14(d, o, i): window(d, 1, 1); same(i, []); same(need(d, 'recovery_rejected'), True)
def verify_15(d, o, i):
    window(d, 29, 29)
    # Multiple physical Kafka records may share one logical Influx point.
    direct = need(d, 'direct_predictions')
    if not isinstance(direct, list) or len(direct) != len(o):
        raise MissingEvidence('per-output direct predictions')
    if d.get('typed_observation') and not i:
        raise MissingEvidence('bounded replay point read')
    same(len(i), 1)
    for message, prediction in zip(o, direct):
        same(need(message, 'payload'), need(o[0], 'payload'))
        outputs_checked(dict(d, direct_predictions=[prediction]), [message], i)
    same(need(d, 'restart_exit'), 0); same(need(d, 'replay_observed'), True)


VERIFIERS = {index: globals()[f'verify_{index:02d}'] for index in range(1, 16)}


def verify(number, evidence):
    if number not in VERIFIERS or type(number) is not int: raise ValueError('unknown scenario')
    try:
        outputs, influx = common(number, evidence)
        VERIFIERS[number](evidence, outputs, influx)
    except MissingEvidence:
        return 'INCOMPLETE'
    except (Contradiction, ValueError, TypeError, KeyError, OverflowError):
        return 'FAIL'
    # Even `origin=observed` cannot authenticate provenance by itself.
    return 'INCOMPLETE'


def correlate_records(number, kafka, checkpoint, cycles=None):
    """Join broker reads to producer receipts, the durable checkpoint and outputs."""
    import hashlib
    from module06_evidence_collectors import _parse
    from module06_evidence_contract import timestamp_utc

    receipts = need(kafka, 'produced_records')
    offsets = [entry['offset'] for entry in receipts]
    if len(set(offsets)) != len(offsets) or offsets != sorted(offsets):
        raise Contradiction('duplicate or unordered producer offsets')
    records = need(kafka, 'records')
    if cycles is None:
        cycles = scenario_expectations(number)['cycles']
    by_offset = {}
    for entry in records:
        offset = entry['offset']
        if offset in by_offset:
            raise Contradiction('duplicate broker offset')
        by_offset[offset] = entry
    if offsets != list(range(len(cycles))) or set(offsets) != set(by_offset):
        raise MissingEvidence('complete isolated input range')
    decoded = []
    for receipt, cycle in zip(receipts, cycles):
        entry = by_offset[receipt['offset']]
        same(entry['payload_sha256'], receipt['payload_hash'])
        wire = bytes.fromhex(need(entry, 'value_hex'))
        same(hashlib.sha256(wire).hexdigest(), entry['payload_sha256'])
        payload = _parse(wire)
        same(need(payload, 'cycle'), cycle)
        decoded.append(payload)
    same(record_hash(decoded[checkpoint['offset']]), checkpoint['record_sha256'])
    seen = set()
    for output in kafka['outputs']:
        same(need(output, 'topic'), checkpoint['identity']['output_topic'])
        position = (need(output, 'partition'), need(output, 'offset'))
        if any(type(value) is not int or value < 0 for value in position) or position in seen:
            raise Contradiction('invalid broker output position')
        seen.add(position)
        payload = output['payload']
        wire_payload = _parse(bytes.fromhex(need(output, 'value_hex')))
        wire_payload['source_timestamp'] = timestamp_utc(need(wire_payload, 'source_timestamp'))
        same(wire_payload, payload)
        same(bytes.fromhex(need(output, 'key_hex')).decode('utf-8'), output['key'])
        expected_cycles = {3: (30,), 4: (30, 31, 32), 5: (30,), 6: (30,), 7: (30,),
                           9: (30, 31), 15: (30,)}
        if number in expected_cycles and need(payload, 'cycle') not in expected_cycles[number]:
            raise Contradiction('prediction outside expected forecast cycles')
        candidates = [source for source in decoded if all(
            need(source, field) == need(payload, field) for field in ('dataset_id','unit_id','run_id','cycle'))]
        if not candidates:
            raise Contradiction('prediction has no matching input')
        if len(candidates) != 1:
            raise MissingEvidence('ambiguous source identity')
        same(timestamp_utc(need(candidates[0], 'timestamp')), payload['source_timestamp'])

    return decoded


def verify_skipped_deliveries(kafka, data):
    # Two valid cycles, exact duplicate, conflicting valid duplicate, then older cycle.
    cp = data['checkpoint']
    same(data['outputs'], [])
    same(data['influx'], [])
    same(data['worker_exit'], 0)
    same(cp['offset'], 4)
    same(data['committed_offset'], 5)
    records = correlate_records(12, kafka, cp, [1, 2, 2, 2, 1])
    same(need(kafka, 'last_record'), records[-1])
    same(records[1], records[2])
    if need(records[1], 'features') == need(records[3], 'features'):
        raise MissingEvidence('conflicting duplicate payload')
    key = ':'.join(str(records[0][k]) for k in ('dataset_id', 'unit_id', 'run_id'))
    for record in records:
        same([record[k] for k in ('dataset_id','unit_id','run_id')],
             [records[0][k] for k in ('dataset_id','unit_id','run_id')])
        values = need(record, 'features')
        if not isinstance(values, list) or len(values) != 24 or any(type(x) not in (float, int) or not math.isfinite(x) for x in values):
            raise Contradiction('invalid scenario input')
    snapshots = need(cp, 'delivery_snapshots')
    commits = need(kafka, 'commits_after_delivery')
    if len(snapshots) != 3 or len(commits) != 4:
        raise MissingEvidence('per-delivery state')
    same(commits, [2, 3, 4, 5])
    import struct
    rows = [[struct.unpack('f', struct.pack('f', x))[0] for x in r['features']] for r in records[:2]]
    for offset, state in enumerate([*snapshots, cp], start=1):
        same(need(state, 'offset'), offset)
        same(need(state, 'partition'), 0)
        same(need(state, 'record_sha256'), record_hash(records[offset]))
        same(need(state, 'windows'), {key: rows})
        same(need(state, 'last_cycles'), {key: 2})
        same(need(state, 'last_metadata'), {key: records[1]})


def verify_collected(number, bundle):
    """Only typed collector bundles may enter this acceptance-facing interface."""
    from module06_evidence_collectors import unpack, IncompleteEvidence, ConflictingEvidence
    from module06_evidence_contract import normalize_bundle, verifier_view
    try:
        normalized = normalize_bundle(bundle, number)
        if any(item.status == 'invalid' for item in normalized.observations):
            return 'FAIL'
        if any(item.status in ('missing','truncated') for item in normalized.observations):
            return 'INCOMPLETE'
        data = verifier_view(normalized, unpack(bundle, number))
        data['typed_observation'] = True
    except IncompleteEvidence:
        return 'INCOMPLETE'
    except (ConflictingEvidence, ValueError, TypeError):
        return 'FAIL'
    try:
        kafka = next(item.payload for item in normalized.observations if item.kind == 'kafka')
        if number == 12 and ('delivery_snapshots' in data['checkpoint'] or len(kafka['produced_records']) == 5):
            verify_skipped_deliveries(kafka, data)
        else:
            if verify(number, data) == 'FAIL':
                return 'FAIL'
            correlate_records(number, kafka, data['checkpoint'])
    except (MissingEvidence, IncompleteEvidence):
        return 'INCOMPLETE'
    except (Contradiction, ConflictingEvidence, ValueError, TypeError, KeyError, IndexError, OverflowError):
        return 'FAIL'
    return 'INCOMPLETE'
