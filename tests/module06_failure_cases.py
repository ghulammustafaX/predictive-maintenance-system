"""Offline fault specifications for the single-partition V1 worker.

Snapshots are observations from independent readers in an empty-output fixture.
The fault adapter records a before-effect exception at the named operation.
These functions take data only and never construct clients or inject faults.
"""
from dataclasses import dataclass

from module06_checkpoint_observer import record_hash
from module06_scenario_probe import prediction_identity


@dataclass(frozen=True)
class Boundary:
    operation: str
    checkpoint: int
    committed: int
    output_count: int
    point_count: int


CASES = {
    'consume': Boundary('poll', 28, 29, 0, 0),
    'publish': Boundary('send', 28, 29, 0, 0),
    'influx': Boundary('write_point', 28, 29, 1, 0),
    'checkpoint': Boundary('save', 28, 29, 1, 1),
    'commit': Boundary('commit', 29, 29, 1, 1),
    'assignment': Boundary('assignment_guard', 28, 29, 0, 0),
    'shutdown': Boundary('process_during_shutdown', 28, 29, 0, 0),
}


def check_failure(case, evidence):
    """Classify contradictions, missing evidence, and untrusted consistent fixtures."""
    spec = CASES[case]
    missing = False

    def compare(section, field, expected):
        nonlocal missing
        values = evidence.get(section)
        if not isinstance(values, dict) or field not in values or values[field] is None:
            missing = True
            return
        actual = values[field]
        if type(actual) is not type(expected) or actual != expected:
            raise ValueError(field)

    try:
        compare('before_sqlite', 'offset', 28)
        compare('before_group', 'next', 29)
        fault = evidence.get('fault')
        if not isinstance(fault, dict) or fault.get('effect') != 'before':
            return 'INCOMPLETE'
        compare('fault', 'operation', spec.operation)
        compare('fault', 'input_offset', 29)
        compare('fault', 'partition', 0)
        compare('worker', 'exit_code', 1)
        if case == 'assignment':
            compare('consumer', 'assignment', [0, 1])
            compare('other_group', 'before_next', 0)
            compare('other_group', 'after_next', 0)
        if case == 'shutdown':
            compare('worker', 'signal', 'SIGTERM')
        compare('sqlite', 'offset', spec.checkpoint)
        compare('group', 'next', spec.committed)
        compare('output_reader', 'begin', 0)
        compare('output_reader', 'end', spec.output_count)
        compare('output_reader', 'offsets', list(range(spec.output_count)))
        compare('influx_reader', 'measurement', 'rul_predictions')
        compare('influx_reader', 'row_count', spec.point_count)
        compare('restart_sqlite', 'offset', spec.checkpoint)
        compare('restart_group', 'next', spec.committed)
        compare('recovery', 'first_read_offset', 29)
        compare('recovery', 'first_processed_offset', 30 if case == 'commit' else 29)
        compare('recovery_sqlite', 'offset_after_reconciliation', 29)
        compare('recovery_group', 'next_after_reconciliation', 30)
        source = evidence['input_reader']['payload']
        compare('input_reader', 'position', ['m6-test-input', 0, 29])
        if not isinstance(source, dict):
            return 'INCOMPLETE'
        previous = evidence['input_reader']['previous_payload']
        compare('input_reader', 'previous_offset', 28)
        compare('before_sqlite', 'record_sha256', record_hash(previous))
        if previous['cycle'] != 29 or any(previous[k] != source[k] for k in ('dataset_id','unit_id','run_id')):
            return 'FAIL'
        compare('producer', 'payload_hash', record_hash(source))
        compare('input_reader', 'payload', dict(source, cycle=30))
        compare('sqlite', 'record_sha256', record_hash(source) if case == 'commit'
                else evidence['before_sqlite']['record_sha256'])
        identity_fields = {field: source[field] for field in ('dataset_id', 'unit_id', 'run_id', 'cycle',
                                                               'preprocessing_artifact_version')}
        identity_fields['model_version'] = evidence['artifact_reader']['model_version']
        expected_id = prediction_identity(identity_fields)
        for reader, count, points in [('output_reader', spec.output_count, spec.point_count),
                                      ('recovery_output', spec.output_count + int(case != 'commit'), 1)]:
            compare(reader, 'ids', [expected_id] * count)
            compare(reader, 'offsets', list(range(count)))
            sink = 'influx_reader' if reader == 'output_reader' else 'recovery_influx'
            compare(sink, 'query_timestamp', source['timestamp'])
            compare(sink, 'timestamps', [source['timestamp']] * points)
            compare(sink, 'engine', [source['dataset_id'], str(source['unit_id']), source['run_id']])
    except (KeyError, TypeError):
        return 'INCOMPLETE'
    except ValueError:
        return 'FAIL'
    return 'INCOMPLETE' if missing else 'PASS'


def verify_failure(case, evidence):
    """Real acceptance has no authenticated source."""
    return 'FAIL' if check_failure(case, evidence) == 'FAIL' else 'INCOMPLETE'
