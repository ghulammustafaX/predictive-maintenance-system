from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from module06_evidence_collectors import ConflictingEvidence, IncompleteEvidence
from module06_first_trial import SCENARIOS, observe_warmup
from module06_scenario_runner import SCENARIOS as CATALOG


@pytest.mark.parametrize('case', ['bounded', 'missing', 'output', 'crossed', 'checkpoint'])
def test_observe_warmup(case):
    inputs = [{'offset': i} for i in range(28 if case == 'missing' else 29)]
    outputs = [{'offset': 0}] if case == 'output' else []
    read = Mock(side_effect=[inputs, outputs])
    kafka = SimpleNamespace(committed=Mock(return_value=30 if case == 'crossed' else 29), read_records=read)
    checkpoint = lambda: {'offset': 27 if case == 'checkpoint' else 28}
    if case == 'bounded':
        assert observe_warmup(kafka, 'm6-acceptance-1-1', checkpoint, timeout_ms=100)['committed'] == 29
        assert [c.args for c in read.call_args_list] == [
            ('m6-test-input', 0, 30, 100), ('m6-test-output', 0, 30, 100)]
    else:
        expected = IncompleteEvidence if case == 'missing' else ConflictingEvidence
        with pytest.raises(expected):
            observe_warmup(kafka, 'm6-acceptance-1-1', checkpoint, timeout_ms=100)
    assert SCENARIOS == tuple(case.number for case in CATALOG if case.number in SCENARIOS)
