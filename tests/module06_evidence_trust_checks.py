"""Integrity, redaction and non-authentication tests; no service access."""
import json
from dataclasses import replace

import pytest

from module06_evidence_collectors import collect, preserve, redact, trust_status
from module06_evidence_collector_checks import bundle
from module06_scenario_verifiers import verify_collected


def test_origin_labels_and_hashes_do_not_establish_authenticity():
    item = bundle(3, origin='hosted_observed')
    assert trust_status(item.kafka) == {'integrity':'PASS','authenticity':'INCOMPLETE'}
    assert verify_collected(3, item) == 'INCOMPLETE'
    assert trust_status(replace(item.kafka, raw=b'altered'))['integrity'] == 'FAIL'


def test_missing_attestation_and_forged_commit_do_not_authorize_pass():
    item = bundle(3, origin='locally_observed')
    item = replace(item, kafka=replace(item.kafka, implementation_identity='fake', workflow_identity='forged', reviewed_commit='fake', attestation='fake'))
    assert trust_status(item.kafka)['authenticity'] == 'INCOMPLETE'
    assert verify_collected(3, item) == 'INCOMPLETE'


def test_sensitive_keys_tokens_connections_and_paths_are_redacted():
    data = {'password':'do-not-persist', 'token':'hidden', 'url':'postgresql://u:p@host/db',
            'log':'Bearer opaque', 'path':r'C:\Users\person\private', 'cycle':30, 'topic':'m6-test-input'}
    result = redact(data)
    assert result['value']['cycle'] == 30 and result['value']['topic'] == 'm6-test-input'
    assert set(result['redacted_paths']) == {'password','token','url','log','path'}
    assert result['acceptance_status'] == 'INCOMPLETE'


def test_preservation_marks_redacted_data_incomplete_and_withholds_raw(tmp_path):
    item = bundle(3)
    raw = json.dumps({'token':'sensitive-value','topic':'m6-test-input'}).encode()
    env = collect('kafka', lambda:raw, run_id='run42', scenario_id=3, source_identity='m6-test-input:0',
                  collected_at='2026-01-01T00:00:00Z', environment='isolated-test', origin='mock')
    root = preserve(tmp_path, 3, replace(item, kafka=env), 'PASS')
    saved = (root / 'kafka.json').read_text()
    assert 'sensitive-value' not in saved
    assert json.loads(saved)['raw_base64'] is None
    assert json.loads((root / 'verification.json').read_text())['status'] == 'INCOMPLETE'
    with pytest.raises(FileExistsError): preserve(tmp_path, 3, item, 'INCOMPLETE')
    failed = preserve(tmp_path / 'separate', 3, replace(item, kafka=env), 'FAIL')
    assert json.loads((failed / 'verification.json').read_text())['status'] == 'FAIL'


def test_missing_collection_timestamp_cannot_create_envelope():
    with pytest.raises(ValueError):
        collect('kafka', lambda:b'{}', run_id='run', scenario_id=1, source_identity='source',
                collected_at='', environment='test', origin='mock')
