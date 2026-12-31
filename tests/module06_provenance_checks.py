"""Self-reported provenance and evidence preservation checks."""
import pytest

from module06_evidence_collectors import ConflictingEvidence, IncompleteEvidence, workflow_provenance


def example():
    return dict(repository='owner/repo', reviewed_commit='a'*40, workflow='synthetic', run_id='42', job='test',
                runner='isolated-test', collector_version='1', collected_at='2026-01-01T00:00:00Z', evidence=b'{}')


def test_provenance_never_authenticates_self_reported_metadata():
    value = workflow_provenance(**example())
    assert value['metadata_trust'] == 'self_reported' and value['authenticity'] == 'INCOMPLETE'
    assert len(value['evidence_sha256']) == 64 and value['attestation'] is None


def test_provenance_missing_or_forged_commit_cannot_claim_trust():
    value = example(); value['workflow'] = ''
    with pytest.raises(IncompleteEvidence): workflow_provenance(**value)
    value = example(); value['reviewed_commit'] = 'forged'
    with pytest.raises(ConflictingEvidence): workflow_provenance(**value)
