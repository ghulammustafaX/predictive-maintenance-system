import json
import os
import pytest
from module3_runner_evidence import atomic_update


def test_runner_replaces_read_only_container_artifact_without_world_write(tmp_path):
    root = tmp_path / 'evidence'
    root.mkdir()
    target = root / 'container.json'
    target.write_text('{"status":"incomplete"}', encoding='utf-8')
    if os.name != 'nt':
        target.chmod(0o444)
    atomic_update(target, lambda record: record.update(worker_status='running'), root=root)
    assert json.loads(target.read_text()) == {'status': 'incomplete', 'worker_status': 'running'}
    if os.name != 'nt':
        assert not (target.stat().st_mode & 0o002)


def test_runner_refuses_paths_outside_evidence_directory(tmp_path):
    root = tmp_path / 'evidence'
    root.mkdir()
    outside = tmp_path / 'outside.json'
    outside.write_text('{}')
    with pytest.raises(ValueError):
        atomic_update(outside, lambda record: None, root=root)


def test_runner_cleans_up_when_replacement_is_denied(tmp_path, monkeypatch):
    target = tmp_path / 'result.json'
    target.write_text('{}')
    if os.name == 'nt':
        target.chmod(0o444)
    else:
        def deny(source, destination):
            raise PermissionError('read-only destination')
        monkeypatch.setattr(os, 'replace', deny)
    try:
        with pytest.raises(PermissionError):
            atomic_update(target, lambda data: data.update(changed=True), root=tmp_path)
        assert target.read_text() == '{}'
        assert not list(tmp_path.glob('.runner-evidence-*'))
    finally:
        target.chmod(0o600)
