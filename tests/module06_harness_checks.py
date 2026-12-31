"""Offline tests for Module 06 test-only lifecycle and checkpoint observation."""
import copy
import json
import signal
import sqlite3
import threading
from types import SimpleNamespace

import pytest

from module06_checkpoint_observer import read_checkpoint, record_hash, validate_checkpoint, wait_for_checkpoint
from module06_integration_worker import StickyStopEvent, install_stop_handlers, main


@pytest.fixture
def checkpoint(tmp_path):
    record = {'dataset_id':'FD001', 'unit_id':1, 'run_id':'run', 'cycle':29,
              'features':[0.25] * 24, 'timestamp':'2026-01-01T00:00:29Z'}
    identity = {'consumer_group':'isolated'}
    key = 'FD001:1:run'
    snapshot = {'schema_version':1, 'identity':identity, 'partition':0, 'offset':28,
                'record_sha256':record_hash(record), 'windows':{key:[[0.25] * 24 for _ in range(29)]},
                'last_cycles':{key:29}, 'last_metadata':{key:record}}
    path = tmp_path / 'state.sqlite'
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE checkpoint (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)')
        db.execute('INSERT INTO checkpoint VALUES (1, ?)', (json.dumps(snapshot),))
    return path, identity, record, snapshot


def test_observer_reads_without_changing_checkpoint(checkpoint):
    path, identity, record, snapshot = checkpoint
    before = path.read_bytes()
    assert read_checkpoint(path) == snapshot
    wait_for_checkpoint(path, identity, record, 28, 29, timeout=1)
    assert path.read_bytes() == before


@pytest.mark.parametrize('field', ['schema_version', 'identity', 'partition', 'offset', 'record_sha256', 'windows', 'last_cycles', 'last_metadata'])
def test_observer_rejects_corrupt_state(checkpoint, field):
    _, identity, record, snapshot = checkpoint
    snapshot = copy.deepcopy(snapshot)
    snapshot[field] = None
    with pytest.raises(ValueError):
        validate_checkpoint(snapshot, identity, record, 28, 29)


def test_observer_missing_file_is_bounded(tmp_path):
    with pytest.raises(TimeoutError):
        wait_for_checkpoint(tmp_path / 'missing', {}, {}, 0, 1, timeout=0.01)


def test_observer_checks_thirtieth_record(checkpoint):
    _, identity, record, snapshot = checkpoint
    record = dict(record, cycle=30, timestamp='2026-01-01T00:00:30Z')
    snapshot = copy.deepcopy(snapshot)
    key = 'FD001:1:run'
    snapshot.update(offset=29, record_sha256=record_hash(record))
    snapshot['windows'][key].append([0.25] * 24)
    snapshot['last_cycles'][key] = 30
    snapshot['last_metadata'][key] = record
    validate_checkpoint(snapshot, identity, record, 29, 30)


def test_observer_does_not_recover_an_exclusive_lock(checkpoint):
    path, identity, record, _ = checkpoint
    with sqlite3.connect(path) as db:
        db.execute('BEGIN EXCLUSIVE')
        with pytest.raises(TimeoutError):
            wait_for_checkpoint(path, identity, record, 28, 29, timeout=0.1)
        db.rollback()


def test_signal_handlers_only_set_event(monkeypatch):
    handlers = {}
    monkeypatch.setattr(signal, 'signal', lambda sig, handler: handlers.setdefault(sig, handler))
    stop = threading.Event()
    install_stop_handlers(SimpleNamespace(_stop=stop))
    assert set(handlers) == {signal.SIGTERM, signal.SIGINT}
    for handler in handlers.values():
        stop.clear()
        handler(None, None)
        assert stop.is_set()


def test_startup_clear_does_not_erase_stop_request():
    stop = StickyStopEvent()
    stop.set()
    stop.clear()
    assert stop.is_set()


def test_worker_reports_actual_success_and_failure(monkeypatch, caplog):
    import module06_integration_worker as worker
    service = SimpleNamespace(_consumer_error=None, start_consumer=lambda: None)
    monkeypatch.setattr(worker, 'PredictionService', lambda: service)
    monkeypatch.setattr(worker, 'install_stop_handlers', lambda _: None)
    with caplog.at_level('INFO'):
        assert main() == 0
        service._consumer_error = 'failed'
        with pytest.raises(RuntimeError):
            main()
    assert 'M6_WORKER_EXIT_STATUS=0' in caplog.text
    assert 'M6_WORKER_EXIT_STATUS=1' in caplog.text
