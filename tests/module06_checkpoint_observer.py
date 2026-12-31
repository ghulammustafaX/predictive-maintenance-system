"""Read-only, bounded checkpoint observations for the isolated probe."""
import hashlib
import json
import math
import sqlite3
import time
from contextlib import closing
from pathlib import Path


def record_hash(record):
    return hashlib.sha256(json.dumps(record, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def read_checkpoint(path):
    path = Path(path).resolve(strict=True)
    # A hot journal or lock must fail rather than trigger writable recovery.
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=0.2)) as db:
        db.execute('PRAGMA query_only=ON')
        row = db.execute('SELECT payload FROM checkpoint WHERE id=1').fetchone()
    if row is None:
        raise ValueError('checkpoint payload missing')
    value = json.loads(row[0])
    if not isinstance(value, dict):
        raise ValueError('invalid checkpoint payload')
    return value


def validate_checkpoint(snapshot, identity, record, offset, window_length):
    key = f"{record['dataset_id']}:{record['unit_id']}:{record['run_id']}"
    if (snapshot.get('schema_version') != 1 or snapshot.get('identity') != identity
            or snapshot.get('partition') != 0 or snapshot.get('offset') != offset
            or snapshot.get('record_sha256') != record_hash(record)):
        raise ValueError('checkpoint identity, position or record hash mismatch')
    windows, cycles, metadata = (snapshot.get(name) for name in ('windows', 'last_cycles', 'last_metadata'))
    if not all(isinstance(item, dict) and set(item) == {key} for item in (windows, cycles, metadata)):
        raise ValueError('unexpected checkpoint engine identities')
    rows = windows[key]
    if (cycles[key] != record['cycle'] or metadata[key] != record or not isinstance(rows, list)
            or len(rows) != window_length):
        raise ValueError('checkpoint window or cycle mismatch')
    for row in rows:
        if (not isinstance(row, list) or len(row) != len(record['features'])
                or any(isinstance(x, bool) or not isinstance(x, (int, float)) or not math.isfinite(x) for x in row)
                or row != record['features']):
            raise ValueError('invalid checkpoint feature vector')


def wait_for_checkpoint(path, identity, record, offset, window_length, timeout=30):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            snapshot = read_checkpoint(path)
            validate_checkpoint(snapshot, identity, record, offset, window_length)
            return snapshot
        except (OSError, sqlite3.OperationalError, ValueError) as exc:
            last = exc
            time.sleep(0.2)
    raise TimeoutError(f'checkpoint observation failed: {last}') from last
