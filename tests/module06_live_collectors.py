"""Read-only collection adapters; all service clients must be injected.

No client is created and no service is contacted on import. These adapters are
not wired to the disabled runner and cannot authenticate their own evidence.
"""
import hashlib
import json
import math
import re
import sqlite3
from contextlib import closing
from pathlib import Path

from module06_compose_guard import CHECKPOINT_HASH, SCALERS, STATISTICS
from module06_evidence_collectors import ConflictingEvidence, IncompleteEvidence
from module06_execution_infrastructure import validate_artifact_bundle_strict


def kafka_observe(observer, *, group, topic, partition, limit=100, timeout_ms=1000):
    """Observer implements metadata/group/committed/read_records without commits.

    A future adapter must use an isolated read-only observer, not the worker's
    consumer. Reading can change an observer's local position but not group offsets.
    """
    if not re.fullmatch(r'm6-acceptance-[0-9]+-[0-9]+', group) or topic not in ('m6-test-input','m6-test-output') or partition != 0:
        raise ValueError('not an isolated Kafka identity')
    if not 1 <= limit <= 1000 or not 1 <= timeout_ms <= 10000: raise ValueError('invalid observation bounds')
    meta = observer.metadata(topic, partition)
    state = observer.group_state(group)
    committed = observer.committed(group, topic, partition)
    records = observer.read_records(topic, partition, limit, timeout_ms)
    if (not isinstance(meta, dict) or not meta.get('broker_id') or meta.get('topic') != topic
            or meta.get('partition') != partition or not isinstance(state, str)
            or (committed is not None and (type(committed) is not int or committed < 0))
            or not isinstance(records, list) or len(records) > limit):
        raise ConflictingEvidence('invalid Kafka observation')
    result = []
    for record in records:
        if (not isinstance(record, dict) or record.get('topic') != topic or record.get('partition') != partition
                or type(record.get('offset')) is not int or record['offset'] < 0
                or not isinstance(record.get('value'), bytes)
                or (record.get('key') is not None and not isinstance(record['key'], bytes))):
            raise ConflictingEvidence('invalid Kafka record')
        result.append({'topic':topic, 'partition':partition, 'offset':record['offset'],
                       'key_hex':record['key'].hex() if record.get('key') is not None else None,
                       'payload_sha256':hashlib.sha256(record['value']).hexdigest()})
    groups = {}
    for record in result:
        groups.setdefault((record['key_hex'], record['payload_sha256']), []).append(record['offset'])
    duplicates = [offsets for offsets in groups.values() if len(offsets) > 1]
    return {'broker_id':meta['broker_id'], 'topic':topic, 'partition':partition,
            'group':group, 'group_state':state, 'committed_offset':committed,
            'records':result, 'duplicate_key_payload_offsets':duplicates}


def sqlite_observe(path):
    """Inspect a V1 checkpoint with mode=ro; do not recover a hot journal."""
    target = Path(path).resolve(strict=True)
    with closing(sqlite3.connect(target.as_uri() + '?mode=ro', uri=True, timeout=0.2)) as db:
        db.execute('PRAGMA query_only=ON')
        integrity = db.execute('PRAGMA integrity_check').fetchall()
        if integrity != [('ok',)]: raise ConflictingEvidence('SQLite integrity check failed')
        row = db.execute('SELECT payload FROM checkpoint WHERE id=1').fetchone()
    if row is None: raise IncompleteEvidence('checkpoint missing')
    payload_text = row[0]
    try: payload = json.loads(payload_text)
    except (ValueError, TypeError) as exc: raise ConflictingEvidence('checkpoint JSON invalid') from exc
    if not isinstance(payload, dict) or payload.get('schema_version') != 1:
        raise ConflictingEvidence('checkpoint schema invalid')
    if (type(payload.get('offset')) is not int or payload['offset'] < 0 or type(payload.get('partition')) is not int
            or not isinstance(payload.get('identity'), dict)):
        raise ConflictingEvidence('checkpoint identity or position invalid')
    windows, cycles, metadata = (payload.get(k) for k in ('windows','last_cycles','last_metadata'))
    if not all(isinstance(v, dict) for v in (windows, cycles, metadata)) or set(windows) != set(cycles) or set(windows) != set(metadata):
        raise ConflictingEvidence('checkpoint state incomplete')
    feature_order = [f'operational_setting_{i}' for i in range(1,4)] + [f'sensor_{i}' for i in range(1,22)]
    order_status = 'verified_when_present' if windows else 'unverified_empty_window'
    for key, rows in windows.items():
        meta = metadata[key]
        if (not isinstance(meta, dict) or not isinstance(rows, list) or not 1 <= len(rows) <= 30
                or meta.get('cycle') != cycles[key]
                or key != f"{str(meta.get('dataset_id', '')).upper()}:{meta.get('unit_id')}:{meta.get('run_id')}"):
            raise ConflictingEvidence('checkpoint engine state mismatch')
        if 'feature_order' not in meta: order_status = 'unverified_legacy_missing_metadata'
        elif meta['feature_order'] != feature_order: raise ConflictingEvidence('feature order mismatch')
        if any(not isinstance(row, list) or len(row) != 24 or any(type(v) not in (int,float) or not math.isfinite(v) for v in row) for row in rows):
            raise ConflictingEvidence('invalid checkpoint vector')
    # Hash the exact JSON value read, not the potentially changing live DB file.
    return {'database_name':target.name, 'integrity':'ok', 'payload_sha256':hashlib.sha256(payload_text.encode()).hexdigest(),
            'feature_order_status':order_status, 'checkpoint':payload}


def influx_observe(query_api, *, query, org, expected_identity):
    """Run one fixed read-only query through an injected query interface."""
    if org != 'm6-test-org' or query != 'from(bucket: "m6-test-bucket")':
        raise ValueError('only the isolated fixed query is allowed')
    records = query_api.query(query, org=org)
    if not isinstance(records, list): raise ConflictingEvidence('invalid Influx query result')
    for point in records:
        if not isinstance(point, dict) or any(k not in point for k in ('measurement','tags','fields','timestamp')):
            raise ConflictingEvidence('invalid Influx point')
        if point['measurement'] != 'rul_predictions' or not isinstance(point['tags'], dict) or not isinstance(point['fields'], dict):
            raise ConflictingEvidence('invalid prediction point')
        if any(point['tags'].get(k) != v for k,v in expected_identity.items()):
            raise ConflictingEvidence('Influx identity mismatch')
    # Existing V1 Influx points do not store prediction_id; identity is correlation only.
    return {'records':records, 'prediction_id_stored':False, 'identity_basis':'tags and timestamp'}


def docker_observe(inspector, *, project, identifier, expected_image_id=None, expected_sources=None):
    """Read one expected worker; no start/stop operations are exposed."""
    if not re.fullmatch(r'pms-m6-[0-9]+-[0-9]+', project) or identifier not in (project+'-worker-1', project+'_worker_1'):
        raise ValueError('unexpected worker identity')
    item = inspector.inspect(identifier)
    config, state = item.get('Config'), item.get('State')
    if (not isinstance(config, dict) or not isinstance(config.get('Labels'), dict)
            or config['Labels'].get('com.docker.compose.project') != project
            or config['Labels'].get('com.docker.compose.service') != 'worker'
            or not isinstance(item.get('Id'), str) or not item['Id'] or item.get('Name') != '/' + identifier
            or not isinstance(item.get('Mounts'), list) or not isinstance(state, dict)):
        raise ConflictingEvidence('unexpected Docker ownership or inspection')
    mounts = item['Mounts']
    if (len(mounts) != 3 or {m.get('Destination') for m in mounts if isinstance(m,dict)} !=
            {'/model/lstm_raw_20260626T082955Z.pt','/scalers','/checkpoint'}):
        raise ConflictingEvidence('unexpected Docker mounts')
    for target in ('/model/lstm_raw_20260626T082955Z.pt','/scalers'):
        found = [m for m in mounts if isinstance(m,dict) and m.get('Destination') == target]
        if len(found) != 1 or found[0].get('RW') is not False: raise ConflictingEvidence('artifact mount writable or missing')
        if expected_sources is not None and (target not in expected_sources or found[0].get('Source') != expected_sources[target]):
            raise ConflictingEvidence('artifact mount source mismatch')
    checkpoint = [m for m in mounts if m.get('Destination') == '/checkpoint']
    if checkpoint[0].get('Name') != project + '_checkpoint' or checkpoint[0].get('RW') is not True:
        raise ConflictingEvidence('unexpected checkpoint mount')
    if config.get('Cmd') != ['python', '/app/tests/module06_integration_worker.py'] or not item.get('Image'):
        raise ConflictingEvidence('unexpected worker command or missing image')
    if expected_image_id is not None and item['Image'] != expected_image_id:
        raise ConflictingEvidence('worker image identity mismatch')
    # No environment or host source paths are emitted. Log provider must enforce
    # a bounded process timeout and bounded output; validate output size here.
    log = inspector.bounded_logs(identifier, timeout=10, max_bytes=100_000)
    if not isinstance(log, str) or len(log.encode('utf-8')) > 100_000:
        raise IncompleteEvidence('logs unavailable or exceed limit')
    return {'container_id':item['Id'], 'project':project, 'command':config.get('Cmd'),
            'image':item.get('Image'), 'image_identity_verified':expected_image_id is not None,
            'source_identity_verified':expected_sources is not None,
            'mounts':[{'target':m.get('Destination'),'read_only':not m.get('RW'),
                       'source_sha256':hashlib.sha256(str(m.get('Source', '')).encode()).hexdigest(),
                       'volume_name':m.get('Name')} for m in mounts],
            'state':{k:state.get(k) for k in ('Status','Running','ExitCode')}, 'log':log}


def artifact_observe(directory, mounts):
    """Verify local read-only access and hashes; runtime mount is separately inspected."""
    model, scalers = validate_artifact_bundle_strict(directory)
    for target in ('/model/lstm_raw_20260626T082955Z.pt','/scalers'):
        found = [m for m in mounts if isinstance(m,dict) and m.get('target') == target]
        if len(found) != 1 or found[0].get('read_only') is not True:
            raise ConflictingEvidence('artifact runtime mount not read-only')
    manifest_bytes = (scalers / 'preprocessing_manifest.json').read_bytes()
    return {'model_sha256':CHECKPOINT_HASH, 'scalers':dict(SCALERS), 'statistics':dict(STATISTICS),
            'manifest_sha256':hashlib.sha256(manifest_bytes).hexdigest(), 'feature_count':24}
