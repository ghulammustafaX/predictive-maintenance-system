"""Injected, offline-only evidence collectors; hashes do not authenticate origin."""
import hashlib
import base64
import json
import re
from pathlib import Path
from dataclasses import asdict
from dataclasses import dataclass
from datetime import datetime

from module06_compose_guard import CHECKPOINT_HASH, SCALERS, STATISTICS


KINDS = ('kafka', 'sqlite', 'influx', 'docker', 'artifacts')
ORIGINS = ('synthetic', 'mock', 'locally_observed', 'hosted_observed')


class IncompleteEvidence(ValueError): pass
class ConflictingEvidence(ValueError): pass


def _no_duplicates(pairs):
    result = {}
    for key, value in pairs:
        if key in result: raise ValueError('duplicate JSON field')
        result[key] = value
    return result


def _parse(raw):
    if not isinstance(raw, bytes) or len(raw) > 2_000_000: raise ConflictingEvidence('invalid raw evidence')
    try:
        return json.loads(raw.decode('utf-8'), object_pairs_hook=_no_duplicates,
                          parse_constant=lambda value: (_ for _ in ()).throw(ValueError('non-finite JSON')))
    except (ValueError, UnicodeError) as exc:
        raise ConflictingEvidence('malformed evidence JSON') from exc


@dataclass(frozen=True)
class Envelope:
    run_id: str
    scenario_id: int
    collector: str
    collector_version: str
    source_identity: str
    collected_at: str
    environment: str
    origin: str
    raw_hash: str
    validation_status: str
    raw: bytes
    implementation_identity: str = 'unverified'
    workflow_identity: str = 'unverified'
    reviewed_commit: str = 'unverified'
    attestation: str = 'unavailable'


def collect(kind, adapter, *, run_id, scenario_id, source_identity, collected_at, environment, origin, reviewed_commit=None):
    """Read one injected adapter; no network or service client is created."""
    if kind not in KINDS or not callable(adapter): raise ValueError('invalid collector or adapter')
    if not re.fullmatch(r'[a-zA-Z0-9_-]{1,64}', run_id) or type(scenario_id) is not int or not 1 <= scenario_id <= 15:
        raise ValueError('invalid run or scenario identity')
    if not source_identity or not environment or origin not in ORIGINS: raise ValueError('missing provenance')
    if reviewed_commit is not None and (not isinstance(reviewed_commit,str) or not re.fullmatch(r'[0-9a-f]{40}',reviewed_commit)):
        raise ValueError('invalid self-reported commit')
    try:
        parsed_time = datetime.fromisoformat(collected_at.replace('Z', '+00:00'))
        if parsed_time.tzinfo is None: raise ValueError('timezone required')
    except (ValueError, AttributeError, TypeError) as exc:
        raise ValueError('invalid collection timestamp') from exc
    raw = adapter()
    _parse(raw)
    return Envelope(run_id, scenario_id, kind, '1', source_identity, collected_at, environment,
                    origin, hashlib.sha256(raw).hexdigest(), 'collected', raw,
                    reviewed_commit=reviewed_commit or 'unverified')


def collect_kafka(adapter, **context): return collect('kafka', adapter, **context)
def collect_sqlite(adapter, **context): return collect('sqlite', adapter, **context)
def collect_influx(adapter, **context): return collect('influx', adapter, **context)
def collect_docker(adapter, **context): return collect('docker', adapter, **context)
def collect_artifacts(adapter, **context): return collect('artifacts', adapter, **context)


def read_only_checkpoint(path):
    """Use the existing SQLite mode=ro observer and return deterministic bytes."""
    from module06_checkpoint_observer import read_checkpoint
    return json.dumps(read_checkpoint(path), sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def trust_status(envelope):
    """Integrity can be checked; authenticity is unavailable in this phase."""
    if not isinstance(envelope, Envelope): return {'integrity':'INCOMPLETE', 'authenticity':'INCOMPLETE'}
    intact = isinstance(envelope.raw, bytes) and hashlib.sha256(envelope.raw).hexdigest() == envelope.raw_hash
    return {'integrity':'PASS' if intact else 'FAIL', 'authenticity':'INCOMPLETE'}


def workflow_provenance(*, repository, reviewed_commit, workflow, run_id, job, runner, collector_version, collected_at, evidence):
    """Record self-reported metadata without making an authenticity claim."""
    values = (repository, reviewed_commit, workflow, run_id, job, runner, collector_version, collected_at)
    if any(not isinstance(value, str) or not value for value in values) or not isinstance(evidence, bytes):
        raise IncompleteEvidence('missing provenance fields')
    if not re.fullmatch(r'[0-9a-f]{40}', reviewed_commit): raise ConflictingEvidence('invalid commit')
    try:
        timestamp = datetime.fromisoformat(collected_at.replace('Z', '+00:00'))
        if timestamp.tzinfo is None: raise ValueError('timezone required')
    except ValueError as exc:
        raise IncompleteEvidence('invalid timestamp') from exc
    return {'repository':repository, 'reviewed_commit':reviewed_commit, 'workflow':workflow,
            'run_id':run_id, 'job':job, 'runner':runner, 'collector_version':collector_version,
            'collected_at':collected_at, 'evidence_sha256':hashlib.sha256(evidence).hexdigest(),
            'metadata_trust':'self_reported', 'authenticity':'INCOMPLETE', 'attestation':None}


SENSITIVE_KEY = re.compile(r'(?i)(password|passwd|token|secret|credential|authorization|api[_-]?key|private[_-]?key|connection[_-]?string|^env$)')
SENSITIVE_TEXT = re.compile(r'(?i)(bearer\s+\S+|(?:password|token|secret|api[_-]?key)\s*[:=]\s*\S+|gh[pousr]_[a-z0-9]{20,}|github_pat_[a-z0-9_]{20,}|AKIA[0-9A-Z]{16}|-----BEGIN .{0,30}PRIVATE KEY-----|(?:https?|postgres(?:ql)?|kafka|influxdb)://\S+|[A-Z]:[\\/][^\s]+|/(?:home|Users|root|mnt|var)/[^\s]+)')


def redact(value, *, opaque_fields=()):
    """Return sanitized evidence and explicit removed paths; never mark it valid."""
    removed = []
    def walk(item, path):
        if isinstance(item, dict):
            result = {}
            for key, child in item.items():
                child_path = f'{path}.{key}' if path else str(key)
                if key in opaque_fields or SENSITIVE_KEY.search(str(key)):
                    removed.append(child_path); result[key] = '[REDACTED]'
                else:
                    result[key] = walk(child, child_path)
            return result
        if isinstance(item, list): return [walk(child, f'{path}[{i}]') for i, child in enumerate(item)]
        if isinstance(item, str) and SENSITIVE_TEXT.search(item):
            removed.append(path); return '[REDACTED]'
        return item
    return {'value':walk(value, ''), 'redacted_paths':removed, 'acceptance_status':'INCOMPLETE' if removed else 'UNVERIFIED'}


@dataclass(frozen=True)
class CollectedEvidence:
    kafka: Envelope
    sqlite: Envelope
    influx: Envelope
    docker: Envelope
    artifacts: Envelope


def unpack(bundle, scenario):
    """Validate typed envelopes and extract only documented collector fields.

    Hashes detect accidental tampering but source and authorization assertions
    are not authenticated. This layer does not permit a real acceptance PASS.
    """
    if not isinstance(bundle, CollectedEvidence): raise IncompleteEvidence('typed bundle required')
    envs = [getattr(bundle, k) for k in KINDS]
    if any(not isinstance(e, Envelope) for e in envs): raise IncompleteEvidence('missing collector')
    first = envs[0]
    parsed = {}
    for kind, env in zip(KINDS, envs):
        if (env.collector != kind or env.collector_version != '1' or env.scenario_id != scenario
                or env.run_id != first.run_id or env.environment != first.environment or env.origin != first.origin
                or env.validation_status != 'collected' or env.origin not in ORIGINS):
            raise ConflictingEvidence('collector provenance mismatch')
        try:
            timestamp = datetime.fromisoformat(env.collected_at.replace('Z','+00:00'))
            if timestamp.tzinfo is None: raise ValueError('timezone')
        except (ValueError, AttributeError, TypeError) as exc: raise IncompleteEvidence('timestamp missing') from exc
        if hashlib.sha256(env.raw).hexdigest() != env.raw_hash: raise ConflictingEvidence('raw evidence hash mismatch')
        parsed[kind] = _parse(env.raw)
    kafka, checkpoint, influx, docker, artifacts = (parsed[k] for k in KINDS)
    if not all(isinstance(x, dict) for x in (kafka, checkpoint, influx, docker, artifacts)):
        raise ConflictingEvidence('invalid source response')
    required = {'kafka':('topic','partition','group','group_state','produced_records','committed_offset','outputs','last_record','details'),
                'sqlite':('schema_version','identity','partition','offset','record_sha256','windows','last_cycles','last_metadata'),
                'influx':('records',), 'docker':('project','group','container_id','image','command','state','log','exit_code','cleanup_ok','mounts'),
                'artifacts':('model_sha256','scalers','statistics','feature_count','feature_order','artifact_version','manifest_identity')}
    for kind, fields in required.items():
        if any(field not in parsed[kind] for field in fields): raise IncompleteEvidence(f'missing {kind} fields')
    if (kafka['topic'] != 'm6-test-input' or kafka['partition'] != 0 or checkpoint['partition'] != 0
            or not re.fullmatch(r'pms-m6-[0-9]+-[0-9]+', docker['project'])
            or docker['group'] != docker['project'].replace('pms-m6-', 'm6-acceptance-', 1)
            or kafka['group'] != docker['group']):
        raise ConflictingEvidence('source or project identity mismatch')
    identity = checkpoint['identity']
    if not isinstance(identity, dict) or any(k not in identity for k in ('consumer_group','topic','output_topic','model_sha256','artifact_version','artifact_sha256')):
        raise IncompleteEvidence('checkpoint identity incomplete')
    if (identity['consumer_group'] != kafka['group'] or identity['topic'] != kafka['topic']
            or identity['output_topic'] != 'm6-test-output' or identity['model_sha256'] != CHECKPOINT_HASH
            or identity['artifact_sha256'] != {fd:{'scaler':SCALERS[fd], 'statistics':STATISTICS[fd]} for fd in SCALERS}):
        raise ConflictingEvidence('checkpoint identity mismatch')
    sources = {'kafka':'m6-test-input:0', 'sqlite':'/checkpoint/state.sqlite',
               'influx':'m6-test-bucket', 'docker':docker['project'], 'artifacts':'raw-24'}
    if any(env.source_identity != sources[kind] for kind, env in zip(KINDS, envs)):
        raise ConflictingEvidence('collector source identity mismatch')
    if (artifacts['model_sha256'] != CHECKPOINT_HASH or artifacts['scalers'] != SCALERS or artifacts['statistics'] != STATISTICS
            or artifacts['feature_count'] != 24 or artifacts['artifact_version'] != identity['artifact_version']
            or artifacts['feature_order'] != [f'operational_setting_{i}' for i in range(1,4)] + [f'sensor_{i}' for i in range(1,22)]
            or not artifacts['manifest_identity']):
        raise ConflictingEvidence('artifact identities mismatch')
    if not docker['container_id'] or not docker['image'] or not isinstance(docker['command'], list) or not isinstance(docker['log'], str):
        raise IncompleteEvidence('missing container evidence')
    if docker['state'] != 'exited' or type(docker['exit_code']) is not int:
        raise IncompleteEvidence('worker exit not observed')
    if not isinstance(kafka['outputs'], list) or not isinstance(kafka['produced_records'], list) or not isinstance(kafka['group_state'], str):
        raise ConflictingEvidence('invalid Kafka observation')
    if not kafka['produced_records']: raise IncompleteEvidence('missing produced record evidence')
    for record in kafka['produced_records']:
        if not isinstance(record, dict) or any(k not in record for k in ('topic','partition','offset','key','payload_hash')):
            raise IncompleteEvidence('incomplete produced record identity')
        if (record['topic'] != kafka['topic'] or record['partition'] != 0 or type(record['offset']) is not int
                or record['offset'] < 0 or not isinstance(record['payload_hash'], str)
                or not re.fullmatch(r'[0-9a-f]{64}', record['payload_hash'])):
            raise ConflictingEvidence('invalid produced record identity')
    for output in kafka['outputs']:
        if not isinstance(output, dict) or any(k not in output for k in ('key','payload','payload_hash')):
            raise IncompleteEvidence('incomplete Kafka output')
        payload_bytes = json.dumps(output['payload'], sort_keys=True, separators=(',', ':'), allow_nan=False).encode()
        if hashlib.sha256(payload_bytes).hexdigest() != output['payload_hash']:
            raise ConflictingEvidence('Kafka payload hash mismatch')
    mounts = docker['mounts']
    if not isinstance(mounts, list): raise IncompleteEvidence('missing mounts')
    for target in ('/model/lstm_raw_20260626T082955Z.pt', '/scalers'):
        matches = [m for m in mounts if isinstance(m, dict) and m.get('target') == target]
        if len(matches) != 1 or matches[0].get('read_only') is not True: raise ConflictingEvidence('artifact mount not read-only')
    checkpoint_mount = [m for m in mounts if isinstance(m, dict) and m.get('target') == '/checkpoint']
    if (len(checkpoint_mount) != 1 or checkpoint_mount[0].get('source') != docker['project'] + '_checkpoint'
            or checkpoint_mount[0].get('read_only') is not False):
        raise ConflictingEvidence('unexpected worker checkpoint mount')
    details = kafka['details']
    if not isinstance(details, dict): raise ConflictingEvidence('invalid scenario details')
    allowed = {'direct_predictions','initial_position','shutdown_signal','first_worker_exit',
               'same_group_and_checkpoint','failure_kind','last_record_cycle','recovery_rejected','restart_exit','replay_observed'}
    if set(details) - allowed: raise ConflictingEvidence('unexpected scenario detail')
    origin = first.origin if first.origin in ('synthetic', 'mock') else 'observed'
    return {'origin':origin, 'checkpoint':checkpoint, 'last_record':kafka['last_record'],
            'committed_offset':kafka['committed_offset'], 'outputs':kafka['outputs'], 'influx':influx['records'],
            'worker_exit':docker['exit_code'], 'cleanup_ok':docker['cleanup_ok'], **details}


def preserve(root, scenario, bundle, verification, *, opaque_fields=()):
    """Preserve offline evidence in a new directory; caller must redact first."""
    if type(scenario) is not int or not 1 <= scenario <= 15: raise ValueError('invalid scenario')
    root = Path(root)
    if root.is_symlink(): raise ValueError('symlink evidence root')
    root.mkdir(parents=True, exist_ok=True)
    directory = root / f'scenario-{scenario:02d}'
    directory.mkdir(exist_ok=False)
    if isinstance(bundle, CollectedEvidence):
        envs = [getattr(bundle, k, None) for k in KINDS]
    elif isinstance(bundle, dict):
        envs = [bundle.get(k) for k in KINDS]
    else:
        envs = [None] * 5
    metadata, values, redactions = {}, {}, {}
    for kind, env in zip(KINDS, envs):
        if isinstance(env, Envelope):
            info = asdict(env); info.pop('raw')
            # Private source paths may be required to understand a failure but
            # must not leak: record explicit redaction and prevent acceptance.
            safe_info = redact(info)
            if safe_info['redacted_paths']: redactions[kind + '.provenance'] = safe_info['redacted_paths']
            metadata[kind] = safe_info['value']
            try:
                safe = redact(_parse(env.raw), opaque_fields=opaque_fields)
                if safe['redacted_paths']: redactions[kind] = safe['redacted_paths']
                values[kind] = {'raw_base64':None if safe['redacted_paths'] else base64.b64encode(env.raw).decode('ascii'),
                                'payload':safe['value'], 'redacted_paths':safe['redacted_paths']}
            except ConflictingEvidence:
                # Malformed bytes cannot be safely inspected for secrets.
                values[kind] = {'raw_base64':None, 'error':'malformed evidence; withheld'}
                redactions[kind] = ['unparseable_raw']
        else:
            metadata[kind], values[kind] = None, None
    files = {'scenario.json':{'scenario':scenario}, 'provenance.json':metadata,
             'kafka.json':values['kafka'], 'checkpoint.json':values['sqlite'],
             'influxdb.json':values['influx'], 'docker.json':values['docker'],
             'artifacts.json':values['artifacts'], 'verification.json':{'status':'FAIL' if verification == 'FAIL' else 'INCOMPLETE',
                                                                       'redactions':redactions}}
    for filename, value in list(files.items()):
        if filename == 'verification.json':
            continue
        if len(json.dumps(value, indent=2, allow_nan=False).encode('utf-8')) > 2_000_000:
            files[filename] = {'error':'evidence exceeds size bound; withheld'}
            files['verification.json']['redactions'][filename] = ['oversized_evidence']
            if verification != 'FAIL': files['verification.json']['status'] = 'INCOMPLETE'
    if len(json.dumps(files['verification.json'], indent=2, allow_nan=False).encode('utf-8')) > 2_000_000:
        files['verification.json'] = {'status':'FAIL' if verification == 'FAIL' else 'INCOMPLETE', 'error':'redaction list too large'}
    for filename, value in files.items():
        with (directory / filename).open('x', encoding='utf-8') as output:
            json.dump(value, output, indent=2, allow_nan=False)
    return directory
