"""Canonical, offline V1 evidence envelope and adapter normalization.

Normalization does not authenticate a source or manufacture missing evidence.
This module is not a real-service acceptance authority.
"""
import hashlib
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from module06_evidence_collectors import Envelope, KINDS, ORIGINS, _parse, ConflictingEvidence, IncompleteEvidence


SCHEMA = 'module06-evidence-v1'
SOURCE_STATES = ('collected', 'missing', 'invalid', 'truncated')


@dataclass(frozen=True)
class SourceObservation:
    kind: str
    status: str
    source_identity: str | None
    collector_version: str | None
    collected_at_utc: str | None
    raw_hash: str | None
    payload: Any
    missing_fields: tuple[str, ...]


@dataclass(frozen=True)
class CanonicalEvidence:
    schema_version: str
    run_id: str
    scenario_id: int
    repository_commit: str | None
    origin: str
    environment: str
    observations: tuple[SourceObservation, ...]
    integrity_status: str
    authenticity_status: str
    collection_completeness: str


def timestamp_utc(value):
    if not isinstance(value, str) or not value:
        raise IncompleteEvidence('missing timestamp')
    try:
        value = datetime.fromisoformat(value.replace('Z', '+00:00'))
        if value.tzinfo is None or value.utcoffset() is None: raise ValueError('timezone required')
        return value.astimezone(timezone.utc).isoformat().replace('+00:00','Z')
    except (ValueError, OverflowError) as exc:
        raise ConflictingEvidence('invalid timestamp') from exc


def _type(mapping, key, expected, *, nullable=False):
    if key not in mapping: return False
    value = mapping[key]
    if nullable and value is None: return True
    if expected is int:
        if type(value) is not int: raise ConflictingEvidence('incorrect field type: ' + key)
    elif not isinstance(value, expected):
        raise ConflictingEvidence('incorrect field type: ' + key)
    return True


def _adapter_payload(kind, value):
    """Normalize known adapter shapes without synthesizing unavailable data."""
    if not isinstance(value, dict): raise ConflictingEvidence('source payload must be an object')
    payload = dict(value)
    missing = []
    if kind == 'kafka':
        for key, typ, nullable in (('topic',str,False),('partition',int,False),('group',str,False),
                                   ('committed_offset',int,True),('group_state',str,False)):
            if not _type(value,key,typ,nullable=nullable): missing.append(key)
        if 'partition' in value and value['partition'] < 0: raise ConflictingEvidence('invalid partition')
        if value.get('committed_offset') is not None and value['committed_offset'] < 0: raise ConflictingEvidence('invalid committed offset')
        if 'records' in value:
            _type(value,'records',list)
            for item in value['records']:
                if not isinstance(item, dict): raise ConflictingEvidence('invalid Kafka record')
                if not all(_type(item,k,t) for k,t in (('topic',str),('partition',int),('offset',int),('payload_sha256',str))):
                    raise IncompleteEvidence('incomplete Kafka record identity')
                if item['offset'] < 0 or not re.fullmatch(r'[0-9a-f]{64}', item['payload_sha256']):
                    raise ConflictingEvidence('invalid Kafka record identity')
                if 'topic' in value and item['topic'] != value['topic']: raise ConflictingEvidence('Kafka topic mismatch')
                if 'partition' in value and item['partition'] != value['partition']: raise ConflictingEvidence('Kafka partition mismatch')
            for field in ('produced_records','outputs','last_record','details'):
                if field not in value: missing.append(field)
        else:
            for field in ('produced_records','outputs','last_record','details'):
                if field not in value: missing.append(field)
        for field, typ in (('produced_records',list),('last_record',dict),('details',dict)):
            if field in value: _type(value,field,typ)
        if 'outputs' in value:
            if not isinstance(value['outputs'], list): raise ConflictingEvidence('invalid Kafka outputs')
            outputs = []
            for output in value['outputs']:
                if not isinstance(output,dict): raise ConflictingEvidence('invalid Kafka output')
                output = dict(output)
                if isinstance(output.get('payload'),dict):
                    output['payload'] = dict(output['payload'])
                    if 'source_timestamp' in output['payload']:
                        output['payload']['source_timestamp'] = timestamp_utc(output['payload']['source_timestamp'])
                outputs.append(output)
            payload['outputs'] = outputs
    elif kind == 'sqlite':
        cp = value.get('checkpoint', value)
        if not isinstance(cp,dict): raise ConflictingEvidence('invalid checkpoint')
        for key, typ in (('schema_version',int),('identity',dict),('partition',int),('offset',int),
                         ('record_sha256',str),('windows',dict),('last_cycles',dict),('last_metadata',dict)):
            if not _type(cp,key,typ): missing.append('checkpoint.' + key)
        if 'offset' in cp and cp['offset'] < 0: raise ConflictingEvidence('invalid checkpoint offset')
        payload = {'checkpoint':cp, 'adapter_metadata':{k:v for k,v in value.items() if k != 'checkpoint'}} if 'checkpoint' in value else {'checkpoint':cp}
    elif kind == 'influx':
        if not _type(value,'records',list): missing.append('records')
        else:
            records = []
            for point in value['records']:
                if not isinstance(point,dict): raise ConflictingEvidence('invalid Influx point')
                if not _type(point,'measurement',str): missing.append('records.measurement')
                if 'timestamp' not in point: missing.append('records.timestamp')
                timestamp = timestamp_utc(point['timestamp']) if 'timestamp' in point else None
                if 'tags' in point or 'fields' in point:
                    if not isinstance(point.get('tags'),dict) or not isinstance(point.get('fields'),dict):
                        raise ConflictingEvidence('invalid Influx tags or fields')
                    tags, fields = dict(point['tags']), dict(point['fields'])
                else:
                    tags = {key:point[key] for key in ('dataset_id','unit_id','run_id') if key in point}
                    fields = {key:value for key,value in point.items() if key not in ('dataset_id','unit_id','run_id','measurement','timestamp')}
                for key in ('dataset_id','unit_id','run_id'):
                    if key not in tags: missing.append('records.tags.' + key)
                for key in ('rul','cycle','window_size','model_version','preprocessing_artifact_version'):
                    if key not in fields: missing.append('records.fields.' + key)
                records.append({'measurement':point.get('measurement'), 'timestamp':timestamp,
                                'tags':tags, 'fields':fields})
            payload['records'] = records
    elif kind == 'docker':
        for key,typ in (('project',str),('container_id',str),('image',str),('command',list),('mounts',list)):
            if not _type(value,key,typ): missing.append(key)
        state = value.get('state')
        if state is None: missing.append('state')
        elif not isinstance(state,(str,dict)): raise ConflictingEvidence('invalid container state')
        if isinstance(state,dict) and 'ExitCode' in state and type(state['ExitCode']) is not int:
            raise ConflictingEvidence('invalid exit code')
        if isinstance(state,dict) and 'ExitCode' in state:
            if 'exit_code' in value and value['exit_code'] != state['ExitCode']:
                raise ConflictingEvidence('conflicting container exit codes')
            payload['exit_code'] = state['ExitCode']
        for key in ('group','cleanup_ok','log'):
            if key not in value: missing.append(key)
        if 'exit_code' not in payload: missing.append('exit_code')
    elif kind == 'artifacts':
        for key,typ in (('model_sha256',str),('scalers',dict),('statistics',dict),('feature_count',int)):
            if not _type(value,key,typ): missing.append(key)
        for key in ('feature_order','artifact_version','manifest_identity'):
            if key not in value: missing.append(key)
        if 'feature_count' in value and value['feature_count'] != 24: raise ConflictingEvidence('feature count mismatch')
    return payload, tuple(sorted(set(missing)))


def normalize(envelopes, *, run_id, scenario_id):
    """Normalize raw adapter envelopes; missing sources are explicit entries."""
    if not isinstance(run_id,str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', run_id): raise ValueError('invalid run ID')
    if type(scenario_id) is not int or not 1 <= scenario_id <= 15: raise ValueError('invalid scenario ID')
    if not isinstance(envelopes,(list,tuple)): raise ValueError('envelopes must be a sequence')
    by_kind = {}
    for item in envelopes:
        if not isinstance(item,Envelope): raise ConflictingEvidence('invalid envelope type')
        if item.collector not in KINDS or item.collector in by_kind: raise ConflictingEvidence('unknown or duplicate source')
        if item.run_id != run_id or item.scenario_id != scenario_id: raise ConflictingEvidence('run or scenario mismatch')
        if item.collector_version != '1': raise ConflictingEvidence('unsupported collector version')
        if item.origin not in ORIGINS or not item.environment or not item.source_identity: raise IncompleteEvidence('missing provenance')
        if item.validation_status not in SOURCE_STATES: raise ConflictingEvidence('invalid collection status')
        by_kind[item.collector] = item
    origins = {x.origin for x in by_kind.values()}
    environments = {x.environment for x in by_kind.values()}
    if len(origins) > 1 or len(environments) > 1: raise ConflictingEvidence('conflicting provenance')
    commits = {x.reviewed_commit for x in by_kind.values() if x.reviewed_commit != 'unverified'}
    if any(not isinstance(x,str) or not re.fullmatch(r'[0-9a-f]{40}',x) for x in commits):
        raise IncompleteEvidence('unusable repository commit')
    if len(commits) > 1:
        raise ConflictingEvidence('conflicting repository commit')
    observations = []
    for kind in KINDS:
        env = by_kind.get(kind)
        if env is None:
            observations.append(SourceObservation(kind,'missing',None,None,None,None,None,('source',)))
            continue
        collected_at = timestamp_utc(env.collected_at)
        if env.validation_status != 'collected':
            observations.append(SourceObservation(kind,env.validation_status,env.source_identity,env.collector_version,collected_at,None,None,('source',)))
            continue
        if not isinstance(env.raw,bytes) or hashlib.sha256(env.raw).hexdigest() != env.raw_hash:
            raise ConflictingEvidence('evidence integrity mismatch')
        payload, missing = _adapter_payload(kind, _parse(env.raw))
        observations.append(SourceObservation(kind,'collected',env.source_identity,env.collector_version,collected_at,env.raw_hash,payload,missing))
    present = {x.kind:x.payload for x in observations if x.status == 'collected'}
    kafka, sqlite, docker = present.get('kafka',{}), present.get('sqlite',{}), present.get('docker',{})
    cp = sqlite.get('checkpoint',{})
    if 'topic' in kafka and kafka['topic'] not in ('m6-test-input','m6-test-output'):
        raise ConflictingEvidence('unapproved Kafka topic')
    if 'group' in kafka and not re.fullmatch(r'm6-acceptance-[0-9]+-[0-9]+', kafka['group']):
        raise ConflictingEvidence('unapproved consumer group')
    if 'project' in docker and not re.fullmatch(r'pms-m6-[0-9]+-[0-9]+', docker['project']):
        raise ConflictingEvidence('unapproved Docker project')
    for item in observations:
        if item.status != 'collected': continue
        expected = {'sqlite':'/checkpoint/state.sqlite','influx':'m6-test-bucket','artifacts':'raw-24'}.get(item.kind)
        if item.kind == 'kafka' and 'topic' in kafka and 'partition' in kafka:
            expected = f"{kafka['topic']}:{kafka['partition']}"
        if item.kind == 'docker' and 'project' in docker:
            expected = docker['project']
        if expected is not None and item.source_identity != expected:
            raise ConflictingEvidence('source identity mismatch')
    if 'partition' in kafka and 'partition' in cp and kafka['partition'] != cp['partition']:
        raise ConflictingEvidence('cross-source partition mismatch')
    if isinstance(cp.get('identity'),dict):
        ident = cp['identity']
        topic_field = 'output_topic' if kafka.get('topic') == 'm6-test-output' else 'topic'
        for left,right in (('topic',topic_field),('group','consumer_group')):
            if left in kafka and right in ident and kafka[left] != ident[right]: raise ConflictingEvidence('cross-source identity mismatch')
    if 'group' in kafka and 'group' in docker and kafka['group'] != docker['group']:
        raise ConflictingEvidence('cross-source consumer group mismatch')
    if 'group' in kafka and 'project' in docker and kafka['group'] != docker['project'].replace('pms-m6-', 'm6-acceptance-', 1):
        raise ConflictingEvidence('project and consumer group mismatch')
    artifacts = present.get('artifacts', {})
    if isinstance(cp.get('identity'),dict):
        for left,right in (('model_sha256','model_sha256'),('artifact_version','artifact_version')):
            if left in artifacts and right in cp['identity'] and artifacts[left] != cp['identity'][right]:
                raise ConflictingEvidence('cross-source artifact mismatch')
    if (kafka.get('topic') == 'm6-test-input' and type(kafka.get('committed_offset')) is int and type(cp.get('offset')) is int
            and kafka['committed_offset'] > cp['offset'] + 1):
        raise ConflictingEvidence('committed offset ahead of checkpoint')
    all_commits_present = len(by_kind) == len(KINDS) and all(env.reviewed_commit != 'unverified' for env in by_kind.values())
    complete = all_commits_present and all(x.status == 'collected' and not x.missing_fields for x in observations)
    collected_count = sum(x.status == 'collected' for x in observations)
    integrity = 'verified_raw_hashes' if collected_count == len(KINDS) else ('partial' if collected_count else 'unavailable')
    # A repository commit, runtime and origin are self-reported even when present.
    return CanonicalEvidence(SCHEMA,run_id,scenario_id,next(iter(commits),None) if all_commits_present else None,next(iter(origins),'unknown'),
        next(iter(environments),'unknown'),tuple(observations),integrity,
        'unverified','complete' if complete else 'incomplete')


def normalize_bundle(bundle, scenario):
    from module06_evidence_collectors import CollectedEvidence
    if not isinstance(bundle,CollectedEvidence): raise IncompleteEvidence('typed bundle required')
    values = [getattr(bundle,kind) for kind in KINDS]
    if any(value is not None and not isinstance(value,Envelope) for value in values):
        raise ConflictingEvidence('invalid collector envelope type')
    present = [x for x in values if isinstance(x,Envelope)]
    if not present: raise IncompleteEvidence('no collector evidence')
    return normalize(present,run_id=present[0].run_id,scenario_id=scenario)


def verifier_view(canonical, validated_legacy):
    """Project validated canonical fields into the existing verifier contract.

    `validated_legacy` is produced by the existing strict bundle validator;
    it carries its artifact/identity checks and any scenario-specific fields.
    Missing fields remain missing; no adapter-only value is synthesized.
    """
    if not isinstance(canonical,CanonicalEvidence) or not isinstance(validated_legacy,dict):
        raise IncompleteEvidence('canonical and validated evidence required')
    sources = {item.kind:item.payload for item in canonical.observations if item.status == 'collected'}
    if set(sources) != set(KINDS): raise IncompleteEvidence('missing canonical source')
    result = dict(validated_legacy)
    kafka, sqlite, influx = sources['kafka'], sources['sqlite'], sources['influx']
    for field in ('last_record','committed_offset','outputs'):
        if field not in kafka: raise IncompleteEvidence('missing Kafka verifier field')
    if 'records' not in influx: raise IncompleteEvidence('missing Influx verifier field')
    points = []
    for item in influx['records']:
        if not isinstance(item,dict) or not isinstance(item.get('tags'),dict) or not isinstance(item.get('fields'),dict):
            raise IncompleteEvidence('invalid canonical Influx point')
        tags, fields = item['tags'], item['fields']
        if set(tags) & set(fields) or (set(tags) | set(fields)) & {'measurement','timestamp'}:
            raise ConflictingEvidence('ambiguous Influx fields')
        points.append({'measurement':item['measurement'], 'timestamp':item['timestamp'], **tags, **fields})
    result.update(origin=canonical.origin if canonical.origin in ('synthetic','mock') else 'observed',
                  checkpoint=sqlite['checkpoint'], last_record=kafka['last_record'],
                  committed_offset=kafka['committed_offset'], outputs=kafka['outputs'], influx=points)
    return result
