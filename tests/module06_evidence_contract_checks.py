"""Adversarial offline checks for canonical evidence normalization."""
from dataclasses import replace
import json

import pytest

from module06_evidence_collector_checks import bundle, change_payload
from module06_evidence_collectors import ConflictingEvidence, IncompleteEvidence, KINDS, collect, unpack
from module06_evidence_contract import SCHEMA, normalize, normalize_bundle
from module06_scenario_verifiers import verify_collected


def envs(value): return [getattr(value, kind) for kind in KINDS]


def test_canonical_complete_collection_does_not_authenticate_synthetic_origin():
    item = bundle()
    item = replace(item, **{kind:replace(getattr(item,kind), reviewed_commit='a'*40) for kind in KINDS})
    normalized = normalize_bundle(item, 3)
    assert normalized.schema_version == SCHEMA and normalized.origin == 'synthetic'
    assert normalized.repository_commit == 'a'*40 and normalized.collection_completeness == 'complete'
    assert normalized.authenticity_status == 'unverified'
    assert unpack(item,3)['origin'] == 'synthetic'
    assert verify_collected(3,item) == 'INCOMPLETE'


def test_collector_records_only_syntactically_valid_self_reported_commit():
    envelope = collect('kafka',lambda:b'{}',run_id='run42',scenario_id=3,source_identity='m6-test-input:0',
                       collected_at='2026-01-01T00:00:00Z',environment='test',origin='mock',reviewed_commit='a'*40)
    assert envelope.reviewed_commit == 'a'*40 and envelope.attestation == 'unavailable'
    with pytest.raises(ValueError):
        collect('kafka',lambda:b'{}',run_id='run42',scenario_id=3,source_identity='m6-test-input:0',
                collected_at='2026-01-01T00:00:00Z',environment='test',origin='mock',reviewed_commit='not-a-sha')


def test_missing_sources_are_explicit_and_no_commit_is_invented():
    item = bundle()
    result = normalize([item.kafka], run_id='run42', scenario_id=3)
    assert result.repository_commit is None and result.collection_completeness == 'incomplete'
    assert {x.kind for x in result.observations if x.status == 'missing'} == {'sqlite','influx','docker','artifacts'}


@pytest.mark.parametrize('case', ['run','scenario','version','duplicate','timestamp','hash','origin','source','commit_conflict'])
def test_incompatible_provenance_rejected(case):
    item = bundle()
    values = envs(item)
    if case == 'run': values[0] = replace(values[0],run_id='another')
    elif case == 'scenario': values[0] = replace(values[0],scenario_id=4)
    elif case == 'version': values[0] = replace(values[0],collector_version='99')
    elif case == 'duplicate': values.append(values[0])
    elif case == 'timestamp': values[0] = replace(values[0],collected_at='not-a-date')
    elif case == 'hash': values[0] = replace(values[0],raw_hash='wrong')
    elif case == 'origin': values[0] = replace(values[0],origin='hosted_observed')
    elif case == 'source': values[0] = replace(values[0],source_identity='other:0')
    elif case == 'commit_conflict':
        values[0] = replace(values[0],reviewed_commit='a'*40)
        values[1] = replace(values[1],reviewed_commit='b'*40)
    with pytest.raises(ConflictingEvidence): normalize(values,run_id='run42',scenario_id=3)


def test_incorrect_type_and_ahead_offset_rejected():
    item = change_payload(bundle(), 'kafka', lambda p:p.update(committed_offset='30'))
    with pytest.raises(ConflictingEvidence): normalize_bundle(item,3)
    assert verify_collected(3, replace(bundle(), kafka='not-an-envelope')) == 'FAIL'
    item = change_payload(bundle(), 'kafka', lambda p:p.update(committed_offset=31))
    with pytest.raises(ConflictingEvidence): normalize_bundle(item,3)


def test_truncated_invalid_and_missing_status_never_pass():
    item = bundle()
    for status, expected in [('truncated','INCOMPLETE'),('missing','INCOMPLETE'),('invalid','FAIL')]:
        changed = replace(item,kafka=replace(item.kafka,validation_status=status))
        assert verify_collected(3,changed) == expected


def test_wrong_timestamp_is_rejected_without_changing_original():
    original = bundle()
    item = change_payload(original,'influx',lambda p:p['records'][0].update(timestamp='not-iso'))
    with pytest.raises(ConflictingEvidence): normalize_bundle(item,3)
    assert verify_collected(3,original) == 'INCOMPLETE'


def test_forged_attestation_cannot_create_authenticity():
    item = bundle(origin='hosted_observed')
    item = replace(item, kafka=replace(item.kafka,attestation='claimed-signature'))
    result = normalize_bundle(item,3)
    assert result.origin == 'hosted_observed' and result.authenticity_status == 'unverified'
    assert verify_collected(3,item) == 'INCOMPLETE'


def test_influx_unit_tag_string_matches_integer_payload_without_relaxing_identity():
    item = change_payload(bundle(), 'influx', lambda p:p['records'][0].update(unit_id='1'))
    assert verify_collected(3, item) == 'INCOMPLETE'
    wrong = change_payload(bundle(), 'influx', lambda p:p['records'][0].update(unit_id='2'))
    assert verify_collected(3, wrong) == 'FAIL'


def test_actual_adapter_shapes_remain_partial_without_invented_fields():
    item = bundle()
    source = json.loads(item.influx.raw)['records'][0]
    nested = {'measurement':source['measurement'], 'timestamp':'2026-01-01T05:00:30+05:00',
              'tags':{'dataset_id':'FD001','unit_id':'1','run_id':'test'},
              'fields':{k:v for k,v in source.items() if k not in ('measurement','timestamp','dataset_id','unit_id','run_id')}}
    kafka = {'broker_id':'test','topic':'m6-test-input','partition':0,'group':'m6-acceptance-42-1',
             'group_state':'Stable','committed_offset':30,
             'records':[{'topic':'m6-test-input','partition':0,'offset':29,'key_hex':'6b','payload_sha256':'a'*64}]}
    sqlite = {'integrity':'ok','checkpoint':json.loads(item.sqlite.raw)}
    docker = {'project':'pms-m6-42-1','container_id':'id','image':'sha256:id','command':['python'],
              'state':{'Running':False,'ExitCode':0},'mounts':[]}
    artifacts = {'model_sha256':json.loads(item.artifacts.raw)['model_sha256'],
                 'scalers':json.loads(item.artifacts.raw)['scalers'], 'statistics':json.loads(item.artifacts.raw)['statistics'],
                 'feature_count':24,'manifest_sha256':'b'*64}
    values = {'kafka':kafka,'sqlite':sqlite,'influx':{'records':[nested]},'docker':docker,'artifacts':artifacts}
    source_ids = {'kafka':'m6-test-input:0','sqlite':'/checkpoint/state.sqlite','influx':'m6-test-bucket',
                  'docker':'pms-m6-42-1','artifacts':'raw-24'}
    envelopes = [collect(kind,lambda value=value:json.dumps(value).encode(), run_id='run42',scenario_id=3,
                         source_identity=source_ids[kind],collected_at='2026-01-01T00:00:00Z',
                         environment='isolated-test',origin='mock') for kind,value in values.items()]
    normalized = normalize(envelopes,run_id='run42',scenario_id=3)
    by_kind = {o.kind:o for o in normalized.observations}
    assert normalized.collection_completeness == 'incomplete'
    assert 'last_record' in by_kind['kafka'].missing_fields and 'outputs' in by_kind['kafka'].missing_fields
    assert 'cleanup_ok' in by_kind['docker'].missing_fields and 'feature_order' in by_kind['artifacts'].missing_fields
    assert by_kind['influx'].payload['records'][0]['timestamp'] == '2026-01-01T00:00:30Z'
