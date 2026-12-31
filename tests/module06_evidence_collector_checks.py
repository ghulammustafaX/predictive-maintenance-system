"""Synthetic collector contract tests; injected adapters never contact services."""
import copy
import hashlib
import json
from dataclasses import replace

import pytest

from module06_compose_guard import CHECKPOINT_HASH, SCALERS, STATISTICS
from module06_evidence_collectors import (CollectedEvidence, ConflictingEvidence, collect, preserve, unpack)
from module06_scenario_verifier_checks import fixture
from module06_scenario_verifiers import verify_collected


def bundle(number=3, origin='synthetic'):
    data = fixture(number)
    outputs = copy.deepcopy(data['outputs'])
    for output in outputs:
        raw = json.dumps(output['payload'], sort_keys=True, separators=(',', ':'), allow_nan=False).encode()
        output['payload_hash'] = hashlib.sha256(raw).hexdigest()
    details_keys = ('direct_predictions','initial_position','shutdown_signal','first_worker_exit',
                    'same_group_and_checkpoint','failure_kind','last_record_cycle','recovery_rejected','restart_exit','replay_observed')
    group, project = 'm6-acceptance-42-1', 'pms-m6-42-1'
    data['checkpoint']['identity'] = {'consumer_group':group, 'topic':'m6-test-input', 'output_topic':'m6-test-output',
        'model_sha256':CHECKPOINT_HASH, 'artifact_version':'v',
        'artifact_sha256':{fd:{'scaler':SCALERS[fd], 'statistics':STATISTICS[fd]} for fd in SCALERS}}
    payloads = {'kafka':{'topic':'m6-test-input','partition':0,'group':group,'group_state':'Stable',
                         'produced_records':[{'topic':'m6-test-input','partition':0,'offset':0,'key':None,'payload_hash':'0'*64}],
                         'committed_offset':data['committed_offset'], 'outputs':outputs,
                         'last_record':data['last_record'], 'details':{k:data[k] for k in details_keys}},
                'sqlite':data['checkpoint'], 'influx':{'records':data['influx']},
                'docker':{'project':project,'group':group,'container_id':'synthetic','image':'synthetic','command':['python'],
                          'state':'exited','log':'synthetic','exit_code':data['worker_exit'],'cleanup_ok':True,
                          'mounts':[{'target':'/model/lstm_raw_20260626T082955Z.pt','read_only':True},
                                    {'target':'/scalers','read_only':True},
                                    {'target':'/checkpoint','read_only':False,'source':project+'_checkpoint'}]},
                'artifacts':{'model_sha256':CHECKPOINT_HASH,'scalers':SCALERS,'statistics':STATISTICS,
                             'feature_count':24,'feature_order':[f'operational_setting_{i}' for i in range(1,4)] + [f'sensor_{i}' for i in range(1,22)],
                             'artifact_version':'v','manifest_identity':'synthetic'}}
    sources = {'kafka':'m6-test-input:0','sqlite':'/checkpoint/state.sqlite','influx':'m6-test-bucket',
               'docker':project,'artifacts':'raw-24'}
    values = {}
    for kind, value in payloads.items():
        raw = json.dumps(value, sort_keys=True, separators=(',', ':')).encode()
        values[kind] = collect(kind, lambda raw=raw:raw, run_id='run42', scenario_id=number,
                               source_identity=sources[kind], collected_at='2026-01-01T00:00:00Z',
                               environment='isolated-test', origin=origin)
    return CollectedEvidence(**values)


def change_payload(item, name, modify):
    env = getattr(item, name)
    payload = json.loads(env.raw)
    modify(payload)
    raw = json.dumps(payload, sort_keys=True, separators=(',', ':')).encode()
    return replace(item, **{name:replace(env, raw=raw, raw_hash=hashlib.sha256(raw).hexdigest())})


@pytest.mark.parametrize('number', range(1,16))
def test_all_scenarios_consume_typed_collector_results_without_real_pass(number):
    item = bundle(number)
    assert verify_collected(number, item) == 'INCOMPLETE'
    assert verify_collected(number, bundle(number, origin='hosted_observed')) == 'INCOMPLETE'
    assert verify_collected(number, {}) == 'INCOMPLETE'


@pytest.mark.parametrize('case', ['offset','source','hash','owner','mount','artifact','influx','payload'])
def test_conflicting_evidence_is_rejected(case):
    item = bundle()
    if case == 'offset': item = change_payload(item, 'kafka', lambda p:p.update(committed_offset=123))
    elif case == 'source': item = replace(item, kafka=replace(item.kafka, source_identity='other'))
    elif case == 'hash': item = replace(item, kafka=replace(item.kafka, raw_hash='altered'))
    elif case == 'owner': item = change_payload(item, 'docker', lambda p:p.update(project='production'))
    elif case == 'mount': item = change_payload(item, 'docker', lambda p:p['mounts'][0].update(read_only=False))
    elif case == 'artifact': item = change_payload(item, 'artifacts', lambda p:p.update(model_sha256='wrong'))
    elif case == 'influx': item = change_payload(item, 'influx', lambda p:p['records'][0].update(measurement='wrong_measurement'))
    elif case == 'payload': item = change_payload(item, 'kafka', lambda p:p['outputs'][0].update(payload_hash='wrong'))
    assert verify_collected(3, item) == 'FAIL'


def test_missing_checkpoint_or_timestamp_is_incomplete():
    item = bundle()
    item = change_payload(item, 'sqlite', lambda p:p.pop('windows'))
    assert verify_collected(3, item) == 'INCOMPLETE'
    item = bundle()
    assert verify_collected(3, replace(item, sqlite=replace(item.sqlite, collected_at=''))) == 'INCOMPLETE'


def test_missing_source_or_produced_records_is_not_acceptance():
    def absent(): raise FileNotFoundError('synthetic source absent')
    with pytest.raises(FileNotFoundError):
        collect('sqlite', absent, run_id='run', scenario_id=1, source_identity='/checkpoint/state.sqlite',
                collected_at='2026-01-01T00:00:00Z', environment='isolated', origin='mock')
    item = change_payload(bundle(), 'kafka', lambda p:p.update(produced_records=[]))
    assert verify_collected(3, item) == 'INCOMPLETE'


@pytest.mark.parametrize('raw', [b'{broken', b'{"x":1,"x":2}', b'{"x":NaN}', b'\xff'])
def test_malformed_source_fails(raw):
    with pytest.raises(ConflictingEvidence):
        collect('kafka', lambda:raw, run_id='run', scenario_id=1, source_identity='x',
                collected_at='2026-01-01T00:00:00Z', environment='isolated', origin='mock')


def test_preserves_all_files_without_overwrite(tmp_path):
    item = bundle()
    root = preserve(tmp_path, 3, item, 'INCOMPLETE')
    assert {p.name for p in root.iterdir()} == {'scenario.json','provenance.json','kafka.json','checkpoint.json',
        'influxdb.json','docker.json','artifacts.json','verification.json'}
    with pytest.raises(FileExistsError): preserve(tmp_path, 3, item, 'INCOMPLETE')
