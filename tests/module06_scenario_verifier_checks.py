"""Synthetic evidence cannot establish real integration acceptance."""
import copy

import pytest

from module06_checkpoint_observer import record_hash
from module06_scenario_probe import prediction_identity
from module06_scenario_runner import scenario_expectations
from module06_scenario_verifiers import VERIFIERS, verify


def fixture(number):
    plan = scenario_expectations(number)
    cycle = {1:1, 2:29, 3:30, 4:32, 5:30, 6:30, 7:30, 8:1, 9:31, 10:1, 11:29, 12:1, 13:3, 14:1, 15:29}[number]
    length = min(cycle, 30) if number != 13 else 1
    record = {'dataset_id':'FD001', 'unit_id':1, 'run_id':'test', 'cycle':cycle}
    key = 'FD001:1:test'
    count = 1 if plan['outputs'] == 'at_least_one' else plan['outputs']
    outputs, influx = [], []
    for idx in range(count):
        out_cycle = 30 + idx
        payload = {'dataset_id':'FD001', 'unit_id':1, 'run_id':'test', 'cycle':out_cycle,
                   'model_version':'raw', 'preprocessing_artifact_version':'v', 'rul':3.0,
                   'window_size':30, 'source_timestamp':f'2026-01-01T00:00:{out_cycle:02d}Z'}
        payload['prediction_id'] = prediction_identity(payload)
        outputs.append({'key':payload['prediction_id'], 'payload':payload})
        influx.append({**{k:payload[k] for k in ('dataset_id','unit_id','run_id','cycle','model_version','preprocessing_artifact_version','rul')},
                       'timestamp':payload['source_timestamp'], 'measurement':'rul_predictions', 'window_size':30})
    return {'origin':'synthetic', 'checkpoint':{'schema_version':1, 'partition':0, 'offset':plan['checkpoint_offset'],
             'record_sha256':record_hash(record), 'windows':{key:[[0.25] * 24 for _ in range(length)]},
             'last_cycles':{key:cycle}, 'last_metadata':{key:record}}, 'last_record':record,
            'committed_offset':plan['committed_offset'], 'worker_exit':1 if plan['exit'] == 'nonzero' else 0,
            'cleanup_ok':True, 'outputs':outputs, 'influx':influx, 'direct_predictions':[3.0] * count,
            'initial_position':0, 'shutdown_signal':'SIGTERM', 'first_worker_exit':0,
            'same_group_and_checkpoint':True, 'failure_kind':{10:'malformed_features',11:'invalid_model_output'}.get(number),
            'last_record_cycle':1, 'recovery_rejected':True, 'restart_exit':0, 'replay_observed':True}


@pytest.mark.parametrize('number', range(1,16))
def test_all_independent_scenarios_cannot_pass_synthetic(number):
    assert len(VERIFIERS) == 15
    data = fixture(number)
    assert verify(number, data) == 'INCOMPLETE'
    data['origin'] = 'observed'  # A string is not independently authenticated evidence.
    assert verify(number, data) == 'INCOMPLETE'
    data['committed_offset'] = -1
    assert verify(number, data) == 'FAIL'


@pytest.mark.parametrize('case', ['hash', 'exit', 'missing', 'output_id', 'duplicate', 'influx', 'vector'])
def test_contradictory_and_missing_evidence(case):
    data = fixture(3)
    if case == 'hash': data['checkpoint']['record_sha256'] = 'wrong'
    elif case == 'exit': data['worker_exit'] = 1
    elif case == 'missing': del data['checkpoint']
    elif case == 'output_id': data['outputs'][0]['key'] = 'wrong'
    elif case == 'duplicate': data['outputs'].append(copy.deepcopy(data['outputs'][0]))
    elif case == 'influx': data['influx'].clear()
    elif case == 'vector': data['checkpoint']['windows']['FD001:1:test'][0][0] = float('inf')
    assert verify(3, data) == ('INCOMPLETE' if case == 'missing' else 'FAIL')
