"""Offline tests with fake test-only clients and fault targets."""
import math
import threading
from types import SimpleNamespace

import pytest

from module06_scenario_probe import (FAULTS, InjectedFailure, inject_fault, observe_committed,
                                     observe_influx, prediction_identity, publish_input, verify_prediction, wait_for)


@pytest.mark.parametrize('fault', FAULTS)
def test_fault_injection_is_bounded_to_supplied_callable(fault):
    calls = []
    event = threading.Event()
    fn = inject_fault(fault, lambda: calls.append('called'), stop_event=event)
    if fault == 'invalid_model_output': assert math.isnan(fn())
    elif fault == 'shutdown_during_processing':
        fn()
        assert event.is_set() and calls == ['called']
    else:
        with pytest.raises(InjectedFailure): fn()
        assert calls == (['called'] if fault == 'commit_ack_loss' else [])


def test_rejects_unknown_fault_and_missing_stop_event():
    with pytest.raises(ValueError): inject_fault('other', lambda: None)
    with pytest.raises(ValueError): inject_fault('shutdown_during_processing', lambda: None)


def test_prediction_validation_and_stable_id():
    payload = {'dataset_id':'FD001', 'unit_id':1, 'run_id':'test', 'cycle':30, 'model_version':'m',
               'preprocessing_artifact_version':'v', 'rul':3.0, 'window_size':30}
    payload['prediction_id'] = prediction_identity(payload)
    assert verify_prediction(payload, payload['prediction_id'].encode(), 3.0) == payload['prediction_id']
    with pytest.raises(ValueError): verify_prediction(payload, b'wrong', 3.0)
    payload['rul'] = float('nan')
    with pytest.raises(ValueError): verify_prediction(payload, payload['prediction_id'].encode(), 3.0)


def test_wait_is_bounded_without_real_sleep():
    now = [0.0]
    def clock(): return now[0]
    def sleep(n): now[0] += n
    with pytest.raises(TimeoutError): wait_for(lambda: 0, 1, timeout=1, clock=clock, sleep=sleep)
    assert now[0] == pytest.approx(1)


def test_fake_clients_reject_non_test_topics_and_buckets():
    producer = SimpleNamespace(send=lambda topic, value: SimpleNamespace(get=lambda timeout: (topic, value, timeout)))
    assert publish_input(producer, 'm6-test-input', {'cycle':1})[2] == 10
    with pytest.raises(ValueError): publish_input(producer, 'production', {})
    consumer = SimpleNamespace(committed=lambda partition: 29)
    assert observe_committed(consumer, SimpleNamespace(topic='m6-test-input', partition=0)) == 29
    with pytest.raises(ValueError): observe_committed(consumer, SimpleNamespace(topic='production', partition=0))
    query = SimpleNamespace(query=lambda q, org: (q, org))
    assert observe_influx(query, 'from(bucket: "m6-test-bucket")', 'm6-test-org')[1] == 'm6-test-org'
    with pytest.raises(ValueError): observe_influx(query, 'production', 'production')
    with pytest.raises(ValueError): observe_influx(query, 'from(bucket: "m6-test-bucket") |> malicious()', 'm6-test-org')
