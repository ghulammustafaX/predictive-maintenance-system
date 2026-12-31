"""Test-only V1 probe helpers. No clients or services are started on import.

These helpers are not a complete real-broker scenario adapter.
"""
import hashlib
import json
import math
import time

from module06_checkpoint_observer import read_checkpoint


FAULTS = ('invalid_model_output', 'kafka_publication', 'influx_persistence',
          'checkpoint_write', 'commit', 'commit_ack_loss', 'shutdown_during_processing')


class InjectedFailure(RuntimeError):
    pass


def inject_fault(name, operation, *, stop_event=None):
    """Wrap a test-owned callable; never patch a production class or artifact.

    Ack loss invokes the operation before raising. Shutdown injection requests
    stop immediately before calling the operation; caller must observe errors.
    """
    if name not in FAULTS or not callable(operation):
        raise ValueError('unsupported test-only fault')
    if name == 'shutdown_during_processing' and stop_event is None:
        raise ValueError('stop event required')
    def wrapped(*args, **kwargs):
        if name == 'invalid_model_output':
            return float('nan')
        if name == 'commit_ack_loss':
            operation(*args, **kwargs)
            raise InjectedFailure('test-only commit acknowledgement loss')
        if name == 'shutdown_during_processing':
            stop_event.set()
            return operation(*args, **kwargs)
        raise InjectedFailure('test-only ' + name)
    return wrapped


def prediction_identity(payload):
    values = [payload['dataset_id'], str(payload['unit_id']), payload['run_id'],
              payload['cycle'], payload['model_version'], payload['preprocessing_artifact_version']]
    return hashlib.sha256(json.dumps(values, separators=(',', ':')).encode()).hexdigest()


def verify_prediction(payload, key, expected_rul, *, tolerance=1e-5):
    if not isinstance(payload, dict) or not isinstance(expected_rul, (float, int)) or not math.isfinite(expected_rul):
        raise ValueError('invalid expected prediction')
    value = payload.get('rul')
    if (isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value)
            or abs(value - expected_rul) > tolerance or payload.get('window_size') != 30):
        raise ValueError('prediction value or window mismatch')
    identity = prediction_identity(payload)
    if payload.get('prediction_id') != identity or key != identity.encode():
        raise ValueError('prediction identity mismatch')
    return identity


def wait_for(observe, expected, *, timeout, interval=0.05, clock=time.monotonic, sleep=time.sleep):
    if timeout <= 0 or timeout > 180 or interval <= 0:
        raise ValueError('invalid wait bound')
    deadline = clock() + timeout
    while clock() < deadline:
        if observe() == expected:
            return expected
        sleep(min(interval, max(0, deadline - clock())))
    raise TimeoutError('bounded observation did not reach expected value')


def observe_checkpoint(path):
    return read_checkpoint(path)


def publish_input(producer, topic, value):
    if topic != 'm6-test-input':
        raise ValueError('not an isolated test input topic')
    return producer.send(topic, value).get(timeout=10)


def observe_committed(consumer, partition):
    if getattr(partition, 'topic', None) != 'm6-test-input' or getattr(partition, 'partition', None) != 0:
        raise ValueError('not an isolated input partition')
    return consumer.committed(partition)


def observe_influx(query_api, query, organization):
    if organization != 'm6-test-org' or query != 'from(bucket: "m6-test-bucket")':
        raise ValueError('not an isolated test bucket')
    return query_api.query(query, org=organization)
