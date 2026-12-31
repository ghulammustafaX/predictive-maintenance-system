"""Read-only adapters tested using fakes and temporary SQLite only."""
import json
import sqlite3

import pytest

from module06_evidence_collectors import ConflictingEvidence, IncompleteEvidence
from module06_live_collectors import artifact_observe, docker_observe, influx_observe, kafka_observe, sqlite_observe
from module06_scenario_verifier_checks import fixture


class KafkaFake:
    def metadata(self, topic, partition): return {'broker_id':'synthetic','topic':topic,'partition':partition}
    def group_state(self, group): return 'Stable'
    def committed(self, group, topic, partition): return 1
    def read_records(self, topic, partition, limit, timeout):
        return [{'topic':topic,'partition':partition,'offset':0,'key':b'key','value':b'payload'}]


def test_kafka_read_only_records_and_offsets():
    value = kafka_observe(KafkaFake(), group='m6-acceptance-1-1', topic='m6-test-input', partition=0)
    assert value['committed_offset'] == 1 and value['records'][0]['offset'] == 0
    assert value['records'][0]['key_hex'] == b'key'.hex() and len(value['records'][0]['payload_sha256']) == 64
    with pytest.raises(ValueError): kafka_observe(KafkaFake(), group='production', topic='m6-test-input', partition=0)


def test_kafka_bad_offsets_and_missing_service():
    fake = KafkaFake()
    fake.committed = lambda *args: -1
    with pytest.raises(ConflictingEvidence): kafka_observe(fake, group='m6-acceptance-1-1', topic='m6-test-input', partition=0)
    fake.metadata = lambda *args: (_ for _ in ()).throw(ConnectionError('not available'))
    with pytest.raises(ConnectionError): kafka_observe(fake, group='m6-acceptance-1-1', topic='m6-test-input', partition=0)


def test_sqlite_integrity_and_legacy_feature_order_without_writes(tmp_path):
    path = tmp_path / 'checkpoint.sqlite'
    payload = fixture(3)['checkpoint']
    payload['identity'] = {'consumer_group':'synthetic'}
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE checkpoint (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)')
        db.execute('INSERT INTO checkpoint VALUES(1,?)', (json.dumps(payload),))
    before = path.read_bytes()
    result = sqlite_observe(path)
    assert result['integrity'] == 'ok' and result['feature_order_status'] == 'unverified_legacy_missing_metadata'
    assert path.read_bytes() == before


def test_sqlite_missing_state_and_invalid_feature_order(tmp_path):
    path = tmp_path / 'checkpoint.sqlite'
    with sqlite3.connect(path) as db: db.execute('CREATE TABLE checkpoint (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)')
    with pytest.raises(IncompleteEvidence): sqlite_observe(path)
    payload = fixture(3)['checkpoint']; payload['identity'] = {}
    payload['last_metadata']['FD001:1:test']['feature_order'] = ['wrong']
    with sqlite3.connect(path) as db: db.execute('INSERT INTO checkpoint VALUES(1,?)', (json.dumps(payload),))
    with pytest.raises(ConflictingEvidence): sqlite_observe(path)


def test_influx_identity_and_no_invented_prediction_id():
    class Query:
        def query(self, query, org):
            return [{'measurement':'rul_predictions','tags':{'dataset_id':'FD001'},'fields':{'rul':4},'timestamp':'t'}]
    result = influx_observe(Query(), query='from(bucket: "m6-test-bucket")', org='m6-test-org', expected_identity={'dataset_id':'FD001'})
    assert result['prediction_id_stored'] is False
    with pytest.raises(ConflictingEvidence):
        influx_observe(Query(), query='from(bucket: "m6-test-bucket")', org='m6-test-org', expected_identity={'dataset_id':'FD002'})


def test_docker_rejects_foreign_owner_and_writable_mount():
    project = 'pms-m6-1-1'; name = project + '-worker-1'
    class Inspector:
        def inspect(self, _):
            return {'Id':'id','Name':'/'+name,'Image':'image','Config':{'Labels':{'com.docker.compose.project':project,'com.docker.compose.service':'worker'},'Cmd':['python','/app/tests/module06_integration_worker.py']},
                    'State':{'Running':False,'ExitCode':0}, 'Mounts':[{'Destination':'/model/lstm_raw_20260626T082955Z.pt','RW':False},{'Destination':'/scalers','RW':False},{'Destination':'/checkpoint','RW':True,'Name':project+'_checkpoint'}]}
        def bounded_logs(self, _, *, timeout, max_bytes): return 'test log'
    inspector = Inspector()
    observed = docker_observe(inspector, project=project, identifier=name)
    assert observed['state']['ExitCode'] == 0 and not observed['source_identity_verified']
    with pytest.raises(ConflictingEvidence): docker_observe(inspector, project=project, identifier=name, expected_image_id='different')
    with pytest.raises(ConflictingEvidence): docker_observe(inspector, project=project, identifier=name,
        expected_sources={'/model/lstm_raw_20260626T082955Z.pt':'other', '/scalers':'other'})
    previous = inspector.inspect
    def foreign(_):
        value = previous(_); value['Config']['Labels']['com.docker.compose.project'] = 'production'; return value
    inspector.inspect = foreign
    with pytest.raises(ConflictingEvidence): docker_observe(inspector, project=project, identifier=name)
    def writable(_):
        value = previous(_); value['Mounts'][1]['RW'] = True; return value
    inspector.inspect = writable
    with pytest.raises(ConflictingEvidence): docker_observe(inspector, project=project, identifier=name)


def test_artifact_collector_requires_valid_bundle(tmp_path):
    with pytest.raises(ValueError): artifact_observe(tmp_path, [])


def test_corrupt_sqlite_database_fails_closed(tmp_path):
    path = tmp_path / 'corrupt.sqlite'
    path.write_bytes(b'not a sqlite database')
    with pytest.raises(sqlite3.DatabaseError): sqlite_observe(path)
