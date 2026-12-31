"""Deterministic command replay; the test transport has no subprocess implementation."""
import asyncio
import hashlib
import importlib.util
import json
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

import module06_action_adapter as adapter
from module06_compose_guard_checks import rendered
from module06_evidence_collector_checks import bundle
from module06_execution_infrastructure import ProcessResult
from module06_scenario_runner import SCENARIOS, scenario_expectations


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


class Replay:
    offline_test_double = True

    def __init__(self, config, pins):
        self.config, self.pins = config, pins
        self.project = config['name']
        self.resources = {kind: {} for kind in ('container', 'network', 'volume')}
        self.commands = []
        self.fault = ''
        self.exit = 0

    def populate(self):
        p = self.project
        network = p+'_default'
        labels = {adapter.LABEL+'project': p, **getattr(self,'creation',{})}
        self.resources['network'][network] = dict(Name=network, Id=digest(network), Driver='bridge',
            Internal=True, Labels=dict(labels, **{adapter.LABEL+'network': 'default'}), Containers={})
        for logical, spec in self.config['volumes'].items():
            name = spec['name']
            self.resources['volume'][name] = dict(Name=name, Driver='local', Scope='local', Options=None,
                Mountpoint='/vol/'+name, CreatedAt='2026-01-01T00:00:00Z',
                Labels=dict(labels, **{adapter.LABEL+'volume': logical}))
        for service, spec in self.config['services'].items():
            name = f'{p}-{service}-1'
            mounts = []
            for m in spec.get('volumes', []):
                mount = dict(Type=m['type'], Destination=m['target'], Source=m['source'],
                             RW=not m.get('read_only',False))
                if m['type'] == 'volume':
                    mount.update(Name=p+'_'+m['source'], Source='/vol/'+p+'_'+m['source'])
                mounts.append(mount)
            self.resources['container'][name] = dict(Name='/'+name, Id=digest(name), Image=self.pins[service],
                Config={'Labels': dict(labels, **{adapter.LABEL+'service': service})}, Mounts=mounts,
                NetworkSettings={'Networks': {network: {'NetworkID': digest(network)}}},
                State=dict(Status='created', Running=False, ExitCode=0))
        worker = self.worker()
        if self.fault == 'image':
            worker['Image'] = 'sha256:'+digest('unapproved')
        elif self.fault == 'writable':
            worker['Mounts'][-1]['RW'] = True
        elif self.fault in ('container','volume'):
            original = next(iter(self.resources[self.fault].values()))
            name = p+'-unexpected'
            self.resources[self.fault][name] = dict(original, Name=name)
        elif self.fault == 'adopted':
            del worker['Config']['Labels']['pms.acceptance.creation']
        elif self.fault == 'network':
            self.resources['network'][network]['Containers'][digest('foreign')] = {}

    def worker(self):
        return self.resources['container'][self.project+'-worker-1']

    def simulate(self, request):
        args = request.argv[1:]
        assert request.argv[0] == 'docker' and 0 < request.timeout <= 30 and request.max_bytes == adapter.LIMIT
        self.commands.append(args)
        output = ''
        if args[0] == 'ps' or args[1:2] == ('ls',):
            kind = 'container' if args[0] == 'ps' else args[0]
            if '--filter' in args and args[args.index('--filter')+1].startswith('volume='):
                output = ''
            else:
                output = '\n'.join(self.resources[kind])
        elif args[1:2] == ('inspect',):
            output = json.dumps([self.resources[args[0]][args[2]]])
        elif args[0] == 'compose':
            rendered = json.loads(request.stdin)
            self.creation = rendered['services']['worker']['labels'].copy()
            for section in ('services','volumes','networks'):
                for spec in rendered[section].values():
                    assert spec.pop('labels') == self.creation
            assert rendered == self.config
            if 'create' in args:
                self.populate()
            else:
                if self.fault in ('startup','timeout'):
                    return ProcessResult(1,'','sensitive',self.fault=='timeout','none')
                self.worker()['State'].update(Status='running', Running=True)
        elif args[0] == 'exec':
            paths = {m['target']: Path(m['source']) for m in self.config['services']['worker']['volumes']}
            rows = []
            for target in args[4:]:
                source = paths[target] if target in paths else paths['/scalers']/Path(target).name
                rows.append(adapter.sha(source)+'  '+target)
            output = '\n'.join(rows)
            if self.fault == 'artifact':
                output = output.replace(rows[0][:64], '0'*64)
        elif args[0] == 'logs':
            output = 'do-not-persist' * (10000 if self.fault=='oversize' else 1)
        elif args[0]=='kill':
            self.worker()['State'].update(Status='exited', Running=False, ExitCode=0)
        elif args[0]=='wait':
            assert self.worker()['State']['Status']=='exited'
            output = str(self.worker()['State']['ExitCode'])
        elif args[0] == 'start':
            if self.fault == 'restart_reject':
                self.worker()['State'].update(Status='exited', Running=False, ExitCode=1)
            else:
                self.worker()['State'].update(Status='running', Running=True)
        elif args[1:2] == ('rm',):
            if self.fault == 'cleanup':
                return ProcessResult(1,'','do-not-persist',False,'none')
            items = self.resources[args[0]]
            name, = [key for key,obj in items.items() if obj.get('Id',key) == args[-1]]
            del items[name]
        else:
            raise AssertionError(args)
        return ProcessResult(0,output,'',False,'none')


@pytest.fixture
def setup(rendered, tmp_path, monkeypatch):
    config, project, _, model, scalers, repo = rendered
    config = json.loads(json.dumps(config).replace('123-1','42-1'))
    project = config['name']
    for service, dep in [('kafka','zookeeper'), ('topic-init','kafka')]:
        config['services'][service]['depends_on'] = {dep:{'condition':'service_healthy','required':True}}
    model.write_bytes(b'synthetic')
    scalers.mkdir()
    for name in ['preprocessing_manifest.json', *[f'scaler_{fd}{s}' for fd in adapter.SCALERS
                                                  for s in ('.pkl','_stats.json')]]:
        (scalers/name).write_text(name)
    pins = {service:'sha256:'+digest(service) for service in adapter.SERVICES}
    docker = Replay(config,pins)
    original = adapter.validate_artifact_bundle_strict
    def artifacts(path):
        if path == tmp_path/'fixture':
            return model,scalers
        return original(path)
    monkeypatch.setattr(adapter,'validate_artifact_bundle_strict',artifacts)
    def run(number=3, missing=False, absent_bundle=False, catalog=False):
        case = SCENARIOS[number-1]
        class Probe:
            def begin(self,p,r,n,*,timeout):
                assert (p,r,n)==(project,'run42',number) and timeout>0
            def observe_assignment(self,*,timeout):
                assert timeout>0
            def arm(self,fault,*,timeout):
                self.fault = fault
            def deliver(self,offset,cycle,variant,*,timeout):
                if variant=='malformed_features' or hasattr(self,'fault'):
                    docker.worker()['State'].update(Status='exited',Running=False,ExitCode=1)
            def observe_commit(self,next_offset,*,timeout):
                assert next_offset>0
            def capture(self,offset,*,timeout):
                assert offset>=0
        def actions(session):
            def perform(self, selected, actual_project, run_id):
                assert selected == case and actual_project == project and run_id == 'run42'
                state = docker.worker()['State']
                state.update(Status='exited', Running=False, ExitCode=1 if number in (14,15) else 0)
                if number in (9,14,15):
                    if docker.fault == 'continuation':
                        docker.resources['volume'][project+'_checkpoint']['CreatedAt'] = 'replacement'
                    session.restart()
                state.update(Status='exited', Running=False, ExitCode=(
                    1 if docker.fault=='failed-worker' or number in (10,11,14) else 0))
            return type('Actions', (), {'offline_test_double': True, case.name:perform})()
        item = bundle(number)
        observers = {k:(lambda value=v: value.raw) for k,v in vars(item).items()}
        original = json.loads(item.docker.raw)
        original['log'] = 'private-opaque-worker-message'
        original['container_id'] = digest(project+'-worker-1') if docker.fault!='wrong-observer' else digest('other')
        observers['docker'] = lambda: json.dumps(original).encode()
        if missing:
            del observers['influx']
        return adapter.run_offline_adapter(number, project=project, run_id='run42',
            collected_at='2026-01-01T00:00:00Z', config=config,
            bundle=tmp_path/('missing' if absent_bundle else 'fixture'), repo=repo, images=pins,
            transport=docker, probe=Probe() if catalog else None, actions_for=None if catalog else actions,
            observers=observers, evidence_root=tmp_path/'results')
    return docker,run,tmp_path


@pytest.mark.parametrize('number', range(1,16))
def test_catalog_lifecycle(setup,number):
    docker,run,root = setup
    result = run(number)
    assert result['scenario'] == number and result['errors'] == {}
    assert result['status'] == 'INCOMPLETE' and result['cleanup'] == 'observed absent'
    assert result['verification'] == 'INCOMPLETE'
    assert len(result['observation']['verified_runtime_digests']) == 10
    assert not any(docker.resources.values())
    evidence, = (root/'results').rglob('execution.json')
    assert 'do-not-persist' not in evidence.read_text()
    saved, = (root/'results').rglob('docker.json')
    source = json.loads(saved.read_text())
    assert source['raw_base64'] is None and source['payload']['log']=='[REDACTED]'
    assert 'private-opaque-worker-message' not in saved.read_text()
    with pytest.raises(FileExistsError):
        run(number)


@pytest.mark.parametrize('fault,stage', [
    ('startup','execution'), ('timeout','execution'), ('container','execution'), ('volume','execution'),
    ('network','execution'), ('image','execution'), ('writable','execution'), ('artifact','execution'),
    ('cleanup','cleanup'), ('oversize','logs'), ('adopted','execution'), ('continuation','action'),
])
def test_failed_lifecycle_preserves_evidence(setup,fault,stage):
    docker,run,root = setup
    docker.fault = fault
    result = run(9 if fault=='continuation' else 3)
    assert stage in result['errors'] and result['status']=='INCOMPLETE'
    assert list((root/'results').rglob('execution.json'))
    if fault in ('image','writable','volume','container','network','continuation'):
        assert not any('rm' in cmd for cmd in docker.commands)
    if fault=='timeout':
        assert result['cleanup']=='incomplete'
        assert not any('rm' in cmd for cmd in docker.commands)
    if fault=='continuation':
        assert not any(cmd[0]=='start' for cmd in docker.commands)


def test_failed_worker(setup):
    docker,run,_ = setup
    docker.fault = 'failed-worker'
    result = run()
    assert result['observation']['exit_code']==1 and result['status']=='FAIL'


def test_collision(setup):
    docker,run,_ = setup
    docker.populate()
    assert run()['errors']['execution']=='existing project collision'
    assert not any(cmd[0]=='compose' or 'rm' in cmd for cmd in docker.commands)


def test_missing_observers(setup):
    _,run,_ = setup
    result = run(missing=True)
    assert result['errors']['dispatch'] and result['status']=='INCOMPLETE'


def test_missing_bundle(setup):
    docker,run,_ = setup
    assert 'execution' in run(absent_bundle=True)['errors'] and not docker.commands


@pytest.fixture
def asgi(monkeypatch):
    import ml.prediction.service as service
    import ml.prediction.checkpoint as checkpoint

    worker = SimpleNamespace(_stop=threading.Event(), _consumer_error=None)
    monkeypatch.setattr(service, 'PredictionService', lambda: worker)
    monkeypatch.setattr(checkpoint, 'validate_checkpoint_path', lambda path: None)
    monkeypatch.setenv('PREDICTION_SHUTDOWN_TIMEOUT_SECONDS', '0.1')
    path = Path(service.__file__).with_name('main.py')
    spec = importlib.util.spec_from_file_location('audit_asgi_lifespan', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module, worker


@pytest.mark.parametrize('outcome', ['clean', 'timeout', 'processing', 'cleanup', 'startup'])
def test_asgi_lifespan_bounded_join(asgi, outcome):
    module, worker = asgi
    event_loop_thread = threading.get_ident()
    joins = []

    class ConsumerThread:
        def join(self, timeout):
            assert threading.get_ident() != event_loop_thread
            assert worker._stop.is_set()
            joins.append(timeout)
            worker._consumer_error = {
                'processing': 'process record: RuntimeError',
                'cleanup': 'producer.flush: TimeoutError',
                'startup': 'initialize consumer: OSError',
            }.get(outcome)

        def is_alive(self):
            return outcome == 'timeout'

    thread = ConsumerThread()
    worker.start_background = lambda: thread

    async def exercise():
        if outcome == 'clean':
            async with module.lifespan(module.app):
                assert not worker._stop.is_set()
            await module.stop_consumer(thread, 0.1)
        else:
            expected = 'thread still running' if outcome == 'timeout' else {
                'processing': 'process record', 'cleanup': 'producer.flush', 'startup': 'initialize consumer',
            }[outcome]
            with pytest.raises(RuntimeError, match=expected):
                async with module.lifespan(module.app):
                    pass

    asyncio.run(exercise())
    assert joins == ([0.1, 0.1] if outcome == 'clean' else [0.1])


@pytest.mark.parametrize('number',range(1,16))
def test_concrete_catalog_actions(setup, number):
    docker,run,_ = setup
    if number==14:
        docker.fault='restart_reject'
    result=run(number,catalog=True)
    assert result['errors']=={}
    assert result['status']=='INCOMPLETE'
    assert result['cleanup']=='observed absent'
    assert len(result['restart_exits']) == int(number in (9,14,15))


def test_independent_worker_must_match_session(setup):
    docker,run,_ = setup
    docker.fault='wrong-observer'
    assert run()['status']=='FAIL'


def test_bounded_subprocess_receives_command_only_as_data(tmp_path):
    file = tmp_path/'offline_fixture.py'
    file.write_text('import json, sys\nprint(json.load(sys.stdin)["argv"][0])')
    result = adapter.FixtureProcess(file).simulate(adapter.Command(('docker','version'),10,100))
    assert result.exit_code==0 and result.stdout.strip()=='docker' and not result.timed_out
