"""Guarded Compose command adapter. No host process launcher or CLI entry point."""
import hashlib
import json
import re
import secrets
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path

from module06_compose_guard import SCALERS, sha, validate_config
from module06_execution_infrastructure import (EvidenceDirectory, ProcessResult, execute_limited_process,
                                               validate_artifact_bundle_strict)
from module06_scenario_runner import SCENARIOS, dispatch_offline, scenario_expectations, validate_continuation


LABEL = 'com.docker.compose.'
ID = r'[0-9a-f]{64}'
SERVICES = {'zookeeper', 'kafka', 'topic-init', 'influx', 'worker', 'probe'}
MODEL = '/model/lstm_raw_20260626T082955Z.pt'
LIMIT = 100_000


class BoundaryError(ValueError):
    """Only fixed diagnostic strings from the adapter are recorded."""


def require(condition, message):
    if not condition:
        raise BoundaryError(message)


@dataclass(frozen=True)
class Command:
    argv: tuple
    timeout: float
    max_bytes: int
    stdin: str | None = None


class FixtureProcess:
    """Run a supplied offline Python fixture with the Docker request as JSON data on stdin."""
    offline_test_double = True

    def __init__(self, fixture):
        self.fixture = Path(fixture).resolve(strict=True)
        require(self.fixture.is_file() and self.fixture.suffix == '.py', 'Python fixture required')

    def simulate(self, request):
        payload = json.dumps({'argv': request.argv, 'stdin': request.stdin}).encode()
        return execute_limited_process([sys.executable, '-I', '-B', str(self.fixture)],
                                       timeout=request.timeout, max_bytes=request.max_bytes, stdin=payload)


class DockerSession:
    """An injected simulator consumes bounded command descriptions, never a shell."""
    def __init__(self, project, run_id, case, transport, image_ids, clock=time.monotonic):
        require(re.fullmatch(r'pms-m6-[0-9]+-[0-9]+', project), 'invalid project')
        require(re.fullmatch(r'[A-Za-z0-9_-]{1,64}', run_id), 'invalid run')
        if getattr(transport, 'offline_test_double', False) is not True:
            from module06_hosted_transport import HostedTransport
            require(type(transport) is HostedTransport and transport.authorized_for(project, transport.context),
                    'live transport disabled')
        require(set(image_ids) == SERVICES and all(re.fullmatch('sha256:' + ID, v) for v in image_ids.values()),
                'image pins required')
        self.project, self.run_id, self.case = project, run_id, case
        self.transport, self.images = transport, dict(image_ids)
        self.clock = clock
        self.deadline = clock() + case.timeout_seconds
        self.events = []
        self.owned = None
        self.uncertain_mutation = False
        self.artifacts = {}
        self.runtime_digests = {}
        self.restart_exits = []
        self.ownership = {'pms.acceptance.run': run_id, 'pms.acceptance.scenario': str(case.number),
                          'pms.acceptance.creation': secrets.token_hex(16)}

    def command(self, *args, stdin=None):
        remaining = min(30, self.deadline - self.clock())
        require(remaining > 0, 'scenario timed out')
        request = Command(('docker', *args), remaining, LIMIT, stdin)
        event = {'operation': args[0], 'result': 'incomplete'}
        self.events.append(event)
        mutation = args[0] in ('compose','start','kill') or args[1:2] == ('rm',)
        if mutation:
            require(not self.uncertain_mutation, 'previous mutation unresolved')
            self.uncertain_mutation = True
        try:
            result = self.transport.simulate(request)
        except Exception as exc:
            raise BoundaryError('transport unavailable') from exc
        require(isinstance(result, ProcessResult), 'missing process result')
        require(not result.timed_out and self.clock() <= self.deadline, 'command timed out')
        require(not result.error and all(len(s.encode()) <= LIMIT for s in (result.stdout, result.stderr)),
                'unavailable or oversized command output')
        require(type(result.exit_code) is int, 'process termination unconfirmed')
        if mutation:
            self.uncertain_mutation = False
        event['exit_code'] = result.exit_code
        require(result.exit_code == 0, 'command failed')
        event['result'] = 'completed'
        return result

    def inventory(self):
        """Inspect project-labelled and name-colliding resources, including stopped containers."""
        result = {}
        for kind, listing, field in [('container', ('ps','-a','--no-trunc'), 'Names'),
                                     ('network', ('network','ls','--no-trunc'), 'Name'),
                                     ('volume', ('volume','ls'), 'Name')]:
            result[kind] = {}
            rows = self.command(*listing, '--format', '{{.' + field + '}}').stdout.splitlines()
            require(len(rows) <= 128 and len(rows) == len(set(rows)), 'ambiguous or oversized inventory')
            labelled = self.command(*listing, '--filter', 'label='+LABEL+'project='+self.project,
                                    '--format', '{{.' + field + '}}').stdout.splitlines()
            require(set(labelled) <= set(rows), 'resource changed during listing')
            candidates = set(labelled) | {n for n in rows if n == self.project
                                          or n.startswith((self.project+'-', self.project+'_'))}
            for name in sorted(candidates):
                require(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,254}', name), 'invalid resource name')
                details = json.loads(self.command(kind, 'inspect', name).stdout)
                require(isinstance(details, list) and len(details) == 1, 'ambiguous inspection')
                obj = details[0]
                actual = obj['Name'].removeprefix('/')
                require(actual == name, 'resource changed during inspection')
                labels = (obj['Config'] if kind == 'container' else obj).get('Labels') or {}
                require(labels.get(LABEL+'project') == self.project, 'foreign resource collision')
                result[kind][name] = obj
        return result

    def configure(self, config, bundle, repo, *, observe_worker=False, network_probe=False):
        self.bundle = bundle
        config = json.loads(json.dumps(config))
        model, scalers = validate_artifact_bundle_strict(bundle)
        require(all('$' not in str(path) for path in (model, scalers, repo)), 'interpolated path')
        validate_config(config, self.project, self.project.replace('pms-m6-', 'm6-acceptance-', 1),
                        model, scalers, repo)
        for service in ('zookeeper', 'influx'):
            require(not config['services'][service].get('depends_on'), 'unexpected dependencies')
        for service, dependency in [('kafka','zookeeper'), ('topic-init','kafka')]:
            require(config['services'][service].get('depends_on') ==
                    {dependency: {'condition':'service_healthy','required':True}}, 'unexpected dependencies')
        for section in ('services', 'volumes', 'networks'):
            for spec in config[section].values():
                spec['labels'] = dict(self.ownership)
        if observe_worker:
            config["services"]["worker"]["environment"]["M6_OBSERVATION_RUN"] = self.run_id
        if network_probe:
            config["services"]["probe"]["command"] = ["python","-c","import time; time.sleep(300)"]
        if getattr(self.transport, 'offline_test_double', False) is not True:
            for service, spec in config['services'].items():
                spec.pop('build',None)
                spec['image'] = self.images[service]
        self.config = config
        self.model, self.scalers = model, scalers
        paths = {MODEL: model, '/scalers/preprocessing_manifest.json': scalers/'preprocessing_manifest.json'}
        for fd in SCALERS:
            for suffix in ('.pkl', '_stats.json'):
                name = f'scaler_{fd}{suffix}'
                paths['/scalers/'+name] = scalers/name
        self.artifact_paths = paths
        self.artifacts = {target: sha(path) for target, path in paths.items()}

    def identities(self, resources, removed=frozenset()):
        """Describe just identities; avoid persisting raw inspect data or environment."""
        identities = {}
        network = self.project + '_default'
        for kind, objects in resources.items():
            for name, obj in objects.items():
                key = (kind, name)
                labels = (obj['Config'] if kind == 'container' else obj)['Labels']
                require(all(labels.get(k) == v for k,v in self.ownership.items()), 'creation labels disagree')
                if kind == 'network':
                    require(name == network and obj['Internal'] is True and obj['Driver'] == 'bridge'
                            and obj['Labels'].get(LABEL+'network') == 'default'
                            and re.fullmatch(ID, obj['Id']), 'unexpected network')
                    identity = obj['Id']
                elif kind == 'volume':
                    logical = obj['Labels'].get(LABEL+'volume')
                    require(logical in self.config['volumes'] and name == self.project+'_'+logical
                            and obj['Driver'] == 'local' and obj['Scope'] == 'local'
                            and not obj['Options'] and obj['Mountpoint'] and obj['CreatedAt'], 'unexpected volume')
                    identity = (obj['Driver'], obj['Mountpoint'], obj['CreatedAt'])
                else:
                    service = obj['Config']['Labels'].get(LABEL+'service')
                    require(service in SERVICES and name == f'{self.project}-{service}-1'
                            and re.fullmatch(ID, obj['Id']) and obj['Image'] == self.images[service],
                            'unexpected container or image')
                    attached = obj['NetworkSettings']['Networks']
                    require(set(attached) == {network}
                            and (attached[network]['NetworkID'] == resources['network'][network]['Id']
                                 or (obj['State']['Status'] in ('created','exited') and not attached[network]['NetworkID']
                                     and obj['HostConfig']['NetworkMode'] == network)),
                            'unexpected container network')
                    expected = self.config['services'][service].get('volumes', [])
                    mounts = obj['Mounts']
                    require(len(mounts) == len(expected), 'unexpected runtime mounts')
                    for mount in expected:
                        matches = [m for m in mounts if m['Destination'] == mount['target']]
                        require(len(matches) == 1, 'missing mount destination')
                        actual = matches[0]
                        require(actual['Type'] == mount['type'] and actual['RW'] is (not mount.get('read_only', False)),
                                'wrong runtime mount mode')
                        if actual['Type'] == 'bind':
                            require(actual['Source'] == mount['source'], 'wrong bind source')
                        else:
                            volume = self.project+'_'+mount['source']
                            require(actual['Name'] == volume and
                                    actual['Source'] == resources['volume'][volume]['Mountpoint'], 'wrong volume source')
                    identity = obj['Id']
                identities[key] = identity
        expected = {('container', f'{self.project}-{s}-1') for s in SERVICES}
        expected |= {('volume', spec['name']) for spec in self.config['volumes'].values()}
        expected.add(('network', network))
        require(set(identities) == expected - removed, 'incomplete or unexpected resource set')
        containers = [v for (kind, _), v in identities.items() if kind == 'container']
        require(len(set(containers)) == len(containers), 'duplicate container ID')
        if network in resources['network']:
            peers = resources['network'][network]['Containers']
            require(isinstance(peers, dict) and set(peers) <= set(containers), 'foreign network attachment')
        for volume in resources['volume']:
            users = self.command('ps','-a','--no-trunc','--filter','volume='+volume,
                                 '--format','{{.ID}}').stdout.splitlines()
            require(set(users) <= set(containers), 'foreign volume attachment')
        return identities

    def verify_current(self, removed=frozenset()):
        require(self.owned is not None, 'no validated creation receipt')
        resources = self.inventory()
        current = self.identities(resources, removed)
        require(current == {k:v for k,v in self.owned.items() if k not in removed}, 'ownership changed')
        return resources

    def compose(self, *args):
        # Pass the exact validated rendered object, without rereading a mutable Compose file.
        return self.command('compose', '-p', self.project, '-f', '-', *args, stdin=json.dumps(self.config))

    def start(self):
        require(not any(self.inventory().values()), 'existing project collision')
        self.compose('create', '--no-build', '--pull', 'never', 'probe')
        self.owned = self.identities(self.inventory())
        self.verify_current()
        self.compose('start', 'zookeeper', 'kafka', 'influx', 'topic-init', 'worker')
        self.check_runtime_artifacts()

    def worker(self):
        return self.owned['container', self.project+'-worker-1']

    def check_runtime_artifacts(self):
        self.verify_current()
        raw = self.command('exec', self.worker(), 'sha256sum', '--', *self.artifacts).stdout
        observed = {}
        for line in raw.splitlines():
            digest, target = line.split('  ', 1)
            require(target not in observed, 'duplicate artifact result')
            observed[target] = digest
        require(observed == self.artifacts, 'runtime artifacts disagree')
        self.runtime_digests = observed

    def authorize_continuation(self):
        require(self.case.number in (9,14,15), 'restart unsupported for scenario')
        resources = self.verify_current()
        validate_continuation(self.project, {
            'containers': [dict(name=name, project=self.project, service=c['Config']['Labels'][LABEL+'service'])
                           for name, c in resources['container'].items()],
            'networks': [dict(name=name, project=self.project) for name in resources['network']],
            'volumes': [dict(name=name, project=self.project) for name in resources['volume']],
        })
        worker = resources['container'][self.project+'-worker-1']
        require(worker['State']['Status'] == 'exited' and worker['State']['Running'] is False
                and type(worker['State']['ExitCode']) is int, 'worker exit unobserved')

        return worker['State']['ExitCode']

    def restart(self):
        previous_exit = self.authorize_continuation()
        validate_artifact_bundle_strict(self.bundle)
        require(all(sha(path) == self.artifacts[target] for target,path in self.artifact_paths.items()),
                'continuation artifacts changed')
        self.verify_current()
        self.command('start', self.worker())
        self.restart_exits.append(previous_exit)
        if self.case.number != 14:
            self.check_runtime_artifacts()

    def observe(self):
        worker = self.verify_current()['container'][self.project+'-worker-1']
        state = worker['State']
        code = state.get('ExitCode')
        final = state.get('Status') == 'exited' and state.get('Running') is False and type(code) is int
        return {'worker': self.worker(), 'exit_code': code if final else None,
                'verified_runtime_digests': self.runtime_digests}

    def collect_logs(self):
        self.verify_current()
        logs = self.command('logs', '--tail', '200', self.worker())
        data = (logs.stdout + logs.stderr).encode()
        require(len(data) <= LIMIT, 'oversized logs')
        markers = re.findall(rb'^INFO:root:M6_WORKER_EXIT_STATUS=([01])$', data, re.MULTILINE)
        return {'log_bytes': len(data), 'log_sha256': hashlib.sha256(data).hexdigest(),
                'worker_exit_markers': [int(marker) for marker in markers], 'other_log_text': 'withheld'}

    def cleanup(self):
        # Recheck the entire remaining set before each exact target, then confirm absence.
        require(not self.uncertain_mutation, 'previous mutation unresolved')
        removed = set()
        for key in sorted(self.owned):
            self.verify_current(removed)
            kind, name = key
            if kind == 'container':
                self.command('container', 'rm', '-f', self.owned[key])
            elif kind == 'network':
                self.command('network', 'rm', self.owned[key])
            else:
                self.command('volume', 'rm', name)
            removed.add(key)
        self.verify_current(removed)


class CatalogActions:
    """Catalog operations for a bounded, test-owned probe; the worker is never patched here."""
    offline_test_double = True

    def __init__(self, session, probe, *, signal='SIGTERM'):
        require(signal in ('SIGTERM', 'SIGINT'), 'unsupported shutdown signal')
        self.session, self.probe, self.signal = session, probe, signal

    def __getattr__(self, name):
        if name == self.session.case.name:
            return self.perform
        raise AttributeError(name)

    def perform(self, case, project, run_id):
        session = self.session
        require((case, project, run_id) == (session.case, session.project, session.run_id),
                'action identity mismatch')

        def call(operation, *args):
            remaining = session.deadline - session.clock()
            require(remaining > 0, 'scenario timed out')
            getattr(self.probe, operation)(*args, timeout=remaining)
            require(session.clock() <= session.deadline, 'scenario timed out')

        def stop():
            session.verify_current()
            session.command('kill', '--signal', self.signal, session.worker())
            session.command('wait', session.worker())

        number = case.number
        cycles = scenario_expectations(number)['cycles'] if number != 12 else [1,2,2,2,1]
        call('begin', project, run_id, number)
        call('observe_assignment')
        for offset, cycle in enumerate(cycles):
            if number == 9 and cycle == 31:
                stop()
                session.restart()
                call('observe_assignment')
            if offset == len(cycles)-1 and number in (11,14,15):
                fault = {11:'invalid_model_output',14:'interrupt_before_input_commit',
                         15:'interrupt_after_output_before_checkpoint'}[number]
                call('arm', fault)
            variant = 'valid'
            if number == 10 and cycle == 2:
                variant = 'malformed_features'
            if number == 12 and offset == 3:
                variant = 'conflicting_valid_duplicate'
            call('deliver', offset, cycle, variant)
            if offset == len(cycles)-1 and number in (10,11,14,15):
                session.command('wait', session.worker())
            else:
                call('observe_commit', offset+1)
            call('capture', offset)
        if number in (14,15):
            session.restart()
            if number == 14:
                session.command('wait', session.worker())
            else:
                call('observe_commit', len(cycles))
                stop()
        elif number not in (10,11):
            stop()


def run_offline_adapter(number, *, project, run_id, collected_at, config, bundle, repo,
                        images, transport, observers, evidence_root, probe=None, actions_for=None, signal='SIGTERM'):
    """Exercise the future lifecycle with injected doubles and the existing catalog dispatcher."""
    require(type(number) is int and 1 <= number <= len(SCENARIOS), 'unknown scenario')
    case = SCENARIOS[number - 1]
    session = DockerSession(project, run_id, case, transport, images)
    root = Path(evidence_root).absolute() / run_id
    require(not any(path.is_symlink() or getattr(path, 'is_junction', lambda: False)() for path in (root, *root.parents)),
            'linked evidence directory')
    directory = EvidenceDirectory(root, number)
    report = {'run_id': run_id, 'scenario': number, 'project': project, 'origin': 'synthetic',
              'authenticity': 'unverified', 'status': 'INCOMPLETE', 'plan': asdict(case),
              'events': session.events, 'errors': {}, 'cleanup': 'not authorized'}
    def failure(stage, exc):
        report['errors'][stage] = str(exc) if type(exc) is BoundaryError else type(exc).__name__

    directory.write('scenario.json', {k:report[k] for k in
                    ('run_id','scenario','project','origin','authenticity','plan')}, 'synthetic')
    independent = {}
    try:
        session.configure(config, bundle, repo)
        session.start()
        def read_worker():
            raw = observers['docker']()
            if isinstance(raw, bytes) and len(raw) <= 2_000_000:
                observation = json.loads(raw)
                independent.update({key: observation.get(key) for key in ('project','container_id','exit_code')})
            return raw
        sources = dict(observers)
        if 'docker' in sources:
            sources['docker'] = read_worker
        actions = actions_for(session) if actions_for else CatalogActions(session, probe, signal=signal)
        result = dispatch_offline(number, actions, sources, project=project, run_id=run_id,
                                  collected_at=collected_at, evidence_root=directory.path/'sources',
                                  opaque_fields=('log','logs','stdout','stderr','value_hex','key_hex'))
        report['verification'] = result['status']
        report['errors'].update(result.get('errors', {}))
        if 'reason' in result:
            report['errors']['dispatch'] = result['reason']
        if result['status'] == 'FAIL':
            report['status'] = 'FAIL'
    except Exception as exc:
        failure('execution', exc)
    finally:
        if session.owned is not None:
            report['identities'] = {name: (value if kind != 'volume' else
                                    hashlib.sha256(json.dumps(value).encode()).hexdigest())
                                    for (kind, name), value in session.owned.items()}
            try:
                report['observation'] = session.observe()
                report['restart_exits'] = session.restart_exits
                code = report['observation']['exit_code']
                if any(independent.get(key) is not None and independent[key] != expected
                       for key, expected in [('project', project), ('container_id', session.worker())]):
                    report['status'] = 'FAIL'
                if code is not None and independent and independent.get('exit_code') is not None:
                    # Scenario 15 bundles describe the crash and carry the later restart separately.
                    expected = session.restart_exits[0] if number == 15 and session.restart_exits else code
                    if independent['exit_code'] != expected:
                        report['status'] = 'FAIL'
                if code is None:
                    report['errors']['observation'] = 'no final exit'
                elif not report['errors']:
                    if number in (9,14,15) and not session.restart_exits:
                        report['errors']['continuation'] = 'restart unobserved'
                    elif number in (9,14,15):
                        first = session.restart_exits[0]
                        if len(session.restart_exits) != 1 or (first != 0) != (number in (14,15)) or (code != 0) != (number == 14):
                            report['status'] = 'FAIL'
                    else:
                        nonzero = scenario_expectations(number)['exit'] == 'nonzero'
                        if (code != 0) != nonzero:
                            report['status'] = 'FAIL'
            except Exception as exc:
                failure('observation', exc)
            try:
                report['logs'] = session.collect_logs()
            except Exception as exc:
                failure('logs', exc)
            try:
                # Separate bounded teardown budget after the execution deadline.
                session.deadline = session.clock() + 30
                session.cleanup()
                report['cleanup'] = 'observed absent'
            except Exception as exc:
                report['cleanup'] = 'incomplete'
                failure('cleanup', exc)
        directory.write('execution.json', report, 'synthetic')
    return report
