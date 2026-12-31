"""Offline-testable execution and inspection primitives; no Docker startup path."""
import json
import os
import re
import subprocess
import tempfile
import threading
import time
from dataclasses import asdict, dataclass
from pathlib import Path


@dataclass(frozen=True)
class ProcessResult:
    exit_code: int | None
    stdout: str
    stderr: str
    timed_out: bool
    termination: str
    error: str | None = None


def execute_process(argv, *, timeout, grace=2):
    """Run a controlled process without a shell; timeout applies to the child.

    Does not guarantee termination of descendant processes. Output may contain
    secrets, so callers must redact before persisting or displaying it.
    """
    if (not isinstance(argv, list) or not argv or any(not isinstance(x, str) or not x for x in argv)
            or not 0 < timeout <= 180 or not 0 < grace <= 10):
        raise ValueError('invalid process command or bounds')
    try:
        proc = subprocess.Popen(argv, shell=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                text=True, encoding='utf-8', errors='replace')
    except OSError as exc:
        return ProcessResult(None, '', '', False, 'not-started', type(exc).__name__)
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
        return ProcessResult(proc.returncode, stdout, stderr, False, 'none')
    except subprocess.TimeoutExpired:
        proc.terminate()
        try:
            stdout, stderr = proc.communicate(timeout=grace)
            return ProcessResult(proc.returncode, stdout, stderr, True, 'terminated')
        except subprocess.TimeoutExpired:
            proc.kill()
            try:
                stdout, stderr = proc.communicate(timeout=grace)
                return ProcessResult(proc.returncode, stdout, stderr, True, 'killed')
            except subprocess.TimeoutExpired:
                # Descendants may hold inherited pipes open; don't block forever.
                for pipe in (proc.stdout, proc.stderr):
                    if pipe: pipe.close()
                return ProcessResult(proc.poll(), '', '', True, 'kill-unconfirmed', 'timeout')


def execute_limited_process(argv, *, timeout, grace=2, max_bytes=100_000, stdin=None, env=None):
    """Bound retained output and terminate the direct child on overflow/timeout.

    Descendant process groups are not controlled. Output is untrusted and must
    be redacted. An overflow is an incomplete observation, never success.
    """
    if (not isinstance(argv, list) or not argv or any(not isinstance(x, str) or not x for x in argv)
            or not 0 < timeout <= 180 or not 0 < grace <= 10 or type(max_bytes) is not int or not 1 <= max_bytes <= 2_000_000):
        raise ValueError('invalid process bounds')
    try:
        if stdin is None:
            proc = subprocess.Popen(argv, shell=False, stdin=subprocess.DEVNULL, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        else:
            if not isinstance(stdin, bytes) or len(stdin) > 100_000:
                raise ValueError('invalid process input')
            # A bounded seekable input avoids blocking a pipe writer before the timeout starts.
            with tempfile.TemporaryFile() as source:
                source.write(stdin)
                source.seek(0)
                proc = subprocess.Popen(argv, shell=False, stdin=source, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    except OSError as exc:
        return ProcessResult(None, '', '', False, 'not-started', type(exc).__name__)
    buffers = [bytearray(), bytearray()]
    overflow = threading.Event()
    def reader(pipe, buffer):
        while True:
            chunk = pipe.read(4096)
            if not chunk: break
            remaining = max_bytes - len(buffer)
            buffer.extend(chunk[:max(0, remaining)])
            if len(chunk) > remaining:
                overflow.set()
                break
    threads = [threading.Thread(target=reader, args=(pipe, buf), daemon=True)
               for pipe, buf in zip((proc.stdout, proc.stderr), buffers)]
    for thread in threads: thread.start()
    deadline = time.monotonic() + timeout
    while proc.poll() is None and not overflow.is_set() and time.monotonic() < deadline:
        time.sleep(0.01)
    timed_out = proc.poll() is None and not overflow.is_set()
    termination = 'none'
    if proc.poll() is None and (timed_out or overflow.is_set()):
        proc.terminate(); termination = 'terminated'
        try: proc.wait(timeout=grace)
        except subprocess.TimeoutExpired:
            proc.kill(); termination = 'killed'
            try: proc.wait(timeout=grace)
            except subprocess.TimeoutExpired: termination = 'kill-unconfirmed'
    for thread in threads: thread.join(timeout=grace)
    if any(thread.is_alive() for thread in threads):
        return ProcessResult(proc.poll(), '', '', True, 'pipe-unconfirmed', 'output unavailable')
    truncated = overflow.is_set()
    return ProcessResult(proc.poll(), buffers[0].decode('utf-8','replace'), buffers[1].decode('utf-8','replace'),
                         timed_out or truncated, termination, 'output_limit' if truncated else None)


class DockerInspector:
    """Read-only command construction. Inject an executor; never starts services.

    The runner does not instantiate this class with a real Docker executor.
    """
    def __init__(self, executor):
        if not callable(executor): raise ValueError('executor required')
        self.executor = executor

    def _run(self, args):
        result = self.executor(['docker', *args], timeout=15)
        if not isinstance(result, ProcessResult) or result.timed_out or result.exit_code != 0:
            raise RuntimeError('Docker inspection failed')
        return result.stdout

    def availability(self):
        return self._run(['version', '--format', '{{json .Server.Version}}'])

    def inventory(self, kind):
        commands = {'containers':['ps','-a','--format','{{json .}}'],
                    'volumes':['volume','ls','--format','{{json .}}'],
                    'networks':['network','ls','--format','{{json .}}']}
        if kind not in commands: raise ValueError('unsupported inventory')
        try:
            values = [json.loads(line) for line in self._run(commands[kind]).splitlines() if line.strip()]
        except (TypeError, ValueError) as exc:
            raise ValueError('invalid Docker inventory JSON') from exc
        if any(not isinstance(value, dict) for value in values): raise ValueError('invalid Docker inventory row')
        return values

    def inspect(self, identifier):
        if not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}', identifier):
            raise ValueError('invalid container identifier')
        try:
            values = json.loads(self._run(['inspect', identifier]))
        except (TypeError, ValueError) as exc:
            raise ValueError('invalid Docker inspection JSON') from exc
        if not isinstance(values, list) or len(values) != 1 or not isinstance(values[0], dict):
            raise ValueError('missing or ambiguous container')
        return values[0]

    def logs(self, identifier):
        if not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}', identifier):
            raise ValueError('invalid container identifier')
        result = self.executor(['docker', 'logs', identifier], timeout=15)
        if not isinstance(result, ProcessResult) or result.timed_out or result.exit_code != 0:
            raise RuntimeError('Docker log inspection failed')
        return result.stdout + result.stderr

    def bounded_logs(self, identifier, *, timeout=10, max_bytes=100_000):
        """Tail count and command duration are bounded; post-capture size checked."""
        if not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}', identifier) or not 0 < timeout <= 10 or not 0 < max_bytes <= 100_000:
            raise ValueError('invalid bounded log request')
        result = self.executor(['docker', 'logs', '--tail', '200', identifier], timeout=timeout)
        if not isinstance(result, ProcessResult) or result.timed_out or result.exit_code != 0:
            raise RuntimeError('Docker log inspection failed')
        value = result.stdout + result.stderr
        if len(value.encode('utf-8')) > max_bytes:
            raise ValueError('Docker log output exceeds bound')
        return value

    @staticmethod
    def exit_code(container):
        state = container.get('State') if isinstance(container, dict) else None
        if not isinstance(state, dict) or state.get('Running') is not False or type(state.get('ExitCode')) is not int:
            raise ValueError('container has no final exit status')
        return state['ExitCode']

    @staticmethod
    def validate_rendered(config, project, group, model, scalers, repo):
        from module06_compose_guard import validate_config
        validate_config(config, project, group, model, scalers, repo)


def collect_exit_status(*, started, inspection=None, inspection_error=False, timed_out=False, forced=False):
    """Classify actual inspection state without inferring success from logs."""
    if not started: return {'state':'not_started', 'exit_code':None}
    if inspection_error: return {'state':'inspection_unavailable', 'exit_code':None}
    if inspection is None: return {'state':'missing_container', 'exit_code':None}
    state = inspection.get('State') if isinstance(inspection, dict) else None
    if not isinstance(state, dict) or type(state.get('Running')) is not bool:
        return {'state':'inspection_unavailable', 'exit_code':None}
    if forced: return {'state':'forced_termination', 'exit_code':state.get('ExitCode') if not state['Running'] else None}
    if timed_out: return {'state':'timeout', 'exit_code':state.get('ExitCode') if not state['Running'] else None}
    if state['Running']: return {'state':'running', 'exit_code':None}
    code = state.get('ExitCode')
    if type(code) is not int: return {'state':'inspection_unavailable', 'exit_code':None}
    return {'state':'exit_zero' if code == 0 else 'exit_nonzero', 'exit_code':code}


EVIDENCE_FILES = ('scenario.json', 'execution.json', 'worker.log', 'container_inspection.json',
                  'checkpoint.json', 'kafka_offsets.json', 'influx_observations.json',
                  'verification.json', 'cleanup.json')


class EvidenceDirectory:
    """Create new evidence only; callers must redact sensitive input first."""
    def __init__(self, root, scenario):
        if type(scenario) is not int or not 1 <= scenario <= 15: raise ValueError('invalid scenario')
        root = Path(root)
        if root.is_symlink(): raise ValueError('symlink evidence root')
        root.mkdir(parents=True, exist_ok=True)
        self.path = root / f'scenario-{scenario:02d}'
        self.path.mkdir(exist_ok=False)

    def write(self, filename, value, origin):
        if filename not in EVIDENCE_FILES or origin not in ('synthetic', 'mock', 'observed'):
            raise ValueError('invalid evidence filename or origin')
        path = self.path / filename
        # Exclusive creation preserves previous evidence, including on failure.
        with path.open('x', encoding='utf-8') as output:
            if filename == 'worker.log':
                output.write('origin=' + origin + '\n' + str(value))
            else:
                json.dump({'origin':origin, 'value':value}, output, indent=2, allow_nan=False)


def validate_artifact_bundle_strict(directory):
    """Reject extra entries and links, then invoke the existing pinned guard.

    Mount read-only status must be validated separately on rendered Compose and
    runtime mounts; local source file permissions are not a mount guarantee.
    """
    from module06_compose_guard import SCALERS, validate_artifacts
    if not isinstance(directory, (str, Path)) or not str(directory): raise ValueError('explicit artifact directory required')
    root = Path(os.path.abspath(directory))
    for part in (root, *root.parents):
        if part.is_symlink() or (hasattr(part, 'is_junction') and part.is_junction()):
            raise ValueError('link in artifact path')
    if not root.is_dir() or {p.name for p in root.iterdir()} != {'lstm_raw_20260626T082955Z.pt', 'scalers'}:
        raise ValueError('unexpected artifact bundle entries')
    scaler_dir = root / 'scalers'
    model = root / 'lstm_raw_20260626T082955Z.pt'
    if (model.is_symlink() or not model.is_file() or scaler_dir.is_symlink()
            or (hasattr(scaler_dir, 'is_junction') and scaler_dir.is_junction()) or not scaler_dir.is_dir()):
        raise ValueError('invalid artifact paths')
    expected = {'preprocessing_manifest.json'} | {f'scaler_{fd}{suffix}' for fd in SCALERS for suffix in ('.pkl', '_stats.json')}
    if {p.name for p in scaler_dir.iterdir()} != expected:
        raise ValueError('unexpected scaler entries')
    for item in scaler_dir.iterdir():
        if item.is_symlink() or not item.is_file(): raise ValueError('invalid scaler path')
        with item.open('rb') as handle: handle.read(1)
    with model.open('rb') as handle: handle.read(1)
    validate_artifacts(model, scaler_dir)
    return model, scaler_dir


def verify_scenario(number, evidence):
    """Conservative preliminary verifier; real PASS is intentionally disabled.

    The current V1 plan lacks enough independently verified observations for all
    cases. A successful preliminary check returns INCOMPLETE, never real PASS.
    """
    from module06_scenario_runner import scenario_expectations
    plan = scenario_expectations(number)
    fields = ('origin', 'checkpoint', 'kafka_offsets', 'kafka_outputs', 'influx', 'worker_exit', 'cleanup')
    if not isinstance(evidence, dict) or any(k not in evidence for k in fields): return 'INCOMPLETE'
    if evidence['origin'] not in ('mock', 'synthetic', 'observed'): return 'INCOMPLETE'
    checkpoint, offsets, cleanup = evidence['checkpoint'], evidence['kafka_offsets'], evidence['cleanup']
    if not all(isinstance(x, dict) for x in (checkpoint, offsets, cleanup)): return 'INCOMPLETE'
    if any(k not in obj for obj, k in ((checkpoint, 'offset'), (offsets, 'committed'), (cleanup, 'success'))):
        return 'INCOMPLETE'
    exit_code = evidence['worker_exit']
    if type(exit_code) is not int or type(cleanup['success']) is not bool: return 'INCOMPLETE'
    if not isinstance(evidence['kafka_outputs'], list) or not isinstance(evidence['influx'], list): return 'INCOMPLETE'
    exit_ok = exit_code != 0 if plan['exit'] == 'nonzero' else exit_code == plan['exit']
    output_ok = (len(evidence['kafka_outputs']) >= 1 if plan['outputs'] == 'at_least_one'
                 else len(evidence['kafka_outputs']) == plan['outputs'])
    if (checkpoint['offset'] != plan['checkpoint_offset'] or offsets['committed'] != plan['committed_offset']
            or not exit_ok or not output_ok or not cleanup['success']):
        return 'FAIL'
    return 'INCOMPLETE'
