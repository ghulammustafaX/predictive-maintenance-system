"""Concrete bounded local process backend and disabled hosted entry point."""
import argparse
import json
import os
import re
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path

from module06_execution_infrastructure import execute_limited_process


class BoundedExecutable:
    """Execute one pinned binary with an explicit environment and bounded pipes."""

    def __init__(self, executable, *, environment, process=execute_limited_process):
        path = Path(executable)
        if not path.is_absolute() or not path.is_file():
            raise ValueError('absolute executable file required')
        if any(key.upper() not in {'PATH','HOME','SYSTEMROOT','WINDIR','TEMP','TMP','DOCKER_CONFIG','M6_MODEL_PATH','M6_SCALER_DIR','M6_GROUP'}
               or not isinstance(value,str) or '\x00' in value for key,value in environment.items()):
            raise ValueError('unexpected subprocess environment')
        self.executable = str(path.resolve())
        self.environment = dict(environment)
        self.process = process

    def run(self, arguments, *, timeout, max_bytes, stdin=None):
        if (not isinstance(arguments,(tuple,list)) or len(arguments)>256
                or any(not isinstance(arg,str) or not arg or '\x00' in arg or len(arg)>4096 for arg in arguments)):
            raise ValueError('invalid executable arguments')
        return self.process([self.executable,*arguments], timeout=timeout, max_bytes=max_bytes,
                                       stdin=stdin, env=self.environment)


class DockerExecutable:
    """Concrete subprocess backend for the restricted HostedTransport interface."""
    offline_test_double = False

    def __init__(self, binary, *, context, environment, process=execute_limited_process):
        self.binary = BoundedExecutable(binary, environment=environment, process=process)
        self.offline_test_double = getattr(process, 'offline_test_double', False) is True
        self.context = context

    def __call__(self, argv, **bounds):
        if argv[:3] != ['docker','--context',self.context]:
            raise ValueError('unexpected Docker context')
        return self.binary.run(argv[1:], **bounds)


def run_injected_prefix(*, authorization, revision, project, run_id, context, config,
                        bundle, repo, images, executor, probe_factory, evidence_root,
                        preflight, docker_binary=None, environment=None,
                        signal=None, approval=None):
    """Run the real lifecycle ordering in the offline seam; no live executor is accepted."""
    import re
    import time
    from module06_action_adapter import DockerSession
    from module06_execution_infrastructure import EvidenceDirectory
    from module06_first_trial import PhaseJournal, collect_prefix
    from module06_hosted_transport import HostedTransport
    from module06_scenario_runner import SCENARIOS

    if (not isinstance(revision,str) or not re.fullmatch(r'[0-9a-f]{40}',revision)
            or not authorization(revision, context, project, bundle)):
        raise PermissionError('trial authorization denied')
    if signal not in (None, 'SIGTERM', 'SIGINT'):
        raise ValueError('unsupported worker signal')
    if docker_binary is not None:
        executor = DockerExecutable(docker_binary, context=context, environment=environment or {}, process=executor)
    transport = HostedTransport(context=context, approved_context=context, project=project,
                                fixture_executor=executor, approval=approval)
    scenario = 8 if signal else 3
    session = DockerSession(project,run_id,SCENARIOS[scenario-1],transport,images)
    preflight()
    if probe_factory is None and docker_binary is None:
        raise ValueError('network probe requires the restricted executable path')
    session.configure(config,bundle,repo,observe_worker=docker_binary is not None,
                      network_probe=probe_factory is None)
    directory = EvidenceDirectory(Path(evidence_root)/run_id,scenario)
    report = {'run':run_id,'project':project,'revision':revision,'status':'INCOMPLETE',
              'origin':'synthetic' if transport.offline_test_double else 'hosted_observed',
              'authenticity':'unverified','cleanup':'not authorized','commands':session.events}
    try:
        from datetime import datetime, timezone
        from module06_hosted_readers import initial_receipt
        started = datetime.now(timezone.utc)
        session.start()
        if docker_binary is not None:
            from module06_evidence_collectors import IncompleteEvidence
            while session.clock() < session.deadline:
                session.verify_current()
                logs = session.command('logs','--tail','200',session.worker())
                try:
                    report['initial_position'] = initial_receipt(logs.stdout+'\n'+logs.stderr, run=run_id,
                        worker=session.worker()[:12], earliest=started, latest=datetime.now(timezone.utc))
                    break
                except IncompleteEvidence:
                    time.sleep(min(0.1,max(0,session.deadline-session.clock())))
            else:
                raise IncompleteEvidence('initial position receipt unavailable')
        if probe_factory is None:
            from module06_network_probe import NetworkProbe
            probe = NetworkProbe(session,directory)
            probe.startup = report['initial_position']
        else:
            probe = probe_factory(session)
        if signal:
            probe.publish(1,1,timeout=min(10,max(0,session.deadline-session.clock())))
            probe.wait_checkpoint(1,timeout=min(10,max(0,session.deadline-session.clock())))
        else:
            journal = PhaseJournal(directory.path,run_id,session.artifacts)
            collect_prefix(probe,journal,deadline=session.deadline,clock=session.clock)
        session.verify_current()
        session.command('kill','--signal',signal or 'SIGTERM',session.worker())
        session.command('wait',session.worker())
        report['observation'] = session.observe()
        report['logs'] = session.collect_logs()
        if probe_factory is None:
            probe.finalize(signal)
        if signal and docker_binary is not None:
            from module06_hosted_readers import signal_receipt
            captured = session.command('logs','--tail','200',session.worker())
            report['signal_receipt'] = signal_receipt(captured.stdout+'\n'+captured.stderr,
                                                       run=run_id,worker=session.worker()[:12],expected=signal)
        if report['observation']['exit_code'] not in (0,None):
            report['status'] = 'FAIL'
    except Exception as exc:
        from module06_evidence_collectors import ConflictingEvidence
        report['error'] = type(exc).__name__
        if type(exc).__name__ == 'BoundaryError':
            report['boundary'] = str(exc)
            report['cause_type'] = type(exc.__cause__).__name__
        if isinstance(exc,ConflictingEvidence):
            report['status'] = 'FAIL'
    finally:
        if session.owned is not None:
            try:
                session.deadline = time.monotonic()+30
                session.cleanup()
                report['cleanup'] = 'verified absent'
            except Exception as exc:
                report['cleanup'] = 'incomplete'
                report['cleanup_error'] = type(exc).__name__
        if 'probe' in locals() and hasattr(probe,'canonical_bundle'):
            from module06_scenario_verifiers import verify_collected
            from module06_evidence_collectors import CollectedEvidence, preserve
            from module06_first_trial import SCENARIOS as TRIAL_SCENARIOS
            report['verdicts'] = {}
            for number in ((8,) if signal else TRIAL_SCENARIOS[:-1]):
                try:
                    bundle = probe.canonical_bundle(number, report)
                    verdict = verify_collected(number,bundle)
                    if isinstance(bundle,CollectedEvidence):
                        preserve(directory.path/'canonical',number,bundle,verdict,
                                 opaque_fields=('log','value_hex','key_hex'))
                except Exception as exc:
                    from module06_evidence_collectors import ConflictingEvidence
                    verdict = 'FAIL' if isinstance(exc,ConflictingEvidence) else 'INCOMPLETE'
                report['verdicts'][number] = verdict
                if verdict == 'FAIL':
                    report['status'] = 'FAIL'
        directory.write('execution.json',report,'synthetic' if transport.offline_test_double else 'observed')
    return report

@dataclass(frozen=True)
class HostedApproval:
    context: str
    projects: tuple
    pins: dict


def load_approval(env):
    """Bind environment-protected review data to this exact dispatch."""
    from datetime import datetime, timezone
    from module06_action_adapter import SERVICES
    from module06_evidence_collectors import _parse

    raw = env.get('M6_APPROVAL_JSON','')
    if not 0 < len(raw) <= 16384:
        raise PermissionError('protected approval record unavailable')
    pins = _parse(raw.encode())
    targets = {
        'repository': env.get('GITHUB_REPOSITORY'),
        'revision': env.get('GITHUB_SHA'),
        'ref': env.get('GITHUB_REF'),
        'artifact_id': env.get('M6_ARTIFACT_ID'),
        'archive_sha256': env.get('M6_ARCHIVE_SHA256'),
        'reference': env.get('M6_APPROVAL_REFERENCE'),
    }
    if not isinstance(pins,dict) or any(not value or pins.get(key)!=value for key,value in targets.items()):
        raise PermissionError('dispatch does not match protected approval')
    if (env.get('GITHUB_ACTIONS')!='true' or env.get('GITHUB_EVENT_NAME')!='workflow_dispatch'
            or env.get('GITHUB_REF_PROTECTED')!='true' or env.get('RUNNER_OS')!='Linux'
            or not targets['ref'].startswith('refs/heads/')
            or env.get('GITHUB_WORKFLOW_REF') !=
            f"{targets['repository']}/.github/workflows/module6-hosted-acceptance.yml@{targets['ref']}"):
        raise PermissionError('unexpected hosted workflow identity')
    for key, pattern in {'revision':r'[a-f0-9]{40}', 'artifact_id':r'[1-9][0-9]*',
                         'archive_sha256':r'[a-f0-9]{64}', 'manifest_sha256':r'[a-f0-9]{64}',
                         'docker_sha256':r'[a-f0-9]{64}', 'context':r'pms-m6-[a-z0-9-]{1,48}',
                         'reference':r'[A-Za-z0-9._/-]{1,120}', 'artifact_run_id':r'[1-9][0-9]*',
                         'artifact_head_sha':r'[a-f0-9]{40}'}.items():
        if not re.fullmatch(pattern,str(pins.get(key,''))):
            raise PermissionError('invalid immutable approval pin')
    if pins.get('exclusive_runner') is not True or not re.fullmatch(
            r'unix:///[A-Za-z0-9_./-]+\.sock', str(pins.get('endpoint',''))):
        raise PermissionError('exclusive local Docker endpoint required')
    expires = datetime.fromisoformat(pins['expires_at'].replace('Z','+00:00'))
    if expires.tzinfo is None or expires <= datetime.now(timezone.utc):
        raise PermissionError('artifact approval expired')
    images = pins.get('images')
    if not isinstance(images,dict) or set(images)!=SERVICES or any(
            not re.fullmatch(r'sha256:[a-f0-9]{64}',str(v)) for v in images.values()):
        raise PermissionError('approved immutable images unavailable')
    run, attempt = env.get('GITHUB_RUN_ID',''), env.get('GITHUB_RUN_ATTEMPT','')
    if not re.fullmatch(r'[1-9][0-9]{0,19}',run) or not re.fullmatch(r'[1-9][0-9]{0,8}',attempt):
        raise PermissionError('run identity unavailable')
    return HostedApproval(pins['context'],tuple(f'pms-m6-{run}-{attempt}{n}' for n in (1,2,3)),pins)


def verify_artifact_metadata(path, approval):
    from datetime import datetime, timezone
    from module06_evidence_collectors import _parse
    with path.open('rb') as source:
        data = _parse(source.read(16385))
    pins = approval.pins
    if not isinstance(data,dict) or data.get('expired') is not False or (
            str(data.get('id')), data.get('digest')) != (pins['artifact_id'],'sha256:'+pins['archive_sha256']):
        raise PermissionError('artifact metadata differs from approval')
    run = data['workflow_run']
    expiry = datetime.fromisoformat(data['expires_at'].replace('Z','+00:00'))
    if (str(run['id'])!=pins['artifact_run_id'] or run['head_sha']!=pins['artifact_head_sha']
            or expiry.tzinfo is None or expiry<=datetime.now(timezone.utc)
            or type(data.get('size_in_bytes')) is not int or not 0<data['size_in_bytes']<=10_000_000):
        raise PermissionError('artifact issuer, expiry or size disagrees')


def verified_archive(archive, bundle, approval):
    """Extract only the ten approved files from the pinned archive."""
    from zipfile import ZipFile
    from module06_compose_guard import SCALERS, sha
    from module06_execution_infrastructure import validate_artifact_bundle_strict

    if archive.stat().st_size > 10_000_000 or sha(archive)!=approval.pins['archive_sha256']:
        raise ValueError('artifact archive digest or size disagrees')
    files = {'lstm_raw_20260626T082955Z.pt','scalers/preprocessing_manifest.json'}
    files |= {f'scalers/scaler_{fd}{suffix}' for fd in SCALERS for suffix in ('.pkl','_stats.json')}
    with ZipFile(archive) as package:
        entries = [entry for entry in package.infolist() if not entry.is_dir()]
        if (len(entries)!=len(files) or {e.filename for e in entries}!=files
                or any(e.file_size>5_000_000 or (e.external_attr>>16)&0o170000 == 0o120000 for e in entries)
                or sum(e.file_size for e in entries)>10_000_000):
            raise ValueError('unexpected artifact archive contents')
        bundle.mkdir()
        (bundle/'scalers').mkdir()
        for entry in entries:
            with package.open(entry) as source, (bundle/entry.filename).open('xb') as target:
                data = source.read(entry.file_size+1)
                if len(data)!=entry.file_size:
                    raise ValueError('artifact item exceeded archive bounds')
                target.write(data)
    model, scalers = validate_artifact_bundle_strict(bundle)
    if sha(scalers/'preprocessing_manifest.json') != approval.pins['manifest_sha256']:
        raise ValueError('manifest differs from owner pin')
    return model, scalers


def run_hosted(approval, env, *, archive, evidence, binary):
    """Prepare and execute three isolated projects after the public gate permits it."""
    from module06_compose_guard import sha
    from module06_evidence_collectors import _parse
    from module06_hosted_transport import LIVE_EXECUTION_ENABLED

    if not LIVE_EXECUTION_ENABLED:
        raise PermissionError('hosted execution authorization gate is closed')
    if approval != load_approval(env):
        raise PermissionError('hosted approval changed')
    repo = Path(__file__).resolve().parents[1]
    head = subprocess.run(['git','-C',str(repo),'rev-parse','HEAD'],check=True,
                          capture_output=True,text=True,timeout=5).stdout.strip()
    dirty = subprocess.run(['git','--no-optional-locks','-C',str(repo),'status','--porcelain','--untracked-files=all'],
                           check=True,capture_output=True,text=True,timeout=5).stdout
    if head != approval.pins['revision'] or dirty:
        raise PermissionError('checkout is not the clean approved revision')
    binary = Path(binary).resolve(strict=True)
    if sha(binary) != approval.pins['docker_sha256']:
        raise PermissionError('Docker executable digest mismatch')
    runner_temp = Path(env['RUNNER_TEMP']).resolve(strict=True)
    archive, evidence = archive.resolve(strict=True), evidence.resolve()
    if any(not p.is_relative_to(runner_temp) or p.is_relative_to(repo) for p in (archive,evidence)):
        raise PermissionError('artifact and evidence must be outside checkout in runner temp')
    model, scalers = verified_archive(archive,evidence.parent/'module06-bundle',approval)
    evidence.mkdir()
    docker_env = {k:env[k] for k in ('PATH','HOME','DOCKER_CONFIG') if k in env}
    docker = DockerExecutable(binary,context=approval.context,environment=docker_env)
    prefix = ['docker','--context',approval.context]

    def read_control(*args):
        result = docker([*prefix,*args],timeout=15,max_bytes=100_000)
        if result.exit_code!=0 or result.timed_out or result.error:
            raise RuntimeError('hosted preflight command unavailable')
        return _parse(result.stdout.encode())

    endpoint = read_control('context','inspect',approval.context)
    if (not isinstance(endpoint,list) or len(endpoint)!=1 or endpoint[0]['Name']!=approval.context
            or endpoint[0]['Endpoints']['docker']['Host']!=approval.pins['endpoint']):
        raise PermissionError('Docker context endpoint differs from approval')
    info = read_control('info','--format','{{json .}}')
    memline = next(line for line in Path('/proc/meminfo').read_text().splitlines()
                   if line.startswith('MemAvailable:'))
    free = lambda path: shutil.disk_usage(path).free
    if (info['OSType']!='linux' or info['NCPU']<4 or info['MemTotal']<12*1024**3
            or int(memline.split()[1])*1024<12*1024**3 or free(evidence)<35*1024**3
            or free(info['DockerRootDir'])<25*1024**3 or info['ContainersRunning']):
        raise RuntimeError('dedicated runner does not meet approved preflight')
    image_volumes = {}
    for image in sorted(set(approval.pins['images'].values())):
        details = read_control('image','inspect',image)
        if len(details)!=1 or details[0]['Id']!=image:
            raise PermissionError('approved local image unavailable')
        image_volumes[image] = set(details[0]['Config'].get('Volumes') or {})

    for project,signal in zip(approval.projects,(None,'SIGTERM','SIGINT')):
        group = project.replace('pms-m6-','m6-acceptance-',1)
        rendering = DockerExecutable(binary,context=approval.context,environment=dict(
            docker_env,M6_MODEL_PATH=str(model),M6_SCALER_DIR=str(scalers),M6_GROUP=group))
        rendered = rendering([*prefix,'compose','--env-file','/dev/null','-p',project,'-f',
                              str(repo/'docker-compose.module6-verification.yml'),'config','--format','json'],
                             timeout=15,max_bytes=100_000)
        if rendered.exit_code!=0 or rendered.timed_out or rendered.error:
            raise RuntimeError('Compose render unavailable')
        config = _parse(rendered.stdout.encode())
        from module06_compose_guard import validate_config
        validate_config(config,project,group,model,scalers,repo)
        for service,image in approval.pins['images'].items():
            mounted = {mount['target'] for mount in config['services'][service].get('volumes',[])}
            if not image_volumes[image] <= mounted:
                raise PermissionError('approved image would introduce anonymous volumes')
        report = run_injected_prefix(
            authorization=lambda rev,ctx,p,b: (rev==approval.pins['revision'] and ctx==approval.context
                                               and p in approval.projects and Path(b)==model.parent),
            revision=head,project=project,run_id=project,context=approval.context,
            config=config,bundle=model.parent,repo=repo,
            images=approval.pins['images'],executor=execute_limited_process,probe_factory=None,
            evidence_root=evidence,preflight=lambda:None,docker_binary=binary,
            environment=docker_env,signal=signal,approval=approval)
        required = {8} if signal else {1,2,3,5,6,7}
        if (report['cleanup'] != 'verified absent' or report['status']=='FAIL' or 'error' in report
                or set(report.get('verdicts',{})) != required):
            return 1
    # Offline canonical policy cannot establish real PASS; evidence is reviewed separately.
    return 2


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--check-approval', action='store_true')
    parser.add_argument('--artifact-metadata', type=Path)
    parser.add_argument('--archive', type=Path)
    parser.add_argument('--evidence', type=Path)
    parser.add_argument('--docker-binary', type=Path)
    args = parser.parse_args(argv)
    from module06_hosted_transport import LIVE_EXECUTION_ENABLED
    if not LIVE_EXECUTION_ENABLED:
        parser.exit(2, 'INCOMPLETE: hosted execution authorization gate is closed\n')
    try:
        approval = load_approval(os.environ)
        if args.check_approval:
            if args.artifact_metadata:
                verify_artifact_metadata(args.artifact_metadata,approval)
            return 0
        if not args.execute or not all((args.archive,args.evidence,args.docker_binary,args.artifact_metadata)):
            parser.error('approved execution paths and artifact metadata required')
        verify_artifact_metadata(args.artifact_metadata,approval)
        return run_hosted(approval,os.environ,archive=args.archive,evidence=args.evidence,binary=args.docker_binary)
    except Exception as exc:
        # Approval records, command diagnostics and artifact paths may contain private data.
        parser.exit(2,f'INCOMPLETE: hosted trial blocked ({type(exc).__name__})\n')


if __name__ == '__main__':
    raise SystemExit(main())
