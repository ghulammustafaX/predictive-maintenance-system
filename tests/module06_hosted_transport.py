"""Restricted command transport for fixture and separately approved hosted runs."""
import json
import re
from dataclasses import replace

from module06_action_adapter import ID, LABEL, SERVICES, BoundaryError, require

LIVE_EXECUTION_ENABLED = False


# The lifecycle must independently validate ownership before populating these targets.
class HostedTransport:
    offline_test_double = True

    def __init__(self, *, context, approved_context, project, fixture_executor, approval=None):
        require(context == approved_context and context != 'default'
                and re.fullmatch(r'pms-m6-[a-z0-9-]{1,48}', context), 'unapproved context')
        require(re.fullmatch(r'pms-m6-[0-9]+-[0-9]+', project), 'invalid project')
        self.offline_test_double = getattr(fixture_executor, 'offline_test_double', False) is True
        self.approval = approval
        require(self.offline_test_double or self.authorized_for(project, context), 'live execution disabled')
        self.context, self.project, self.executor = context, project, fixture_executor

    def authorized_for(self, project, context):
        from module06_hosted_entry import HostedApproval
        return (LIVE_EXECUTION_ENABLED and type(self.approval) is HostedApproval
                and self.approval.context == context and project in self.approval.projects)

    def simulate(self, request):
        from module06_execution_infrastructure import ProcessResult

        require(self.offline_test_double or self.authorized_for(self.project,self.context), 'live execution disabled')
        require(request.argv[0] == 'docker' and 0 < request.timeout <= 30
                and 0 < request.max_bytes <= 100_000, 'invalid command bounds')
        args = request.argv[1:]
        require(self.allowed(args, request.stdin), 'command outside first-trial interface')
        result = self.executor(['docker', '--context', self.context, *args],
                               timeout=request.timeout, max_bytes=request.max_bytes,
                               stdin=request.stdin.encode() if request.stdin is not None else None)
        require(isinstance(result, ProcessResult), 'missing process result')
        if result.error or result.timed_out or any(len(s.encode()) > request.max_bytes for s in (result.stdout,result.stderr)):
            return ProcessResult(result.exit_code, '', '', True, 'unconfirmed', 'bounded observation unavailable')
        # Stdout is consumed in memory by the lifecycle parser. Never preserve arbitrary stderr.
        return result if args[:1] == ('logs',) else replace(result, stderr='')

    def allowed(self, args, stdin):
        project = self.project
        volumes = {project+'_'+suffix for suffix in ('checkpoint','influx-data','influx-config')}
        full_id = lambda value: re.fullmatch(ID, value) is not None
        containers = {f'{project}-{service}-1' for service in SERVICES}
        if args[:1] == ('compose',):
            if stdin is None or len(stdin.encode()) > 100_000 or args[:5] != ('compose','-p',project,'-f','-'):
                return False
            try:
                config = json.loads(stdin)
                if config['name'] != project or set(config['services']) != SERVICES:
                    return False
            except (TypeError, ValueError, KeyError):
                return False
            return args[5:] in (('create','--no-build','--pull','never','probe'),
                                ('start','zookeeper','kafka','influx','topic-init','worker'))
        if args[:2] == ('exec','-i'):
            return (len(args)==5 and full_id(args[2])
                    and args[3:] == ('python','/app/tests/module06_network_probe.py')
                    and stdin is not None and len(stdin.encode())<=16384)
        if stdin is not None:
            return False
        for prefix, template in [(('ps','-a','--no-trunc'),'{{.Names}}'),
                                 (('network','ls','--no-trunc'),'{{.Name}}'),
                                 (('volume','ls'),'{{.Name}}')]:
            if args == prefix+('--format',template) or args == prefix+(
                    '--filter','label='+LABEL+'project='+project,'--format',template):
                return True
        if len(args)==7 and args[:4]==('ps','-a','--no-trunc','--filter'):
            return args[4].removeprefix('volume=') in volumes and args[4].startswith('volume=') and args[5:]==('--format','{{.ID}}')
        if len(args)==3 and args[1]=='inspect':
            # Project-labelled unexpected names can be rejected without reading their inspect payload.
            return args[2] in {'container':containers, 'volume':volumes, 'network':{project+'_default'}}.get(args[0],set())
        if len(args)==3 and args[:2]==('volume','rm'):
            return args[2] in volumes
        if len(args)==3 and args[:2]==('network','rm'):
            return full_id(args[2])
        if len(args)==4:
            if args[:3] in (('container','rm','-f'), ('logs','--tail','200')):
                return full_id(args[3])
            if args[:2]==('kill','--signal'):
                return args[2] in ('SIGTERM','SIGINT') and full_id(args[3])
        if len(args)==2 and args[0] in ('start','wait'):
            return full_id(args[1])
        if args[:1]==('exec',) and len(args)>4 and full_id(args[1]) and args[2:4]==('sha256sum','--'):
            from module06_action_adapter import MODEL, SCALERS
            paths = {MODEL, '/scalers/preprocessing_manifest.json'}
            paths |= {f'/scalers/scaler_{fd}{suffix}' for fd in SCALERS for suffix in ('.pkl','_stats.json')}
            return len(args[4:])==len(paths) and set(args[4:])==paths
        return False
