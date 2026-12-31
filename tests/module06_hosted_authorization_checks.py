"""Narrow regression for the disabled hosted invocation and immutable inputs."""
import json
import sys
from datetime import datetime, timedelta, timezone

import pytest

from module06_action_adapter import SERVICES, BoundaryError, Command
from module06_execution_infrastructure import ProcessResult
from module06_hosted_entry import DockerExecutable, load_approval, main, verify_artifact_metadata
from module06_hosted_transport import HostedTransport


@pytest.fixture
def approved():
    stamp = (datetime.now(timezone.utc)+timedelta(days=1)).isoformat()
    repo, ref = 'owner/repo', 'refs/heads/reviewed'
    pins = dict(repository=repo,ref=ref,revision='a'*40,artifact_id='123',
                archive_sha256='b'*64,manifest_sha256='c'*64,docker_sha256='d'*64,
                reference='review-1',artifact_run_id='456',artifact_head_sha='e'*40,
                context='pms-m6-trial',endpoint='unix:///var/run/docker.sock',
                exclusive_runner=True,expires_at=stamp,images=dict.fromkeys(SERVICES,'sha256:'+'f'*64))
    env = dict(M6_APPROVAL_JSON=json.dumps(pins), GITHUB_REPOSITORY=repo,GITHUB_SHA=pins['revision'],
               GITHUB_REF=ref,M6_ARTIFACT_ID='123',M6_ARCHIVE_SHA256=pins['archive_sha256'],
               M6_APPROVAL_REFERENCE='review-1',GITHUB_ACTIONS='true',GITHUB_EVENT_NAME='workflow_dispatch',
               GITHUB_REF_PROTECTED='true',RUNNER_OS='Linux',GITHUB_RUN_ID='234',GITHUB_RUN_ATTEMPT='2',
               GITHUB_WORKFLOW_REF=f'{repo}/.github/workflows/module6-hosted-acceptance.yml@{ref}')
    return env,pins


def test_real_backend_requires_gate_and_exact_project(approved, monkeypatch):
    env,_ = approved
    approval = load_approval(env)
    calls=[]
    def process(argv, **kwargs):
        calls.append(argv[1:])
        return ProcessResult(0,'','',False,'none')
    docker=DockerExecutable(sys.executable,context=approval.context,environment={},process=process)
    assert docker.offline_test_double is False
    project=approval.projects[0]
    def transport(p=project):
        return HostedTransport(context=approval.context,approved_context=approval.context,
                               project=p,fixture_executor=docker,approval=approval)
    with pytest.raises(BoundaryError):
        transport()
    assert not calls
    monkeypatch.setattr('module06_hosted_transport.LIVE_EXECUTION_ENABLED',True)
    with pytest.raises(BoundaryError):
        transport('pms-m6-1-1')
    wired=transport()
    request=Command(('docker','ps','-a','--no-trunc','--format','{{.Names}}'),5,1000)
    wired.simulate(request)
    assert calls==[['--context',approval.context,'ps','-a','--no-trunc','--format','{{.Names}}']]
    with pytest.raises(BoundaryError):
        wired.simulate(Command(('docker','system','prune'),5,1000))
    monkeypatch.setattr('module06_hosted_transport.LIVE_EXECUTION_ENABLED',False)
    with pytest.raises(BoundaryError):
        wired.simulate(request)


@pytest.mark.parametrize('field', ['GITHUB_SHA','M6_ARTIFACT_ID','GITHUB_REF_PROTECTED','GITHUB_EVENT_NAME'])
def test_dispatch_binding(approved,field):
    env,_=approved
    assert len(set(load_approval(env).projects))==3
    with pytest.raises(PermissionError):
        load_approval(dict(env,**{field:'unapproved'}))


def test_metadata_is_bound_to_publisher_and_digest(approved,tmp_path):
    env,pins=approved
    approval=load_approval(env)
    metadata=dict(id=123,digest='sha256:'+pins['archive_sha256'],expired=False,
                  workflow_run=dict(id=456,head_sha=pins['artifact_head_sha']),
                  expires_at=pins['expires_at'],size_in_bytes=1000)
    path=tmp_path/'metadata.json'
    path.write_text(json.dumps(metadata))
    verify_artifact_metadata(path,approval)
    metadata['workflow_run']['id']=1
    path.write_text(json.dumps(metadata))
    with pytest.raises(PermissionError):
        verify_artifact_metadata(path,approval)


def test_cli_denies_before_loading_config(monkeypatch):
    def unexpected(*a):
        pytest.fail('approval loader reached with gate closed')
    monkeypatch.setattr('module06_hosted_entry.load_approval',unexpected)
    with pytest.raises(SystemExit) as result:
        main(['--execute'])
    assert result.value.code==2
