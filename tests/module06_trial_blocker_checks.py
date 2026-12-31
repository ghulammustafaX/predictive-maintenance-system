import json
from types import SimpleNamespace

import pytest

from module06_action_adapter import BoundaryError, Command
from module06_evidence_collectors import ConflictingEvidence, IncompleteEvidence
from module06_execution_infrastructure import ProcessResult
from module06_first_trial import PhaseJournal, position_observation, verify_shutdown
from module06_hosted_transport import HostedTransport


@pytest.mark.parametrize('case', ['ok','context','unexpected','timeout','truncated','failed','cleanup','broad'])
def test_transport(case):
    calls = []
    def subprocess_double(argv, **options):
        calls.append((argv,options))
        return ProcessResult(1 if case in ('failed','cleanup') else 0,
                             'x'*101 if case=='truncated' else '{}',
                             'secret',case=='timeout','none')
    subprocess_double.offline_test_double = True
    project = 'pms-m6-2-7'
    if case=='context':
        with pytest.raises(BoundaryError):
            HostedTransport(context='default',approved_context='pms-m6-runner',project=project,
                            fixture_executor=subprocess_double)
    else:
        transport=HostedTransport(context='pms-m6-runner',approved_context='pms-m6-runner',project=project,
                                  fixture_executor=subprocess_double)
        args=('volume','inspect',project+'_checkpoint')
        if case in ('unexpected','broad'):
            args=('volume','inspect','other') if case=='unexpected' else ('system','prune')
            with pytest.raises(BoundaryError):
                transport.simulate(Command(('docker',*args),1,100))
        else:
            if case=='cleanup':
                args=('volume','rm',project+'_checkpoint')
            result=transport.simulate(Command(('docker',*args),1,100))
            assert calls[0][0]==['docker','--context','pms-m6-runner',*args]
            assert result.timed_out == (case in ('timeout','truncated'))
            assert result.exit_code == int(case in ('failed','cleanup'))
            assert not result.stderr
    assert bool(calls) == (case not in ('context','unexpected','broad'))


@pytest.mark.parametrize('case', ['missing','uncommitted','wrong','ok'])
def test_position(case):
    worker=dict(assignment=[['m6-test-input',0]], position=0)
    broker=dict(committed=None,begin=0,end=0)
    if case=='uncommitted':
        broker.pop('committed')
    if case=='missing':
        worker.pop('assignment')
    if case=='wrong':
        worker['position']=1
    if case=='ok':
        assert position_observation(worker,broker,{'offset':None})['committed'] is None
    else:
        with pytest.raises(ConflictingEvidence if case=='wrong' else IncompleteEvidence):
            position_observation(worker,broker,{'offset':None})


def test_shared_phase_rejects_reuse(tmp_path):
    artifacts={'model':'1'*64}
    journal=PhaseJournal(tmp_path,'trial',artifacts)
    def snapshot(phase,scenario,boundary,source_ids):
        identity=dict(phase=phase,scenario=scenario,run='trial',boundary=boundary)
        return dict(**identity, artifacts=artifacts, collected_at='2026-01-01T00:00:00Z', sources={
            k:dict(**identity,source=k,receipt=v,payload={}) for k,v in source_ids.items()})
    startup=snapshot('startup',1,0,{'broker':'b','worker':'w','sqlite':'s'})
    journal.capture(startup)
    with pytest.raises(ConflictingEvidence):
        journal.capture(startup)
    with pytest.raises(ConflictingEvidence):
        journal.capture(snapshot('warmup',2,29,{'kafka':'b','sqlite':'new'}))
    journal.capture(snapshot('warmup',2,29,{'kafka':'k2','sqlite':'s2'}))
    assert json.loads((journal.path/'01-startup.json').read_text())['authenticity']=='unverified'


@pytest.mark.parametrize('signal', ['SIGINT','SIGTERM'])
def test_shutdown_requires_signal_and_cleanup(signal):
    evidence=dict(signal=signal,signal_elapsed=0.1,exit_code=0,checkpoint=0,committed=1,
                  kafka=[],influx=[],cleanup='verified absent')
    assert verify_shutdown(dict(evidence,signal=None),signal,1)=='INCOMPLETE'
    assert verify_shutdown(dict(evidence,cleanup='unknown'),signal,1)=='INCOMPLETE'
    assert verify_shutdown(dict(evidence,cleanup='failed'),signal,1)=='FAIL'
    assert verify_shutdown(evidence,signal,1)=='INCOMPLETE'


def test_workflow_still_denies_execution():
    from pathlib import Path
    import yaml
    path=Path(__file__).resolve().parents[1]/'.github/workflows/module6-hosted-acceptance.yml'
    data=yaml.load(path.read_bytes(),Loader=yaml.BaseLoader)
    assert data['permissions']=={} and set(data['on'])=={'workflow_dispatch'}
    job=data['jobs']['authorization-check']
    assert 'github.ref_protected' in job['if'] and 'inputs.reviewed_sha' in job['if']
    assert 'exit 2' in job['steps'][0]['run']
    assert job['steps'][1]['if'] == '${{ false }}'
    assert job['steps'][1]['run'] == 'python tests/module06_hosted_entry.py --execute'


def test_prefix_persists_barriers_before_subsequent_publish():
    from module06_first_trial import PHASES, collect_prefix
    events=[]
    class Probe:
        def publish(self, first, last, *, timeout):
            events.append(('publish', first, last))
        def observe(self, phase, scenario, boundary, *, timeout):
            assert timeout == 10
            return phase
    collect_prefix(Probe(), SimpleNamespace(capture=events.append),deadline=20,clock=lambda:0)
    assert events == ['startup',('publish',1,29),'warmup',('publish',30,30),
                      *[phase for phase,_,_ in PHASES[2:]]]


def test_unapproved_artifact_cannot_enter_phase_journal(tmp_path):
    with pytest.raises(ValueError):
        PhaseJournal(tmp_path,'trial',{'model':'unapproved'})
    assert not list(tmp_path.iterdir())
