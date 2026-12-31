"""V1 acceptance catalog and fail-closed offline planning helpers.

This module does not start Docker. Actual broker execution is intentionally
unavailable until a reviewed runner can collect and validate all evidence.
"""
import argparse
import json
import re
import subprocess
from pathlib import Path
from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class Scenario:
    number: int
    name: str
    preconditions: str
    setup: str
    execution: str
    expected: str
    evidence: tuple[str, ...]
    timeout_seconds: int = 120


COMMON = ('project', 'group', 'commit', 'input_offsets', 'checkpoint',
          'committed_offset', 'kafka_outputs', 'influx_observation', 'worker_exit', 'cleanup')


def scenario(number, name, preconditions, setup, execution, expected, extra=(), timeout=120):
    return Scenario(number, name, preconditions, setup, execution, expected, COMMON + tuple(extra), timeout)


SCENARIOS = (
    scenario(1, 'fresh_startup', 'empty isolated topic and no committed offset', 'fresh project and group', 'observe assignment and position before sending offset zero', 'first accepted record is offset zero', ('initial_position',)),
    scenario(2, 'cycles_1_to_29', 'verified fresh startup', 'publish first 29 consecutive cycles', 'observe no output and snapshot', 'checkpoint 28 and committed next 29', ('window',)),
    scenario(3, 'cycle_30', 'verified 29-cycle prefix', 'publish cycle 30', 'compare direct inference and both sinks', 'one valid prediction, checkpoint 29 and next 30', ('direct_inference', 'window')),
    scenario(4, 'consecutive_predictions', 'verified cycle 30', 'publish cycles 31 and 32', 'compare predictions and source timestamps', 'correct outputs and rolling windows', ('direct_inference', 'window')),
    scenario(5, 'prediction_identity', 'verified cycle 30 output', 'capture Kafka message and input identity', 'compute ID independently', 'message key and payload ID match', ('prediction_id',)),
    scenario(6, 'influx_persistence', 'verified prediction', 'query isolated test bucket', 'compare fields, tags and timestamp', 'Influx point matches prediction', ('point',)),
    scenario(7, 'checkpoint_offsets', 'verified input prefix', 'open checkpoint read-only', 'compare stored offset and group commit', 'checkpoint C and committed next C+1', ('window',)),
    scenario(8, 'clean_shutdown', 'worker processing valid prefix', 'send signal to isolated worker', 'wait boundedly for actual exit', 'zero exit with no processing or cleanup error', ('worker_logs',), 150),
    scenario(9, 'restart', 'clean shutdown and verified checkpoint', 'reuse only same isolated project and group', 'verify ownership then restart', 'continue from matching checkpoint under V1 contract', ('restart_exit', 'window'), 180),
    scenario(10, 'malformed_features', 'verified valid prefix', 'separate fresh project per invalid value', 'publish malformed feature record', 'fail stop with no invalid output or checkpoint/offset advance', ('worker_logs',)),
    scenario(11, 'invalid_model_output', 'verified valid prefix and approved test-only stub', 'separate project and process-local fault', 'inject invalid model outputs', 'fail stop without invalid output or offset advance', ('worker_logs',)),
    scenario(12, 'duplicate_out_of_order', 'verified valid prefix', 'publish duplicate and older cycles', 'observe window, outputs and offset', 'skip prediction but checkpoint and commit input', ('window',)),
    scenario(13, 'cycle_gap', 'verified active window', 'publish a cycle gap', 'observe reset and new warm-up', 'reset window and commit accepted input', ('window',)),
    scenario(14, 'first_record_missing_commit', 'separate isolated crash project', 'persist first checkpoint before commit', 'restart and observe reconciliation', 'explicit rejection is safety pass, idle timeout incomplete', ('restart_exit', 'worker_logs'), 180),
    scenario(15, 'replay_duplicates', 'separate isolated crash project', 'interrupt after output before checkpoint', 'restart and inspect repeated output', 'no silent loss; identical IDs may be duplicated', ('restart_exit', 'prediction_id'), 180),
)


def classify(evidence, checks):
    """Never report PASS until a reviewed, scenario-specific verifier exists."""
    if any(evidence.get(k) is None for k in COMMON) or not checks:
        return 'INCOMPLETE'
    if any(value is False for value in checks.values()):
        return 'FAIL'
    if any(value is not True for value in checks.values()):
        return 'INCOMPLETE'
    return 'INCOMPLETE'


def resource_preflight(cpu, available_ram, free_disk):
    if cpu < 2 or available_ram < 4 * 1024**3 or free_disk < 10 * 1024**3:
        raise ValueError('insufficient isolated test resources')


def validate_operator_artifacts(artifact_dir):
    """Check a supplied bundle using the existing pinned artifact guard."""
    from module06_compose_guard import validate_artifacts
    root = Path(artifact_dir).resolve(strict=True)
    if not root.is_dir():
        raise ValueError('artifact directory required')
    model = root / 'lstm_raw_20260626T082955Z.pt'
    scalers = root / 'scalers'
    validate_artifacts(model, scalers)
    return model, scalers


def bounded_command(args, timeout=15):
    if not isinstance(args, list) or not args or timeout <= 0 or timeout > 180:
        raise ValueError('invalid bounded command')
    return subprocess.run(args, check=True, capture_output=True, text=True, timeout=timeout, shell=False)


def validate_continuation(project, resources):
    """Validate supplied inventory; caller must obtain a complete fresh snapshot.

    This helper does not inspect Docker or authorize startup/cleanup.
    """
    if not re.fullmatch(r'pms-m6-[0-9]+-[0-9]+', project):
        raise ValueError('invalid project')
    if not isinstance(resources, dict) or set(resources) != {'containers', 'volumes', 'networks'}:
        raise ValueError('incomplete inventory')
    expected_volumes = {f'{project}_{name}' for name in ('checkpoint', 'influx-data', 'influx-config')}
    expected_networks = {f'{project}_default'}
    expected_services = {'zookeeper', 'kafka', 'topic-init', 'influx', 'worker', 'probe'}
    def check(item, kind):
        if not isinstance(item, dict) or item.get('project') != project or not item.get('name'):
            raise ValueError(f'foreign or unlabeled {kind}')
    for kind in resources:
        if not isinstance(resources[kind], list): raise ValueError('invalid inventory')
        for item in resources[kind]: check(item, kind)
    if {x['name'] for x in resources['volumes']} != expected_volumes or len(resources['volumes']) != 3:
        raise ValueError('unexpected volumes')
    if {x['name'] for x in resources['networks']} != expected_networks or len(resources['networks']) != 1:
        raise ValueError('unexpected networks')
    services = [x.get('service') for x in resources['containers']]
    if set(services) != expected_services or len(services) != len(expected_services):
        raise ValueError('unexpected containers')
    for item in resources['containers']:
        if not item['name'].startswith(project + '-') and not item['name'].startswith(project + '_'):
            raise ValueError('unexpected container name')
    return True


def validate_mock_preconditions(config, project, group, model, scalers, repo, inventory, resources):
    """Validate supplied test snapshots; does not inspect Docker or start services."""
    from module06_compose_guard import validate_config
    validate_config(config, project, group, model, scalers, repo)
    if not isinstance(inventory, dict) or set(inventory) != {'containers', 'volumes', 'networks'}:
        raise ValueError('incomplete Docker inventory')
    for items in inventory.values():
        if not isinstance(items, list): raise ValueError('invalid Docker inventory')
        for item in items:
            if not isinstance(item, dict) or not isinstance(item.get('name'), str):
                raise ValueError('invalid resource')
            name = item['name']
            if item.get('project') == project or name == project or name.startswith((project + '-', project + '_')):
                raise ValueError('existing project resource')
    if not isinstance(resources, dict) or set(resources) != {'cpu', 'available_ram', 'free_disk'}:
        raise ValueError('missing resource preflight')
    resource_preflight(resources['cpu'], resources['available_ram'], resources['free_disk'])
    return True


# Offline simulation only. No Docker adapter or service action is enabled.
STAGES = ('PRECHECK', 'VALIDATE', 'PREPARE', 'EXECUTE', 'OBSERVE', 'VERIFY', 'COLLECT_EVIDENCE', 'CLEANUP')
STAGE_TIMEOUTS = {'PRECHECK':15, 'VALIDATE':30, 'PREPARE':120, 'EXECUTE':180,
                  'OBSERVE':90, 'VERIFY':30, 'COLLECT_EVIDENCE':30, 'CLEANUP':30}


def scenario_expectations(number):
    """Test plans only; sequence inputs and expectations are not broker evidence."""
    plans = {
        1: {'cycles':[1], 'initial_position':0, 'checkpoint_offset':0, 'committed_offset':1, 'outputs':0, 'exit':0},
        2: {'cycles':list(range(1,30)), 'checkpoint_offset':28, 'committed_offset':29, 'outputs':0, 'exit':0},
        3: {'cycles':list(range(1,31)), 'checkpoint_offset':29, 'committed_offset':30, 'outputs':1, 'exit':0},
        4: {'cycles':list(range(1,33)), 'checkpoint_offset':31, 'committed_offset':32, 'outputs':3, 'exit':0},
        5: {'cycles':list(range(1,31)), 'checkpoint_offset':29, 'committed_offset':30, 'outputs':1, 'exit':0},
        6: {'cycles':list(range(1,31)), 'checkpoint_offset':29, 'committed_offset':30, 'outputs':1, 'exit':0},
        7: {'cycles':list(range(1,31)), 'checkpoint_offset':29, 'committed_offset':30, 'outputs':1, 'exit':0},
        8: {'cycles':[1], 'checkpoint_offset':0, 'committed_offset':1, 'outputs':0, 'exit':0},
        9: {'cycles':list(range(1,32)), 'checkpoint_offset':30, 'committed_offset':31, 'outputs':2, 'exit':0},
        10: {'cycles':[1,2], 'checkpoint_offset':0, 'committed_offset':1, 'outputs':0, 'exit':'nonzero'},
        11: {'cycles':list(range(1,31)), 'checkpoint_offset':28, 'committed_offset':29, 'outputs':0, 'exit':'nonzero'},
        12: {'cycles':[1,1], 'checkpoint_offset':1, 'committed_offset':2, 'outputs':0, 'exit':0},
        13: {'cycles':[1,3], 'checkpoint_offset':1, 'committed_offset':2, 'outputs':0, 'exit':0},
        14: {'cycles':[1], 'checkpoint_offset':0, 'committed_offset':None, 'outputs':0, 'exit':'nonzero'},
        15: {'cycles':list(range(1,31)), 'checkpoint_offset':28, 'committed_offset':29, 'outputs':'at_least_one', 'exit':'nonzero'},
    }
    if type(number) is not int or number not in plans:
        raise ValueError('unknown scenario')
    return plans[number]


class DisabledDockerAdapter:
    """A real Docker adapter is not authorized or implemented in this phase."""
    def run_stage(self, stage, scenario, timeout):
        raise RuntimeError('real Docker execution is disabled')


def verify_simulated_observations(number, evidence):
    """Check a small mock evidence schema, never real-broker acceptance."""
    plan = scenario_expectations(number)
    required = ('worker_logs', 'container_inspection', 'checkpoint', 'kafka_offsets',
                'influx', 'verification', 'cleanup')
    if not isinstance(evidence, dict) or any(evidence.get(k) is None for k in required):
        return 'INCOMPLETE'
    checkpoint, offsets = evidence['checkpoint'], evidence['kafka_offsets']
    inspection, verify, cleanup = evidence['container_inspection'], evidence['verification'], evidence['cleanup']
    if not all(isinstance(item, dict) for item in (checkpoint, offsets, inspection, verify, cleanup)):
        return 'INCOMPLETE'
    if any(k not in obj for obj, k in ((checkpoint, 'offset'), (offsets, 'committed'),
                                       (inspection, 'exit_code'), (verify, 'cycles'),
                                       (verify, 'outputs'), (cleanup, 'owned'))):
        return 'INCOMPLETE'
    status = inspection['exit_code']
    if type(status) is not int:
        return 'INCOMPLETE'
    if plan['exit'] == 'nonzero':
        correct_exit = status != 0
    else:
        correct_exit = status == plan['exit']
    count = verify['outputs']
    if type(count) is not int or count < 0:
        return 'INCOMPLETE'
    correct_outputs = count >= 1 if plan['outputs'] == 'at_least_one' else count == plan['outputs']
    if (checkpoint['offset'] != plan['checkpoint_offset'] or offsets['committed'] != plan['committed_offset']
            or verify['cycles'] != plan['cycles'] or not correct_outputs or not correct_exit or cleanup['owned'] is not True):
        return 'FAIL'
    if number == 1 and verify.get('initial_position') != 0:
        return 'INCOMPLETE'
    if number in (3, 4, 5, 6, 7, 9, 15) and verify.get('scenario_details_verified') is not True:
        return 'INCOMPLETE'
    return 'PASS'


def simulate_lifecycle(number, adapter, evidence_root):
    """Exercise stage transitions with an explicitly marked in-memory test double.

    Returns simulated results only; it never claims real integration acceptance.
    Test adapters must enforce their own call timeouts; no real I/O adapter is accepted.
    """
    plan = scenario_expectations(number)
    if getattr(adapter, 'offline_test_double', False) is not True:
        raise ValueError('only offline test doubles are supported')
    root = Path(evidence_root)
    root.mkdir(parents=True, exist_ok=True)
    directory = root / f'scenario-{number:02d}'
    directory.mkdir(exist_ok=False)
    result = {'scenario':number, 'mode':'offline-simulation', 'status':'INCOMPLETE',
              'plan':plan, 'stages':{}, 'simulation_status':'INCOMPLETE'}
    (directory / 'scenario.json').write_text(json.dumps(result, indent=2), encoding='utf-8')
    executed = False
    failed = False
    for stage in STAGES:
        if failed and stage not in ('COLLECT_EVIDENCE', 'CLEANUP'):
            result['stages'][stage] = {'status':'INCOMPLETE', 'reason':'prior stage failed'}
            continue
        try:
            observation = adapter.run_stage(stage, number, STAGE_TIMEOUTS[stage])
            if not isinstance(observation, dict) or observation.get('status') not in ('PASS', 'FAIL', 'INCOMPLETE'):
                raise ValueError('missing structured stage result')
            result['stages'][stage] = observation
            if stage == 'EXECUTE': executed = True
            if observation['status'] != 'PASS': failed = True
        except (Exception, TimeoutError) as exc:
            result['stages'][stage] = {'status':'INCOMPLETE', 'reason':type(exc).__name__}
            failed = True
    # Mock success is not evidence about a broker, nor does command exit establish acceptance.
    simulated = verify_simulated_observations(number, getattr(adapter, 'evidence', {}))
    result['simulation_status'] = simulated if executed and not failed else 'INCOMPLETE'
    for filename, key in (('worker.log','worker_logs'), ('container_inspection.json','container_inspection'),
                          ('checkpoint.json','checkpoint'), ('kafka_offsets.json','kafka_offsets'),
                          ('influx.json','influx'), ('verification.json','verification'), ('cleanup.json','cleanup')):
        # These files contain only data supplied by an offline test double.
        value = getattr(adapter, 'evidence', {}).get(key)
        (directory / filename).write_text(json.dumps(value, indent=2), encoding='utf-8')
    (directory / 'scenario.json').write_text(json.dumps(result, indent=2), encoding='utf-8')
    return result


def run_offline_lifecycle(number, adapter, dependencies, evidence_root):
    """Exercise connected components with injected offline doubles only.

    This is not a capability boundary against malicious Python callers. The CLI
    never invokes it or enables real Docker. Callers must supply redacted data.
    """
    from module06_execution_infrastructure import EvidenceDirectory
    from module06_scenario_verifiers import verify_collected
    from module06_evidence_collectors import CollectedEvidence, preserve
    scenario_expectations(number)
    if getattr(adapter, 'offline_test_double', False) is not True:
        raise ValueError('only offline test adapters are supported')
    if not isinstance(dependencies, dict) or set(dependencies) != {'process', 'docker', 'artifacts'}:
        raise ValueError('missing injected components')
    directory = EvidenceDirectory(evidence_root, number)
    stages, failed = {}, False
    data = {}
    for stage in STAGES:
        if failed and stage not in ('COLLECT_EVIDENCE', 'CLEANUP'):
            stages[stage] = {'status':'INCOMPLETE', 'reason':'prior stage'}
            continue
        try:
            if stage == 'PRECHECK':
                dependencies['docker'].availability()
            if stage == 'VALIDATE':
                dependencies['artifacts']()
            result = adapter.run_stage(stage, number, STAGE_TIMEOUTS[stage], dependencies)
            if not isinstance(result, dict) or result.get('status') not in ('PASS','FAIL','INCOMPLETE'):
                raise ValueError('invalid stage result')
            stages[stage] = result
            if isinstance(result.get('evidence'), dict): data.update(result['evidence'])
            if result['status'] != 'PASS': failed = True
        except Exception as exc:
            stages[stage] = {'status':'INCOMPLETE', 'reason':type(exc).__name__}
            failed = True
    verification = verify_collected(number, getattr(adapter, 'collected_evidence', None))
    status = 'FAIL' if verification == 'FAIL' or any(s['status'] == 'FAIL' for s in stages.values()) else 'INCOMPLETE'
    result = {'scenario':number, 'status':status, 'mode':'offline-only', 'stages':stages}
    # Exclusive per-file creation preserves already written observations.
    payloads = {'scenario.json':{'scenario':number}, 'execution.json':stages,
                'worker.log':data.get('worker_log', ''), 'container_inspection.json':data.get('container_inspection'),
                'checkpoint.json':data.get('checkpoint'), 'kafka_offsets.json':data.get('committed_offset'),
                'influx_observations.json':data.get('influx'), 'verification.json':{'status':verification},
                'cleanup.json':stages.get('CLEANUP')}
    for filename, value in payloads.items(): directory.write(filename, value, 'mock')
    collected = getattr(adapter, 'collected_evidence', None)
    if isinstance(collected, CollectedEvidence):
        preserve(Path(evidence_root) / 'collected', number, collected, verification)
    return result


def collect_injected_evidence(number, adapters, *, project, run_id, collected_at, environment, origin, evidence_root, reviewed_commit=None, opaque_fields=()):
    """Collect with injected callables only; CLI and real execution stay disabled.

    The caller is responsible for supplying isolated, read-only test adapters.
    This function cannot authenticate the caller or adapter provenance.
    """
    from module06_evidence_collectors import (KINDS, CollectedEvidence, ConflictingEvidence,
                                               collect, preserve)
    from module06_scenario_verifiers import verify_collected
    scenario_expectations(number)
    if not re.fullmatch(r'pms-m6-[0-9]+-[0-9]+', project): raise ValueError('invalid isolated project')
    if not isinstance(adapters, dict) or set(adapters) != set(KINDS) or not all(callable(x) for x in adapters.values()):
        raise ValueError('all injected adapters required')
    sources = {'kafka':'m6-test-input:0', 'sqlite':'/checkpoint/state.sqlite',
               'influx':'m6-test-bucket', 'docker':project, 'artifacts':'raw-24'}
    envelopes, errors = {}, {}
    for kind in KINDS:
        try:
            envelopes[kind] = collect(kind, adapters[kind], run_id=run_id, scenario_id=number,
                                      source_identity=sources[kind], collected_at=collected_at,
                                      environment=environment, origin=origin, reviewed_commit=reviewed_commit)
        except Exception as exc:
            errors[kind] = type(exc).__name__
    if len(envelopes) == len(KINDS):
        bundle = CollectedEvidence(**envelopes)
        status = verify_collected(number, bundle)
    else:
        bundle = envelopes
        status = 'FAIL' if 'ConflictingEvidence' in errors.values() else 'INCOMPLETE'
    directory = preserve(evidence_root, number, bundle, status, opaque_fields=opaque_fields)
    return {'scenario':number, 'status':status, 'errors':errors, 'evidence_directory':str(directory),
            'authenticity':'INCOMPLETE'}


def dispatch_offline(number, action_adapter, observers, *, project, run_id, collected_at,
                     evidence_root, reviewed_commit=None, opaque_fields=()):
    """Dispatch one catalog action and collect independent, synthetic observations."""
    from module06_evidence_collectors import KINDS
    scenario_expectations(number)
    case = next(case for case in SCENARIOS if case.number == number)
    def incomplete(reason):
        return {'scenario': number, 'handler': case.name, 'status': 'INCOMPLETE', 'reason': reason}

    if not re.fullmatch(r'pms-m6-[0-9]+-[0-9]+', project):
        raise ValueError('invalid isolated project')
    if getattr(action_adapter, 'offline_test_double', False) is not True:
        return incomplete('offline action adapter required')
    action = getattr(action_adapter, case.name, None)
    if not callable(action):
        return incomplete('unsupported scenario action')
    if not isinstance(observers, dict) or set(observers) != set(KINDS) or not all(map(callable, observers.values())):
        return incomplete('five source observers required')
    try:
        action(case, project, run_id)
    except Exception as exc:
        action_error = type(exc).__name__
    else:
        action_error = None
    result = collect_injected_evidence(number, observers, project=project, run_id=run_id,
                                       collected_at=collected_at, environment='offline-test',
                                       origin='synthetic', evidence_root=evidence_root,
                                       reviewed_commit=reviewed_commit, opaque_fields=opaque_fields)
    result['handler'] = case.name
    if action_error:
        result['errors']['action'] = action_error
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true', help='request real execution (currently unavailable)')
    args = parser.parse_args(argv)
    if args.execute:
        parser.exit(2, 'INCOMPLETE: real execution is disabled; an approved isolated transport is required\n')
    print(json.dumps({'mode':'dry-run', 'status':'INCOMPLETE', 'scenarios':[asdict(s) for s in SCENARIOS]}, indent=2))


if __name__ == '__main__':
    main()
