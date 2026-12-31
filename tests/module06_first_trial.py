"""Offline first-trial observation contracts. No clients or Docker are launched."""
from module06_evidence_collectors import ConflictingEvidence, IncompleteEvidence

SCENARIOS = (1, 2, 3, 5, 6, 7, 8)


def observe_warmup(kafka, group, checkpoint, *, timeout_ms):
    """Use independent readers at the cycle-29 barrier before publishing cycle 30."""
    if type(timeout_ms) is not int or not 1 <= timeout_ms <= 10000:
        raise ValueError('invalid observation timeout')
    before = kafka.committed(group, 'm6-test-input', 0)
    if before is None or before < 29:
        raise IncompleteEvidence('warmup barrier not reached')
    if before != 29:
        raise ConflictingEvidence('warmup barrier crossed')
    inputs = kafka.read_records('m6-test-input', 0, 30, timeout_ms)
    outputs = kafka.read_records('m6-test-output', 0, 30, timeout_ms)
    state = checkpoint()
    after = kafka.committed(group, 'm6-test-input', 0)
    if after != before or state is None:
        raise IncompleteEvidence('unstable warmup snapshot')
    if outputs:
        raise ConflictingEvidence('prediction observed before cycle 30')
    if len(inputs) < 29 or 'offset' not in state:
        raise IncompleteEvidence('warmup input or checkpoint missing')
    if [r['offset'] for r in inputs] != list(range(29)) or state['offset'] != 28:
        raise ConflictingEvidence('warmup input and checkpoint disagree')
    return {'input_records': inputs, 'outputs': outputs, 'checkpoint': state, 'committed': after}

# Phase keys are (name, catalog ID, input boundary). Persist source evidence once per key.
PHASES = (('startup',1,0), ('warmup',2,29), ('prediction',3,30),
          ('kafka',5,30), ('influx',6,30), ('checkpoint',7,30))


def position_observation(worker, broker, checkpoint):
    """Join separate sources. Explicit None is valid for absent commit or checkpoint."""
    fields = ((worker, 'assignment'), (worker, 'position'), (broker, 'committed'),
              (broker, 'begin'), (broker, 'end'), (checkpoint, 'offset'))
    if any(key not in row for row,key in fields) or worker['assignment'] is None:
        raise IncompleteEvidence('position sources missing')
    if worker['assignment'] == [] or worker['position'] is None:
        raise IncompleteEvidence('worker position unobserved')
    if worker['assignment'] != [['m6-test-input',0]]:
        raise ConflictingEvidence('unexpected assignment')
    if broker['begin'] is None or broker['end'] is None:
        raise IncompleteEvidence('broker bounds missing')
    values = [row[key] for row,key in fields[1:] if row[key] is not None]
    if any(type(n) is not int or n < 0 for n in values):
        raise ConflictingEvidence('invalid offset')
    if not broker['begin'] <= worker['position'] <= broker['end']:
        raise ConflictingEvidence('position outside broker bounds')
    if broker['committed'] is not None and not broker['begin'] <= broker['committed'] <= worker['position']:
        raise ConflictingEvidence('commit inconsistent with position')
    if checkpoint['offset'] is not None and not broker['begin'] <= checkpoint['offset'] < worker['position']:
        raise ConflictingEvidence('checkpoint inconsistent with position')
    return {key:row[key] for row,key in fields}


class PhaseJournal:
    """Exclusive, ordered snapshots; receipts must originate at the observation boundary."""

    def __init__(self, root, run, artifacts):
        from pathlib import Path
        import re
        if not re.fullmatch(r'[a-zA-Z0-9_-]{1,64}',run) or not artifacts or any(
                not re.fullmatch(r'[0-9a-f]{64}', digest) for digest in artifacts.values()):
            raise ValueError('invalid run identity or artifact digest')
        self.path = Path(root) / run
        if any(p.is_symlink() or getattr(p,'is_junction',lambda: False)() for p in (self.path,*self.path.parents)):
            raise ValueError('linked journal')
        self.path.mkdir(exist_ok=False)
        self.run, self.artifacts = run, dict(artifacts)
        self.index = 0
        self.receipts = set()

    def capture(self, envelope):
        import hashlib
        import json
        from module06_evidence_collectors import redact
        from module06_evidence_contract import timestamp_utc

        if self.index == len(PHASES):
            raise ConflictingEvidence('all phases already recorded')
        phase, scenario, boundary = PHASES[self.index]
        expected = dict(run=self.run, phase=phase, scenario=scenario, boundary=boundary, artifacts=self.artifacts)
        if any(key not in envelope for key in (*expected,'sources','collected_at')):
            raise IncompleteEvidence('snapshot metadata missing')
        if any(envelope[key] != value for key,value in expected.items()):
            raise ConflictingEvidence('snapshot identity mismatch')
        collected_at = timestamp_utc(envelope['collected_at'])
        sources = envelope['sources']
        required = {
            'startup': {'worker','broker','sqlite'}, 'warmup': {'kafka','sqlite'},
            'prediction': {'kafka','inference'}, 'kafka': {'kafka'},
            'influx': {'influx'}, 'checkpoint': {'sqlite','broker'},
        }[phase]
        if not isinstance(sources, dict) or not required <= sources.keys():
            raise IncompleteEvidence('independent source observations missing')
        if sources.keys() != required:
            raise ConflictingEvidence('unexpected phase source')
        seen = set()
        for source, receipt in sources.items():
            if any(k not in receipt for k in ('run','phase','scenario','boundary','source','receipt','payload')):
                raise IncompleteEvidence('source receipt missing')
            if any(receipt[k] != expected[k] for k in ('run','phase','scenario','boundary')) or receipt['source'] != source:
                raise ConflictingEvidence('source receipt identity mismatch')
            token = receipt['receipt']
            if not isinstance(token,str) or not token:
                raise IncompleteEvidence('receipt identity missing')
            if token in self.receipts or token in seen:
                raise ConflictingEvidence('source receipt reused')
            seen.add(token)
        raw = json.dumps(sources,sort_keys=True,allow_nan=False).encode()
        if len(raw) > 2_000_000:
            raise IncompleteEvidence('phase evidence exceeds bound')
        safe = redact(sources, opaque_fields=('log','stdout','stderr','value_hex','key_hex'))
        safe_bytes = json.dumps(safe,sort_keys=True,allow_nan=False).encode()
        with (self.path / f'{scenario:02d}-{phase}.json').open('x',encoding='utf-8') as output:
            json.dump({**expected,'collected_at':collected_at,'authenticity':'unverified',
                       'integrity':'digest recorded', 'source_sha256':hashlib.sha256(raw).hexdigest(),
                       'stored_sha256':hashlib.sha256(safe_bytes).hexdigest(), 'evidence':safe},output)
        self.receipts.update(seen)
        self.index += 1


def verify_shutdown(evidence, signal, deadline):
    """Check required one-record shutdown observations; synthetic evidence cannot pass."""
    fields = ('signal','signal_elapsed','exit_code','checkpoint','committed','kafka','influx','cleanup')
    if any(evidence.get(k) is None for k in fields):
        return 'INCOMPLETE'
    if signal not in ('SIGTERM','SIGINT') or evidence['signal'] != signal:
        return 'FAIL'
    if evidence['cleanup'] == 'unknown':
        return 'INCOMPLETE'
    if (not 0 <= evidence['signal_elapsed'] <= deadline or evidence['exit_code'] != 0
            or evidence['checkpoint'] != 0 or evidence['committed'] != 1
            or evidence['cleanup'] != 'verified absent' or evidence['kafka'] != [] or evidence['influx'] != []):
        return 'FAIL'
    return 'INCOMPLETE'

def collect_prefix(probe, journal, *, deadline, clock):
    """Drive the shared prefix with bounded injected phase readers.

    The probe must supply raw independent receipts. Publication and collection
    reuse the same run identity. Each barrier is persisted before proceeding.
    """
    def remaining():
        budget = deadline - clock()
        if budget <= 0:
            raise IncompleteEvidence('trial deadline expired')
        return min(10, budget)

    for phase, scenario, boundary in PHASES:
        if phase == 'warmup':
            probe.publish(1, 29, timeout=remaining())
        if phase == 'prediction':
            probe.publish(30, 30, timeout=remaining())
        envelope = probe.observe(phase, scenario, boundary, timeout=remaining())
        remaining()
        journal.capture(envelope)
