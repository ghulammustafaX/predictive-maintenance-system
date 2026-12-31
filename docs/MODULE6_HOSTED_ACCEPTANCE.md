# Module 06 isolated acceptance preparation

The [Phase 2A.6 end-to-end readiness audit](MODULE6_PHASE2A6_READINESS_AUDIT.md) identifies the remaining runner, evidence-normalization, scenario-verification and operational blockers. Its recommendation is **not ready to enable real execution**. No Module 06 real-broker acceptance is claimed.

The offline [canonical evidence contract](MODULE6_EVIDENCE_CONTRACT.md) now normalizes known adapter shapes, preserves synthetic/mock origin and records explicit missing observations. This supersedes the earlier audit's origin-label normalization finding, but does not authenticate evidence or connect the disabled runner to real services; all real-service scenarios remain INCOMPLETE.

The offline GitHub Actions workflow uses synthetic fixtures and does not exercise a broker or certify end-to-end deployment. The Compose harness is prepared for a later separately reviewed, adequately provisioned run. It has not been started or tested against a real broker in this phase.

## Isolation

Use a fresh `pms-m6-<run-id>-<attempt>` Compose project and the matching `m6-acceptance-<run-id>-<attempt>` group. The configuration uses its own internal network, ZooKeeper, Kafka, InfluxDB, and project-named checkpoint and InfluxDB volumes, with no host ports. Its fixed topics `m6-test-input` and `m6-test-output` exist only on that isolated broker. Credentials in the Compose file are disposable test-only values.

The raw model file and scaler directory are mounted read-only. The guard checks their known hashes and the manifest before accepting the rendered Compose configuration, then queries Docker's container, volume and network inventories and rejects collisions or an unavailable inventory. These Docker calls are read-only. Artifact hashes and source code must be reviewed independently; the guard does not authenticate a compromised checkout or replace container runtime isolation. Do not use the uncertified engineered checkpoint.

The Module 06 Dockerfile uses its own context exclusions for saved artifacts and copies only the needed Python packages. These build-context and image exclusions require validation on the eventual Docker builder; artifact mounts remain separately checked by the guard.

Before any future startup, an operator must check memory, CPU, disk, existing project names, mounts, image and build provenance. Module 04's hosted preflight uses at least 4 GiB available RAM, 10 GiB disk and 2 CPUs; this is a reference, not a demonstrated Module 06 sizing guarantee. Abort on insufficient headroom or any guard failure. Do not use local production services or existing resources.

The exact guarded render can be checked without starting services (paths must refer to the approved local raw artifacts):

```bash
export M6_PROJECT=pms-m6-123-1 M6_GROUP=m6-acceptance-123-1
export M6_MODEL_PATH=/absolute/path/to/lstm_raw_20260626T082955Z.pt
export M6_SCALER_DIR=/absolute/path/to/validated/scalers
docker compose -p "$M6_PROJECT" -f docker-compose.module6-verification.yml config --format json > "$RUNNER_TEMP/m6-compose.json"
python tests/module06_compose_guard.py "$RUNNER_TEMP/m6-compose.json"
```

The placeholder project must be replaced with a unique run-specific identity, and the group must match it. Do not continue when a project or associated volume already exists. The guard must run against the exact render and environment that will be used to start the project. Run only on an isolated host or hosted runner under an explicitly reviewed execution plan. If a project was started, cleanup must target that exact validated project only; never invoke a broad Docker cleanup or touch other projects.

## Probe scope and remaining acceptance

The prepared probe publishes synthetic finite raw-24 vectors with deterministic per-cycle timestamps. It checks no output through cycle 29, compares cycle 30 with direct inference, independently checks the prediction ID and Kafka key, and observes the checkpoint, committed offsets, and isolated InfluxDB fields. It watches briefly for duplicate output; this does not establish exactly-once delivery. These checks are implemented but have not been exercised against a real broker.

The test worker handles SIGTERM and SIGINT by setting a sticky service stop event so startup cannot clear a received signal; the service owns cleanup. A future runner must enforce a bounded wait and inspect the actual container exit status and log. Shutdown coincident with a processing failure remains unverified: the production loop may suppress an error when stop is set. The read-only SQLite observer retries boundedly on locks or a hot journal, and never uses immutable mode or attempts recovery.

The first-record restart edge case remains an unresolved production recovery issue: a saved checkpoint at input offset 0 with no committed Kafka offset can be rejected on recovery. Do not bypass it or claim restart acceptance.

### Acceptance checklist

- [ ] Run the enhanced happy-path probe against a safely isolated real broker and InfluxDB; record offsets 28/29 and 29/30, checkpoint state and output evidence.
- [ ] Verify graceful shutdown, actual exit status, mounted checkpoint permissions and bounded observation.
- [ ] Verify malformed input, invalid model outputs, crash boundaries, restart, replay and at-least-once behavior.
- [ ] Resolve or explicitly assess the first-record recovery issue before full acceptance.
- [ ] Verify project-scoped cleanup and retain redacted evidence.

Before real-broker acceptance, add and review bounded probes for non-finite and malformed records, missing identity, ordering and gaps, invalid stub-model outputs, checkpoint and committed-offset behavior, clean restart and continuation, output/commit failures, and documented at-least-once duplicates. Verify the checkpoint mount permissions and verify that worker restart uses the same project-scoped volume. Capture worker logs and artifacts without credentials. All those criteria, plus actual execution and cleanup evidence, remain outstanding.

## V1-only acceptance plan and execution gate

This plan tests the existing single-host raw-24 service. Checkpoint V2 is deferred and is not part of this acceptance run. **The full matrix below is not yet implemented, and no Module 06 real-broker result is claimed.** The existing probe implements only parts of rows 1–3 and 5–7; it does not observe worker exit status, so it cannot by itself satisfy a complete scenario. All remaining rows need separately reviewed test-only probes and a bounded runner before execution. Do not modify production processing, offset management or checkpoint behavior to make a test pass.

V1 stores the last successfully handled input offset `C`; Kafka's committed offset `K` is the next input offset, normally `C + 1`. A verified V1 snapshot does not independently prove the provenance of every historical window vector. Existing normal recovery at a matching committed offset or the existing one-record reconciliation case is testable only under that limited contract. A saved first-record checkpoint at `C = 0` with `K = None` is an expected fail-closed limitation when the reconciliation code is reached, not successful recovery. Because the V1 consumer uses `auto_offset_reset=latest` and checks reconciliation after receiving a message, it can also remain idle instead of reaching that rejection; a timeout without a verified rejection is **INCOMPLETE**, not PASS. A new bootstrap/recovery policy, general reconciliation with missing commits, cross-host ownership and stronger window provenance require separately reviewed production changes.

### Required scenario matrix

For every row, capture project/run and commit, scenario name, topic/partition, relevant input offsets, output messages and keys, Influx observations where applicable, SQLite snapshot and record hash, committed next offset, actual worker/container exit code and bounded timestamps. A zero-exit requirement applies to controlled clean shutdown; failed processing must not be represented as a successful exit. A prediction by itself is never sufficient. Use fresh project, group, topic and checkpoint namespaces for each poison/crash case; restart tests retain **only their own** exact project and checkpoint volume. All results remain pending until a real isolated run.

| Scenario | V1 class and required evidence |
| --- | --- |
| 1. Fresh startup | Supported/testable, with startup-position instrumentation still needed. Prove a fresh empty dedicated input topic, no commit/checkpoint, assignment and initial consumer position **before** publishing offset 0; group `Stable` alone does not prove that `latest` position was established. Record produced offset 0, checkpoint/commit and worker exit. Do not reset a group to fabricate this state. |
| 2. Cycles 1–29 | Supported/testable. At cycle 29 observe no output, snapshot offset 28, last cycle/window length 29, matching record hash and `K=29`; check Influx has no matching point and then observe clean exit. |
| 3. Cycle 30 | Supported/testable. Verify finite direct raw-model inference within `1e-5`, metadata, snapshot offset 29/window length 30 and `K=30`, Kafka output and Influx point, then clean exit. |
| 4. Additional consecutive cycles | Supported/testable, not implemented in current probe. For cycles 31–32 verify each input, output, direct-model result, rolling-window contents, `C` and `K=C+1`, distinct timestamps and Influx points, and exit status. |
| 5. Kafka key and prediction ID | Supported/testable at cycle 30 in current probe. Independently compute the ID from dataset, string unit, run, cycle, model and artifact versions; compare Kafka key and payload ID. Correlate input, snapshot, `K` and exit. Replays use the same ID but may produce multiple Kafka records. |
| 6. Influx persistence | Supported/testable for cycle 30 in current probe. Query the isolated bucket for measurement, dataset/unit/run tags, all expected fields and source timestamp; correlate Kafka payload, checkpoint and commit, and exit. Exact point count alone does not prove no overwrite. |
| 7. Checkpoint and offsets | Supported/testable. Observe V1 SQLite read-only and Kafka independently after each bounded prefix; check identity, partition, input hash, exact window/cycle and `K=C+1`. No writable recovery or `immutable=1` while active. Check worker exit separately. |
| 8. Clean shutdown | Supported/testable but not executed. Send SIGTERM and separately SIGINT to the exact named isolated worker; allow bounded completion, collect actual container status and logs, inspect final checkpoint/offset/output. Clean exit must be zero and have no processing or cleanup error. A timeout, missing status or overlap with an error potentially suppressed by the service is INCOMPLETE, never a clean PASS. |
| 9. Restart | Supported/testable under limited V1 contract. After a clean exit with `C` and `K=C+1`, restart the same worker, group and project checkpoint volume, verify its owner, checkpoint identity/history and continue on the next cycle with the expected 30-row window and output. Capture actual exit codes for both workers. Full historical vector provenance is not established. |
| 10. Malformed feature | Supported fail-stop safety test; separate project. After a verified valid prefix, inject malformed text, wrong vector length and non-finite values separately using test-only raw bytes where needed (the current producer disallows JSON NaN). Record no invalid output/Influx write, unchanged checkpoint and K, actual nonzero worker exit and traceback. V1 prediction is fail-stop; do not describe it as Module 04's partition-pause retry loop. Retry requires a controlled restart and must not skip the poison record. |
| 11. Invalid model output | Supported as test-only fault injection, not implemented. After artifact verification, substitute a process-local stub for NaN, +/-infinity, malformed shape or batch; use no replacement model files. Verify no invalid Kafka/Influx output, no checkpoint or offset advance past the valid prefix, and actual nonzero exit. Injection and guard changes require separate review. |
| 12. Duplicate/out-of-order cycle | Supported/testable, not a malformed-record failure. V1 validates the vector, then skips an already-seen cycle without a prediction; the valid input **is checkpointed and committed**. Verify unchanged window/cycle, advanced input checkpoint and K, no new Kafka/Influx output, then clean exit. |
| 13. Cycle gap | Supported/testable. A valid gap clears that engine's prediction history and starts warm-up anew; the gap record is checkpointed and committed. Verify the reset window, no prediction until 30 new consecutive records, direct inference, identities and final clean exit. |
| 14. First-record missing commit | Expected fail-closed limitation; isolated crash namespace only. Induce and independently verify `C=0`, `K=None`, checkpoint record hash and no success output; on restart capture whether reconciliation rejects it with nonzero exit. If `latest` prevents the code from reaching reconciliation, classify INCOMPLETE. A demonstrated rejection passes only the safety assertion, not recovery acceptance. |
| 15. Replay and duplicate publication | Supported as an observation, not exactly-once. Crash after output acknowledgement before checkpoint using reviewed test-only injection, then restart and compare input hashes, checkpoint/K, output keys/IDs, Influx fields and worker exit statuses. Allow duplicate Kafka records with the same ID; do not infer no loss from counts alone. Cases requiring unavailable injection are INCOMPLETE. |

Each test phase has a bounded timeout. A proposed starting budget is 120 seconds for service readiness, 90 seconds for each committed-prefix/restart observation, 10 seconds per Kafka send/query, 30 seconds for shutdown, and an overall 30-minute job limit. These are planning bounds, not validated execution times. Capture failure evidence before cleanup, including the last successful prefix and exact exit/signal status; preserve historical evidence.

### Hosted prerequisites and artifacts

The GitHub-hosted public-repository Ubuntu standard runner is documented as 4 CPUs, 16 GB RAM and 14 GB SSD, but usable free resources depend on the runner and installed images; measure `nproc`, available memory, `df` and Docker/Compose availability on the exact runner. GitHub's current specifications are at https://docs.github.com/en/actions/reference/runners/github-hosted-runners . The Module 04 reference preflight of 2 CPUs, 4 GiB available RAM and 10 GiB free disk is a minimum starting gate, not a proven Module 06 requirement; also estimate image/layer and log space and abort if actual capacity is insufficient. Do not assume the local Docker executable proves the hosted daemon works, or that a named volume satisfies `_persistent_mount` and permissions.

Fresh tracked checkout contains the scaler manifest and statistics JSON, but not the four scaler pickle binaries or raw checkpoint. A **separately approved trusted artifact source and access mechanism are not established**. The guard pins checkpoint SHA-256 `d1d0d1a329ecb9b2efffcdb7503cba076df4f68ac0d644a4f56a30d4f88948d0`, scaler hashes FD001 `a93053fe543623d25061dc6ba6718c8a9f6aa5555db77bf92dfb6cadd8b5fddc`, FD002 `a4c04f06e7f2938fc755d6c2464ab12a32e699c7fa9d5808911eeb8ec6c81cf7`, FD003 `102c5ed51ef093bc3e4f082e752a89f5bf70a757727b202a2439ad547c8ddd84` and FD004 `d0a8534f765b9c79746196ee576ecee611f6c71f48deec5649a3f9185fe8586f`, plus the four statistics hashes in `tests/module06_compose_guard.py`. Acquire only approved copies, independently validate manifest, artifact/model hashes and raw-24 contract, and mount model/scaler paths read-only. No artifact, credential or secret may be supplied to untrusted PR code; do not use `pull_request_target` to run untrusted head code with privileged access. Trusted artifact access, runner trust, retention and exposure require explicit owner approval before execution.

Before startup, inspect the reviewed Dockerfile and its Dockerfile-specific ignore rules, build context and image provenance; confirm no saved model/scaler directory is copied into the image. Use the guard's exact allowlist and the same rendered Compose file, project, group, artifact paths and Docker context for execution. A guard result applies only to that checked configuration and instant. The current guard deliberately rejects a project with existing resources, so a same-project restart requires a separately reviewed continuation check that verifies project labels, configuration and volume ownership; do not bypass or rerun the unused-project check as if it were a restart validator. The current Dockerfile dependencies and images require a trusted acquisition path; no build was run in this preparation.

### Evidence, cleanup and results

The future runner must collect redacted scenario evidence and actual statuses before cleanup. Never export model binaries, tokens, complete environments or unrestricted container inspection output. Protect evidence access and retention. A controlled shutdown must wait at most 30 seconds and report the real worker status; force termination or missing cleanup evidence is INCOMPLETE. Reconcile the status against logs and processing errors, since V1 can suppress its error marker when stop is set.

Cleanup must be performed only by the runner that owns the validated project, with the same Docker context, exact Compose configuration and recorded project name. Before stopping or deleting anything, verify that every target container, network and project-scoped volume has the expected project ownership labels and names; reject unexpected/unlabeled/foreign resources. The scoped operation may remove only that validated project's test services, network and disposable volumes after evidence is captured. Do not use broad prune commands, production project names, shared networks or external volumes. If ownership cannot be verified or cleanup is incomplete, stop and mark INCOMPLETE; do not guess. Initial project guard collision checks are not sufficient proof of cleanup ownership.

**PASS:** all required evidence for the particular scenario is present and matches its documented V1 outcome, actual exit status and cleanup are verified, and no isolation guard fails. An expected fail-closed rejection may pass its safety assertion only, with recovery explicitly not passed. **FAIL:** observed behavior contradicts an implemented expectation or violates data, offset, exit or isolation requirements. **INCOMPLETE:** scenario not implemented, missing trusted artifacts, insufficient resources, unmet guard, unavailable status/evidence, timeout, ambiguous startup/restart or unverified cleanup. Full acceptance requires all applicable scenarios and explicit disposition of V1 limitations; no current row has real-broker acceptance evidence.

### Stage 2 offline scaffolding and artifact provenance

`tests/module06_scenario_runner.py` inventories the 15 planned cases and defaults to a dry run. An offline-only test-double lifecycle exercises stage transitions, synthetic observations and deterministic evidence filenames; its real-acceptance result remains INCOMPLETE. Its explicit execution request currently fails closed: it does not start services, execute real probes, collect container exit codes, verify cleanup or report real PASS. The mock stage timeout is passed to the test double, not enforced against a real process. Its continuation helper checks a supplied resource snapshot, but does not obtain an authoritative Docker inventory or prove the current mounts, labels, Docker context, rendered configuration or checkpoint volume ownership. It must not authorize a restart or cleanup by itself. `tests/module06_scenario_probe.py` provides test-only fault wrappers and client helpers but does not orchestrate the real-broker scenarios. A reviewed execution adapter, scenario-specific real evidence verification, enforceable process timeouts, durable fault orchestration, authoritative continuation/cleanup checks and test-image integration remain required.

`tests/module06_execution_infrastructure.py` adds separately testable direct-process and injected Docker-inspection primitives, evidence file creation, a strict artifact-bundle layout check, and a preliminary conservative scenario checker. These are not wired to the real execution entry point. The process helper bounds the direct child; descendant process cleanup is not guaranteed. Docker inspection is tested only with fake responses. Strict source-path checks do not prove runtime read-only mounts or eliminate path replacement races. The preliminary checker always returns INCOMPLETE for otherwise matching evidence: it does not yet establish independent per-scenario broker acceptance. Evidence writers require callers to redact sensitive data before writing; no real evidence capture has been approved.

The offline-only runner now connects injected test doubles, the evidence writer and fifteen scenario-specific consistency checks. Those checks detect selected contradictory checkpoint, offset, output, Influx and exit observations, but cannot authenticate an `observed` label or establish real-broker PASS. The exit collector classifies inspected process state without inferring success from logs. Real Docker execution remains disabled: authoritative collection, artifact and runtime mount validation, enforced subprocess-stage deadlines, safe live cleanup, restart identity checks and complete scenario evidence still need implementation and review. The synthetic direct-model and output comparisons are test fixtures, not deployed model or broker evidence.

`tests/module06_evidence_collectors.py` supplies separate injected Kafka, SQLite, Influx, Docker and artifact envelopes. It checks run/scenario/source identity, timestamps, raw-byte hashes, selected artifact identities and worker mount observations before deriving verifier input. The runner's acceptance-facing path takes a typed bundle; arbitrary dictionaries cannot establish acceptance. The supplied SQLite helper reads with the existing `mode=ro` observer. Synthetic, mock, locally observed and hosted observed labels are distinct, but the caller and injected adapter can still fabricate any label or payload; raw hashes detect alteration relative to the envelope, not source authenticity or authorization. Consequently every apparently consistent bundle remains INCOMPLETE for real acceptance. The current collectors do not create or contact live clients, authenticate images, independently verify Kafka wire records or Influx observations, enforce a real log-collection timeout, or establish a read-only runtime mount. Those require a separately reviewed isolated execution context and independent provenance mechanism. Offline preservation writes the requested scenario/provenance and per-source JSON into a new directory; it is not a cryptographic archive.

### Read-only adapter and trust audit

The test-only `module06_live_collectors.py` adds read-only adapter logic using injected interfaces: Kafka metadata/group/offset and record-byte hashes; SQLite `mode=ro`, `query_only` and integrity checking; a fixed isolated Influx query; Docker worker inspection and a bounded log request; and the existing pinned local artifact-bundle guard with supplied runtime mount observations. They create no service clients and have only been tested with fakes and temporary SQLite. The injected Kafka/Influx clients must implement the documented normalized interface; no concrete deployed client adapter, live-broker invocation or runner wiring is certified. The Docker executor must enforce its timeout; its current helper checks log size after capture, not a hard pre-capture memory bound. Runtime mounts and image identity are only as trustworthy as the supplied inspection. The V1 SQLite checkpoint does not always include feature order; absent metadata is explicitly unverified. The existing V1 Influx write does not store `prediction_id`, so Influx records can only be correlated using available tags and timestamps; a prediction-ID field must not be invented.

The test-only `module06_service_adapters.py` now provides injected kafka-python consumer/admin and influxdb-client query bindings; constructors create no clients and no connections. The Kafka binding rejects grouped or auto-committing observers and refuses a record range exceeding its cap. The Influx query uses a fixed isolated bucket and bounded result count; its request timeout is a supplied configuration requirement, not proof an injected transport obeys it. A capped-output process helper limits retained bytes and requests direct-child termination; it does not ensure descendant termination or establish runtime Docker safety. The offline runner can collect injected source bytes and preserve partial results, but does not construct a complete real-service bundle from these observations or authenticate the inputs. Missing observations, timeouts and redactions remain INCOMPLETE. `--execute` remains disabled. Workflow/run/commit metadata is self-reported, with no signer or approved attestation; it cannot establish authenticity.

The evidence envelope now distinguishes byte-hash integrity from unavailable authenticity and records placeholders for implementation identity, workflow identity, reviewed commit and attestation. No approved signer, trusted workflow attestation or authenticated environment is configured. Caller-supplied origin and identity strings never qualify for real PASS. Structured evidence preservation redacts recognized credential, token, connection and private-path patterns, records which fields were withheld and marks affected evidence INCOMPLETE; original raw bytes are withheld when redaction occurs. Pattern-based redaction cannot guarantee removal of every secret and may remove required evidence, so access controls and review remain necessary. No real acceptance result, complete source provenance, image trust, historical vector provenance or signed evidence is claimed.

Possible artifact sources include a previously approved immutable hosted workflow artifact, an owner-managed existing artifact repository with authenticated read access, or an operator-provided verified bundle on a trusted isolated runner. No such source has been verified or approved for this job. Prefer an existing owner-controlled, immutable artifact or operator-provided bundle tied to a separately reviewed trusted commit and run, protected by restricted access and the guard's pinned hashes; verify actual files after acquisition and before each guarded use. Never provide restricted artifacts or credentials to untrusted PR code. Review source ownership, retention, provenance, access and workflow trigger before using any method. Do not create a new storage service or upload model binaries as part of this preparation.

### Phase 2A.8 offline dispatch

`dispatch_offline` calls the named method on an injected offline action adapter with the catalog entry, project and run ID. Its return value is ignored. Separate Kafka, SQLite, Influx, Docker and artifact observer callables supply raw JSON through the canonical collector. Collection follows the action even on an exception. The CLI has no route to this dispatcher. Each row has an offline dispatch interface and an unsupported live handler.

| ID | Action method | Precondition | Setup and action | Required observation beyond the common evidence | Real verdict |
|---|---|---|---|---|---|
| 1 | `fresh_startup` | empty isolated topic and no committed offset | fresh project and group, then observe assignment and position before sending offset zero | first accepted record is offset zero | INCOMPLETE |
| 2 | `cycles_1_to_29` | verified fresh startup | publish first 29 consecutive cycles, then observe no output and snapshot | checkpoint 28 and committed next 29 | INCOMPLETE |
| 3 | `cycle_30` | verified 29-cycle prefix | publish cycle 30, then compare direct inference and both sinks | one valid prediction, checkpoint 29 and next 30 | INCOMPLETE |
| 4 | `consecutive_predictions` | verified cycle 30 | publish cycles 31 and 32, then compare predictions and source timestamps | correct outputs and rolling windows | INCOMPLETE |
| 5 | `prediction_identity` | verified cycle 30 output | capture Kafka message and input identity, then compute ID independently | message key and payload ID match | INCOMPLETE |
| 6 | `influx_persistence` | verified prediction | query isolated test bucket, then compare fields, tags and timestamp | Influx point matches prediction | INCOMPLETE |
| 7 | `checkpoint_offsets` | verified input prefix | open checkpoint read-only, then compare stored offset and group commit | checkpoint C and committed next C+1 | INCOMPLETE |
| 8 | `clean_shutdown` | worker processing valid prefix | send signal to isolated worker, then wait boundedly for actual exit | zero exit with no processing or cleanup error | INCOMPLETE |
| 9 | `restart` | clean shutdown and verified checkpoint | reuse only same isolated project and group, then verify ownership then restart | continue from matching checkpoint under V1 contract | INCOMPLETE |
| 10 | `malformed_features` | verified valid prefix | separate fresh project per invalid value, then publish malformed feature record | fail stop with no invalid output or checkpoint/offset advance | INCOMPLETE |
| 11 | `invalid_model_output` | verified valid prefix and approved test-only stub | separate project and process-local fault, then inject invalid model outputs | fail stop without invalid output or offset advance | INCOMPLETE |
| 12 | `duplicate_out_of_order` | verified valid prefix | publish duplicate and older cycles, then observe window, outputs and offset | skip prediction but checkpoint and commit input | INCOMPLETE |
| 13 | `cycle_gap` | verified active window | publish a cycle gap, then observe reset and new warm-up | reset window and commit accepted input | INCOMPLETE |
| 14 | `first_record_missing_commit` | separate isolated crash project | persist first checkpoint before commit, then restart and observe reconciliation | explicit rejection is safety pass, idle timeout incomplete | INCOMPLETE |
| 15 | `replay_duplicates` | separate isolated crash project | interrupt after output before checkpoint, then restart and inspect repeated output | no silent loss; identical IDs may be duplicated | INCOMPLETE |

Producer receipts and independent input reads join on the isolated topic, partition and offset. The verifier hashes the supplied wire bytes, decodes their cycles and compares the record at the SQLite checkpoint offset to the durable record hash. Output reads require topic, partition, offset, wire key and payload. Engine identity, cycle and input timestamp link each prediction to its input. The existing verifier checks the derived prediction ID and matching Influx tags, fields and time. Missing readback or an ambiguous source leaves the result incomplete. Hashes provide integrity only.

The dispatch checks use in-memory actions and observers. No authenticated adapter implements the actions. Shutdown, restart, restore, first-record rejection and replay still need independently observed phase boundaries, worker identity and partition positions. Case 12's fixture covers a duplicate cycle only. Case 13 concerns a cycle gap within a partition. Kafka input/output faults, Influx write faults, SQLite failure and healthy-partition continuation have no dedicated cases in this catalog. The verifier cannot establish those guarantees. The execution guard remains closed pending isolated lifecycle control, trustworthy evidence, bounded observation and verified cleanup.

### Phase 2A.9 offline verification

Scenario 12 now has a five-record observation path through `verify_collected`. For one engine, cycles 1 and 2 establish a window. An exact duplicate of 2, another valid cycle 2 with different features, and an older cycle 1 occupy three separate broker offsets. Each must preserve the two original float32 vectors, last cycle and last accepted metadata. At offsets 1 through 4 the verifier checks the SQLite record hash against the canonical JSON hash of the decoded broker record and the group positions against 2 through 5. It rejects output or persisted points. The legacy two-record fixture still exercises duplicate-only behavior. The new tests also call the production record processor with an in-memory engine after 29 warmup cycles, where an accidental append would trigger a prediction.

Production validates features before deciding to skip. For a valid conflicting duplicate it preserves the accepted window and metadata and checkpoints the newly consumed physical record. V1 does not detect a semantic conflict with the earlier features. Module 06 checkpoint mode requires a single input partition and assignment. A two-partition assignment stops processing. During shutdown the outer exception handler suppresses the consumer error when the stop flag is set. The isolated worker can consequently exit zero after a processing failure. The supplemental shutdown verifier treats that combination as FAIL.

#### Supplemental failure cases

These specifications live in `tests/module06_failure_cases.py`, outside the catalog. Each starts immediately before cycle 30, with partition 0 checkpointed at 28, group next offset 29 and empty output sinks for the isolated engine. A separate observation must identify the fault boundary. The deterministic cases use faults before the named operation takes effect. A timeout with an unknown outcome is INCOMPLETE. C is the last durable input offset and K is the next committed offset. Counts are physical Kafka outputs and logical Influx points before restart.

| Case | Boundary and expected worker behavior | C | K | Kafka | Influx | Recovery |
|---|---|---:|---:|---:|---:|---|
| Input consumption | Poll fails before delivery. Stop. | 28 | 29 | 0 | 0 | Read and process 29. |
| Prediction publish | Send fails before append. Stop before Influx. | 28 | 29 | 0 | 0 | Process 29 and publish once. |
| Influx write | Kafka acknowledged. Write fails before persistence. | 28 | 29 | 1 | 0 | Republish the same ID at another Kafka offset, then persist the point. |
| SQLite save | Both sinks persisted. Save fails before durability. | 28 | 29 | 1 | 1 | Republish. The same measurement, tags and timestamp retain one logical point. |
| Input offset commit | Save succeeded. Commit fails before group advance. | 29 | 29 | 1 | 1 | Read and validate 29, repair K to 30, then process offset 30. |
| Partition assignment | Two partitions assigned. Fail closed before processing. | 28 | 29 | 0 | 0 | Verify the other partition stayed at its initial position. Restore the supported single-partition topology before processing 29. |
| Shutdown processing | SIGTERM overlaps a processing failure before publication. Require a visible error exit. | 28 | 29 | 0 | 0 | Restart cleanly, then process 29. |

Each case compares source payload and producer digest, the previous and current SQLite record hashes, group positions, worker exit, broker output range and IDs, and Influx observations scoped to engine and source time. Recovery requires fresh checkpoint and group reads, the first read and processed positions, output offsets, and persisted point observations. The commit-repair case has no second prediction for cycle 30. Stable IDs at distinct offsets are two physical deliveries.

The supplemental consistency checker returns PASS only when all its synthetic fields agree, FAIL on a demonstrated contradiction, and INCOMPLETE on insufficient evidence. The real-acceptance wrapper returns at most INCOMPLETE for consistent fixtures. These readers are data interfaces. Source identity, completeness of queries, run ownership and fault timing still require authoritative collection. An empty sink response without a bounded read cannot establish a missing prediction. Hashes cover integrity only. The existing CLI still refuses execution before creating any client.

#### Offline regression record

| Selection | Passed | Subtests | Warnings |
|---|---:|---:|---:|
| Phase 2A.8 focused selection, before and after this change | 177 each | 0 | 1 each |
| Canonical contract and dispatch subset | 42 | 0 | 1 |
| Phase 2A.9 verification | 32 | 0 | 1 |
| Focused selection plus Phase 2A.9 | 209 | 0 | 1 |
| Historical 32-file Module 04–06 selection, before and after | 514 each | 5 each | 0 |
| Expanded Module 04–06 selection | 658 | 5 | 0 |

All reported final selections had zero failures, skips and deselections. The focused warning was the installed anyio pytest plugin's deprecated CallSpec2 import. The historical selection disables plugin autoload and includes the Module 06 training, dataset, checkpoint evaluation and inference tests. Counts overlap. Within the historical selection the collector contradiction test now supplies an explicitly wrong measurement. The separate new tests cover missing, unbounded query results.

Commands below use PowerShell from the Module 06 worktree. `$focusedPython` selects the repository virtual environment and `$historicPython` selects the recorded module04-venv interpreter. Run the focused commands with the normal plugin environment, before configuring the historical environment.

```powershell
$files = @(Get-ChildItem tests/module06*checks.py | Where-Object Name -Match 'dispatch|scenario_(runner|verifier)|evidence_(contract|collector|trust)|runner_integration|service_adapter' | ForEach-Object FullName)
& $focusedPython -B -m pytest -q -p no:cacheprovider @files
& $focusedPython -B -m pytest -q -p no:cacheprovider tests/module06_evidence_contract_checks.py tests/module06_dispatch_checks.py
& $focusedPython -B -m pytest -q -p no:cacheprovider tests/module06_coverage_closure_checks.py
& $focusedPython -B -m pytest -q -p no:cacheprovider @files tests/module06_coverage_closure_checks.py
& $focusedPython -B tests/module06_scenario_runner.py --execute

$env:PYTHONPATH = Join-Path (Split-Path (Split-Path $focusedPython)) 'Lib/site-packages'
$env:PYTHONDONTWRITEBYTECODE = '1'
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD = '1'
$historical = @(
    'tests/module06_evidence_contract_checks.py'
    'tests/module06_service_adapter_checks.py'
    'tests/module06_provenance_checks.py'
    'tests/module06_bounded_collection_checks.py'
    'tests/module06_live_collector_checks.py'
    'tests/module06_evidence_trust_checks.py'
    'tests/module06_evidence_collector_checks.py'
    'tests/module06_scenario_verifier_checks.py'
    'tests/module06_runner_integration_checks.py'
    'tests/module06_execution_infrastructure_checks.py'
    'tests/module06_scenario_runner_checks.py'
    'tests/module06_scenario_probe_checks.py'
    'tests/module06_focused_checks.py'
    'tests/module06_inference_validation_checks.py'
    'tests/module06_dataset_validation_checks.py'
    'tests/module06_checkpoint_evaluation_checks.py'
    'tests/module06_compose_guard_checks.py'
    'tests/module06_harness_checks.py'
    'tests/module06_recovery_diagnostic_checks.py'
    'tests/test_prediction_contiguity.py'
    'tests/test_prediction_checkpoint.py'
    'tests/test_sequence_validation.py'
    'tests/test_phase2_sequence_classification.py'
    'tests/test_artifact_line_endings.py'
    'tests/module05_feature_checks.py'
    'tests/module05_dataset_checks.py'
    'tests/module05_phase3_checks.py'
    'tests/module05_integrity_checks.py'
    'tests/module04_generator_checks.py'
    'tests/module04_algorithm_checks.py'
    'tests/module04_safety_checks.py'
    'tests/module04_leakage_checks.py'
)
& $historicPython -m pytest -p no:cacheprovider -q -rs --tb=short @historical
$all = @((Get-ChildItem tests/module0[456]_*checks.py).FullName) + @('tests/test_prediction_contiguity.py','tests/test_prediction_checkpoint.py','tests/test_sequence_validation.py','tests/test_phase2_sequence_classification.py','tests/test_artifact_line_endings.py')
& $historicPython -m pytest -p no:cacheprovider -q -rs --tb=short @all
git diff --check
```

All 15 original scenarios and all seven supplemental real-service cases remain INCOMPLETE. Implementing a live adapter still requires an authorized isolated environment, independent phase-boundary observation, enforced timeouts, reviewed artifacts, verified restart and cleanup ownership, and an approved provenance mechanism.

<details>
<summary>Local worktree inventory at the Phase 2A.9 audit</summary>

The Module 06 branch was `codex/module06-training-inference-acceptance` at `33d77ba3a6509749bb3f3a478ddd56b59b17838c`, equal to its local upstream reference and one commit ahead of the local `origin/main` reference. The separate `main` checkout was at `fe9ce7e`, 131 behind its local upstream, with a modified `.gitignore`. These are local reference comparisons. No network Git operation was used. Divergence did not block offline verification.

```text
 M .github/workflows/module6-offline.yml
 M docker-compose.module6-verification.yml
 M docs/MODULE6_HOSTED_ACCEPTANCE.md
 M tests/module06.Dockerfile
 M tests/module06_compose_guard.py
 M tests/module06_compose_guard_checks.py
 M tests/module06_integration_probe.py
 M tests/module06_integration_worker.py
?? docs/MODULE6_CHECKPOINT_V2_DESIGN.md
?? docs/MODULE6_EVIDENCE_CONTRACT.md
?? docs/MODULE6_PHASE2A6_READINESS_AUDIT.md
?? tests/module06.Dockerfile.dockerignore
?? tests/module06_adversarial_audit_checks.py
?? tests/module06_bounded_collection_checks.py
?? tests/module06_checkpoint_observer.py
?? tests/module06_checkpoint_v2_checks.py
?? tests/module06_checkpoint_v2_prototype.py
?? tests/module06_coverage_closure_checks.py
?? tests/module06_dispatch_checks.py
?? tests/module06_evidence_collector_checks.py
?? tests/module06_evidence_collectors.py
?? tests/module06_evidence_contract.py
?? tests/module06_evidence_contract_checks.py
?? tests/module06_evidence_trust_checks.py
?? tests/module06_execution_infrastructure.py
?? tests/module06_execution_infrastructure_checks.py
?? tests/module06_failure_cases.py
?? tests/module06_harness_checks.py
?? tests/module06_live_collector_checks.py
?? tests/module06_live_collectors.py
?? tests/module06_outbox_prototype.py
?? tests/module06_outbox_prototype_checks.py
?? tests/module06_protocol_closure_checks.py
?? tests/module06_protocol_prototype.py
?? tests/module06_provenance_checks.py
?? tests/module06_receipt_protocol_checks.py
?? tests/module06_recovery_diagnostic_checks.py
?? tests/module06_runner_integration_checks.py
?? tests/module06_scenario_probe.py
?? tests/module06_scenario_probe_checks.py
?? tests/module06_scenario_runner.py
?? tests/module06_scenario_runner_checks.py
?? tests/module06_scenario_verifier_checks.py
?? tests/module06_scenario_verifiers.py
?? tests/module06_service_adapter_checks.py
?? tests/module06_service_adapters.py
```

</details>

### Phase 2A.10 production behavior audit

The [production behavior audit](MODULE6_PHASE2A10_PRODUCTION_BEHAVIOR_AUDIT.md) reproduces the shutdown failure, evaluates V1 duplicate and partition policies, and records the corrections awaiting approval.

### Phase 2A.11 production corrections

The [correction report](MODULE6_PHASE2A11_PRODUCTION_CORRECTIONS.md) records the change to failure propagation and cleanup, the regression results, and the remaining live acceptance requirements.

### Phase 2A.12 execution adapter and ASGI review

The [adapter report](MODULE6_PHASE2A12_EXECUTION_ADAPTER.md) describes the 15 scenario action interfaces, ownership and continuation checks, offline regression results and proposed ASGI shutdown correction. Live execution remains disabled.

### Phase 2A.13B readiness audit

The [hosted readiness report](MODULE6_PHASE2A13B_READINESS.md) records artifact trust, workflow and container isolation, resource reservations and the explicit approval gates before hosted execution.
