# Module 06 Phase 2A.10 production behavior audit

## Decision

**Fix failure reporting before accepting graceful shutdown or recovery. Retain V1 duplicate skipping and the single-partition deployment constraint.** The production consumer can lose a processing failure when stop is requested. The isolated CLI worker can then exit zero. A second path to zero exists for exceptions with an empty string representation. Nine offline characterization tests exercised these paths and their controls. Their passing results reproduce current behavior.

This audit covered the working copy of `codex/module06-training-inference-acceptance` at `33d77ba3a6509749bb3f3a478ddd56b59b17838c`. Its initial eight modified tracked files and 38 untracked files matched the [Phase 2A.9 inventory](MODULE6_HOSTED_ACCEPTANCE.md#phase-2a9-offline-verification). They included the Phase 2A.7 contract and collector checks, Phase 2A.8 dispatcher and correlation checks, and Phase 2A.9 failure cases and coverage checks. Only this report, its index link and the new characterization test were changed during the audit. The separate main checkout was outside the work.

## Processing, shutdown and error precedence

Source locations below refer to the audited working copy, including the pre-existing changes to the isolated worker.

1. **Stop request.** `_StopOnRevocation.on_partitions_revoked` sets the event and clears readiness for a nonempty revocation. `_messages_until_stopped` checks the event around bounded iterations. Returning from that generator or breaking before processing is an ordinary shutdown. The isolated worker installs signal handlers that only set a sticky event. Its startup clear cannot erase a pending signal. The production ASGI service uses a regular event. See [service.py, lines 32–52 and 359–363](../ml/prediction/service.py) and [integration worker, lines 9–25](../tests/module06_integration_worker.py).
2. **Effects within an active record.** After continuity and history checks, `start_consumer` calls `process_record`. For a forecast, `publish_prediction` waits on Kafka's send future and then calls the synchronous Influx writer. The consumer rechecks assignment, saves a snapshot in a SQLite transaction, and only then commits the next input offset. A signal does not cancel or roll back these calls. An exception between any two operations can leave the earlier effects visible. A write may also have taken effect before its acknowledgement is lost. See [service.py, lines 123, 173–206 and 389–398](../ml/prediction/service.py) and [checkpoint.py, lines 70–76 and 90–93](../ml/prediction/checkpoint.py).
3. **Error handling.** The inner per-message exception path clears volatile windows, cycles and metadata, logs the exception and re-raises. The outer handler sets `_consumer_error = str(exc)` only while the stop event is clear. A stop request arriving after work started therefore changes the reported outcome of the same exception. Poll/iterator errors also reach that outer handler. See [PredictionService.start_consumer, lines 399–415](../ml/prediction/service.py).
4. **Termination and exit.** Readiness is cleared in `finally`. The isolated worker calls the consumer synchronously, tests the truthiness of the stored error and returns zero if execution falls through. An uncaught exception escapes its CLI entry point. In the actual ASGI deployment `lifespan` starts a daemon thread, yields, then calls `service.close()`; it neither joins that thread nor maps its failure to the web process exit code. A dead thread causes readiness to fail. The new tests exercised the isolated worker's actual return/raise path without starting a subprocess or server. See [worker main, lines 23–40](../tests/module06_integration_worker.py), [ASGI lifespan and readiness endpoint](../ml/prediction/main.py), and [readiness_status, lines 417–443](../ml/prediction/service.py).
5. **Cleanup.** `close` sets stop, flushes and closes the producer, then closes the consumer and Influx client. A flush exception skips subsequent client closes. The outer nested finally still attempts checkpoint close. A later checkpoint-close exception can supersede the earlier escaping exception. In ASGI teardown, the thread and lifespan can both reach close. Concurrent-close behavior and bounded termination have no live evidence here. See [service.py, lines 409–415 and 449–457](../ml/prediction/service.py) and [checkpoint.py, lines 95–104](../ml/prediction/checkpoint.py).

### Reproduction and proposed correction, pending approval

| New deterministic worker case | Observed outcome |
|---|---|
| Cooperative stop before delivery | Zero. No processing, commit or checkpoint row. |
| Processing raises while running | Nonempty reason retained. Worker raises. |
| Stop during processing, then the same kind of exception | Reason remains unset. Worker returns zero. |
| Processing raises with empty message while running | Stored reason is the empty string. Worker returns zero. |
| Stop and processing failure followed by producer flush failure | Cleanup exception escapes, primary reason remains unset, consumer close is skipped. The temporary checkpoint can be reopened. |
| Two input partitions advertised, one assigned | Worker rejects the topology before processing, output, durable row or input commit. |

**Smallest correction.** In `PredictionService.start_consumer` (outer except, lines 405–408), record every exception that escapes the processing loop, even during stop. Use a nonempty diagnostic such as the exception class when its message is empty. Keep the ordinary generator return and stop checks on their existing paths. In `tests/module06_integration_worker.py:32` test `_consumer_error is not None`. That worker is an acceptance entry point. This proposal changes failure reporting for the consumer and worker without changing prediction calculation, sink order, offsets or checkpoint format. It does not turn a daemon-thread failure into an ASGI process exit. If a specific transport exception is later demonstrated to mean intentional idle cancellation, classify it at the interruptible read with positive cancellation evidence, never from the stop flag alone.

**Cleanup companion change.** In `start_consumer`'s finally and `PredictionService.close`, attempt each owned close once, retain the first processing/startup error as primary, and record later cleanup errors with their tracebacks as secondary. Surface a cleanup-only failure as an error. Retain checkpoint close even if client cleanup fails. Keep ASGI lifecycle ownership and bounded joins under separate review before changing the web process contract.

**Required approval tests.** Invert the two known-zero defect characterizations only after an approved fix. Preserve clean idle SIGTERM/SIGINT, stop before delivery and ordinary error cases. Cover poll, publish, Influx, save and commit exceptions during stop; confirm no later record advances. Exercise empty-message errors, cleanup-only failure, multiple close failures and competing process/cleanup failures. Assert every close is attempted, the checkpoint lock is released, readiness clears, and the primary reason survives. Verify the isolated CLI subprocess status separately. If changing ASGI ownership, add a lifespan/thread shutdown test with a bounded join and concurrent stop. No production patch was applied.

## Duplicate evidence and policy

`process_record` validates required fields, dataset/unit/run identity, positive cycle, configured artifact version, optional feature order, feature count and finite vector conversion before the skip at lines 299–306. For the same engine key, a cycle equal to or below its last accepted cycle returns before prediction, window mutation or updating metadata. A valid changed timestamp or other unchecked metadata also skips. Invalid features or a mismatched required artifact version raise. Timestamp validity is not generally checked on the skip path. A changed engine-key field can select another window. Skips still return to the outer save/commit sequence for the physical input offset.

`_checkpoint_snapshot`, `_restore_checkpoint` and `_verify_checkpoint_history` (service.py lines 218–267) preserve a canonical decoded-record hash at **one physical offset**, float32 vectors, and the latest accepted metadata and cycle per resident engine. The new restore test confirms that a conflicting skipped delivery can supply the checkpoint hash while the restored metadata still identifies the earlier accepted record. Its tests cover exact, changed and older valid deliveries and invalid features after restore. Vectors omit source bytes and most metadata. Eviction and gaps limit history further. Equality of a last-record hash cannot authenticate the window.

| Policy | Integrity and operations | Compatibility and cost | Recovery, complexity and restart enforcement |
|---|---|---|---|
| A. Keep V1 skip | First accepted record wins while the engine is resident. Conflicting corrections can be silently ignored. Operators must treat an upstream correction as a separate reviewed recovery operation. | Existing snapshot and validation. No added memory or disk. | Lowest complexity. Restored resident windows enforce the same skip rule. No conflict detection promise for older or evicted history. |
| B. Reject provable conflicts | Define equality over a versioned canonical source representation. Compare against sufficient evidence, e.g. retained full metadata for the latest accepted cycle of a resident engine. Halt on a proven mismatch. Define older/unknown history explicitly. False equivalence or excessive rejection can halt the whole worker. | Narrow latest-cycle policy can read V1; one comparison and transient serialization per candidate. A larger in-memory index costs memory per retained cycle and disappears on restart. | Latest-cycle subset can remain consistent after restore if the snapshot contains the required fields. Arbitrary older cycles cannot. Moderate policy, diagnostics and operator recovery cost. |
| C. Durable per-cycle provenance | Bind canonical hashes or complete records to engine, cycle, topic/partition/offset and artifact lineage. Define retention, correction and replay semantics. | New schema or side store, migration and rollback required. Disk grows with retained cycles and identities; a bounded hot index can limit RAM. | Enforce across restart within a verified retained range. Missing history still needs explicit disposition. Highest migration, recovery and operational cost. |

**Recommendation.** Adopt A for current PMS and document that duplicate input is expected to be semantically stable. B is appropriate only if upstream corrections must be detected and a bounded comparator is specified. Defer C until historical conflict detection becomes a project requirement.

## Supported partition topology

`start_consumer` requires the checkpoint path and writer at startup. Before processing a delivered record it checks both topic partition metadata and current assignment against that message's singleton partition. It checks assignment again after processing, before saving. A revocation during processing can therefore leave sink effects without a new checkpoint. The guard is evaluated on delivery; an idle worker is not evidence that topology was validated. Every production streaming invocation uses the checkpoint. Direct record processing and HTTP request inference do not use Kafka assignment. See [service.py, lines 329–397 and 460 onward](../ml/prediction/service.py).

A single locked SQLite row stores one partition and offset plus the resident engine windows. Snapshot identity binds group, topics and artifact identities, and restart checks the partition and retained source record. This associates position and state under the supported single-host/single-owner topology. It supplies neither per-partition positions nor distributed ownership or topic-incarnation identity. Engines keyed by dataset, unit and run can coexist in the same partition, subject to the configured window bound. `test_checkpoint_recovers_multiple_engines_and_runs` reproduces restoration of three such keys.

| Option | Assessment |
|---|---|
| A. Keep one input partition and one owner | Matches V1 and current project scope. The checked-in Compose file creates preprocessed-telemetry with one partition, scales prediction to one, selects that input and mounts the checkpoint volume. Creation uses `--if-not-exists`; existing topics and runtime mounts were not inspected. [Compose, lines 49–52 and 170–190](../docker-compose.yml) |
| B. Partition-specific state and isolation | Requires independently owned offsets and windows, stable routing for each engine, assignment/revocation handling, recovery per partition, and tests for a healthy partition continuing past another's failure. Module 03's behavior supplies no Module 06 guarantee. Defer pending a scaling requirement. |
| C. Broader checkpoint V2 | Could address provenance and sink reconciliation in addition to partitioning. Requires an ownership design, trusted bootstrap, migration, storage and operator recovery procedures. The existing V2 design is a proposal. Defer. [V2 design](MODULE6_CHECKPOINT_V2_DESIGN.md) |

## Supplemental recovery assumptions

The [seven offline specifications](../tests/module06_failure_cases.py) start at SQLite C=28, committed next K=29, with cycle 30 ready and empty sinks for the selected engine. Their synthetic consistency tests evaluate constructed observations. The table distinguishes that evidence from execution of service code.

| Boundary | Production source and actual offline reproduction | Live evidence required or unsupported assumption |
|---|---|---|
| Consume/poll | Iteration precedes per-record effects. Before delivery, nothing for that record can advance. Cooperative stop and injected processing errors exercised; a broker poll error at that exact group position remains a specification. | Observe failure stage, assignment, K, C and restart position. A stop flag alone cannot identify a benign poll exception. |
| Kafka publish | A failed send/future prevents the following Influx call, save and commit. New fake appends, then raises on acknowledgement; prior checkpoint replay test exercises a before-effect publish failure. | A timeout does not establish zero appended records. Read broker positions, keys and bytes before and after replay. Recovery can append the same ID at a second offset. |
| Influx write | Kafka acknowledgement precedes synchronous write. New fake records a point then raises; no local success is returned. This reproduces possible effect ordering. | A write error cannot establish zero points. Query the precise bucket, measurement, tag set and source time; compare all fields before and after replay. |
| SQLite save | Save is a local SQLite transaction with synchronous FULL. Both sinks may already have effects; failed save prevents the following Kafka commit. Tests use real temporary DB save/load/locking and synthetic before-save faults. | For a crash or uncertain I/O error, reopen independently and observe which complete snapshot survived. A local test does not prove volume durability. Never infer C=28 from the exception alone. |
| Kafka input commit | Save precedes the explicit offset commit. Existing fake commit-failure/restart test with temporary SQLite reproduces C=29, K=29 and repair without a second forecast; that test stubs retained-history verification. | Lost acknowledgement can also leave K=30. Read K independently and validate retained input before choosing repair or continuation. |
| Partition assignment | Singleton guard runs before processing; new test reproduces rejection with empty local checkpoint and no commit. Existing tests cover revocation and multi-engine restore. | The supplemental case models a preloaded state and unchanged other-partition position. Healthy-partition continuation is unsupported. Restart requires restoring a supported topology and validating history. |
| Shutdown while processing | New actual worker test returns zero despite a genuine failure. At its pre-publication boundary there is no output/checkpoint advance. The synthetic case requires visible failure. | This contradicts the shutdown criterion. Later failure boundaries can leave earlier effects. Verify final exit, both sinks, C/K, stage timing, same-owner restart and continuation independently. |

**Restart constraints.** With C present the consumer accepts K=C or C+1 only, validates retained history and the saved hash, and additionally matches the delivered record for repair at C. K=C repairs to C+1 without processing C again. K=C+1 proceeds only at the expected next input. A first checkpoint C=0 with absent K is rejected, as reproduced in the existing recovery diagnostics. Fresh startup also requires first delivered offset zero and K absent or zero; the client uses `auto_offset_reset="latest"`. Assignment timing and bounded observation matter. Absence of a next message cannot establish successful reconciliation.

**Output identity.** The prediction key hashes dataset, stringified unit, run, cycle, model and preprocessing versions. It omits RUL, source timestamp and features. Distinct physical records can share a key; verify payloads as well as keys. The Influx writer selects measurement, dataset/unit/run tags and source timestamp; cycle, versions, RUL and window size are fields. Identical measurement/tags/time target the same logical point in the same bucket. A different time can yield a different point and different fields at the same identity can mask a conflict. V1 writes no prediction ID to Influx. Neither source order nor local SQLite atomicity establishes a transaction spanning all four effects or exactly-once delivery.

## Remediation decision matrix

“Deployment” below refers to the checked-in PMS scope. Runtime health was not evaluated.

| ID / component / severity | Evidence and root cause | Operational impact and minimal action | Required regression / compatibility | Live acceptance / deployment blocker | Disposition |
|---|---|---|---|---|---|
| D1 consumer and isolated worker / high | Stop+failure returns zero; empty exception also returns zero. Conditional recording and truthiness lose failure state. | False clean shutdown. Record escaping errors with nonempty diagnostic; test presence explicitly. | Clean stop, concurrent failure, empty exception and nonzero worker outcome. No schema or model changes. | Blocks shutdown/recovery sign-off; blocks deployment reliance on a clean exit, not ordinary single-partition inference. | Fix now, pending approval. |
| D2 cleanup / medium | Flush failure replaces visible processing outcome and skips later client closes. Sequential close has no primary-error preservation. | Preserve primary reason, report secondary failures and attempt all closes. | Cleanup-only, dual errors and lock release. Same storage contract. | Blocks reliable cleanup/error attribution; conditional deployment risk on failure. | Fix now alongside D1. |
| L1 processor / medium | Restored V1 reproduces skip for valid conflicting and older cycles. Incomplete per-cycle provenance. | Document first-accepted behavior and correction limits. | Keep valid/invalid duplicate and restore checks. V1 unchanged. | Blocks historical conflict-detection claims; no blocker for documented skip scope. | Accept limitation. |
| L2 checkpoint ownership / medium | Single row, one owner and one partition cursor. Topology guard reproduced. | Enforce existing deployment constraint and document it. | Singleton guard, multi-engine restore and revocation. V1 unchanged. | Blocks multi-partition continuation claims; checked-in topology satisfies design. | Accept constraint; defer B/C. |
| U1 sinks and restart / high for acceptance | Fake post-effect timeouts and local recovery demonstrate ambiguity. Several independent systems acknowledge separately. | Require independent phase reads, payload comparison and explicit unknown outcomes. | Before/after-effect tests plus future approved isolated acceptance. No production format change proposed. | Blocks real persistence, durability and recovery sign-off; deployment may operate with documented at-least-once/replay risks. | Accept V1 limits; defer stronger delivery architecture. |
| U2 ASGI shutdown / medium | Daemon lifecycle has no explicit join or process-exit mapping. Source inspection only. | Specify a shutdown deadline and ownership before changing the ASGI supervisor contract. | Future lifespan/thread and bounded-close tests. Separate approval. | Blocks claims about bounded web-process shutdown; no evidence of a current deployment outage. | Defer web-process redesign. |

## Verification record

The historical selection ran unchanged and includes Phase 2A.7–2A.9, Module 06 training/inference, and Module 04/05 regression. The new test filename deliberately falls outside its selector. Results overlap.

| Offline selection | Passed | Subtests | Failures / skips / deselections / warnings |
|---|---:|---:|---|
| Historical expanded selection | 658 | 5 | 0 / 0 / 0 / 0 |
| Earlier phase focused subset | 209 | 0 | 0 / 0 / 0 / 0 |
| Training, inference, dataset and checkpoint evaluation subset | 86 | 0 | 0 / 0 / 0 / 0 |
| New production characterizations | 9 | 0 | 0 / 0 / 0 / 0 |

Exact PowerShell selections from the Module 06 worktree:

```powershell
$env:PYTHONPATH='D:/My Projects/MyFYP/predictive-maintenance-system/.venv/Lib/site-packages'
$env:PYTHONDONTWRITEBYTECODE='1'
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD='1'
$py='C:/Users/gmust/.codex/visualizations/2026/11/23/01a2071c-4db9-7c32-82ce-c2c715988bd9/module04-venv/Scripts/python.exe'
$all = @((Get-ChildItem tests/module0[456]_*checks.py).FullName) + @('tests/test_prediction_contiguity.py','tests/test_prediction_checkpoint.py','tests/test_sequence_validation.py','tests/test_phase2_sequence_classification.py','tests/test_artifact_line_endings.py')
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @all
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/test_module06_phase2a10_characterization.py
$focus = @(Get-ChildItem tests/module06*checks.py | Where-Object Name -Match 'dispatch|scenario_(runner|verifier)|evidence_(contract|collector|trust)|runner_integration|service_adapter|coverage_closure' | ForEach-Object FullName)
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @focus
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/module06_focused_checks.py tests/module06_inference_validation_checks.py tests/module06_dataset_validation_checks.py tests/module06_checkpoint_evaluation_checks.py
& $py tests/module06_scenario_runner.py --execute
git diff --check
```

The CLI guard returned 2 before execution. Tracked diff whitespace and the two newly created files were checked separately. No live adapter, approved environment, bounded phase/cleanup observation or authenticated evidence source exists in this audit. Plan adapter interfaces against the documented topology and keep ambiguous outcomes incomplete. Resolve D1/D2 before accepting live shutdown/recovery results. All 15 catalog scenarios and all seven supplemental real-service cases remain **INCOMPLETE**.

## Implemented correction

Phase 2A.11 implemented the approved consumer, isolated-worker and resource-cleanup changes. The reproductions above describe the pre-fix implementation. See the [correction report](MODULE6_PHASE2A11_PRODUCTION_CORRECTIONS.md) for the corrected behavior and regression evidence.
