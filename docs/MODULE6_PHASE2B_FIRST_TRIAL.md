# Module 06 Phase 2B first-trial authorization package

Status: preparation only. No hosted revision or run is approved. Catalog and supplemental real-service verdicts remain INCOMPLETE.

## Artifact delivery recommendation

Use an **existing owner-controlled, immutable GitHub Actions artifact**, if the owner can identify one already published by an authorized custodian. Pin repository, publisher workflow, commit, run and attempt, artifact ID, ZIP digest, expiry, and the manifest digest. Retrieve by exact ID in a protected job. Restrict download to a job identity with read access to that repository and artifact. For a same-repository GitHub API download, scope any required Actions read permission to the retrieval job; review cross-repository authorization separately. Avoid artifact-name/latest lookup, PR artifacts and broadly scoped credentials. Check archive paths and links before extraction and stage outside the build context. Verify layout and pinned bytes without deserializing model or pickle files. Reject expiry, revocation, or replacement; a replacement requires new approval and immutable pins. No qualifying artifact ID, issuer, or read grant has been verified. If none already exists, use an owner-approved immutable operator bundle through an existing approved delivery channel. This phase authorizes no upload or credential.

Local source A is `D:/My Projects/MyFYP/predictive-maintenance-system/ml/saved/checkpoints/raw`. Source B is `D:/My Projects/MyFYP/predictive-maintenance-system/ml/saved_v2_a1/scalers`. Each row requires explicit owner approval for the same hosted source and retrieval policy above. For all rows the available evidence is local digest consistency, plus the repository guard and manifest. None has a verified hosted issuer. The table pins the observed local byte variants. Statistics may have different guard-approved newline variants; approve one exact archive representation for delivery.

| Filename | Source | Bytes | Expected exact local SHA-256 | Purpose |
|---|---|---:|---|---|
| `lstm_raw_20260626T082955Z.pt` | A | 238723 | `d1d0d1a329ecb9b2efffcdb7503cba076df4f68ac0d644a4f56a30d4f88948d0` | CPU LSTM weights |
| `scaler_FD001_stats.json` | B | 2764 | `3905e0739b7468969d79068144da552c68c0a820112cdb77f0493b438b4139ee` | Dataset statistics and compatibility |
| `scaler_FD001.pkl` | B | 1844 | `a93053fe543623d25061dc6ba6718c8a9f6aa5555db77bf92dfb6cadd8b5fddc` | Dataset scaler |
| `scaler_FD002_stats.json` | B | 2857 | `7e51f7d759828e4da4dbde3b1a284a1f0e83ab66ef891726ef1388a885a02ad5` | Dataset statistics and compatibility |
| `scaler_FD002.pkl` | B | 1844 | `a4c04f06e7f2938fc755d6c2464ab12a32e699c7fa9d5808911eeb8ec6c81cf7` | Dataset scaler |
| `scaler_FD003_stats.json` | B | 2787 | `e1347b69ef0ed3459aed21cce616520d09b96e018f7770f93c36fce9b8411b27` | Dataset statistics and compatibility |
| `scaler_FD003.pkl` | B | 1844 | `102c5ed51ef093bc3e4f082e752a89f5bf70a757727b202a2439ad547c8ddd84` | Dataset scaler |
| `scaler_FD004_stats.json` | B | 2860 | `51ead1b86e5dc5496cd5714e6d9c89baf23731db0ef87dca26f533fca34dee56` | Dataset statistics and compatibility |
| `scaler_FD004.pkl` | B | 1844 | `d0a8534f765b9c79746196ee576ecee611f6c71f48deec5649a3f9185fe8586f` | Dataset scaler |
| `preprocessing_manifest.json` | B | 2786 | `4bcd2fe2c5425f679da3ff554bfc025c0d7cdc3d78e6d80adec3c9cde821aa70` | Raw-24 schema, feature order, and expected hashes |

## Review workflow and trial sequence

Review [.github/workflows/module6-hosted-acceptance.yml](../.github/workflows/module6-hosted-acceptance.yml). It is manual-only, requires a protected ref whose commit matches the supplied SHA, and names the protected environment to configure. It has no token permissions, checkout, artifact retrieval, client setup or Docker invocation. It exits 2. Supplying an approval reference is a review input and confers no execution authority.

Future integration must preflight an exclusive disposable runner, approved immutable Docker images and wheels, verified archive outside build context, resource availability and disk quota, and no production endpoints. Use the Phase 2A.13B budget of 4 logical CPU, 12 GiB available RAM, 35 GiB disk including 25 GiB Docker storage. Derive unique project from run and attempt with a distinct numeric suffix per trial. Validate rendered Compose and runtime identities, mount approved artifact files read-only, use a dedicated checkpoint volume and internal network, and restrict operations to m6-test-input, m6-test-output and m6-test-bucket. Enforce an outer 25-minute job budget provisionally, including a reserved 5-minute setup and 3-minute evidence/cleanup window, with catalog deadlines of 120–150 seconds for individual cases. Abort further mutations on unresolved timeouts. Collect bounded evidence even on failure; use identity-verified exact-target removal only. Estimated maximum consumption is 25 runner-minutes per attempt before billing multipliers, subject to the owner's runner plan. Proposed protected evidence retention is 14 days.

| ID | Proposed project and authoritative observation |
|---|---|
| 1 | Prefix project A: before publishing, capture the worker's actual assignment and position 0, empty topic and absent group commit. Capture first checkpoint at 0 and K=1. Broker group membership alone cannot prove worker position. |
| 2 | A: send records 2–29, then hold cycle 30. Capture complete input prefix and the bounded output range after C=28/K=29. Preserve a separate phase snapshot. |
| 3 | A: release cycle 30, require first output, C=29/K=30, and direct inference from the same verified feature window. Use the existing absolute RUL tolerance of 1e-5. |
| 5 | A: join input, Kafka key, derived prediction ID and full output payload including source time. |
| 6 | A: independent query of exact measurement, engine tags, source timestamp and full fields. Use the same verified cycle-30 observation. |
| 7 | A: independently read the SQLite snapshot and broker group position at the cycle-30 barrier. |
| 8 | Separate fresh project B for each of SIGTERM and SIGINT: one valid record, C=0/K=1, empty sinks, bounded inspected zero exit and verified cleanup. The existing ID 8 verifier expects one record, so the cycle-30 project cannot substitute. |

Prefix project A is a proposed shared lifecycle. Existing catalog verifiers finalize each scenario separately, so this workflow does not claim that shared-phase collection is wired. Preserve timed phase snapshots, the final inspected exit and the final cleanup receipt separately. Do not manufacture earlier exit values or point evidence. Until the shared-lifecycle binding is reviewed, use separate repetition of the required prefix for each catalog verdict. A missing read, unstable phase or absent attestation stays INCOMPLETE. A demonstrated contradiction is FAIL. Stable IDs do not establish exactly-once delivery.

The new warmup interface uses the existing bounded Kafka read-only adapter contract and an injected independent checkpoint reader. It checks the K=29 barrier before and after reads and rejects unexpected output and contradictory position. Final typed verification still checks payload correlation, hashes and window. Existing Docker command and cleanup logic is exercised with replay fixtures. **Live transport, a production-quality assignment/position probe, independent combined input/output wire collection, shared-phase orchestration and source-bound evidence collection remain disconnected from the workflow.** No approval reference can activate them.

## Evidence and owner approval

Bind a finalized evidence manifest to exact source commit and workflow path/ref, run and attempt, scenario and project IDs, image IDs, artifact digests, source ranges and redaction status. Verify attestation independently for the exact manifest and bundle digest and the allowlisted repository/workflow/ref/environment. Use a dedicated authorized job for GitHub attestation, with job-scoped id-token and attestations write permissions only after explicit approval; the current workflow has neither. A matching digest or reported GitHub metadata is insufficient. [GitHub attestation documentation](https://docs.github.com/en/actions/how-tos/secure-your-work/use-artifact-attestations/use-artifact-attestations)

- [ ] Review exactly this dirty Module 06 worktree. Its base is `33d77ba3a6509749bb3f3a478ddd56b59b17838c`, which lacks the uncommitted acceptance changes. After separate approval commit the reviewed snapshot, publish to a protected ref, and record the resulting full commit SHA. The resulting SHA is the execution revision and is currently unresolved.
- [ ] Approve immutable artifact ID, custodian, archive/manifest pins, expiry and minimum read grant.
- [ ] Approve the hosted workflow/environment protection, exact runtime image pins, resource budget and isolated transport.
- [ ] Approve the listed scenarios and independent phase probes, exact-target cleanup scope and owner recovery for uncertain resources.
- [ ] Approve the evidence retention and reader policy, attestation identity and permissions.
- [ ] Separately authorize one hosted trial after all unresolved items close. The current execution guard remains disabled.

No workflow was dispatched, service accessed, artifact uploaded, or Git history changed.

## Offline verification

The unchanged expanded Module 04–06 selection passed 729 tests and five subtests. The focused first-trial, action-adapter and service-adapter selection passed 64 tests. There were zero failures, skips, deselections and warnings. The disabled CLI returned 2. The manual-only workflow parsed and its gate retains exit 2. The new paths passed whitespace checks separately from git diff --check.
## Phase 2B first-trial blocker closure

This update supersedes the earlier statement that there is no shared-phase driver. The driver now calls a bounded injected probe and stores startup, warmup, prediction, Kafka output, Influx and checkpoint receipts individually. It persists startup before input delivery, and persists the 29-cycle barrier before releasing cycle 30. Exclusive files and a journal cursor reject duplicate phases, reused receipt IDs and mismatched run/scenario/boundary/source labels. Digests describe source and redacted stored content. Receipts remain unauthenticated, and phase labels alone do not establish fresh reads.

The Docker transport interface builds a shell-free Docker argument list at an explicitly approved non-default context and restricts Compose actions, inspect targets, artifact reads, worker signals, waits, and exact resource removal commands. It rejects unknown commands and bounded-output failures. It uses a marked offline subprocess double during this phase; the existing DockerSession owns resource validation and cleanup authorization. The transport allowlist is a second check, not independent ownership authorization. No real subprocess executor is installed on this path. The protected workflow collects SHA, artifact ID, archive digest and approval reference for review, validates their syntax, and still exits 2 without checkout, retrieval, or Docker. Inputs do not authorize use of an artifact. Existing guards remain intact.

The position verifier takes independent worker, broker and SQLite inputs. The worker receipt must provide actual assignment and position. The group receipt must explicitly report committed next offset, including null for absence. Broker beginning and end offsets and the SQLite checkpoint position must remain separate. The current worker cannot produce the first receipt. A separately approved, test-only worker observation hook must run in the consumer thread after assignment and initial offset resolution but before the first input is processed. Read KafkaConsumer.assignment() and KafkaConsumer.position(TopicPartition) from that owner thread, report exact topic/partition, run and worker identity, timestamp and boundary, and make the receipt available to the independent collector without advancing or seeking the consumer. Keep the group/admin and SQLite readers independent. A claimed log line or group offset cannot fill the gap.

The one-record SIGTERM and SIGINT checks require observed signal, bounded exit, C=0 and K=1, independently observed empty sinks, and verified absence of the exact validated resources. Missing signal or cleanup evidence is incomplete. A failed cleanup or contradictory exit is a failure. The offline functions do not attest actual signal delivery. Live paired run control, approved artifact provenance, immutable reviewed revision and workflow attestation remain blockers. The 25-runner-minute ceiling and 14-day protected retention remain unapproved estimates. Approval requirements above still apply, with no new workflow permissions granted.

### Offline commands

From the Module 06 worktree, using the previous offline Python environment and PYTEST_DISABLE_PLUGIN_AUTOLOAD=1:

```powershell
$all = @((Get-ChildItem tests/module0[456]_*checks.py | Where-Object Name -NotMatch '^module06_(first_trial|trial_blocker)_checks\.py$').FullName) + @('tests/test_prediction_contiguity.py','tests/test_prediction_checkpoint.py','tests/test_sequence_validation.py','tests/test_phase2_sequence_classification.py','tests/test_artifact_line_endings.py','tests/test_module06_phase2a10_characterization.py','tests/test_module06_phase2a11_cleanup.py')
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/module06_first_trial_checks.py tests/module06_action_adapter_checks.py tests/module06_service_adapter_checks.py
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/module06_trial_blocker_checks.py
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/module06_scenario_verifier_checks.py
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @all
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @all tests/module06_first_trial_checks.py tests/module06_trial_blocker_checks.py
& $py tests/module06_scenario_runner.py --execute
git diff --check
```

Focused results: 64 existing checks, 18 new checks, 22 scenario verifier checks. Historical expanded selection: 729 tests and 5 subtests. Zero failures, skips, deselections or pytest warnings in these selections.

Consolidated selection: 752 passed, 5 subtests passed, zero failures, skips, deselections or pytest warnings. The execution guard returned exit 2.

## Concrete wiring follow-up

| Component | Status | Source-level path and remaining dependency |
|---|---|---|
| Bounded local subprocess execution | IMPLEMENTED | BoundedExecutable.run in tests/module06_hosted_entry.py invokes execute_limited_process with an absolute executable, argument list, controlled environment, bounded input and bounded output readers. Harmless Python subprocess tests cover successful exit, nonzero exit, overflow and timeout. The timeout terminates the direct child. Descendant lifetime remains a live-run constraint. |
| Docker backend | PARTIAL | DockerExecutable checks the context prefix and invokes BoundedExecutable.run. HostedTransport still accepts offline executors only. No code path connects this backend to DockerSession. A separately reviewed authorization path must connect these and preserve the command allowlist, exact-target checks and exclusive ownership. |
| Worker initial assignment and position | BLOCKED | No observation was manufactured from a commit or first delivered offset. The service enters its iterator before the test worker can inspect its consumer. Readiness is set only after a message is delivered and reconciliation is complete. A pre-input hook must be approved at the owner-thread fetch/assignment boundary after initial position resolution and before consuming the first message. It must report assignment and actual public position, group commit including null, broker bounds, UTC time and run/worker IDs. A listener before offset resolution or a hook inside process_record cannot establish that initial boundary. No production or worker instrumentation changed. |
| Independent readers | PARTIAL | read_phase_sources in tests/module06_hosted_readers.py calls the existing read-only Kafka contract for both topics, SQLite mode=ro, and the existing bounded Influx contract. It preserves wire key/value identity and verifies a stable committed/checkpoint barrier. It is a phase projection, without a host/container client bootstrap, per-phase envelopes, direct inference integration or canonical per-scenario verification. |
| Shared prefix and signal trials | PARTIAL | collect_prefix and PhaseJournal remain offline-injected. CatalogActions.stop reaches exact-target kill and wait through the existing simulator, with inspected exit and cleanup. Neither reaches a real backend or emits an independently observed delivery receipt. Partial startup without a full ownership receipt still forbids automatic removal. |
| Workflow and hosted entry point | PARTIAL | The manual workflow fails closed and also contains a literal-false step referencing tests/module06_hosted_entry.py --execute. That script exits 2 before configuration or process construction. There is no source checkout, artifact retrieval, preflight or live evidence construction in the hosted call path. Authorization and unfinished wiring are separate blockers. |

No owner approvals were granted. Required decisions remain the immutable reviewed source, artifact issuer and immutable archive, isolated context, worker position hook, workflow permissions and independent attestation. All real-service verdicts remain INCOMPLETE.

### Verification commands

Use the Phase 2B expanded selection, including both earlier first-trial check files and excluding module06_concrete_execution_checks.py as the baseline. With the same offline interpreter and plugins disabled:

```powershell
$all = @((Get-ChildItem tests/module0[456]_*checks.py | Where-Object Name -ne 'module06_concrete_execution_checks.py').FullName) + @('tests/test_prediction_contiguity.py','tests/test_prediction_checkpoint.py','tests/test_sequence_validation.py','tests/test_phase2_sequence_classification.py','tests/test_artifact_line_endings.py','tests/test_module06_phase2a10_characterization.py','tests/test_module06_phase2a11_cleanup.py')
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @all
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/module06_concrete_execution_checks.py tests/module06_trial_blocker_checks.py tests/module06_execution_infrastructure_checks.py tests/module06_bounded_collection_checks.py
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @all tests/module06_concrete_execution_checks.py
& $py tests/module06_hosted_entry.py --execute
& $py tests/module06_scenario_runner.py --execute
git diff --check
```

The focused selection passed 51 checks. Both entry points remained fail-closed. The initial baseline process had already imported the previous workflow assertion when the workflow gained a second, disabled step. It reported 751 passes and one stale assertion failure. The updated guard test checks both steps.

Final rerun on the completed files: 752 passed and five subtests for the comparable selection, and 759 passed and five subtests for the consolidated selection. The final runs reported zero failures, skips, deselections or pytest warnings. Both CLI guards returned 2.

## Opt-in consumer observation and offline lifecycle wiring

| Component | Status | Call path and verification boundary |
|---|---|---|
| Owner-thread position observation | IMPLEMENTED | Isolated worker main conditionally supplies an observer when M6_OBSERVATION_RUN is set. PredictionService.start_consumer installs _observe_initial_position only when a callback is passed. The hook observes the iterator's own non-advancing poll, checks the singleton assignment, reads actual position and committed offset with 1-second per-call bounds, reads broker bounds, and rechecks assignment and position. Kafka request timeout is 15 seconds in this opt-in mode. The receipt includes UTC time, worker hostname and supplied run. The original batch is returned unchanged; the original poll is restored after the receipt. The worker logs its terminal error if observation fails. An unsupported iterator variant fails before processing. The default path leaves the original consumer configuration and poll untouched. |
| Hosted execution gate | IMPLEMENTED | Both CLI main functions exit 2. The workflow's hosted step is still disabled. No workflow or auth configuration changed. |
| Internal shared trial seam | IMPLEMENTED offline / PARTIAL live | run_injected_prefix checks revision syntax and calls the injected authorization policy before constructing transport. The seam calls preflight, verifies artifacts and Compose config, calls DockerSession.start through HostedTransport, constructs the injected probe only after startup, runs collect_prefix into PhaseJournal, sends an exact-worker SIGTERM, waits, inspects exit and collects bounded logs, then uses ownership-checked cleanup and writes a synthetic execution record. This seam only accepts an offline executor. An attempted startup with a complete creation receipt can be cleaned up; uncertain ownership still prevents removal. The injected authorization policy must independently verify immutable checkout and artifact identity in a live implementation. |
| Concrete Docker executor | PARTIAL | DockerExecutable and BoundedExecutable are implemented in the prior follow-up. The seam exercises the session using a context-bound injected executor. A live process binding remains unavailable through HostedTransport. |
| Independent client construction and canonical verification | PARTIAL | read_phase_sources and the Kafka/SQLite/Influx readers exist. The seam consumes phase receipts from an injected probe and does not generate canonical scenario envelopes. An isolated in-network client bootstrap, worker log receipt parser and binding to actual worker/container/run, phase-specific source collectors, and canonical verifier dispatch remain unconnected. A synthetic phase journal remains incomplete evidence. The test worker supports an opt-in flag, but existing guarded Compose config does not set it. |
| Direct inference | PARTIAL | compare_direct_prediction validates the 30-record preprocessed prefix, artifact version, engine, feature order, source timestamp and finite vector data, then calls the supplied predictor and applies the existing 1e-5 absolute tolerance. The vectors are already scaled. It does not claim raw-input reconstruction or independently load approved model artifacts. The hosted probe still needs to supply an artifact-bound engine and invoke this comparison for its canonical output evidence. |
| Scenario 8 | PARTIAL | The shared prefix seam targets worker SIGTERM for lifecycle teardown and separately inspects termination. The existing scenario 8 action/verification interfaces still need independent worker-side receipt collection and one-record SIGTERM and SIGINT trial integration. Neither command success nor exit zero alone qualifies. |

The owner-thread test uses a returned batch with two objects, proves the exact batch reaches the caller, and verifies that a null commit stays null. Instrumentation failures escape the hook. The existing offline selection covers the default path and checkpoint/offset behavior. New lifecycle tests exercise the actual session and transport validation through a replay-based subprocess double, including unauthorized entry and failed startup followed by owned cleanup. No real client was constructed, no Docker command was executed, and no checkpoint, model or scaler was modified.

The current branch remains codex/module06-training-inference-acceptance at 33d77ba3a6509749bb3f3a478ddd56b59b17838c. Owner approval is still required for the immutable reviewed source, trusted artifact and retrieval grant, exclusive runtime context, and attestation and workflow permissions. All real-service results remain INCOMPLETE. First-trial technical wiring is incomplete at the specific live and canonical boundaries above.

### Verification selections

```powershell
$env:PYTHONPATH='D:/My Projects/MyFYP/predictive-maintenance-system/.venv/Lib/site-packages'
$env:PYTHONDONTWRITEBYTECODE='1'
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD='1'
$py='C:/Users/gmust/.codex/visualizations/2026/11/23/01a2071c-4db9-7c32-82ce-c2c715988bd9/module04-venv/Scripts/python.exe'
$all = @((Get-ChildItem tests/module0[456]_*checks.py | Where-Object Name -ne 'module06_final_wiring_checks.py').FullName) + @('tests/test_prediction_contiguity.py','tests/test_prediction_checkpoint.py','tests/test_sequence_validation.py','tests/test_phase2_sequence_classification.py','tests/test_artifact_line_endings.py','tests/test_module06_phase2a10_characterization.py','tests/test_module06_phase2a11_cleanup.py')
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @all
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/module06_final_wiring_checks.py tests/module06_concrete_execution_checks.py tests/module06_trial_blocker_checks.py tests/module06_action_adapter_checks.py tests/test_prediction_checkpoint.py
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @all tests/module06_final_wiring_checks.py
& $py tests/module06_hosted_entry.py --execute
& $py tests/module06_scenario_runner.py --execute
git diff --check
```

Comparable regression: 759 passed and 5 passing subtests. Focused selection: 95 passed. No initial test failures were observed in these runs.
Consolidated regression: 765 passed and five subtests. Final selections had zero failures, skips, deselections and pytest warnings. Both execution guards returned 2.

## Final technical closure matrix

The branch remained codex/module06-training-inference-acceptance at 33d77ba3a6509749bb3f3a478ddd56b59b17838c. Both public execution gates remain closed.

| Deliverable | Status | Source-level call path and verification |
|---|---|---|
| Docker backend | IMPLEMENTED for the authorized offline seam | run_injected_prefix creates DockerExecutable when an explicit executable and injected process are supplied. DockerSession issues ownership-scoped requests through HostedTransport.simulate, then DockerExecutable calls BoundedExecutable.run with the full context-prefixed argument list. Replay tests exercise create/start, inventory and inspection, targeted signals and wait, final exit inspection and exact-target cleanup through that path. HostedTransport still rejects unmarked processes by policy. |
| Observation identity and receipt | IMPLEMENTED for isolated startup | DockerSession.configure validates unmodified Compose first and then writes M6_OBSERVATION_RUN only in the isolated worker environment. The worker's existing callback emits the receipt. run_injected_prefix waits for bounded logs and passes them to initial_receipt, scoped to the worker ID prefix and run with a UTC freshness window. Tests reject missing, malformed, stale, mismatched and nonempty-start receipts. The non-advancing poll can fetch records before the callback. It proves position before application processing, not absence of Kafka delivery. The startup parser separately requires broker beginning/end and resolved position all equal zero and an absent commit in a fresh validated project. No production source changed. |
| Isolated clients | PARTIAL | isolated_clients constructs a non-grouped, noncommitting Kafka reader/admin and the fixed isolated Influx reader under an ExitStack; injected constructors verify endpoints and closing order. SQLite already uses mode=ro. The hosted probe still needs an in-network executable that calls this factory, binds actual observer and checkpoint mount identities, and transfers bounded observations. The internal seam calls its injected probe factory only after validated startup. It does not construct external clients. |
| Canonical verification and direct inference | PARTIAL | run_injected_prefix preserves separate phase receipts through collect_prefix and PhaseJournal and calls verify_collected for IDs 1, 2, 3, 5, 6 and 7 via the probe canonical_bundle callback. Tests show each verifier dispatch and missing bundles stay INCOMPLETE. A concrete canonical bundle builder from raw source receipts is still missing, as is an artifact-bound direct-inference engine inside the probe. compare_direct_prediction retains absolute RUL error <= 1e-5, the inherited tolerance for the same CPU model and verified preprocessed vectors. Test inputs may not establish its suitability for a separately built runtime. No raw preprocessing equivalence is assumed. |
| Shutdown trials | PARTIAL | The same internal entry point selects scenario 8 and commands one record, checkpoint barrier, exact-target SIGTERM or SIGINT, bounded wait and actual inspect. The isolated worker records the signal number in the handler and logs an identity-bound receipt during finalization. signal_receipt checks the logged receipt separately from the command and exit status. Both signals reach verify_collected in offline tests. The live probe must still provide final Kafka/Influx/SQLite evidence and the canonical scenario 8 bundle. |
| Internal hosted orchestration | PARTIAL | Authorization, revision shape, preflight, bundle and config checks, marked injected subprocess, ownership, probe construction, observation, verifier dispatch and cleanup are exercised. Owner verification of the exact immutable reviewed revision and artifact grant remains required. A live in-network probe and source-to-canonical binding are technical gaps, separate from that owner approval. |

The ownership check precedes probe construction, and resources are removed only after an exact identity match. Raw inspect output and logs are not persisted. Receipt data retained in the execution record is a limited projection. Missing canonical evidence cannot pass. The first focused run exposed an implementation defect: the Docker executable wrapper stripped the context arguments after validating them. The subprocess spy identified that mismatch. The wrapper now forwards the flags with the command and the affected tests passed. This was deterministic, not a flaky test.

### Offline selections

```powershell
$env:PYTHONPATH='D:/My Projects/MyFYP/predictive-maintenance-system/.venv/Lib/site-packages'
$env:PYTHONDONTWRITEBYTECODE='1'
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD='1'
$py='C:/Users/gmust/.codex/visualizations/2026/11/23/01a2071c-4db9-7c32-82ce-c2c715988bd9/module04-venv/Scripts/python.exe'
$all = @((Get-ChildItem tests/module0[456]_*checks.py | Where-Object Name -ne 'module06_closure_checks.py').FullName) + @('tests/test_prediction_contiguity.py','tests/test_prediction_checkpoint.py','tests/test_sequence_validation.py','tests/test_phase2_sequence_classification.py','tests/test_artifact_line_endings.py','tests/test_module06_phase2a10_characterization.py','tests/test_module06_phase2a11_cleanup.py')
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @all
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/module06_closure_checks.py tests/module06_final_wiring_checks.py tests/module06_trial_blocker_checks.py tests/module06_action_adapter_checks.py
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @all tests/module06_closure_checks.py
& $py tests/module06_hosted_entry.py --execute
& $py tests/module06_scenario_runner.py --execute
git diff --check
```

Comparable baseline: 765 passed and five passing subtests. Final focused selection: 87 passed. Consolidated: 775 passed and five passing subtests, including ten new cases. Final runs had zero failures, skips, deselections or pytest warnings. Both public guards returned 2. Git diff and individual changed-file whitespace checks passed. All real-service verdicts remain INCOMPLETE.

## In-network probe integration

| Criterion | Connected call path |
|---|---|
| Executable probe | tests/module06.Dockerfile packages module06_network_probe.py. main reads bounded JSON on stdin, calls handle, and emits bounded structured evidence. |
| Restricted launch | run_injected_prefix selects NetworkProbe for the default probe. DockerSession configures a fixed keepalive on the existing isolated probe service after validation. NetworkProbe rechecks project ownership and targets its exact container ID through HostedTransport and DockerExecutable. The host checks run, group, container, phase, operation, artifact identities, boundary and freshness. |
| Independent readers | handle calls isolated_clients, then read_phase_sources for both broker topics, the group position, Influx and read-only SQLite. A separate producer supplies acknowledgements. Startup checks independently observed empty broker bounds and absent commit against the separate worker receipt. |
| Canonical binding | NetworkProbe captures and preserves separate first-record, warmup and cycle-30 reads. collect_prefix keeps the warmup barrier before cycle 30. canonical_bundle projects the retained records, checkpoint, sink observations, inspected worker, and runtime artifacts into CollectedEvidence; run_injected_prefix calls verify_collected for 1, 2, 3, 5, 6, and 7. |
| Direct inference | handle verifies the operator artifacts against the session's runtime digests and constructs a CPU RULInferenceEngine from the mounted checkpoint. compare_direct_prediction consumes the exact broker-read, explicitly preprocessed vectors. The synthetic window is already scaled; no raw preprocessing replay is assumed. Absolute RUL error of at most 1e-5 retains the existing tolerance for the same CPU model and float32 input. A separately approved live run is still required to confirm tolerance on the selected build. |
| Shutdown | run_injected_prefix runs separate one-record SIGTERM/SIGINT cases, targets the worker by ID, waits and inspects actual exit. NetworkProbe.finalize snapshots the final Kafka/Influx/SQLite observations after worker exit and before cleanup, using the independent probe container. The worker-side receipt is verified separately and canonical verifier 8 receives the retained evidence after cleanup. |

Both signal trials and the shared prefix reached typed evidence preservation with injected subprocess and client constructors. Adversarial tests cover missing responses, wrong run or phase, artifact mismatch, wrong offset, unavailable service, malformed output and missing final shutdown evidence. No live service or Docker command was executed. Live Docker/Compose compatibility, runtime timing, and authenticated provenance are unverified. Both execution gates remain closed. Owner authorization still requires an immutable reviewed revision, approved artifact access, isolated context, and approved evidence and workflow policy.

### Verification selections

Use the same offline interpreter and environment as previous sections.

```powershell
$all = @((Get-ChildItem tests/module0[456]_*checks.py | Where-Object Name -ne 'module06_network_probe_checks.py').FullName) + @('tests/test_prediction_contiguity.py','tests/test_prediction_checkpoint.py','tests/test_sequence_validation.py','tests/test_phase2_sequence_classification.py','tests/test_artifact_line_endings.py','tests/test_module06_phase2a10_characterization.py','tests/test_module06_phase2a11_cleanup.py')
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @all
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/module06_network_probe_checks.py tests/module06_closure_checks.py tests/module06_final_wiring_checks.py
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @all tests/module06_network_probe_checks.py
& $py tests/module06_hosted_entry.py --execute
& $py tests/module06_scenario_runner.py --execute
git diff --check
```

Comparable baseline: 775 passed and five passing subtests. Focused selection: 27 passed, including 11 probe cases. No production files changed.
Consolidated regression: 786 passed and five passing subtests. All final selections had zero failures, skips, deselections and pytest warnings. Both execution guards exited 2. Git diff and phase-file whitespace checks passed.


## Hosted execution binding

The public gate remains closed in tests/module06_hosted_transport.py (LIVE_EXECUTION_ENABLED = False). The manual workflow's hosted-trial job is also hard-disabled. The existing review job still exits 2. Opening both requires a separately reviewed owner change to the exact executable revision.

Call path after separate approval: the protected workflow checks out reviewed_sha, validates a protected owner record, verifies GitHub artifact metadata, downloads the exact artifact ID, and invokes module06_hosted_entry.py. run_hosted rechecks the clean immutable checkout, archive digest and strict extraction layout, model/scaler checksums and manifest, Docker binary hash, context endpoint and resource preflight. It verifies pinned preloaded image IDs and refuses image-declared anonymous volumes. It renders Compose with explicit isolated artifact paths, checks the isolation config, then calls the existing session three times for the shared prefix, SIGTERM, and SIGINT. DockerSession uses the restricted HostedTransport with a real DockerExecutable. The approval binds the allowed context and all three project names; the real executor retains offline_test_double=False. The session keeps exact ownership checks and stops after incomplete cleanup. Evidence-only upload is drafted for 14 days.

### Owner-provided configuration

Protected environment module06-hosted-acceptance must supply M6_DOCKER_BINARY (absolute path) and M6_APPROVAL_JSON. Do not use job inputs as the approval record. The JSON is deliberately absent. Required keys:

- repository, ref (protected refs/heads/...), revision (full SHA), reference (owner record).
- artifact_id, archive_sha256, manifest_sha256, artifact_run_id, artifact_head_sha, expires_at (UTC timestamp). Approve the publisher and bundle out of band. Require the GitHub metadata digest and matching publisher run and commit before download.
- context (pms-m6-* non-default), endpoint (approved local Unix socket URL), docker_sha256, exclusive_runner (true only for an exclusively reserved runner), and images (all six service names mapped to full local sha256 image IDs).
- The runner must carry self-hosted/linux/pms-m6-isolated labels, have a local empty Linux Docker daemon, at least four CPUs, 12 GiB available memory, 35 GiB evidence/storage filesystem free and 25 GiB Docker storage free. The approved images must already be present and compatible with the explicit mount set. The draft does no image build or pull.

The draft job has no permissions. Owner review must approve job-scoped contents: read and actions: read before use. The retrieval step would use only the platform's standard ephemeral job token, and no external credential is configured. No attestation permission is requested or granted; evidence remains unverified. The artifact and attestation approval decisions are separate from enabling the gate and from dispatching. Candidate tests omit the adversarial prototype audit, checkpoint V2, outbox, protocol closure, and receipt protocol suites.

Candidate verification used the existing offline interpreter with plugin autoload disabled. Focused transport, authorization, probe and guard selection: 53 passed. Candidate excluding the five experimental files: 710 passed and 5 passing subtests. Zero failures, skips, deselections, or pytest warnings. Both public execution guards returned 2; workflow YAML and whitespace checks passed. Historical expanded baseline: 786 plus 5 subtests.

```powershell
$deferred = @('module06_adversarial_audit_checks.py','module06_checkpoint_v2_checks.py','module06_outbox_prototype_checks.py','module06_protocol_closure_checks.py','module06_receipt_protocol_checks.py')
$all = @((Get-ChildItem tests/module0[456]_*checks.py | Where-Object Name -NotIn $deferred).FullName) + @('tests/test_prediction_contiguity.py','tests/test_prediction_checkpoint.py','tests/test_sequence_validation.py','tests/test_phase2_sequence_classification.py','tests/test_artifact_line_endings.py','tests/test_module06_phase2a10_characterization.py','tests/test_module06_phase2a11_cleanup.py')
& $py -B -m pytest -p no:cacheprovider -q -rs --tb=short tests/module06_hosted_authorization_checks.py tests/module06_concrete_execution_checks.py tests/module06_closure_checks.py tests/module06_network_probe_checks.py tests/module06_trial_blocker_checks.py
& $py -B -m pytest -p no:cacheprovider -q -rs --tb=short @all
& $py -B tests/module06_hosted_entry.py --execute
& $py -B tests/module06_scenario_runner.py --execute
git diff --check
```
