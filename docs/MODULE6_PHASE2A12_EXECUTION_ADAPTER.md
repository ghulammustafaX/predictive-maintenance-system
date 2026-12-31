# Module 06 Phase 2A.12 execution adapter and ASGI lifecycle review

## Execution boundary

The [adapter](../tests/module06_action_adapter.py) implements the Compose lifecycle and the existing 15 scenario action interfaces. Its entry point is `run_offline_adapter`. It accepts a rendered config, checkout and artifact paths, immutable image IDs, project/run/scenario identity, transport, probe, five independent observers and evidence root. The supplied transport runs a trusted Python fixture in a bounded child process with the Docker command description on stdin. It cannot select Docker as its executable through the request. In-memory replay is also supported. No production daemon connector, automatic client construction or CLI route to these commands is installed. The existing acceptance CLI still refuses `--execute` before setup.

The config guard validates the isolated project/group, service set, build paths, environment, commands, dependencies, internal network and mounts. Only after validation does the adapter add its own project-run ownership labels. Compose commands use that rendered object on stdin. Create prohibits build and pull. The probe container is created for identity validation; the adapter does not automatically start the standalone happy-path probe for every scenario. Instrumented scenario operations use the injected probe interface.

Command descriptions carry a per-call timeout of at most 30 seconds within the catalog deadline. The fixture process uses shell-free argv, bounded stdin, bounded stdout and stderr, and direct-child timeout/termination handling. Logs use a 200-line tail and a 100,000-byte combined cap. Cleanup has its own 30-second budget. A missing process result, overflow or timeout leaves execution incomplete. An unresolved mutation blocks removal. Injected in-process test doubles must honor the supplied deadline: Python callbacks are not forcibly interrupted. Process-group termination and a pinned live Docker context still require operational review.

## Ownership, continuation and artifact checks

1. List all names to detect collisions and list all resources carrying the exact Compose project label. Inspect only names matching either criterion. Reject a pre-existing project or conflicting name before creation. Reject oversized or ambiguous inventory.
2. Apply project/run/scenario-specific labels and a new random creation label to all six services, the three named volumes and the single internal network. Inspect the resulting exact set before starting services. Check project and service labels, replica names, full container IDs, operator-pinned image IDs, network ID and membership, and volume driver, scope, mountpoint and creation time. Fail closed on unexpected or image-added mounts, mismatched source/destination, wrong read/write mode, external network peers or foreign volume users.
3. Validate the operator bundle with the existing strict layout and pinned model/scaler/statistics/manifest checks. Compare ten byte digests from the worker mount namespace against the host files: model, four scalers, four statistics files and manifest. Bind sources and read-only flags must match. The tests use temporary synthetic bytes and explicitly substitute the host bundle validator for positive fixtures. The missing-bundle case uses the real validator.
4. Restart only for catalog IDs 9, 14 and 15. Require the same in-memory creation receipt, exact project resources, existing continuation guard, identical IDs, same checkpoint volume, unchanged host artifacts and an observed exited worker. Start the recorded worker ID. For case 14 an immediately rejecting process may exit before a second in-container digest read; its evidence binds the first runtime read and the unchanged host files and mount identities. Record the pre-restart exit separately from the final exit.
5. Remove only validated container IDs, network ID and exact volume names. Reinspect the full remaining inventory before each removal and confirm absence afterwards. Stop at the first mismatch or cleanup failure. An interrupted create without a complete receipt is intentionally left for operator inspection. Volume names and metadata are not immutable daemon-issued volume IDs. Labels and in-memory receipts are consistency checks, not attestation or protection against another daemon administrator. An exclusive isolated context is a live prerequisite.

## Catalog actions

The [original catalog](../tests/module06_scenario_runner.py) remains authoritative for each precondition, setup, expected result, evidence set and timeout. The adapter passes run identity to the probe, observes assignment, issues the prescribed deliveries/faults, waits for commits or worker exit, and captures observations after each delivery. Each scenario uses the same validated resource setup and exact-target cleanup. Each reaches its original typed verifier via the existing dispatch path.

| ID | Action | Required scenario-specific observation |
|---|---|---|
| 1 | Observe fresh assignment and deliver offset zero | Initial position and first checkpoint |
| 2 | Deliver cycles 1–29 | Warmup window, next offset and empty sinks |
| 3 | Complete cycle 30 | Prediction, direct inference, both sinks and checkpoint |
| 4 | Continue to cycles 31 and 32 | Three predictions correlated to source timestamps and rolling windows |
| 5 | Reach cycle 30 and capture identity | Input record, Kafka key, payload ID and versions |
| 6 | Reach cycle 30 and query persistence | Measurement, tags, source time and fields |
| 7 | Capture the accepted prefix | SQLite offset and group next position |
| 8 | Signal the worker after a valid prefix | Final inspected exit, checkpoint and cleanup; SIGTERM and SIGINT require separate trials |
| 9 | Stop after cycle 30, authorize same-worker restart, deliver cycle 31 | Both exits, same group and checkpoint, continued window |
| 10 | Follow valid prefix with malformed features | Failure before invalid output or state advance |
| 11 | Arm invalid model output before cycle 30 | Fault observation, nonzero exit and no invalid persistence |
| 12 | Deliver cycles 1, 2, 2, 2, 1; make the second duplicate conflict | Per-delivery checkpoint hash, group position, preserved window and no sinks |
| 13 | Deliver cycles 1 and 3 | Gap reset, new warmup and committed accepted input |
| 14 | Interrupt after first checkpoint and before commit; authorize restart | Missing committed offset and actual reconciliation rejection |
| 15 | Interrupt after output and before checkpoint; authorize restart | Crash/restart exits, replay positions, physical records and stable logical ID |

The probe must implement begin, assignment observation, delivery, commit observation, phase capture and fault arming as applicable. Test doubles cover their dispatch. A production-quality bounded probe and independently collected real phase snapshots are outstanding. Scenarios 10 and 11 still require a fresh isolated run for each invalid-input or model-output variant. No synthetic fault is proof that a real fault occurred.

## Evidence

An exclusive run/scenario directory records the plan before setup and retains execution history and failure diagnostics. Worker exit comes from inspected final state; a log marker cannot supply it. The separately collected Docker observation must agree on project, worker ID and applicable phase exit. Original source observations enter the canonical verifier in memory. Persistence redacts known sensitive fields and strings. For this adapter, opaque logs, standard streams and wire/key hex are always withheld from canonical evidence on disk; redaction also withholds the raw envelope bytes. Command logs retain byte count, digest and strictly formatted worker-exit markers. Inspect environments and raw process output are not written to the lifecycle report. Withheld data limits later independent reconstruction. Stored hashes establish integrity only. Origin is synthetic and authenticity unverified.

A demonstrated contradiction can return FAIL. Missing actions, observations, final state, ownership, provenance, bounded collection or cleanup cannot yield PASS. All 15 real-service verdicts and the seven supplemental real-service cases remain **INCOMPLETE**.

## ASGI lifecycle

**Yes, the web process can terminate while its consumer is processing.** The [FastAPI lifespan](../ml/prediction/main.py) validates the checkpoint path, starts a daemon thread, yields without waiting for readiness, then calls service close without joining. An offline characterization used the actual lifespan and a real thread blocked on a test event. Lifespan returned after close while the daemon remained alive. The test then released and joined its own thread. No web server, model or external client was constructed.

The [consumer](../ml/prediction/service.py) checks stop around the bounded iterator and before processing a message. An active prediction, sink operation, checkpoint save or offset commit can continue after the signal. The streaming thread records a terminal reason, clears readiness and closes its producer, consumer, Influx client and checkpoint. ASGI close can overlap that work. Producer flush and close have individual timeouts; this gives no overall join deadline. A daemon's failure can make readiness fail without causing the web process to exit nonzero.

**Proposal requiring separate approval:** initialize/reset stop before starting the consumer; make lifespan teardown request stop in a finally block; give the consumer sole ownership of its active resources; await a bounded thread join off the event loop. On expiry, record a terminal shutdown error and hand escalation to the supervisor. Test idle shutdown, processing during stop, startup cancellation, multiple cleanup errors and a blocked client. A bounded join detects an overrun; it cannot safely kill a Python thread or undo sink effects. No ASGI or production code was changed.

## Offline validation and approval

| Selection | Passed | Passing subtests |
|---|---:|---:|
| Original Phase 2A.11 selection before and after this work | 676 each | 5 each |
| New adapter and lifespan tests | 49 | 0 |
| Adapter, canonical collector and dispatch subset | 103 | 0 |
| Expanded selection including Phase 2A.12 | 725 | 5 |

All final selections had zero failures, skips, deselections and pytest warnings. Counts overlap. The following PowerShell commands identify the comparable and expanded selections from the Module 06 worktree.

```powershell
$env:PYTHONPATH='D:/My Projects/MyFYP/predictive-maintenance-system/.venv/Lib/site-packages'
$env:PYTHONDONTWRITEBYTECODE='1'
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD='1'
$py='C:/Users/gmust/.codex/visualizations/2026/11/23/01a2071c-4db9-7c32-82ce-c2c715988bd9/module04-venv/Scripts/python.exe'
$all = @((Get-ChildItem tests/module0[456]_*checks.py).FullName) + @('tests/test_prediction_contiguity.py','tests/test_prediction_checkpoint.py','tests/test_sequence_validation.py','tests/test_phase2_sequence_classification.py','tests/test_artifact_line_endings.py','tests/test_module06_phase2a10_characterization.py','tests/test_module06_phase2a11_cleanup.py')
$baseline = @($all | Where-Object { [IO.Path]::GetFileName($_) -ne 'module06_action_adapter_checks.py' })
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @baseline
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/module06_action_adapter_checks.py
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/module06_action_adapter_checks.py tests/module06_evidence_collector_checks.py tests/module06_dispatch_checks.py
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @all
& $py tests/module06_scenario_runner.py --execute
git diff --check
```

Before a live run, approve an exclusive isolated daemon/context and ownership lease, trusted immutable images and operator artifact delivery, real variant-specific probes, bounded transport and descendant handling, independent evidence collection, cleanup recovery and evidence access/attestation policy. Validate Docker/Compose version compatibility, including image-declared volumes, network attachment reporting and actual rendered config. Unexpected resources are rejected. No image was built, pulled or inspected, and no real Docker, Kafka or InfluxDB endpoint was contacted.

## Changed files

- Created this report, tests/module06_action_adapter.py, and tests/module06_action_adapter_checks.py.
- Updated docs/MODULE6_HOSTED_ACCEPTANCE.md, tests/module06_execution_infrastructure.py, tests/module06_evidence_collectors.py, and tests/module06_scenario_runner.py.
- Git inventory contained 59 changed or untracked paths. Seven belong to this phase. The separate scan of 46 untracked or phase-edited paths found zero whitespace issues.
