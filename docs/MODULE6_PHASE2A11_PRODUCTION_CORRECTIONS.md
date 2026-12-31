# Module 06 Phase 2A.11 production corrections

The isolated worker now reports failure when an active record fails during shutdown, when an exception has an empty message, or when cleanup alone fails. A clean cooperative stop still exits zero. This phase used offline tests on `codex/module06-training-inference-acceptance` at `33d77ba3a6509749bb3f3a478ddd56b59b17838c`. The initial inventory contained eight modified tracked files, 39 Git-visible untracked files and the ignored Phase 2A.10 characterization file. Earlier work was preserved.

## Original reproductions and corrected outcomes

| Before | After |
|---|---|
| A processing exception arriving after the stop event was set left the terminal reason unset and the worker returned zero. | An escaping consumer exception sets the reason regardless of stop state. The failing record cannot proceed to checkpoint save or input commit; the loop terminates. |
| An exception with an empty message produced an empty reason. The worker tested its truthiness. | The reason includes operation and exception type. The worker tests presence explicitly. Even a synthetic empty error string yields exit 1. |
| Client exception messages and tracebacks could expose connection or record details. | Terminal processing and cleanup diagnostics report fixed operation labels and exception types. Three exact, fixed checkpoint explanations may also appear. Tests check both stored state and captured logs for a synthetic secret. |
| A flush exception could mask the processing error and skip later closes. | The processing reason remains primary. Each applicable cleanup operation is attempted and its failure logged separately. |
| A cleanup-only failure could escape without setting the terminal reason. | The consumer records the first cleanup failure when processing ended cleanly. The worker exits 1. A direct service close raises with the collected cleanup diagnostics. |

The [Phase 2A.10 audit](MODULE6_PHASE2A10_PRODUCTION_BEHAVIOR_AUDIT.md) preserves the original evidence. Before this change the original nine cases passed. Running the corrected expectations against unchanged production yielded **10 failures and 5 passes**: four of the original nine cases and all six initial cleanup regressions failed. Three additional tests subsequently exercised direct close and the actual script entry point.

## Implementation and resource ownership

- [PredictionService.start_consumer](../ml/prediction/service.py) resets error state at entry. It records the stage and type of an escaping exception, preserves the existing fail-stop path, clears readiness, and retains the primary reason throughout finalization.
- [PredictionService._close_resources and PredictionService.close](../ml/prediction/service.py) attempt producer flush, producer close, consumer close, Influx client close, and active checkpoint close in order. A failure in one operation does not skip the remaining attempts. Only the consumer finalizer supplies the local checkpoint handle. The synchronous writer is managed through the Influx client. Each operation is attempted once per invocation.
- [The isolated worker's main function](../tests/module06_integration_worker.py) checks whether the error state is present. Clean completion returns 0. A recorded processing or cleanup failure raises and produces process status 1. Subprocess regressions exercise the script with an injected service.

The installed kafka-python producer flush takes a timeout, returns None on normal completion and raises on timeout. A completed future may have failed. For an implementation returning pending counts, integer zero is accepted; a positive count or unexpected result fails cleanup. Flush and producer close each receive a 10-second timeout. The installed producer close calls its own internal flush. These bounds do not establish a deadline for the entire teardown, or prove a record persisted.

## Regression results

| Selection | Passed | Passing subtests |
|---|---:|---:|
| Original Phase 2A.7–2A.9 focused selection | 209 | 0 |
| Phase 2A.10 nine cases with corrected expectations | 9 | 0 |
| New Phase 2A.11 cleanup and worker checks | 9 | 0 |
| Module 06 training, inference, dataset and checkpoint evaluation | 86 | 0 |
| Historical Module 04–06 selection | 514 | 5 |
| Expanded Module 04–06 selection | 658 | 5 |
| Expanded selection plus both nine-case files | 676 | 5 |

All final selections had zero failures, skips, deselections and pytest warnings. The comparable pre-change expanded selection passed 658 tests and five subtests. Counts overlap. The nine original tests and the nine new tests are different selections. The execution guard returned 2. Tracked changes passed `git diff --check`; untracked file whitespace was checked separately.

Exact PowerShell selections from the Module 06 worktree:

```powershell
$env:PYTHONPATH='D:/My Projects/MyFYP/predictive-maintenance-system/.venv/Lib/site-packages'
$env:PYTHONDONTWRITEBYTECODE='1'
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD='1'
$py='C:/Users/gmust/.codex/visualizations/2026/11/23/01a2071c-4db9-7c32-82ce-c2c715988bd9/module04-venv/Scripts/python.exe'
$all = @((Get-ChildItem tests/module0[456]_*checks.py).FullName) + @('tests/test_prediction_contiguity.py','tests/test_prediction_checkpoint.py','tests/test_sequence_validation.py','tests/test_phase2_sequence_classification.py','tests/test_artifact_line_endings.py')
$historical = @((Get-Content docs/MODULE6_HOSTED_ACCEPTANCE.md | Select-String "^    'tests/.+\.py'$").Line.Trim().Trim("'"))
if ($historical.Count -ne 32) {throw 'Unexpected historical selection'}
$focus = @(Get-ChildItem tests/module06*checks.py | Where-Object Name -Match 'dispatch|scenario_(runner|verifier)|evidence_(contract|collector|trust)|runner_integration|service_adapter|coverage_closure' | ForEach-Object FullName)

# Original baseline before changing expectations
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @all
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/test_module06_phase2a10_characterization.py

# Pre-fix red run with the first six new tests
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/test_module06_phase2a10_characterization.py tests/test_module06_phase2a11_cleanup.py
# Initial post-fix smoke run: 17 passed
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/test_module06_phase2a10_characterization.py tests/test_module06_phase2a11_cleanup.py tests/module06_recovery_diagnostic_checks.py

# Final selections
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @focus
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/test_module06_phase2a10_characterization.py
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/test_module06_phase2a11_cleanup.py
& $py -m pytest -p no:cacheprovider -q -rs --tb=short tests/module06_focused_checks.py tests/module06_inference_validation_checks.py tests/module06_dataset_validation_checks.py tests/module06_checkpoint_evaluation_checks.py
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @historical
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @all
& $py -m pytest -p no:cacheprovider -q -rs --tb=short @all tests/test_module06_phase2a10_characterization.py tests/test_module06_phase2a11_cleanup.py
& $py tests/module06_scenario_runner.py --execute
git diff --check
```

## Test changes and acceptance boundaries

The updated Phase 2A.10 file keeps cooperative shutdown, partition rejection, restored duplicate behavior and post-effect acknowledgement-loss coverage. The new Phase 2A.11 file covers flush exceptions, pending records, consumer close failures, multiple cleanup failures, retained primary error, stale state reset, direct close and script exit codes. Failure tests check that no checkpoint save or input offset commit follows the injected processing failure.

Producer doubles in `module06_focused_checks.py`, `module06_inference_validation_checks.py`, `module06_recovery_diagnostic_checks.py`, `test_prediction_checkpoint.py` and `test_prediction_contiguity.py` now accept the timeout argument. The recovery diagnostic and contiguity tests also assert the corrected safe error state. Two filename-specific exceptions in this worktree’s .gitignore expose the Phase 2A.10 and 2A.11 regression files to Git. Neither file is staged. No acceptance verifier required modification. Clean shutdown still needs successful exit and cleanup observations. Malformed input and invalid output still require fail-stop evidence. An observed processing failure with exit zero still fails the supplemental verifier. Restart and replay evidence requirements remain in force.

V1 retains the single input partition, single checkpoint owner and multiple resident engine windows. Valid conflicting duplicates and older cycles are skipped after validation; durable historical conflict detection is unsupported. No prediction calculation, model/scaler compatibility check, prediction ID, checkpoint schema, restoration rule or persistence order changed.

## Remaining limits

The ASGI lifespan still uses a daemon consumer thread without a bounded join or a mapping from consumer failure to the web-process exit code. The web lifespan and worker may both call cleanup. Per-invocation attempts do not establish concurrent close safety. Separately, inspection of the temporary history reader shows that a close exception in its finally block could obscure a preceding history-read exception. This nested failure was outside the confirmed teardown reproduction and remains untested and unchanged.

All **15 catalog scenarios and seven supplemental real-service cases remain INCOMPLETE**. Acceptance still needs approved isolated execution, independent phase and sink observations, bounded collection, verified ownership and cleanup, and trustworthy evidence. No live adapter was introduced.
