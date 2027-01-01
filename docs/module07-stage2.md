# Module 07 Stage 2 anomaly event logging

The existing detect endpoint persists events in PostgreSQL using the existing AnomalyRecord table and event ID primary key. Stage 1 IDs remain stable. Query routes, authentication, role requirements, and detection parameters retain their existing behavior. The alert routes and schema are outside this stage.

## Persistence and response

The logger validates each batch, normalizes timestamps to UTC, and processes candidates in cycle order. A PostgreSQL transaction-level advisory lock serializes decisions for each dataset, unit, and run under the backend's default read-committed isolation. SQLite takes a database write lock before reading existing events. Inserts use the primary key with ON CONFLICT DO NOTHING. When a row already exists, the logger compares its original detection fields and reports a conflict if those fields differ. A later lifecycle status change is preserved. Contradictory copies of an ID in one batch are rejected, and identical copies are collapsed.

The detect response retains message, new_events, total_detected, and anomalies. It adds existing_events, conflicting_events, conflicting_event_ids, suppressed_events, and suppressed. Suppression entries include the event ID, cycle, sensor, method, severity, and reason. A persistence error rolls back the batch and returns HTTP 503 with a generic error detail. If the connection is lost during commit, a retry can reconcile the outcome through the same stable IDs.

## Suppression policy

The first anomaly for a dataset, unit, run, sensor, and detection method is logged immediately. Later detections for that signal are evaluated against the recorded episode. Configuration is in whole cycles.

| Environment variable | Default | Purpose |
| --- | ---: | --- |
| ANOMALY_DEBOUNCE_CYCLES | 3 | Suppress repeat detections with a cycle gap below this value |
| ANOMALY_COOLDOWN_CYCLES | 10 | Minimum cycle gap for a recovered signal or noncritical escalation to log again |
| ANOMALY_RECOVERY_CYCLES | 3 | Consecutive evaluated healthy cycles needed before a new episode can be logged |
| ANOMALY_ESCALATION_STEPS | 1 | Minimum increase on the low, medium, high, critical severity scale for noncritical escalation |

Debounce and cooldown may be zero. Cooldown must be at least the debounce period. Recovery must be positive, and escalation requires one to three steps. A transition to critical bypasses debounce and cooldown. Repeated critical detections that belong to the same episode appear in the suppression results with their severity and reason. A persistent signal after cooldown emits again only after verified recovery or a sufficient severity increase. If overlapping requests reach the logger out of order, a candidate at or below the severity of a later stored event is reported as a historical repeat unless the available telemetry shows recovery between them.

Persisted events act as episode anchors across requests and restarts. Persisted InfluxDB readings supply recovery evidence when included in the requested lookback. A reading counts toward recovery only if the same detector evaluated it and found it healthy. Missing cycles, invalid readings, and Z-score warmup break a consecutive sequence. If the lookback omits the recovery readings, suppression remains conservative until a lookback includes them or the severity escalates. No additional database state is required.

The focused integration checks use temporary SQLite databases and mocked InfluxDB calls. They exercise real transactions, concurrent requests, restart behavior, and HTTP response compatibility. The PostgreSQL implementation uses the existing database contract and requires no migration.