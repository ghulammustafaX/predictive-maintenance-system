# Module 07 implementation

Module 07 detects anomalies in stored engine telemetry, records anomaly episodes, and exposes them through the existing Anomalies and Alert Center pages. All detection and event decisions are scoped to a dataset, engine unit, and run.

## Six submodules

1. **Z-score detector.** Uses finite values from strictly earlier cycles and a rolling population mean and standard deviation. The default window is 100 cycles with at least 10 readings per sensor. The deviation floor suppresses constant and near-constant baselines. Both tails contribute an absolute score. Window, history minimum, deviation floor, and four severity thresholds are configurable through the detector interface.
2. **Threshold rules.** Accept finite upper or lower engineering bounds and configurable severity boundaries. Missing or non-finite values are skipped. Threshold events have their own method and stable IDs. The default catalogue remains a legacy reference. FD002 and FD004 each have multiple operating conditions, so a common raw-sensor bound can flag a regime change. See [Stage 1 detection](module07-stage1.md) for score normalization and configuration.
3. **Isolation Forest.** Fit explicitly on complete finite sensor rows from a predefined training cohort. Choose the sensors, reference population, seed, contamination, and estimator count before held-out evaluation. Time ordering and canonical engine identity must be retained, including cohort qualification where C-MAPSS numbering restarts across partitions. Fit excludes held-out rows and labels, and prediction rejects overlap with training engines. The fingerprint includes features, parameters, reference input, and the scikit-learn version. The offline interface is currently separate from on-demand API detection.
4. **Event logger.** Stores UTC detection timestamps, severity, status, identity, method, cycle, value, and score in the existing AnomalyRecord table. Stable event IDs and the primary key provide replay protection. Existing records with different detection fields are reported as conflicts, and a database failure rolls back the transaction.
5. **False-positive suppression.** Scopes episodes to dataset, unit, run, sensor, and method. Defaults are a 3-cycle debounce, a 10-cycle cooldown, and 3 consecutive evaluated healthy cycles for recovery. Persistent observations are suppressed unless recovery or escalation permits a new event. A transition to critical bypasses the debounce and cooldown windows. Persisted events anchor episodes across restarts, and healthy readings in the requested telemetry lookback supply recovery evidence. See [Stage 2 logging](module07-stage2.md) for environment settings and suppression reasons.
6. **Anomaly-to-alert bridge.** Newly persisted high and critical events automatically enter Alert Center. Admins and maintenance engineers can manually promote low and medium events from the anomaly table. The API also supports manual promotion of previously logged events. The bridge records the source event ID, uses run-level deduplication and cooldown, and permits critical escalation past a lower-severity alert. Automatic writes include the event, alert, and creation audit in one transaction. See [Stage 3 integration](module07-stage3.md).

## Dashboard and API

| Endpoint | Dashboard behavior |
| --- | --- |
| GET /api/anomalies | Filter FD001–FD004, engine, optional run, severity, detection method, and status together. The endpoint returns filtered totals and severity counts across all pages, with stable cycle and event ID ordering. |
| GET /api/anomalies/{event_id} | Open a detail panel from an anomaly row or follow a source link from Alert Center. |
| POST /api/anomalies/detect | Run detection for the selected engine and run. Display the result, alert count, and suppression reasons when returned. |
| GET /api/alerts | List alert type, severity, source anomaly, identity, cycle, message, state, and lifecycle times. Filter by severity or status and paginate. |
| GET /api/alerts/{alert_id} | Retrieve an individual alert. |
| GET /api/alerts/{alert_id}/audit | Retrieve the alert lifecycle audit trail. |
| POST /api/alerts/from-anomaly/{event_id} | Manually promote a stored event with replay protection. |
| POST /api/alerts/{alert_id}/acknowledge | Acknowledge an open alert. |
| POST /api/alerts/{alert_id}/resolve | Resolve an active alert. |

The anomaly page resets to FD001, unit 1, with optional filters cleared. A run ID is optional for history and required for detection. The pages replace displayed rows on refresh or navigation, deduplicate returned row IDs, and ignore stale responses. Concurrent inserts can move page boundaries because the API uses offset pagination. Dynamic data is rendered as text, source link parameters are encoded, and the pages reuse the shared sign-in and refresh flow. Errors, empty results, and deadlines are shown in the page.

| Role | View anomalies and alerts | Detect, promote, acknowledge | Resolve |
| --- | --- | --- | --- |
| Admin | Yes | Yes | Yes |
| Maintenance Engineer | Yes | Yes | No |
| Floor Operator | Yes | No | No |
| Viewer | Yes | No | No |

## Offline acceptance and limits

Run the Module 07 check files with pytest in the backend test environment. The dashboard DOM checks also require Node.js and jsdom 26, installed in a test directory reachable through NODE_PATH or the repository node_modules directory. The DOM checks load the actual page markup and scripts with simulated API responses. The backend acceptance checks use ASGI requests with real token verification and role checks, temporary SQLite tables, and synthetic InfluxDB responses. These checks need no running services.

The tests verify the synthetic detection and alert workflow, role enforcement, qualifying recovery evidence, deduplication, and safe dashboard rendering. They do not establish FD001–FD004 threshold calibration, an Isolation Forest model fitted and validated on C-MAPSS, industrial performance, or a live PostgreSQL and InfluxDB deployment. The alert bridge persists alerts for Alert Center. Notification delivery is outside Module 07.
## Open original-scope discrepancy

The original Module 07 scope specifies InfluxDB for anomaly event logging. This candidate stores anomaly events in PostgreSQL in the existing AnomalyRecord table. InfluxDB supplies telemetry and recovery evidence. Anomaly events are never written to InfluxDB. PostgreSQL allows the event, alert, and audit write to share a transaction and keeps the current anomaly API on its existing database contract. The original storage requirement remains unmet unless the project owner explicitly accepts PostgreSQL as the replacement or implements the required InfluxDB persistence. Offline acceptance verifies the implemented PostgreSQL-compatible design through SQLite and mocked telemetry.
