# Module 09 Stages 1–3 — RUL and alert email

## Prediction integration

In ml/prediction/service.py both process_record (streaming) and build_request_prediction (request inference) use PredictionService.publish_prediction. With a producer configured it sends JSON to rul-predictions and waits for Kafka acknowledgement before the synchronous InfluxDB write to rul_predictions. A Kafka prediction can therefore produce an alert even if the later InfluxDB write fails. Influx-only writes do not generate Kafka alerts. The existing evaluate-rul API was manual. The dashboard reads existing alerts and supports lifecycle actions.

Compose sets ALERT_KAFKA_SERVERS to kafka:9092 and PREDICTION_OUTPUT_TOPIC to rul-predictions for the backend. Without a broker setting the manual route and post-commit mail remain available. The alerts router lifespan runs a subscriber in consumer group pms-module09-rul-alerts. It shares the existing single-partition output and does not run inference, read the Module 06 checkpoint or poll InfluxDB. Deploy the subscriber before starting new prediction runs. A fresh group starts at the live edge observed on assignment to avoid sending historical email. Use a stable group and retain its offsets.

On assignment the subscriber replays retained history below the committed boundary solely to rebuild the highest valid cycle per dataset, engine and run, including healthy and suppressed records. It accepts strictly newer cycles. Live records advance the group offset only after processing. Malformed records are skipped with an offset-only warning. Database failures interrupt consumption and reconnect without acknowledging the failed record. Kafka retention bounds history reconstruction. Losing group offsets resets the live boundary. Replaying a large topic has startup cost and memory scales with distinct runs. PostgreSQL advisory locks serialize competing alert writers by run. SQLite tests exercise the separate SQLite locking path.

| RUL in cycles | Default action |
| --- | --- |
| Invalid, negative, nonfinite | No alert |
| 0 through 30 inclusive | Critical |
| Above 30 through 60 inclusive | Warning |
| Above 60 | Healthy |

Set ALERT_RUL_CRITICAL and ALERT_RUL_WARNING to finite values with 0 ≤ critical < warning. An active or acknowledged alert blocks repeats. A resolved alert blocks reopening for ALERT_COOLDOWN_MINUTES (default 60). A newer critical crossing may bypass a warning, leaving the warning's lifecycle intact. Persisted alert cycles prevent replay even after cooldown. The manual API uses the same persistence checks but does not populate the stream's healthy-cycle history. Existing acknowledgement, resolution, audit response shapes and roles remain unchanged.

## Notification policy

New warning and critical rul_low alerts and high and critical anomaly alerts enter a bounded, in-memory queue after the outer transaction commits. Existing Module 07 promotion logic is unchanged. Only active, verified Admin and Maintenance Engineer accounts at dispatch time qualify. Each normalized email address receives a separate message. No recipient list or SMTP exception text is persisted in audit details.

The worker uses SMTP_HOST, SMTP_PORT, SMTP_FROM, SMTP_USER and SMTP_PASSWORD with certificate-verified STARTTLS. FRONTEND_URL should point at the authentication directory or frontend root so the dashboard link resolves. ALERT_EMAIL_ATTEMPTS defaults to 3 including the first attempt (allowed 1–5). ALERT_EMAIL_TIMEOUT_SECONDS defaults to 10 per socket operation (allowed 1–60). Connection failures and explicit transient rejections use bounded exponential backoff. Permanent rejections stop immediately. An ambiguous disconnect during submission is recorded as unknown and is not automatically retried.

A unique email_claimed audit ID reserves the alert before SMTP. Database sessions are closed during delivery. email_result contains aggregate accepted, failed and unknown counts. email_unconfigured and email_no_recipients identify skipped sends. Acceptance means SMTP handoff only. A claim without an outcome requires review. Pending notifications now survive queue saturation and process loss before a claim, as described below. No schema change is included.

## Stage 2 lifecycle and history

Admin and Maintenance Engineer may acknowledge an open alert. Only Admin may resolve an open or acknowledged alert. Resolution is terminal. The next eligible occurrence after cooldown creates a distinct alert and retains the previous history. The exact cooldown cutoff is still suppressed. The first later instant is eligible, subject to cycle, event and active-alert rules. The anomaly bridge retains its signal-specific event suppression and source IDs. Different signals at the same cycle can represent distinct events.

A conditional UPDATE RETURNING applies the source-state predicate as part of the write. The audit insert commits with that update. Missing IDs return 404, disallowed transitions return 409, prohibited roles return 403 and persistence failures return 503. A failed audit insert rolls back the state mutation.

GET /api/alerts accepts dataset_id, unit_id, run_id, status, severity and alert_type. Results sort by creation time descending then ID ascending. GET /api/alerts/{alert_id}/audit accepts optional dataset_id, unit_id and run_id scope. A scope mismatch returns 404. Audit history sorts by timestamp then audit ID ascending. Both take limit (1–200, default 50) and offset (0–100000, default 0). Unknown and repeated parameters return 422. Use successive pages until a short page. The existing list total is an exact database count. Bounded result pages do not cap the cost of counting or sorting matching rows.

## Stage 2 recovery and monitoring

The immutable audit trail doubles as a per-alert outbox. The application session hook inserts email_pending in the alert transaction. A failed intent write rolls back the creation and prevents the stream offset commit. The in-memory queue accelerates delivery after commit. Only explicitly marked open and acknowledged alerts without email_claimed qualify for recovery. No historical bulk mail is inferred from old created rows. At startup and every 30 seconds the worker checks up to 32 pending IDs in primary-key order. A full page advances the cursor. A shorter page resets it. Other workers can select the same page but only one can commit the deterministic claim.

A failed claim write sends nothing and leaves the intent recoverable. A committed claim is never automatically resent. Death after that commit, including before the first SMTP call or between recipients, can leave missing deliveries. Failure to record the result after handoff leaves an unresolved claim. Review provider evidence before any manual resend. Explicit failures after retry exhaustion, unavailable SMTP configuration and no recipients are terminal for that claim. Recovery does not infer inbox receipt or retry unknown submissions.

### Check interrupted deliveries

If a worker stops after claiming an email, the provider may already have
accepted it. On startup and every 15 minutes, the worker warns if a claim
at least 15 minutes old has no recorded outcome. This is a review reminder.
Long deliveries may still be running.

1. From the configured backend directory run `python -m app.alert_email`.
   The default command is read-only. It lists alert IDs, claim IDs and UTC times.
2. Verify that the original worker stopped sending. Match the provider history
   against the alert time, expected recipients and `X-PMS-Claim-ID` header.
   Each new message for an alert carries the same claim ID. Older mail may
   lack the header. A missing log entry alone cannot establish rejection.
3. Record the operator, supporting provider records and each recipient outcome
   in a restricted operations ticket. Leave the claim open if the worker
   might still be sending or any recipient outcome is uncertain.
4. An authorized operator with backend database access can record the review.
   Replace the example claim and ticket with the identifiers from steps 1 and 3.
   Use `accepted` for all accepted, `rejected` for all rejected or `mixed` when
   both outcomes occurred and every recipient is accounted for.

       python -m app.alert_email --reconcile CLAIM_ID --outcome accepted --evidence OPS-42 --worker-stopped

The command trusts the operator's attestation and does not contact the provider.
It adds one immutable `email_reconciled` event and keeps the original claim.
Repeated reviews, claims under 15 minutes old and claims with an existing outcome
are refused. Only the review status is displayed in Alert Center. Use an opaque
ticket ID, never an email address, credential or message body.

Both a recorded review and an ordinary worker result remove the claim from the
review queue. Neither requeues mail. Escalate confirmed failures separately.
Unknown counts in a recorded `email_result` still need review in Alert Center.
SMTP acceptance alone cannot establish inbox delivery.

The worker reports fixed process-local counters via app.alert_email.snapshot() and aggregate logs during scans. queued counts durable intents, saturated counts missed in-memory enqueues, recovered counts recovery dispatch attempts and duplicates counts already-claimed attempts. accepted, failed and unknown count recipient outcomes. retries counts additional SMTP attempts. worker_errors counts processing or recovery exceptions. Counters reset on restart. They contain no recipient labels, message bodies or configuration secrets.

This design needs no migration for pre-claim recovery. For independently resumable recipient retries, propose a dedicated table in a later approved change. It would need one unique alert and recipient pair, a due-time index, attempt count, claim lease, retry schedule and terminal outcomes. Ambiguous submissions must remain quarantined even after lease expiry. Keep the current approach until that broader guarantee is required. Evaluate PostgreSQL scan cost as the audit history grows.

## Stage 3 Alert Center

Open alerts.html in the dashboard. The four summary counts are fleet-wide. The history table uses GET /api/alerts with 25 rows per page and displays severity, type, alert ID, engine identity, run, cycle, description, status and creation time. Combine dataset, unit, run, type, severity and status filters. Apply submits text changes, changing a selection applies the form, Reset clears it and Refresh reloads the current page. Pages follow the API order and offset cap. Refreshing replaces rows and dismisses any stale detail selection.

Details opens GET /api/alerts/{id} and GET /api/alerts/{id}/audit. The panel shows acknowledgement, resolution and the available actor IDs and notes. Load more history retrieves another 25 records. Incomplete pages do not establish a final email outcome. The source link opens anomalies.html with an encoded event_id. The current prediction dashboard has no URL contract for dataset, unit and run together, so RUL rows show the identifiers without an invented deep link.

All four roles can inspect alerts. Admin and Maintenance Engineer can acknowledge open alerts with POST /api/alerts/{id}/acknowledge. Admin can also confirm resolution of open or acknowledged alerts with POST /api/alerts/{id}/resolve. Floor Operator and Viewer see only read controls. API permissions remain authoritative. Requests use the shared authenticated dashboard helper with its timeout and session handling. Route IDs and filters are encoded. The UI uses text nodes, guards against concurrent submissions and ignores stale responses.

| Audit evidence | Display and interpretation |
| --- | --- |
| email_pending | Pending at the last recorded step |
| email_claimed | Claimed, no outcome recorded. A claim can outlive the worker |
| email_result | Separate SMTP accepted, failed and unknown counts. Acceptance does not establish inbox delivery |
| email_reconciled | An operator recorded a provider review. This does not trigger redelivery |
| email_duplicate | Suppressed duplicate dispatch. This leaves any previous outcome visible |
| email_unconfigured or email_no_recipients | No SMTP configuration or no eligible recipients |
| Missing or malformed records | No evidence or incomplete record. No success or failure inferred |

Stage 2 recorded duplicates only as aggregate counters. Stage 3 appends at most one email_duplicate audit row per explicitly queued alert when a repeated dispatch encounters an existing claim. Historical suppressions cannot be reconstructed. Alert-level deduplication that creates no new dispatch is separate. Only validated aggregate email counts are exposed as email audit details. Recipient addresses and message bodies are excluded. No migration is required.

## Offline verification and next steps

The Module 09 suites use temporary SQLite, mocked Kafka and SMTP, and the actual prediction publishing method with a fake producer. Run with backend and prediction test dependencies available.

    python -m pytest -q tests/module09_rul_alert_checks.py tests/module09_email_notification_checks.py tests/module09_alert_lifecycle_checks.py tests/module09_alert_history_checks.py tests/module09_delivery_reliability_checks.py tests/module09_dashboard_checks.py tests/module09_notification_ui_checks.py

The dashboard checks use Node 22 and jsdom from the existing tests/module08-dom lockfile. The notification tests pass real FastAPI responses from temporary SQLite through the DOM harness. They do not validate a deployed browser or real mail delivery.

Validate broker assignment, retention and reconnect behavior, PostgreSQL concurrency, real SMTP/TLS and the deployed dashboard link separately before release. Review durable retry requirements and operational monitoring before expanding delivery guarantees.

## Stage 4 acceptance and deployment

| Required submodule | Offline evidence | Remaining validation |
| --- | --- | --- |
| RUL Threshold Alerting | Actual publisher method, injected consumer, inclusive thresholds, replay and offset failure | Live Kafka assignment and recovery |
| Anomaly Event Alerts | Persisted high and critical events, source links, escalation and replay through the existing bridge | PostgreSQL transaction and lock behavior |
| In-App Notification Center | Shipped Alert Center, role controls, details, evidence rendering, failures and stale responses in jsdom | Deployed browser navigation and authentication |
| Email Notification Service | Mock SMTP, verified roles, escaped content, bounded attempts, recovery and ambiguous submission | TLS, provider responses and inbox checks |
| Alert History Log | FastAPI lifecycle and filtered, stable alert and audit pages using SQLite | PostgreSQL query costs under load |
| Alert Deduplication | Independent identities, cooldown and concurrent claims using SQLite | Multiple PostgreSQL writers |

### API and deployment checklist

All seven alert operations use the existing authenticated routes. Alongside the three reads and two state mutations above, POST /api/alerts/evaluate-rul evaluates a supplied prediction and POST /api/alerts/from-anomaly/{event_id} promotes a persisted source. Both require Admin or Maintenance Engineer. Automatic creation uses the existing Kafka output and Module 07 event transaction. Manual operations share the same alert tables and notification hooks.

Deploy the backend requirements and the matching dashboard together. Use the existing PostgreSQL schema, the same thresholds and cooldown on every API worker, synchronized clocks, and a single prediction partition. Run the API with lifespan enabled so the email hooks and subscriber start. Configure SMTP and HTTPS frontend settings separately from CI. Confirm eligibility and monitor queue saturation, claim age and unresolved outcomes. The queue holds up to 512 IDs per worker in memory. Database intents cover the pre-claim gap. A claim without a recorded outcome after termination requires manual provider reconciliation even if no message was sent. Do not clear claims to force a resend.

PMS Python CI includes all seven Module 09 suites on main pushes and pull requests into main. Install CPU PyTorch for the prediction import and use npm ci in tests/module08-dom for jsdom. The job disables SMTP and the live subscriber, requires at least 122 cases without skips and feeds the final gate. Hosted execution is pending publication. Offline evidence does not certify production operation.
