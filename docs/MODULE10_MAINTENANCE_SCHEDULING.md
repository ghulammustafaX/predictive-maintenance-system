# Module 10 maintenance scheduling

Stages 1–3 cover creation, scoring, assignment, completion, review and scheduling. The README
uses different module numbering. No existing work-order API or model was found.
The calendar uses the existing order records. No additional notification or scheduling service is required.

## Creating an order

The standalone backend image starts `digital_twin:app`, which includes
`maintenance:app` and the dashboard stream. Compose starts `reporting:app`
to include those routes and the reporting API.
The legacy main:app target alone omits these routes. Existing bearer authentication
applies throughout.

POST /api/work-orders accepts a JSON body like this example. Choose a planned
date on or after the current UTC date.

```json
{
  "dataset_id": "FD001",
  "unit_id": "007",
  "run_id": "run-a",
  "title": "Inspect bearings",
  "description": "Check for excess bearing temperature",
  "category": "inspection",
  "planned_date": "2099-01-01",
  "use_prediction": true,
  "as_of_cycle": 85
}
```

Optionally provide anomaly_event_id or assigned_engineer_id. The server checks
source scope and engineer eligibility before inserting a planned order (201).
Omit use_prediction or set it to false to plan without a prediction. An order
without evidence records a planned decision. It does not verify the engine
against a fleet registry. Missing or mismatched requested evidence returns 422,
unavailable prediction storage returns 503, and duplicate active work returns 409.

GET /api/work-orders accepts dataset_id, unit_id, run_id, priority, status,
limit (1–200, default 50) and offset (0–100000, default 0). Results include
total and work_orders, newest creation first then ascending UUID.
GET /api/work-orders/{work_order_id} returns one order.

## Assignment and lifecycle

PATCH /api/work-orders/{work_order_id} accepts description, planned_date,
assigned_engineer_id, status, priority, completion, review and expected_version.
Pass the version returned by GET as expected_version to reject stale edits
with 409. Legacy clients may omit it. PostgreSQL serializes writes by row lock
and SQLAlchemy checks versions on update. Without a client version a later
serialized write may supersede an earlier assignment. Repeating an unchanged
assignment alone preserves the timestamp, version and history.

Admin PATCH with an eligible assigned_engineer_id moves an unassigned planned
order to assigned. Reassignment preserves in-progress work. Clearing assignment
before starting returns the order to planned. No load-based dispatch occurs.
For compatibility POST retains planned status even with a named engineer.
Engineer creation retains the Stage 1 ownership policy of assignment to self.
A start from a preassigned planned order records both transitions atomically.

| From | Allowed next states |
| --- | --- |
| planned | assigned, cancelled |
| assigned | in_progress, cancelled, planned on unassignment |
| in_progress | completed, cancelled |
| completed | verified on approval, in_progress on rejection |
| verified or cancelled | none |

Only the current engineer may submit completion. For example:

```json
{"status":"completed","completion":{"work_performed":"Replaced seal","findings":"Seal worn","recommendations":"Recheck at next inspection","parts_replaced":"Seal","duration_minutes":45}}
```

Parts and positive whole minutes are optional. The server records engineer ID
and UTC time. Completed orders accept only independent admin review. For example:

```json
{"review":{"outcome":"rejected","notes":"Repeat the pressure check"}}
```

Use approved to verify. Notes are required for both outcomes. reviewed_by and
reviewed_at identify the decision maker and time. A completer promoted to admin
cannot review their work. Rejection retains the report and decision until a
new completion replaces them. History retains all submissions. Legacy completed
orders without documented completion cannot be approved. Return them for rework.
Unassigned legacy completions return to planned on rejection. A conflicting
active duplicate must be resolved before reopening. Invalid transitions return
409, invalid payloads 422 and unauthorized operations 403.

## Workload and audit

List filters also include assigned_engineer_id, pending=true (planned or assigned)
and upcoming_days (0–365 inclusive from UTC today for pending tasks).
GET /api/work-orders/workload groups by non-null engineer ID and counts each
status, ordered by ID. Filter by engineer, dataset, unit and run. Only engineers
with matching orders appear. GET /api/work-orders/{work_order_id}/history
returns events ordered by version and sequence. Both use the list pagination
bounds. All existing read roles may view these resources.

History stores actor ID, UTC time, action and relevant changes, including
assignment IDs, transitions, priority edits, completion reports and reviews.
Account profiles are never joined into responses. Keep sensitive information
out of free-text fields. Each write flushes the order and history in one
transaction. No history update or deletion API exists. Database administrators
retain direct database access. This is not a tamper-proof ledger.

| Existing role | Access |
| --- | --- |
| Admin | Read, create, manage active orders, assign or clear engineers, approve priority changes and review |
| Maintenance engineer | Read all, create self-assigned orders and manage own assigned orders without priority overrides or delegation |
| Floor operator and viewer | Read all |

Assignees must be active, verified maintenance engineers. The API uses existing
roles without introducing site-level access controls.

## Evidence and priority

Anomaly events must match dataset, normalized positive unit and run. Future
event timestamps are rejected. Prediction lookup reads Module 06 rul_predictions
for the same identity over the 30 days before creation. Highest cycle wins,
then latest timestamp, then descending raw unit tag. Late lower cycles cannot
displace higher cycles. Supply as_of_cycle for a historical cycle ceiling on
both sources. Without it the decision uses evidence available at creation.
This does not reconstruct historical ingestion times.

The prediction JSON snapshot stores dataset, raw unit, run, timestamp, cycle,
RUL and available model and preprocessing versions. InfluxDB does not persist
the Kafka prediction ID. There is no cross-store foreign key or atomic snapshot.
Anomaly severity and RUL each contribute a rank. The higher rank wins, with
anomaly precedence for elevated ties. Missing sources contribute no elevation.
Invalid severity and negative, nonnumeric or nonfinite RUL are rejected.

| Priority | RUL cycles | Anomaly |
| --- | --- | --- |
| critical | 0–30 | critical |
| high | >30 through 60 | high |
| medium | >60 through 120 | medium |
| low | >120 or absent | low or absent |

Set WORK_ORDER_RUL_CRITICAL, WORK_ORDER_RUL_HIGH and WORK_ORDER_RUL_MEDIUM in
the backend environment before startup. Limits must be finite, nonnegative and
strictly increasing. Defaults are provisional application settings without
industrial safety certification.

original_reason retains the initial priority, basis, thresholds, cycle ceiling,
RUL and severity. New data does not trigger rescoring. Review new evidence
manually and use admin PATCH for an explicit change. Ordinary edits preserve
the approved priority, approver and creation evidence. A subsequent order after
closure evaluates evidence afresh. Automated reassessment and revision history
remain future work.

## Storage and rollout

Review scripts/migration_002_work_orders.sql for PostgreSQL after the users
and anomaly_records tables exist. Migration 002 adds only work_orders and its indexes
in one transaction. Existing metadata startup can also create a missing table.
IF NOT EXISTS does not reconcile schema drift. Check the schema before rollout.

The UUID string primary key identifies the order. Columns store engine scope,
title, description, category, planned date, state, priority, JSON snapshots and
UTC creation/update times. created_by, assigned_engineer_id and approved_by
reference users.id. anomaly_event_id references anomaly_records.event_id.
Referenced rows must be retained. Status and priority have check constraints.
A partial unique index prevents simultaneous active orders for the same dataset,
normalized unit, run and whitespace-normalized, case-folded category/title pair.
History and status/priority indexes support listing. Updates lock the order on
PostgreSQL. Failed writes roll back.

For an existing Stage 1 database review scripts/migration_003_work_order_lifecycle.sql
after 002 and before deploying Stage 2. Run 003 once only on a Stage 1 schema.
Fresh metadata-created Stage 2 tables already include these changes. The script
adds assignment, completion and review timestamps and user foreign keys, JSON
reports, version and an engineer/status/date index. It expands the status check
and active uniqueness to cover assigned orders. The history primary key
(order_id, version, sequence) indexes reads. Order and actor reference work_orders
and users. Existing rows start at version 1 without fabricated history or actors.

Roll back an uncommitted migration with ROLLBACK. After deployment disable work-order
writes and retain both tables. Restore the legacy main:app target to remove the
routes. Stage 1 cannot safely process assigned or verified states. Reconcile
those records and archive history before any schema downgrade.
Review foreign-key dependencies before deleting any referenced user or event.

Offline checks use temporary SQLite databases, synthetic users and mocked
prediction reads. PostgreSQL locking, live Flux execution, container startup
and end-to-end service behavior still require integration validation.


## Stage 3 dashboard and calendar

Open /dashboard/work-orders.html or /dashboard/maintenance-calendar.html under
the frontend root. Both use the PMS sidebar, authentication, request helper
and account role. Each links to the other. The shared dashboard index links to both pages. All four authenticated
roles have read access. Admin navigation and write controls remain role-specific.

### Finding work and history

The dashboard shows total orders and counts for each status and priority
over the complete filtered result. GET /api/work-orders accepts q for literal,
case-insensitive search in UUID, title and description, plus the existing
dataset, unit, run, assigned engineer ID, status and priority filters.
date_from and date_to are inclusive planned dates. Enter the same date for
both to select one day. The summary accompanies each list response.
Orders use 20 rows per dashboard page. Select a task to see its details and
GET /api/work-orders/{work_order_id}/history in pages of 15. History shows
UTC time, actor ID, change type and details. Filters select orders using their
current attributes and planned dates. They do not filter individual event
timestamps or historical owners.

GET /api/work-orders/workload accepts date_from and date_to alongside the
existing identity filters. Each page has up to 20 engineers. The progress bar
shows pending plus in-progress orders out of that engineer's total. Pending
includes planned and assigned. Upcoming counts pending tasks from today
through six days ahead, within the selected range. These overlapping measures
must not be summed. Engineers without matching orders and unassigned work
are excluded. No availability, capacity or hours are inferred.

### Calendar and scheduling

Month and Monday-based week views use dated cells. Day and agenda views use
date groups. Choose Upcoming for pending work today through 29 days ahead,
Overdue for past planned dates with planned, assigned or in-progress status,
or an explicit in-progress, completed or verified status. A completed indicator
reflects the stored status regardless of the planned date. Calendar queries
use schedule_order=true for planned date then UUID, overdue=true for overdue,
and up to 100 records per page. Check all pages in dense periods. A date with
no visible entry on one page may have work on another.

Admins and the assigned engineer can select a planned or assigned task,
choose a new date and confirm the old and new dates. The existing PATCH sends
planned_date and expected_version. Dates must be real calendar dates today
or later in UTC. The model has no time-of-day field. Timestamps are rejected.
A successful change records actor, timestamp and dates in history while
preserving assignment and priority. Refresh and review after a conflict.
No new schema or migration is required for Stage 3.

### Forms, permissions and limitations

The assigned engineer can start work and submit the completion form with
required work performed, findings and recommendations. Replacement parts
and duration are optional. An independent admin can approve documented work
or return it for rework with required notes. The API validates ownership,
role, report and version. Operators and viewers have read access only.
Creation, reassignment, cancellation and manual priority changes remain API
operations. The interface uses IDs rather than exposing account directories.

Native controls support keyboard operation. Text nodes render task and audit
content. Loading, empty and error messages accompany bounded requests. The
shared helper handles authentication, expiry, permission denial, missing
records, conflicts, service errors and a 15-second deadline. Refresh before
retrying a timed-out write, since the server may have committed it.

Offline tests run page scripts in jsdom with synthetic HTTP responses and
exercise FastAPI against temporary SQLite separately. Browser layout,
keyboard navigation with assistive technology, live authentication, actual
PostgreSQL behavior and external services remain unverified.


## Stage 4 acceptance and integration

The supplied Module 10 brief names six submodules. The repository README
instead assigns work-order lifecycle to 09 and dashboard work to 10. No
separate authoritative scope specification was found in the checkout.
The following is the offline acceptance scope.

| Submodule | Implementation and offline evidence |
| --- | --- |
| Work Order Creation | POST, UUID, scoped evidence, uniqueness, rollback and duplicate races |
| Priority Scoring | Configurable inclusive thresholds, original reason, invalid and stale evidence, manual approval |
| Scheduler Calendar View | Month, week, day and agenda jsdom checks, confirmed date changes through PATCH |
| Engineer Assignment | Eligibility, ownership, reassignment, version checks and grouped workload |
| Task Status Tracking | Six states, completion reports, independent approval and rejection |
| Maintenance History Log | Atomic ordered events, actor attribution, pagination and safe display |

### Integration contracts

Module 06 provides stored prediction points. Module 07 supplies immutable
event identity. Module 08 supplies bearer authentication, active accounts and
the four roles. Module 09 remains responsible for alert status and notification
delivery. Maintenance writes do not emit notifications or change those sources.

To create an order from an existing open or acknowledged alert, include
source_alert_id in the normal POST body. Dataset, unit and run must match.
An anomaly alert resolves its existing source event and cycle. A RUL alert
requires a stored prediction at the alert cycle within the 30-day window.
A user-supplied cycle ceiling cannot precede the alert. The alert itself does
not supply a fabricated RUL. Matching a cycle does not prove that a point was
never overwritten in InfluxDB. The creation history and original_reason store
the alert ID as a validated snapshot, without a database foreign key. Alert
resolution remains separate. This is an explicit creation API, with no automatic
dispatch. For a combined example, create the task above with a real anomaly
alert ID from the same run and a ceiling covering its source cycle.

### Release checks

The Module 10 job in PMS Python CI runs tests/module10_*_checks.py under
Python 3.12 and Node 22 with backend constraints and the existing jsdom lock.
It verifies all eight suites were collected and rejects skips. Its result is
required by the final acceptance gate. No live credentials are needed.

Migration 002 uses IF NOT EXISTS. Migration 003 is transactional and intended
for one application only. It replaces the active unique index inside the
transaction. Confirm the existing schema, foreign keys and index names before
rollout. Keep a backup and quiesce writers during the change. Do not run 003
on tables created by the final ORM metadata. SQL inspection and PostgreSQL
dialect compilation check declarations only. SQLite verification does not
prove PostgreSQL concurrency, migration execution, locking or rollback.
Live Flux, real browser and hosted workflow validation are separate steps.
