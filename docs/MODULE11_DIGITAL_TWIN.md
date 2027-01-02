# Module 11 · Digital Twin fleet overview

## Build and offline verification

From frontend/digital-twin with Node 22 and npm 10:

```sh
npm ci --ignore-scripts --no-audit --no-fund
npm run build
npm test
```

The npm v3 lock pins React and React DOM 19.2.4, esbuild 0.27.3 and jsdom
26.1.0 with their dependency tree. Only React and React DOM are runtime
dependencies. The build creates ignored dist/app.js and dist/app.css. Deploy
the built assets with index.html under /digital-twin/ alongside the existing
dashboard and authentication directories on the same frontend origin.
Choose Digital Twin from the main dashboard or open /digital-twin/index.html
directly. The page links back to the other PMS dashboards.

After building, run from the repository root with backend dependencies and pytest:

```sh
python -m pytest -q tests/module11_fleet_checks.py tests/module11_frontend_checks.py tests/module11_dashboard_checks.py tests/module11_integration_checks.py
```

Two pytest checks invoke the same Node tests as npm test. A third calls the
existing fleet handler with mocked InfluxDB reads and passes the response to
the JavaScript parser. No external service or account is required. The tests
check DOM behavior and CSS rules, not browser layout or screen-reader output.

## Architecture

The classic PMS authentication script runs before the React bundle. main.jsx
calls Auth.requireAuth before mounting. Auth.authedFetch owns bearer headers,
refresh, expiry and redirects. The app neither saves tokens nor logs responses.
The existing API allows admins, maintenance engineers, floor operators and
viewers to read these routes. Permissions remain server-side.

Dashboard.jsx contains the navigation, summary, filter controls, cards and
selected-engine panel. fleet.css uses existing dashboard theme variables.
hooks.js loads one fleet snapshot on entry and each manual refresh. Selection
loads supporting evidence only for the current engine. Switching engines,
clearing or filtering the selection, and refreshing abort stale requests.
Refresh retains filters, the selected engine and run when available. A missing
engine clears selection. No separate state store is required.

## Read contracts

HTTP reads use GET under /api. api.js validates identity and response shape,
bounds history, and enforces a 12-second deadline including response parsing.
The page distinguishes empty results, unavailable services, invalid responses,
expired sessions and forbidden access. Refresh retries the snapshot.

| Path | Use |
| --- | --- |
| /fleet/status | generated_at and up to 5,000 fleet rows, 12 cards per page |
| /engines/{id}/telemetry | Up to 200 points with optional run_id |
| /engines/{id}/rul/latest | Latest experimental prediction or null |
| /engines/{id}/rul/history | Up to 200 predictions with optional run_id |
| /anomalies | Dataset, unit, optional run and status, first 25 records and total |
| /alerts | Same scope, separate open and acknowledged totals |

## Stage 2 selected-engine charts

Inspect an engine to open RunPanel.jsx. Discovery requests one bounded telemetry
window and the engine-wide latest prediction. The initial run is the newest
observed telemetry run within those returned samples, falling back to a valid
prediction run. There is no complete run directory endpoint. Enter a known
run ID to inspect runs missing from the discovery results. IDs use 1–128
letters, digits, dots, underscores or hyphens.

Choose one hour, six hours, one day (default) or seven days. Telemetry and
RUL history use the same UTC from (inclusive) and to (exclusive) parameters.
The selected run is passed to both routes and to anomaly and alert history.
Active counts are independent of the chart window. A manual run choice is
retained across window changes. Changing the selection cancels old reads.
Without a selectable run the original fleet cycle, engine-level prediction
and all-run counts remain labeled separately. No chart combines runs.

The sensor and operating-setting selectors cover sensor_1 through sensor_21
and operational_setting_1 through operational_setting_3. Each SVG plots
observations by timestamp with its own min/max scale. Missing channels break
the line. Sample tables expose UTC time, cycle and value without requiring a
pointer. The telemetry API can aggregate to the last observation in each
bucket. Chart values are samples, not a guarantee of full resolution.
No health percentage is derived from RUL.

Both requests cap results at 200 points. The backend orders points ascending
before limiting them. The interface warns at the cap and labels the cycle
and historical RUL as last sampled. The engine-wide latest RUL endpoint has
no run filter. Its prediction can supply the selected run headline only if
the run matches and it is at least as recent as the last returned history
point. Predictions preceding the window are labeled. The RUL line itself
uses only the in-window history. Request failures are reported per source.

## Identity and interpretation

FD001–FD004 and a positive unit form one identity. FD001-7 and FD001-007
refer to the same engine, distinct from FD002-007. Duplicate rows prefer the
latest nonfuture timestamp. Search uses the canonical ID. Fleet totals cover
the returned snapshot. Matching count reflects the active filters.

Fleet health is the API's temporary telemetry freshness classification.
Healthy means within one hour, warning means over one hour through 24 hours,
and offline means missing or older than 24 hours when reported. The backend
queries a bounded window, so absent engines cannot be counted as offline.
Critical is displayed only if reported. Future or unrecognized status and
insufficient measurements show unknown. Age is relative to generated_at.
Health does not certify mechanical condition.

The current fleet route returns null RUL and placeholder zero counts.
These appear as unavailable until evidence is available. A measured RUL of
zero and zero totals returned by the history endpoints are valid. Selected
predictions include their own run and timestamp. Future predictions are
excluded and predictions older than 24 hours are marked stale. Fleet rows
have no run ID. Predictions are engine-level and cannot prove a match to
the telemetry run. Event counts use the exact unpadded unit tag and the selected run when available. Alternate stored tags such as 7.0 may be omitted by existing exact-match
history routes. No alert, diagnosis or failure date is inferred.

## Stage 3 activity, maintenance and refresh

The two overlay checkboxes independently control anomaly diamonds and alert
triangles on all three charts. These are engine-run events. A marker does not
imply that the displayed sensor caused an alert. Placement requires an exact
positive cycle match to a sample with a numeric value. Events sharing a type
and cycle share one marker. Creation timestamps are never substituted for
sample times. The accessible event list includes identifiers, severity, status,
cycle and sensor or message, including events with no matching sample.

The panel reuses the open anomaly, open alert and acknowledged alert queries.
It lists up to 25 results per status and deduplicates by type and source ID.
Counts use backend totals. The active lists are independent of the time window
and exclude resolved records. Dense runs or aggregation may omit markers.
Missing sources produce an incomplete-data warning.

GET /api/work-orders uses dataset_id, unit_id and run_id for the selected run.
Orders include task, priority, status, planned date, assignee and any linked
anomaly and alert identifiers. View history reads the selected order's
/api/work-orders/{id}/history with actor IDs and UTC times. Both queries use
ten-record pages. Responses with mismatched identities are rejected. Without
a run, no orders are requested. The Digital Twin is read-only. Manage work
orders opens the existing dashboard with its own filters and role checks.

Auto refresh defaults to Off. Choose 30 seconds, 1 minute or 5 minutes.
Hidden tabs skip ticks. The interval restarts after a fleet response. A
fleet error stops polling until a successful manual refresh. The last
snapshot remains visible during a pending request. Refresh repeats discovery
and selected-run reads and preserves a chosen run even outside the discovery
sample. Clear selection or change run to stop obsolete reads. This is periodic
HTTP polling, not streaming. The selected-run WebSocket below is separate. A dashboard deployment must include the built
Digital Twin assets for the new navigation link to work.

## Stage 4 acceptance and scope

The local PMS_FYP_II_Partial.pdf describes React monitoring on PDF page 22,
FR-11 on page 32 and pending UT-41 through UT-44 in Table 7.21 on page 130.
The Stage 4 brief explicitly requires the simplified schematic. The original
report also specifies WebSocket updates, so the slower fleet polling alone
does not fulfill FR-11. The offline implementation covers the following.

| Submodule | Offline coverage |
| --- | --- |
| Fleet overview | Composite IDs, filtering, pagination and freshness without a mechanical score |
| Real-time charts | Selected sensor or all 21 channels, setting, accessible samples and optional live frames |
| RUL gauge | Exact cycles, no-data state, stale label, dynamic color and history |
| Anomaly feed | Active records, sensor and cycle matching, source IDs and linked alert audit |
| Digital twin | Interactive station diagram, channel buttons and alert overlays |
| Responsive layout | Fluid grids, narrow-screen schematic scrolling and native keyboard controls |
| Role-aware UI | Four read roles, admin-only user management link, server-side access checks |

### Station and gauge references

Twin.jsx follows the participant sensor table on page 3 of the C-MAPSS
Damage Propagation Modeling paper supplied with the local dataset. Numbers
follow sensor column order. This is a conceptual flow diagram without physical
coordinates. Fan inlet groups 1/5, fan speed 8/13, LPC outlet 2, HPC outlet
3/7/11, burner 16, HPT coolant 20, LPT outlet and coolant 4/21, bypass 6.
The remaining core, ratio, bleed and demand channels 9/10/12/14/15/17/18/19
have separate controls without inferred mounting positions. The selected
channel shows its last finite reading with source time and cycle, or no reading.
Anomalies apply to their sensor and cycle. Alert chart markers are run-level
cycle indicators. Only matching source_event_id values attach alerts to sensor
stations. GET /api/alerts/{id}/audit is scoped to the engine and run. Up to 25
audit actions are shown. No delivered-email status is inferred from them.

The RUL arc uses the 125-cycle training ceiling in ml/config.py as its display
scale. The numeric prediction remains uncapped. Critical at 30 or below and
warning through 60 use the application defaults. These are display bands,
not live administrator configuration, failure probabilities or certified limits.

### Live transport and access

Start live telemetry opens /api/engines/{engine_id}/stream?run_id=... for
the selected run. Use WSS outside loopback. The server checks the origin
against ALLOWED_ORIGINS, accepts the access token in the first frame within
five seconds, and revalidates the account and revocation state on every read.
No token appears in a URL. The UI uses the shared account endpoint and allows
admin, maintenance_engineer, floor_operator and viewer. Only admins see Users.
Disabled accounts and expired credentials cannot continue streaming. Refresh
the HTTP session and restart live mode after expiration or a transport failure.

The server reads the existing telemetry handler over a rolling 30 seconds
(up to 60 points), sends a snapshot and waits one second before the next read.
This is WebSocket transport backed by periodic InfluxDB queries, not a Kafka
subscription. Each viewer passes a fresh access check. Viewers of the same engine and run in one event loop share an in-flight
query. Waiting viewers leave the worker pool free. A disconnect cannot cancel
another viewer's query. Each worker can reuse a successful frame for 200 ms
after completion, with at most 64 engine/run entries. Failures are never cached.
All permitted roles currently have identical telemetry access. Revisit the
cache key before introducing any tenant or role-specific filtering. Validate
latency, throughput and reconnects on the target deployment. The browser checks
engine, run and timestamps, merges by source time and keeps up to 200 points.
Stop live mode, change run or clear selection to close the socket. Hidden-tab
suppression applies to HTTP fleet polling only. RUL and events remain HTTP
snapshots. No guaranteed latency follows from the one-second wait.

### Deployment and verification

The existing static hosting convention is Python http.server on port 5500
(see ARCHITECTURE.md). Compose builds the backend only for these routes.
There is no frontend container, FastAPI static mount, automatic deployment
or SPA fallback. With the frontend directory as document root use
/digital-twin/index.html. Under the /frontend prefix used by the Compose
FRONTEND_URL default use /frontend/digital-twin/index.html. Publish only the
frontend assets. Both the directory index and explicit file URL resolve
relative dist/app.js, dist/app.css, shared styles and authentication after reload.
Build before serving. Do not expose repository files as production static assets.
The backend image loads digital_twin:app which imports maintenance:app.
For standalone hosting use the same target and route /api including WebSocket
upgrades to Uvicorn. Production needs HTTPS, a permitted frontend origin and
a same-origin API reverse proxy. Local authentication uses the existing port
8000 loopback default. CI builds but does not publish the assets.

PMS Python CI adds an offline Module 11 job on main pushes and PRs, with
clean npm ci, production build, pytest and a required final-gate result.
The Node suites run inside pytest. Exclude those two wrappers when summing
distinct tests. ASGI tests use SQLite, real bearer checks, in-process sockets
and substituted storage reads. Browser checks use simulated responses.
A separate headless Chrome smoke check exercised light and dark layouts at
375, 768, 1440 and 1920 pixels, direct loading, reload and keyboard activation.
This is not accessibility certification or deployed cross-browser acceptance.

## Remaining validation

Live ingestion, InfluxDB and proxy behavior, real sign-in and token rotation,
concurrent socket load and browser performance remain unverified. Specifically,
FR-11's five-second update objective, UT-42/NFR-01's two-second publish-to-display
target under load and UT-44/NFR-05's three-second broadband page-load target
require live measurement. No completed live acceptance is claimed.

### Classic dashboard counts

GET /api/dashboard/live counts the latest cycle sample for each (dataset, unit)
seen in the preceding hour, across runs. A legacy point without a dataset uses
FD001. Two readings for FD001 unit 12 count once. FD002 unit 12 counts as a
second engine. Flux reduces each series before grouping the engines, then
applies one global limit. Both metrics describe this bounded result, with at
most 250 engines. The newest eight samples appear in latest_records.
An empty window returns zero counts and an empty bar. The separate fleet
status endpoint has a different time window and can include future points.
