# Module 12 reporting and analytics

## Source audit and gaps

* Fleet and digital twin routes expose recent sensor state and a selected-run stream. Health checks report availability. Neither records historical failure outcomes. RUL history comes from InfluxDB rul_predictions, keyed by dataset, unit, run and UTC point time with cycle and optional model version. Retention limits coverage. No live labels exist.
* PostgreSQL anomaly_records has unique event_id, ISO UTC observation timestamp, creation time, sensor, method, severity and current status. Suppressed observations are absent. Alerts and alert audit entries may reference the same event. Counting those again would inflate frequency. There is no resolution timeline here.
* Work orders contain creation, assignment, completion and review fields. History records transitions, including repeated completion after rejected reviews. Duration is optional. No downtime baseline or counterfactual failure evidence exists. Account audit data is restricted and unrelated to these KPIs.
* Module 06 train.py writes versioned LSTM checkpoint metadata with labeled per-dataset test results. The version timestamp precedes evaluation. Exact evaluation time, engine and telemetry run are absent. Baseline JSON lacks comparable version and time provenance. No persistent evaluation registry was found.

## Seven reporting capabilities

The project specification (PMS FYP II Partial, FR-12, UC10, Figure 6.8 and Table 7.22) maps to seven capabilities. Stage 1 covers the first five. Stage 2 adds both download formats. Stage 3 provides the authenticated React report screen.

| Capability | GET path under `/api/reports` | Result |
|---|---|---|
| KPI aggregation | `/summary` | Effective UTC scope and four reports |
| RUL trends | `/rul-trends` | Engine series, dataset comparisons and paged points |
| Anomaly frequency | `/anomalies` | Distinct events and distributions |
| Maintenance effectiveness | `/maintenance` | Status, workload, durations and rates |
| Model performance logs | `/model-performance` | Paged test evidence |
| PDF generation | `/{report_type}/export.pdf` | Render the same filtered results with units and timestamps |
| CSV export | `/{report_type}/export.csv` | Export the same filtered results with units and timestamps |

## API and identity

Compose starts the backend with `reporting:app`. It composes the existing digital twin app and preserves its HTTP, WebSocket and startup behavior. Running the standalone image without Compose retains its `digital_twin:app` default. For standalone reports use `uvicorn reporting:app --host 0.0.0.0 --port 8000` from the backend directory. Offline tests bypass startup and use dependency overrides for storage.

UC10 grants report generation to authenticated administrators and maintenance engineers. Existing bearer authentication checks account and token state. Unauthenticated requests receive 401 and unauthorized roles receive 403. No permission changes apply to other routes.

Example request

```http
GET /api/reports/summary?engine_id=FD001-005&run_id=sample&start=2025-01-01T00:00:00Z&end=2025-01-02T00:00:00Z&limit=50&offset=0
```

* Select FD001 through FD004 with `dataset_id`. Pair `unit_id` (positive, up to six digits) with a dataset or use `engine_id`. Matching supports common stored unit tags such as 5, 005 and 5.0. Conflicting selections fail. Optional `run_id` accepts 1–128 ASCII letters, digits, dots, underscores or hyphens. A run name alone can match multiple datasets and engines.
* Send offset-aware ISO timestamps. Encode a positive offset sign as %2B. The range includes start and excludes end in UTC. End defaults to now and start defaults to 24 hours earlier. Maximum range is 30 days. Supply fixed bounds for repeatable paging. Staleness always reflects request time.
* Limit defaults to 100 (1–500), offset to 0 (0–5000). Pagination affects prediction observations and model evidence only. Distribution totals and comparisons use the entire bounded cohort. Duplicate, unsupported and invalid inputs return 422. Queries read at most 5001 rows per source to reject results above 5000 with 422. The response includes `X-Report-Source-Limit: 5000` for a source overflow. Changing the number of detail rows cannot fix this. Filter by dataset, engine or run, or choose **Use first half** or **Use second half** and then **Generate**. For example, a UTC day splits at noon. Only the second interval includes noon. The **Previous interval** and **Next interval** buttons let you revisit both halves. If one half is still too large, split it again. A split preserves the other intervals and resets the selected detail page. Generate each interval separately. Nothing is fetched in the background. Manual filter edits clear the interval list. At 64 intervals or under two minutes per interval, narrow by identity. Reports for separate intervals have separate totals and averages. Do not average their averages. Flux groups after pivot for a global row cap. Source scans and pivots can still cost more than the returned row count.
* Empty cohorts have available=false. Counts describe matching records, even when zero. Missing rates and measurements are null or absent. Storage errors return a generic 503. A failed source fails the summary. Individual routes allow independent retries. The stores do not share a transaction or point-in-time snapshot.

## KPI definitions

### RUL (cycles)

Read only finite, nonnegative predictions with a valid dataset, unit, run, positive integral cycle and nonfuture timestamp. Use InfluxDB point time, which can be replayed source time. Order by dataset, numeric-string unit in lexical order, run, version, timestamp, cycle and value. Missing model versions are null and grouped separately. Each series preserves its last observation and change from the preceding observation in that series. The first change is null. A positive change is allowed.

Average equals sum of valid observations divided by count. Minimum is the smallest valid value. The dataset comparison pools observations across units within each dataset, run and version, weighting each point equally. A latest observation older than 24 hours is flagged stale under this reporting policy. Historical values remain available. Missing points are never filled. A stale historical latest value is unsuitable as live fleet status.

### Anomalies

Count distinct persisted event IDs observed in the selection, independently of alert creation or repeated reads. Use Module 07 UTC observation timestamps, including fractional seconds. Group by current open or resolved status, severity, dataset, canonical engine, sensor and detection method. Daily keys are UTC dates and weekly keys are the Monday starting each UTC week. Only populated buckets appear. Counts combine runs when no run is selected. Status describes the current event within the historical cohort.

### Maintenance

Use work orders created in the interval (naive UTC in SQL), classified by current state. Planned, assigned, in_progress, completed awaiting review, independently verified and cancelled are disjoint. Module 10 enforces independent admin review. Priority counts include cancelled work. Workload counts active planned, assigned and in-progress orders per assigned engineer ID. Unassigned orders have no engineer bucket. Rejected reviews count persisted history actions for the cohort over its lifetime. Rework cannot double-count an order.

* Eligible = total minus cancelled.
* Completed work = completed awaiting review plus verified.
* Completion rate = completed work / eligible.
* Verification rate = verified / completed work.
* Rates are fractions with null for a zero denominator.
* Duration is the mean of positive integer duration_minutes recorded on current completed or verified orders. Report the contributing count. Omit missing or invalid durations. Elapsed calendar time is not a labor measure.

No KPI establishes downtime savings or failures prevented.

### Model evidence

The trusted read-only directory defaults to `ml/saved/checkpoints/raw`. Set `PMS_EVALUATION_DIR` to one curated directory of Module 06 metadata, including engineered training outputs if desired. A deployment with backend files alone has no metadata. The reader examines at most 256 entries and accepts regular, non-symlink JSON files up to 1 MiB each. It checks config, UTC version, filename and checkpoint basename for agreement. It never opens model weights or scalers. Artifact identity is a reported filename, with no checksum attestation.

Only `per_fd_test_results` from the labeled test-window evaluation in `ml/models/train.py` qualifies. Each result needs a positive sample count, finite nonnegative RMSE and MAE in cycles and consistent error ordering. RMSE is the square root of mean squared prediction error. MAE is mean absolute prediction error. Reports read these metrics directly. Synthetic tests independently compare a small labeled example. Live predictions, training loss, validation best scores and unversioned baseline files supply no test evidence here.

Use explicit evaluated_at when present, otherwise filter by checkpoint_at and leave evaluated_at null. Sort by effective date, artifact and dataset. Training run identity uses the checkpoint stem. A telemetry run or engine filter makes dataset-wide evidence unavailable. Missing directories, malformed files and absent matches cannot yield zero error estimates. Trusted provenance depends on the operator supplying genuine training outputs.

## Persistence and verification

No reporting writes, tables or migrations are required. Existing retention policies limit coverage. If immutable cross-training history becomes necessary, seek separate approval for a registry keyed by artifact digest, evaluation run, dataset and split with model/version, evaluation UTC time, label provenance, sample count, RMSE and MAE. An additive migration would create it without backfilling unverifiable history. Rollback would disable ingestion and archive before dropping only that table. Retain evidence through the model's lifetime and the agreed audit period. No such registry is implemented.

## Stage 2 downloads and UT-48

Install `backend/requirements-module12.txt` for the reporting ASGI target. ReportLab is required for PDF. The backend image installs the reporting requirements, which include the existing backend dependencies. Rebuild the image when deploying the new Compose configuration.

Choose summary, rul-trends, anomalies, maintenance or model-performance as the report type. Send the same authenticated GET and query parameters used for the JSON view. For example, these requests compare one scoped summary with its attachments.

```http
GET /api/reports/summary?engine_id=FD001-005&start=2025-01-01T00:00:00Z&end=2025-01-02T00:00:00Z
GET /api/reports/summary/export.pdf?engine_id=FD001-005&start=2025-01-01T00:00:00Z&end=2025-01-02T00:00:00Z
GET /api/reports/summary/export.csv?engine_id=FD001-005&start=2025-01-01T00:00:00Z&end=2025-01-02T00:00:00Z
```

Both formats reuse the Stage 1 calculations and the UC10 role guard. Aggregates cover the selected cohort. History and evaluation detail match the requested page, including offset and limit. The export shows the matching total and included count. For multiple pages request the next offset. Download names include UTC boundaries and detail offset so a second page or an adjacent interval on the same day has its own filename. Use explicit UTC bounds from the displayed selection. Separate requests re-read current records, so new writes and staleness changes can affect results. No snapshots or download files are stored.

* PDF uses landscape A4 with repeated column headings and page numbers. Non-ASCII characters in identifiers are shown as escaped code points for compatibility with the built-in font.
* CSV uses UTF-8 with BOM, standard CSV quoting and columns Section, Record, Field, Value and Unit. Group by section and record to reconstruct detail rows. Formula-like text is prefixed with an apostrophe for spreadsheet safety. Negative numbers remain numeric. Import identifier columns as text to retain formatting.
* Both formats show unavailable metrics as N/A. Output includes the effective selection, UTC timestamps and measurement units. Rate values are fractions.
* Attachments use fixed report names and UTC dates, private no-store caching and nosniff. Rendering occurs in memory with a 1,024-character cell limit and two million total input characters. PDFs additionally reject oversized rows and reports beyond 200 pages. A 422 response indicates invalid inputs or excessive size. A 503 indicates a storage or generation failure. No partial file is returned. Preserve the displayed JSON report for retries.

Install `tests/module12-requirements.txt` for offline acceptance, then run

```sh
python -m pytest -q tests/module12_reporting_checks.py tests/module12_kpi_checks.py tests/module12_export_checks.py
```

UT-48 compares filtered JSON with parsed PDF and CSV attachments for FD001 engine 5, including run selection, exclusive end, KPI values, timestamps and units. Additional tests exercise role restrictions, model evidence, unavailable data, pagination, formula protection and failure recovery. Tests use temporary SQLite, synthetic records, mocked InfluxDB and in-process HTTP. Live storage, browser download behavior, concurrent load and deployment remain unverified.

## Stage 3 React dashboard

The standalone page is `frontend/digital-twin/reports.html`. It uses the existing React project, lockfile, dashboard theme and Module 08 authentication helper. The PMS sidebar and Digital Twin navigation reveal the reports link after verifying the account role.

From the repository root, install the locked frontend dependencies once and build the fleet and reports bundles together.

```sh
npm ci --prefix frontend/digital-twin
npm run build --prefix frontend/digital-twin
python -m pytest -q tests/module12_reporting_checks.py tests/module12_kpi_checks.py tests/module12_export_checks.py tests/module12_dashboard_checks.py tests/module12_integration_checks.py
```

Serve the complete frontend tree, including generated dist/reports.js, dist/reports.css, dist/app.js and dist/app.css under digital-twin. Generated bundles are ignored by Git. The reporting page reads the same configured API base and session as the fleet. Report access is limited to administrators and maintenance engineers. The server authorizes each request. Session changes and unauthorized responses remove displayed data.

The initial summary covers the previous 24 hours through the last complete UTC minute, with 25 detail rows. Choose a dataset before filtering by numeric unit. Reset restores the default controls. Generate applies the selection. Adjusting controls leaves the displayed report, page and download selection intact until generation succeeds. Download errors preserve the displayed result for a retry. A summary shares one offset across history and evaluation details. Use an individual report for independent paging.

The summary cards show selected cohort counts and completion percentage. Tables preserve identities and timestamps. RUL lines follow observation order for a single engine, run and model on the selected page. Each plot has its own scale and the table provides exact source values in cell titles. Bars compare counts within a distribution. Rates appear as percentages in the browser and fractions in downloads.

The dashboard test passes in-process FastAPI fixtures to the built application in jsdom, including generated PDF and CSV bytes. It exercises the shared auth helper, role restrictions, filter validation, paging, attachment identity, failure recovery, session changes and URL cleanup. Browser disk writes and live service interaction remain outside this offline check.

## Stage 4 integration and acceptance

PMS Python CI runs the offline Module 12 job on pull requests to main, pushes to main and manual dispatch. It installs the reporting requirements and existing backend constraints, builds both frontend entry points and runs all five Module 12 suites. The final acceptance job requires a successful reporting job. No broker, database server, mail server or hosted model execution is required for this job.

| Check | Evidence |
|---|---|
| UC10 authorization | Anonymous requests receive 401. Admin and engineer accounts can read and download. Viewer and operator accounts receive 403 and have no report link. |
| UT-45 | The reference cohort has 20 predictions, a mean of 90.5 cycles and five distinct anomaly events. |
| UT-46 | A labeled fixture verifies logged test metrics against independent arithmetic. Production reports consume existing evaluation results. |
| UT-47 | Tests isolate dataset, unit, run and UTC boundaries, including fractional seconds. |
| UT-48 | Parsed attachments are compared with API results. The production React bundle passes the requested files through unchanged and preserves the applied selection. |
| Deployment | Offline checks cover Compose selection, dependency installation instructions, static assets, existing routes, WebSocket registration and navigation for all four roles. |

To enable dataset evaluations in a container, mount a curated metadata directory read-only and set PMS_EVALUATION_DIR to its path inside the container through a deployment override. No metadata, checkpoints or scalers are bundled. Without a mount the report shows evidence as unavailable. Existing SQL and InfluxDB retention and permissions still apply.

For rollback, restore the previous frontend bundle and navigation together and remove the Compose command override or redeploy the previous image. No reporting migration or data cleanup is required. Offline checks do not establish live Flux or PostgreSQL compatibility, deployed throughput, end-to-end browser disk writes or hosted CI results.

### Dense-history check (R12)

The offline export test generates 6,000 readings from 100 engines over one hour. A simulated Flux reader honors the UTC bounds and row cap. The full hour fails explicitly, then two half-hour reports cover all 6,000 engine-cycle pairs exactly once across twelve 500-row CSV pages. The browser test checks nested splits, interval navigation and downloaded filters. These tests cannot establish deployed InfluxDB query time or data completeness while records change. Verify those separately using a stable live cohort.
