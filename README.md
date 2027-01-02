# Predictive Maintenance System (PMS)

An end-to-end, software-simulated predictive maintenance platform built around NASA C-MAPSS turbofan degradation data. PMS moves engine telemetry through a streaming pipeline, prepares sensor sequences, estimates Remaining Useful Life (RUL), detects unusual behaviour, manages alerts and maintenance work orders, and presents operational and analytical views.

> **Project status:** All 12 implementation modules are merged into `main`. This is an academic software prototype. Live industrial deployment, production-scale performance and several service-specific acceptance activities remain separate validation work. Passing CI is not proof of production readiness.

## Contents

- [What PMS does](#what-pms-does)
- [How the system works](#how-the-system-works)
- [The 12 modules](#the-12-modules)
- [Technology stack](#technology-stack)
- [Data and identity model](#data-and-identity-model)
- [Repository layout](#repository-layout)
- [Local setup](#local-setup)
- [Testing and evidence](#testing-and-evidence)
- [Limitations](#limitations)
- [Documentation](#documentation)

## What PMS does

Predictive maintenance uses observed machine condition to help plan maintenance before an unexpected failure. PMS demonstrates this workflow with historical turbofan sensor data rather than physical aircraft engines or factory equipment.

1. Replays NASA C-MAPSS engine records as telemetry events.
2. Delivers events through Kafka, with an optional MQTT-to-Kafka route.
3. Stores timestamped sensor readings in InfluxDB.
4. Cleans, normalizes and organizes data into model-ready sequences.
5. Builds statistical and temporal features.
6. Uses a PyTorch LSTM to estimate RUL in operating cycles.
7. Detects unusual readings and records anomaly events.
8. Authenticates users and enforces role-based permissions.
9. Creates alerts and sends eligible email notifications.
10. Turns maintenance needs into assigned and reviewable work orders.
11. Displays fleet, sensor, prediction, anomaly, alert and maintenance information.
12. Aggregates historical evidence into reports and PDF/CSV exports.

**RUL is an estimate in operating cycles, not a guaranteed failure date.** The project does not certify aircraft or industrial equipment for operational use.

## How the system works

The following is a logical architecture. Some modules share the FastAPI application, while simulation and stream-processing components run separately.

```mermaid
flowchart TD
 A["01 · C-MAPSS simulator"] -->|"default: Kafka"| B["02 · Kafka ingestion"]
 A -. "optional MQTT" .-> M["Mosquitto + MQTT bridge"] --> B
 B --> C["03 · InfluxDB telemetry storage"]
 B --> D["04 · Preprocessing"]
 D --> E["05 · Feature engineering"]
 D --> F["06 · LSTM inference"]
 E --> G["06 · Model training and evaluation"] --> F
 F --> C
 C --> H["07 · Anomaly detection"]
 H --> I["09 · Alerts and email"]
 F --> I
 I --> J["10 · Maintenance work orders"]
 K["08 · Authentication and RBAC"] --> L["FastAPI application"]
 C --> L
 H --> L
 I --> L
 J --> L
 L --> N["11 · Digital Twin dashboard"]
 L --> O["12 · Reporting and analytics"]
```

## The 12 modules

| # | Module | What it does | Main implementation areas |
|---|---|---|---|
| 01 | IoT Simulation | Replays C-MAPSS records as structured events. MQTT is optional; direct Kafka is the current Compose default. | `simulator/` |
| 02 | Stream Ingestion | Validates and transports telemetry through Kafka, manages consumer processing and supports the MQTT bridge and dead-letter handling. | `ingestion/` |
| 03 | Time-Series Storage | Persists timestamped telemetry in InfluxDB and provides bounded retrieval and retention/downsampling support. | `storage/`, ingestion consumers |
| 04 | Data Preprocessing | Handles missing values, clipping, scaling, RUL labels and contiguous sequence windows. | `ml/`, preprocessing services |
| 05 | Feature Engineering | Derives rolling and temporal features, performs training-only feature selection and generates engineered datasets. | `ml/features/` |
| 06 | LSTM Training and RUL Prediction | Trains/evaluates the PyTorch model and performs run-aware streaming RUL inference with checkpoint and recovery controls. | `ml/models/`, `ml/prediction/` |
| 07 | Anomaly Detection | Applies Z-score and threshold detection, records events, suppresses repeats and bridges qualifying events to alerts. Isolation Forest has separate validation requirements. | `backend/app/anomaly_*.py`, anomaly routes |
| 08 | Authentication and RBAC | Provides account flows, Google identity verification/linking, password recovery, token lifecycle, rate limiting, role checks and security audit records. | `backend/app/security.py`, `rbac.py`, auth routes |
| 09 | Alerting and Notifications | Evaluates RUL thresholds, promotes anomaly events, manages alert lifecycle/history/deduplication and sends eligible email notifications. | `backend/app/alert_*.py`, alert routes |
| 10 | Maintenance Scheduling | Creates and prioritizes work orders, assigns engineers, tracks completion and verification, and stores maintenance history. | `backend/app/work_orders.py`, work-order routes |
| 11 | Telemetry Dashboard (Digital Twin) | Provides fleet overview, 21 sensor charts, RUL trends, anomaly/alert overlays and a run-aware engine view. | `backend/digital_twin.py`, `frontend/digital-twin/` |
| 12 | Reporting and Analytics | Aggregates RUL, anomaly, maintenance and model-evaluation evidence, with date filters and PDF/CSV exports. | `backend/app/routers/reports.py`, `backend/app/report_exports.py` |

For beginner-friendly explanations, detailed submodule mapping, diagrams, API contracts, test evidence and viva preparation, see the [PMS Notion Documentation Hub](https://app.notion.com/p/3106c3c1abf181109cd1f8f64b5d96db). It links to the individual articles for Modules 01–12 and the technical-debt register.

## Technology stack

| Area | Technologies | Role |
|---|---|---|
| Dataset and simulation | NASA C-MAPSS, Python, pandas, NumPy | Replays recorded turbofan degradation histories |
| Messaging | Apache Kafka, MQTT, Mosquitto | Decouples producers and consumers; MQTT is optional |
| Time-series storage | InfluxDB 2.x, Flux | Stores and queries timestamped sensor/prediction data |
| Relational storage | PostgreSQL, SQLAlchemy | Stores users and operational records |
| Preprocessing and features | Python, pandas, scikit-learn | Cleans, scales and transforms sensor sequences |
| Predictive model | PyTorch LSTM | Estimates RUL from ordered sensor windows |
| Backend | FastAPI, Python | Serves authenticated APIs and application workflows |
| Authentication | JWT, bcrypt, Google Identity integration | Authenticates users and enforces role-based access |
| Frontend | HTML, CSS, JavaScript and React | Provides existing PMS pages and React applications |
| Deployment | Docker, Docker Compose | Defines local service configuration |

Exact dependency versions and service configuration are maintained in repository manifests and Compose files.

## Data and identity model

### NASA C-MAPSS

C-MAPSS provides four turbofan subsets: FD001, FD002, FD003 and FD004. Each raw row contains an engine unit identifier, operating cycle, three operating settings and 21 sensor measurements. Training and test files have different RUL-label handling.

Dataset files are not assumed to be included in Git. Follow the dataset and local data-directory instructions before starting the simulator.

### Preserve identity across modules

- `dataset_id`: C-MAPSS subset.
- `unit_id`: engine identity.
- `run_id`: replay or processing run.
- `time_cycles`: position in the engine sequence.
- Event/prediction ID: identity of a published record or derived result.
- Timestamp: source event time, interpreted according to its contract.

Engine numbers and cycles can repeat in separate runs. Do not combine histories from different runs unless a report explicitly defines that aggregation.

### C-MAPSS and IMS are different data paths

C-MAPSS is the primary turbofan RUL dataset. The repository also contains supplementary IMS bearing-data support. IMS vibration features have a different schema and physical meaning; they are not interchangeable with C-MAPSS's 21 sensor channels or LSTM input contract.

## Repository layout

| Path | Responsibility |
|---|---|
| `simulator/` | C-MAPSS replay, event schema, Kafka/MQTT publishers and supplementary IMS loader |
| `ingestion/` | Kafka consumers, MQTT bridge and ingestion reliability |
| `storage/` | InfluxDB initialization, bucket policy and query/downsampling support |
| `ml/` | Preprocessing, feature engineering, model training, prediction and checkpoints |
| `backend/` | FastAPI application, routers, models, authentication, alerts, work orders and reporting |
| `frontend/dashboard/` | Existing PMS dashboard pages |
| `frontend/digital-twin/` | React Digital Twin application |
| `tests/` | Unit, regression, integration-helper and module acceptance tests |
| `docs/` | Architecture, API, module acceptance and implementation documentation |
| `.github/workflows/` | GitHub Actions validation and acceptance workflows |

## Local setup

### Prerequisites

- Git.
- Docker Desktop with Docker Compose, if using the containerized stack.
- Dataset files required by the selected simulator configuration.
- Approved model/scaler artifacts where prediction requires them.
- Local environment configuration based on the repository's current example/template files.

### Inspect before starting

From the repository root:

```bash
git status --short
docker compose config --services
docker compose ps
```

Review the effective Compose configuration and required data/artifact mounts before starting services. Keep credentials in local environment files or an approved secret store; never commit them.

### Start and inspect only what you need

```bash
docker compose up -d <service-name>
docker compose ps
docker compose logs --tail 100 <service-name>
```

Replace `<service-name>` with a service listed by `docker compose config --services`. Check the relevant Compose application entry point before starting the backend: the reporting composition mounts reporting routes, while a standalone Digital Twin entry point may expose a narrower route set.

Stop only the service you started when possible:

```bash
docker compose stop <service-name>
```

> **Data safety:** Do not use `docker compose down -v` as routine cleanup. The `-v` flag removes project volumes and may delete persistent Kafka, InfluxDB or PostgreSQL data. Inspect volume ownership and obtain approval before any volume removal.

### Frontend builds

React applications have their own package manifests and lockfiles. Run clean installation and production build from the relevant application directory using its documented package scripts. Existing classic dashboard pages do not require converting the entire frontend to React.

## Testing and evidence

| Evidence type | Demonstrates | Does not prove by itself |
|---|---|---|
| Unit tests and synthetic fixtures | Deterministic function and contract behavior | Real broker, database or network behavior |
| SQLite tests | Application logic and selected transaction behavior | PostgreSQL locking or production concurrency |
| jsdom tests | DOM behavior in a simulated browser | Real-browser rendering or accessibility certification |
| Mocked Kafka/InfluxDB/SMTP | Adapter and failure-path behavior | Live compatibility or delivery |
| GitHub Actions | Checks executed on the workflow runner | Production readiness |
| Isolated live acceptance | Behavior against specified real services | Industrial certification or long-term availability |

Use each module article and workflow for exact test selections, commit references and limitations. Historical test counts must be tied to the commit and run that produced them.

## Limitations

- PMS is a software prototype using recorded/simulated data, not a certified industrial control or safety system.
- RUL predictions are estimates in operating cycles and depend on dataset, preprocessing contract and model artifacts.
- Anomaly thresholds require dataset-specific and operational calibration.
- Module 06 hosted real-broker acceptance and recovery guarantees have separate documented gates.
- PostgreSQL concurrency and migration behavior must be validated against PostgreSQL; SQLite is not a substitute.
- SMTP acceptance does not prove inbox delivery. The notification worker has documented post-claim interruption limitations.
- Module 11 polling and WebSocket behavior must be described according to the actual endpoint; polling is not streaming.
- Module 12 metrics depend on source-data coverage. Historical uptime, model accuracy and maintenance effectiveness must not be invented when supporting evidence is absent.
- Live performance, long-duration availability, real industrial sensors and production deployment remain separate acceptance activities.

## Documentation

- **[PMS Notion Documentation Hub](https://app.notion.com/p/3106c3c1abf181109cd1f8f64b5d96db)** — beginner-friendly articles and technical implementation references for all 12 modules.
- **[PMS Technical Debt and Improvement Register](https://app.notion.com/p/4496c3c1abf181d9b9d5d92e63db8bae)** — confirmed fixes, potential risks, deferred acceptance and decisions requiring review.
- [NASA C-MAPSS dataset](https://data.nasa.gov/dataset/C-MAPSS-Aircraft-Engine-Simulator-Data/xaut-bemq)
- [Project architecture](docs/ARCHITECTURE.md)
- [API reference](docs/API.md)
- [GitHub Actions workflows](.github/workflows/)
