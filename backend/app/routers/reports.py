"""Read-only Module 12 reports over existing operational records."""
import json
import math
import os
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import mean
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import AwareDatetime, BaseModel, Field, field_validator, model_validator
from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError

from app import report_exports
from app.database import get_db
from app.models import AnomalyRecord, UserRole
from app.rbac import require_role
from app.routers import rul
from app.routers.work_orders import Dataset, Input, Run, STATES
from app.work_orders import WorkOrder, WorkOrderHistory

UTC = timezone.utc
CAP = 5000
STALE = timedelta(hours=24)
DEFAULT_DIR = Path(__file__).resolve().parents[3] / "ml/saved/checkpoints/raw"


def unique(request: Request):
    params = request.query_params
    if any(len(params.getlist(k)) > 1 for k in params):
        raise HTTPException(422, "Duplicate report parameter")


read = require_role(UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER)
router = APIRouter(prefix="/api/reports", tags=["reports"],
                   dependencies=[Depends(read), Depends(unique)])


class Scope(BaseModel, extra="forbid"):
    dataset_id: Dataset | None = None
    unit_id: str | None = Field(None, pattern=r"^[0-9]{1,6}$")
    engine_id: str | None = Field(None, pattern=r"^FD00[1-4]-[0-9]{1,6}$")
    run_id: Run | None = None
    start: AwareDatetime | None = None
    end: AwareDatetime | None = None
    limit: int = Field(100, ge=1, le=500)
    offset: int = Field(0, ge=0, le=CAP)

    @field_validator("start", "end", mode="before")
    @classmethod
    def timestamp(cls, value):
        if isinstance(value, str) and not re.match(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt ]", value):
            raise ValueError("Expected an ISO timestamp with UTC offset")
        return value

    @model_validator(mode="after")
    def normalize(self):
        if self.engine_id:
            dataset, unit = self.engine_id.split("-")
            if ((self.dataset_id and self.dataset_id != dataset)
                    or (self.unit_id and int(self.unit_id) != int(unit))):
                raise ValueError("Conflicting engine identity")
            self.dataset_id, self.unit_id = dataset, unit
        if self.unit_id:
            if not self.dataset_id or not int(self.unit_id):
                raise ValueError("Positive unit and dataset required")
            self.unit_id = str(int(self.unit_id))
        try:
            self.end = (self.end or datetime.now(UTC)).astimezone(UTC)
            self.start = self.start.astimezone(UTC) if self.start else self.end - timedelta(days=1)
        except OverflowError:
            raise ValueError("Invalid date range") from None
        if not timedelta(0) < self.end - self.start <= timedelta(days=30):
            raise ValueError("Expected a positive interval up to 30 days")
        return self

    def page(self, rows):
        return dict(total=len(rows), offset=self.offset, limit=self.limit,
                    items=rows[self.offset:self.offset + self.limit])


Filters = Annotated[Scope, Query()]


def bounded(rows):
    if len(rows) > CAP:
        raise HTTPException(
            422, f"Over {CAP} source records. Shorten the UTC interval or filter by "
            "dataset, unit or run. Page size does not change the source limit.",
            headers={"X-Report-Source-Limit": str(CAP)},
        )
    return rows


def records(db, statement):
    try:
        return bounded(db.execute(statement.limit(CAP + 1)).all())
    except SQLAlchemyError:
        raise HTTPException(503, "Report storage unavailable") from None


def scoped(statement, model, q):
    statement = statement.where(model.dataset_id.in_(["FD001", "FD002", "FD003", "FD004"]))
    if q.dataset_id:
        statement = statement.where(model.dataset_id == q.dataset_id)
    if q.unit_id:
        statement = statement.where(model.unit_id.in_([q.unit_id, q.unit_id.zfill(3), q.unit_id + ".0"]))
    if q.run_id:
        statement = statement.where(model.run_id == q.run_id)
    return statement


def valid_number(value):
    return type(value) in (float, int) and 0 <= value <= sys.float_info.max


def trends(q):
    filters = [f'r._measurement == "{rul.MEASUREMENT}"', f'({rul._field_filter()})']
    if q.dataset_id:
        filters.append(f'r.dataset_id == "{q.dataset_id}"')
    else:
        filters.append("r.dataset_id =~ /^FD00[1-4]$/")
    if q.unit_id:
        filters.append(f'({rul._unit_filter(int(q.unit_id))})')
    if q.run_id:
        filters.append(f'r.run_id == "{q.run_id}"')
    query = f'''from(bucket: "{rul._flux_quote(rul.INFLUXDB_BUCKET)}")
  |> range(start: {rul._flux_time(q.start)}, stop: {rul._flux_time(q.end)})
  |> filter(fn: (r) => {" and ".join(filters)})
  |> pivot(rowKey: ["_time","dataset_id","unit_id","run_id"], columnKey: ["_field"], valueColumn: "_value")
  |> group()
  |> limit(n: {CAP + 1})'''
    try:
        with rul.get_client() as client:
            rows = rul._rows(client.query_api(), query)
    except Exception:
        raise HTTPException(503, "Prediction storage unavailable") from None
    return aggregate_predictions(bounded(rows), q, datetime.now(UTC))


def aggregate_predictions(rows, q, now):
    groups = defaultdict(list)
    datasets = defaultdict(list)
    for row in rows:
        dataset, run = row.get("dataset_id"), row.get("run_id")
        value, cycle = row.get("rul"), row.get("cycle")
        try:
            unit = Input.unit(row.get("unit_id"))
            stamp = datetime.fromisoformat(row["timestamp"])
            if stamp.utcoffset() is None:
                continue
            stamp = stamp.astimezone(UTC)
        except (TypeError, ValueError, KeyError, OverflowError):
            continue
        if not (q.start <= stamp < q.end and stamp <= now
                and isinstance(dataset, str) and re.fullmatch("FD00[1-4]", dataset)
                and isinstance(run, str) and rul.RUN_ID_PATTERN.fullmatch(run)
                and valid_number(value) and valid_number(cycle) and 0 < cycle <= 2147483647
                and int(cycle) == cycle):
            continue
        if ((q.dataset_id and dataset != q.dataset_id) or (q.unit_id and unit != q.unit_id)
                or (q.run_id and run != q.run_id)):
            continue
        version = row.get("model_version")
        key = dataset, unit, run, version if isinstance(version, str) else ""
        groups[key].append((stamp, int(cycle), float(value)))
        datasets[dataset, run, key[-1]].append(float(value))

    series, points = [], []
    for (dataset, unit, run, version), samples in sorted(groups.items()):
        identity = dict(dataset_id=dataset, unit_id=unit, run_id=run, model_version=version or None)
        previous = None
        values = []
        for stamp, cycle, value in sorted(samples):
            points.append(dict(**identity, timestamp=stamp, cycle=cycle, rul=value,
                               change=None if previous is None else value - previous))
            previous = value
            values.append(value)
        series.append(dict(**identity, count=len(values), latest=points[-1],
                           stale=now - stamp > STALE, average=mean(values), minimum=min(values)))
    comparisons = [dict(dataset_id=d, run_id=r, model_version=v or None, count=len(values),
                        average=mean(values), minimum=min(values))
                   for (d, r, v), values in sorted(datasets.items())]
    return dict(available=bool(points), series=series, datasets=comparisons, observations=q.page(points))


def anomaly_counts(q, db):
    a = AnomalyRecord
    # Module 07 writes UTC ISO timestamps. Compare whole seconds first so
    # fractional precision and legacy Z suffixes cannot change boundaries.
    second = func.substr(a.timestamp, 1, 19)
    end = q.end.isoformat()[:19]
    stmt = select(a.event_id, a.timestamp, a.dataset_id, a.unit_id, a.sensor,
                  a.severity, a.detection_method, a.status).where(
        second >= q.start.isoformat()[:19], second <= end if q.end.microsecond else second < end)
    events = {}
    for row in records(db, scoped(stmt, a, q).order_by(a.event_id)):
        try:
            stamp = datetime.fromisoformat(row.timestamp)
            unit = Input.unit(row.unit_id)
            if stamp.utcoffset() is None:
                raise ValueError
            stamp = stamp.astimezone(UTC)
        except (TypeError, ValueError, OverflowError):
            raise HTTPException(503, "Invalid stored anomaly identity or time") from None
        if q.start <= stamp < q.end:
            events[row.event_id] = (row, stamp.date(), unit)
    counts = defaultdict(Counter)
    for row, day, unit in events.values():
        for name in ("severity", "dataset_id", "sensor", "detection_method", "status"):
            counts[name][getattr(row, name)] += 1
        counts["engine"][f"{row.dataset_id}-{unit.zfill(3)}"] += 1
        counts["daily"][day.isoformat()] += 1
        counts["weekly"][(day - timedelta(days=day.weekday())).isoformat()] += 1
    return dict(available=bool(events), total=len(events), resolved=counts["status"]["resolved"],
                unresolved=counts["status"]["open"],
                **{k: dict(sorted(counts[k].items())) for k in
                   ("severity", "dataset_id", "engine", "sensor", "detection_method", "daily", "weekly")})


def maintenance_counts(q, db):
    w, h = WorkOrder, WorkOrderHistory
    cohort = select(w.id, w.status, w.priority, w.assigned_engineer_id, w.completion).where(
        w.created_at >= q.start.replace(tzinfo=None), w.created_at < q.end.replace(tzinfo=None))
    rows = records(db, scoped(cohort, w, q).order_by(w.id))
    history = records(db, select(h.order_id).where(h.order_id.in_([row.id for row in rows]), h.action == "rejected"))
    states = Counter(row.status for row in rows)
    completed = states["completed"] + states["verified"]
    eligible = len(rows) - states["cancelled"]
    durations = []
    workload = Counter()
    for row in rows:
        if row.status in ("completed", "verified"):
            minutes = row.completion.get("duration_minutes") if isinstance(row.completion, dict) else None
            if type(minutes) is int and 0 < minutes <= 2147483647:
                durations.append(minutes)
        elif row.status != "cancelled" and row.assigned_engineer_id:
            workload[row.assigned_engineer_id] += 1
    return dict(available=bool(rows), total=len(rows), eligible=eligible, status={k: states[k] for k in STATES},
                priority=Counter(row.priority for row in rows), engineer_workload=workload,
                completion_rate=completed / eligible if eligible else None,
                verification_rate=states["verified"] / completed if completed else None,
                rejected_reviews=len(history), duration_count=len(durations),
                average_duration_minutes=mean(durations) if durations else None)


def evaluation_rows(path, q):
    """Accept the versioned, labeled test-window format written by train.py."""
    with path.open("rb") as stream:
        data = json.loads(stream.read(1_048_577))
    if data.get("split", "test") != "test" or data.get("ground_truth_available", True) is not True:
        raise ValueError
    config, version = data["config_name"], data["version"]
    if config not in ("raw", "engineered") or not re.fullmatch(r"[0-9]{8}T[0-9]{6}Z", version):
        raise ValueError
    artifact = f"lstm_{config}_{version}"
    if (path.name != artifact + "_metadata.json"
            or data["checkpoint_path"].replace("\\", "/").split("/")[-1] != artifact + ".pt"):
        raise ValueError
    checkpoint = datetime.strptime(version, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
    evaluated = data.get("evaluated_at")
    if evaluated is not None:
        evaluated = datetime.fromisoformat(evaluated)
        if evaluated.utcoffset() is None or evaluated < checkpoint:
            raise ValueError
        evaluated = evaluated.astimezone(UTC)
    date = evaluated or checkpoint
    if not q.start <= date < q.end or date > datetime.now(UTC):
        return []
    results = []
    for dataset, test in sorted(data["per_fd_test_results"].items()):
        if not re.fullmatch("FD00[1-4]", dataset) or (q.dataset_id and q.dataset_id != dataset):
            continue
        if test.get("split", "test") != "test" or test.get("ground_truth_available", True) is not True:
            continue
        n, rmse, mae = test["n_test_windows"], test["rmse"], test["mae"]
        if (type(n) is not int or n <= 0 or not valid_number(rmse) or not valid_number(mae)
                or (mae > rmse and not math.isclose(mae, rmse, rel_tol=1e-6))):
            continue
        results.append(dict(model_name="lstm_" + config, version=version, training_run=artifact,
                            artifact=artifact + ".pt", dataset_id=dataset, split="test",
                            checkpoint_at=checkpoint, evaluated_at=evaluated,
                            sample_count=n, rmse=rmse, mae=mae))
    return results


def evaluations(q):
    if q.unit_id or q.run_id:
        return dict(available=False, reason="Dataset evaluations have no telemetry identity")
    directory = Path(os.getenv("PMS_EVALUATION_DIR", DEFAULT_DIR))
    results = []
    invalid = 0
    try:
        for i, path in enumerate(directory.iterdir()):
            if i >= 256:
                raise HTTPException(422, "Evaluation directory exceeds 256 entries")
            if not path.match("lstm_*_metadata.json") or path.is_symlink() or not path.is_file():
                continue
            try:
                if path.stat().st_size > 1_048_576:
                    raise ValueError
                results.extend(evaluation_rows(path, q))
            except (KeyError, ValueError, TypeError, AttributeError, OverflowError, RecursionError):
                invalid += 1
    except FileNotFoundError:
        return dict(available=False, reason="No evaluation directory")
    except OSError:
        raise HTTPException(503, "Evaluation storage unavailable") from None
    results.sort(key=lambda r: (r["evaluated_at"] or r["checkpoint_at"], r["artifact"], r["dataset_id"]))
    return dict(available=bool(results), invalid_files=invalid, **q.page(results))


@router.get("/rul-trends")
def rul_trends(q: Filters):
    return trends(q)


@router.get("/anomalies")
def anomalies(q: Filters, db=Depends(get_db)):
    return anomaly_counts(q, db)


@router.get("/maintenance")
def maintenance(q: Filters, db=Depends(get_db)):
    return maintenance_counts(q, db)


@router.get("/model-performance")
def performance(q: Filters):
    return evaluations(q)


@router.get("/summary")
def summary(q: Filters, db=Depends(get_db)):
    return dict(scope=q, rul=trends(q), anomalies=anomaly_counts(q, db),
                maintenance=maintenance_counts(q, db), model_performance=evaluations(q))


Report = Literal["summary", "rul-trends", "anomalies", "maintenance", "model-performance"]


@router.get("/{report_type}/export.{file_format}", response_class=Response,
            responses={200: {"content": {"text/csv": {}, "application/pdf": {}}}})
def export(report_type: Report, file_format: Literal["pdf", "csv"], q: Filters, db=Depends(get_db)):
    if report_type == "summary":
        data = summary(q, db)
    elif report_type == "rul-trends":
        data = {"rul": trends(q)}
    elif report_type == "anomalies":
        data = {"anomalies": anomaly_counts(q, db)}
    elif report_type == "maintenance":
        data = {"maintenance": maintenance_counts(q, db)}
    else:
        data = {"model_performance": evaluations(q)}

    try:
        tables = report_exports.bounded_tables(q, data)
        if file_format == "pdf":
            title = {"summary": "Maintenance summary", "rul-trends": "RUL trends",
                     "anomalies": "Anomaly frequency", "maintenance": "Maintenance effectiveness",
                     "model-performance": "Model performance"}[report_type]
            content = report_exports.pdf_bytes(title, tables)
            media = "application/pdf"
        else:
            content = report_exports.csv_bytes(tables)
            media = "text/csv"
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(503, "Report generation unavailable") from None
    filename = (f"pms-{report_type}-{q.start:%Y%m%dT%H%M%S%fZ}-"
                f"{q.end:%Y%m%dT%H%M%S%fZ}-offset{q.offset}.{file_format}")
    return Response(content, media_type=media, headers={
        "Content-Disposition": f'attachment; filename="{filename}"',
        "Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff",
    })
