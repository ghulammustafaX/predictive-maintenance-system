"""Work-order API. Source evidence is resolved on the server at creation."""
import json
import re
from datetime import date, datetime, timedelta, timezone
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field, StrictBool, field_validator, model_validator
from sqlalchemy import case, func, or_, select
from sqlalchemy.orm.exc import StaleDataError
from typing import Literal
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from app.database import get_db
from app.models import Alert, AnomalyRecord, User, UserRole
from app.rbac import require_role
from app.routers import rul
from app.work_orders import Priority, Status, WorkOrder, WorkOrderHistory, score

router = APIRouter(prefix="/api/work-orders", tags=["work orders"])
read = require_role(UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER,
                    UserRole.FLOOR_OPERATOR, UserRole.VIEWER)
write = require_role(UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER)
Dataset = Annotated[str, Field(pattern=r"^FD00[1-4]$")]
Run = Annotated[str, Field(pattern=r"^[a-zA-Z0-9._-]{1,128}$")]
Identifier = Annotated[str, Field(pattern=r"^[a-zA-Z0-9._:-]{1,128}$")]
Description = Annotated[str, Field(min_length=1, max_length=4000)]
TRANSITIONS = {
    "planned": {"assigned", "cancelled"},
    "assigned": {"in_progress", "cancelled"},
    "in_progress": {"completed", "cancelled"},
    "completed": {"verified", "in_progress", "planned"},
}


class Input(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    @field_validator("*", mode="before")
    @classmethod
    def clean(cls, value):
        if isinstance(value, str) and "\x00" in value:
            raise ValueError("NUL is not permitted")
        return value

    @field_validator("unit_id", mode="before", check_fields=False)
    @classmethod
    def unit(cls, value):
        if value is None or not re.fullmatch(r"[0-9]{1,6}(?:\.0+)?", str(value)):
            raise ValueError("Invalid engine")
        number = int(str(value).split(".")[0])
        if number == 0:
            raise ValueError("Invalid engine")
        return str(number)

    @field_validator("planned_date", mode="before", check_fields=False)
    @classmethod
    def schedule(cls, value):
        if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
            raise ValueError("Expected a calendar date")
        if date.fromisoformat(value) < datetime.now(timezone.utc).date():
            raise ValueError("Planned date has already passed")
        return value


class Create(Input):
    dataset_id: Dataset
    unit_id: str
    run_id: Run
    title: str = Field(min_length=1, max_length=160)
    category: str = Field(min_length=1, max_length=64)
    description: Description
    planned_date: date
    assigned_engineer_id: Identifier | None = None
    source_alert_id: Identifier | None = None
    anomaly_event_id: Identifier | None = None
    use_prediction: StrictBool = False
    as_of_cycle: int | None = Field(None, strict=True, ge=1, le=2147483647)


class Completion(Input):
    work_performed: Description
    findings: Description
    parts_replaced: Description | None = None
    recommendations: Description
    duration_minutes: int | None = Field(None, strict=True, gt=0, le=2147483647)


class Review(Input):
    outcome: Literal["approved", "rejected"]
    notes: Description


class Patch(Input):
    expected_version: int | None = Field(None, strict=True, ge=1)
    completion: Completion | None = None
    review: Review | None = None
    description: Description | None = None
    planned_date: date | None = None
    assigned_engineer_id: Identifier | None = None
    status: Status | None = None
    priority: Priority | None = None

    @model_validator(mode="after")
    def validate_changes(self):
        if not (self.model_fields_set - {"expected_version"}) or any(getattr(self, k) is None
                                            for k in self.model_fields_set - {"assigned_engineer_id"}):
            raise ValueError("Provide an update. Only assignment can be cleared.")
        return self


class Page(Input):
    limit: int = Field(50, ge=1, le=200)
    offset: int = Field(0, ge=0, le=100000)


class Scope(Page):
    date_from: date | None = None
    date_to: date | None = None

    @model_validator(mode="after")
    def ordered(self):
        if self.date_from and self.date_to and self.date_from > self.date_to:
            raise ValueError("Reversed date range")
        return self

    assigned_engineer_id: Identifier | None = None
    dataset_id: Dataset | None = None
    unit_id: str | None = None
    run_id: Run | None = None


class Filters(Scope):
    q: str | None = Field(None, min_length=1, max_length=160)
    overdue: bool = False
    schedule_order: bool = False
    priority: Priority | None = None
    status: Status | None = None
    pending: bool = False
    upcoming_days: int | None = Field(None, ge=0, le=365)


def _instant(value):
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return rul._utc(stamp)


def _prediction(item, now):
    # Limit by source cycle before sorting, including when older cycles arrived later.
    end = rul._flux_time(now)
    start = rul._flux_time(now - timedelta(days=30))
    ceiling = item.as_of_cycle or 2147483647
    query = f'''from(bucket: "{rul.INFLUXDB_BUCKET}")
  |> range(start: {start}, stop: {end})
  |> filter(fn: (r) => r._measurement == "rul_predictions" and r.dataset_id == "{item.dataset_id}" and ({rul._unit_filter(int(item.unit_id))}) and r.run_id == "{item.run_id}" and ({rul._field_filter()}))
  |> pivot(rowKey: ["_time","dataset_id","unit_id","run_id"], columnKey: ["_field"], valueColumn: "_value")
  |> filter(fn: (r) => exists r.cycle and r.cycle <= {ceiling} and exists r.rul)
  |> group()
  |> sort(columns: ["cycle","_time","unit_id"], desc: true)
  |> limit(n: 1)'''
    try:
        with rul.get_client() as client:
            records = rul._rows(client.query_api(), query)
    except Exception as exc:
        raise HTTPException(503, "Prediction storage unavailable") from exc
    candidates = []
    for row in records:
        try:
            stamp = _instant(row["timestamp"])
            cycle = row["cycle"]
            if (row["dataset_id"] != item.dataset_id or row["run_id"] != item.run_id
                    or Input.unit(row["unit_id"]) != item.unit_id or type(cycle) is not int
                    or not 1 <= cycle <= ceiling or not now - timedelta(days=30) <= stamp < now):
                continue
            candidates.append((cycle, stamp, row))
        except (KeyError, ValueError, TypeError, AttributeError, OverflowError):
            continue
    if not candidates:
        raise HTTPException(422, "No matching prediction in the requested window")
    _, _, row = max(candidates, key=lambda entry: (entry[0], entry[1], str(entry[2]["unit_id"])))
    if row.get("rul") is None:
        raise HTTPException(422, "Missing RUL")
    return {key: row.get(key) for key in ("dataset_id", "unit_id", "run_id", "cycle", "timestamp",
                                          "rul", "model_version", "preprocessing_artifact_version")}


def _anomaly(db, item, now):
    if not item.anomaly_event_id:
        return None
    row = db.get(AnomalyRecord, item.anomaly_event_id)
    try:
        if (row and row.dataset_id == item.dataset_id and Input.unit(row.unit_id) == item.unit_id
                and row.run_id == item.run_id and 0 < row.cycle <= (item.as_of_cycle or 2147483647)
                and _instant(row.timestamp) <= now):
            return row
    except (ValueError, OverflowError):
        pass
    raise HTTPException(422, "Missing, future or mismatched anomaly")


def _assignment(db, actor, engineer):
    if actor.role != UserRole.ADMIN and engineer != actor.id:
        raise HTTPException(403, "Engineers may only assign themselves")
    if engineer is not None:
        user = db.get(User, engineer, with_for_update=True, populate_existing=True)
        if not user or not user.is_active or not user.is_verified or user.role != UserRole.MAINTENANCE_ENGINEER:
            raise HTTPException(422, "Assignee must be an active verified maintenance engineer")


def _out(row):
    return {c.name: getattr(row, c.name) for c in WorkOrder.__table__.columns if c.name != "task_key"}


def _save(db, row, actor, events):
    try:
        db.flush()
        for sequence, (action, details) in enumerate(events):
            db.add(WorkOrderHistory(order_id=row.id, version=row.version, sequence=sequence,
                                    occurred_at=row.updated_at, actor_id=actor.id,
                                    action=action, details=details))
        db.flush()
        response = _out(row)
        db.commit()
        return response
    except StaleDataError as exc:
        db.rollback()
        raise HTTPException(409, "Concurrent update. Reload the order.") from exc
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(409, "Duplicate active work order or conflicting reference") from exc
    except SQLAlchemyError as exc:
        db.rollback()
        raise HTTPException(503, "Work order persistence failed") from exc


def _source_alert(db, item, now):
    if not item.source_alert_id:
        return None
    alert = db.get(Alert, item.source_alert_id, with_for_update=True)
    if (not alert or alert.status not in ("open", "acknowledged")
            or alert.alert_type not in ("anomaly", "rul_low")
            or alert.dataset_id != item.dataset_id or alert.run_id != item.run_id
            or alert.unit_id not in (item.unit_id, item.unit_id + ".0", item.unit_id.zfill(3))
            or not alert.cycle or not 1 <= alert.cycle <= (item.as_of_cycle or 2147483647)
            or rul._utc(alert.created_at) > now):
        raise HTTPException(422, "Missing or ineligible source alert")
    if alert.alert_type == "anomaly":
        if not alert.source_event_id or item.anomaly_event_id not in (None, alert.source_event_id):
            raise HTTPException(422, "Mismatched alert event")
        item.anomaly_event_id = alert.source_event_id
    else:
        item.use_prediction = True
        item.as_of_cycle = alert.cycle
    return alert


@router.post("", status_code=201)
def create(item: Create, db=Depends(get_db), actor=Depends(write)):
    now = datetime.now(timezone.utc)
    engineer = item.assigned_engineer_id
    if actor.role == UserRole.MAINTENANCE_ENGINEER and engineer is None:
        engineer = actor.id
    _assignment(db, actor, engineer)
    alert = _source_alert(db, item, now)
    anomaly = _anomaly(db, item, now)
    prediction = _prediction(item, now) if item.use_prediction else None
    if alert:
        if alert.alert_type == "anomaly" and anomaly.cycle != alert.cycle:
            raise HTTPException(422, "Alert and anomaly cycles differ")
        if alert.alert_type == "rul_low" and prediction["cycle"] != alert.cycle:
            raise HTTPException(422, "Missing prediction for alert cycle")
    try:
        priority, reason = score(prediction["rul"] if prediction else None,
                                 anomaly.severity if anomaly else None)
    except ValueError as exc:
        raise HTTPException(422, "Invalid priority evidence") from exc
    reason.update(original_priority=priority, as_of_cycle=item.as_of_cycle)
    if alert:
        reason.update(source_alert_id=alert.id, alert_type=alert.alert_type, alert_cycle=alert.cycle)
    key = json.dumps([" ".join(s.casefold().split()) for s in (item.category, item.title)], ensure_ascii=False)
    row = WorkOrder(**item.model_dump(exclude={"source_alert_id", "assigned_engineer_id", "use_prediction", "as_of_cycle"}),
                    task_key=key, created_by=actor.id, assigned_engineer_id=engineer,
                    prediction=prediction, priority=priority, original_reason=reason,
                    created_at=now.replace(tzinfo=None), updated_at=now.replace(tzinfo=None))
    db.add(row)
    events = [("created", {"status": row.status or "planned", "priority": priority})]
    if alert:
        events[0][1]["source_alert_id"] = alert.id
    if engineer:
        row.assigned_at, row.assigned_by = row.created_at, actor.id
        events.append(("assigned", {"from": None, "to": engineer}))
    return _save(db, row, actor, events)


STATES = ("planned", "assigned", "in_progress", "completed", "verified", "cancelled")
PRIORITIES = ("critical", "high", "medium", "low")


def _scope(query, filters):
    for field in ("dataset_id", "unit_id", "run_id", "assigned_engineer_id"):
        value = getattr(filters, field)
        if value is not None:
            query = query.where(getattr(WorkOrder, field) == value)
    if filters.date_from:
        query = query.where(WorkOrder.planned_date >= filters.date_from)
    if filters.date_to:
        query = query.where(WorkOrder.planned_date <= filters.date_to)
    return query


def _counts(column, values):
    return [func.count(case((column == value, 1))).label(value) for value in values]


@router.get("")
def listing(filters: Annotated[Filters, Query()], db=Depends(get_db), actor=Depends(read)):
    query = _scope(select(WorkOrder), filters)
    if filters.status:
        query = query.where(WorkOrder.status == filters.status)
    if filters.priority:
        query = query.where(WorkOrder.priority == filters.priority)
    if filters.q:
        query = query.where(or_(*(column.icontains(filters.q, autoescape=True)
                                 for column in (WorkOrder.id, WorkOrder.title, WorkOrder.description))))
    if filters.overdue:
        query = query.where(WorkOrder.planned_date < datetime.now(timezone.utc).date(),
                            WorkOrder.status.in_(("planned", "assigned", "in_progress")))
    if filters.pending or filters.upcoming_days is not None:
        query = query.where(WorkOrder.status.in_(("planned", "assigned")))
    if filters.upcoming_days is not None:
        today = datetime.now(timezone.utc).date()
        query = query.where(WorkOrder.planned_date.between(today, today + timedelta(days=filters.upcoming_days)))
    source = query.subquery()
    totals = db.execute(select(func.count().label("total"), *_counts(source.c.status, STATES),
                               *_counts(source.c.priority, PRIORITIES)).select_from(source)).mappings().one()
    total = totals["total"]
    sort = WorkOrder.planned_date if filters.schedule_order else WorkOrder.created_at.desc()
    records = db.scalars(query.order_by(sort, WorkOrder.id)
                         .offset(filters.offset).limit(filters.limit))
    return {"summary": dict(totals), "total": total, "offset": filters.offset, "limit": filters.limit,
            "work_orders": [_out(row) for row in records]}


@router.get("/workload")
def workload(filters: Annotated[Scope, Query()], db=Depends(get_db), actor=Depends(read)):
    engineer = WorkOrder.assigned_engineer_id
    today = datetime.now(timezone.utc).date()
    upcoming = (WorkOrder.status.in_(("planned", "assigned"))
                & WorkOrder.planned_date.between(today, today + timedelta(days=6)))
    query = _scope(select(engineer, *_counts(WorkOrder.status, STATES),
                          func.count(case((upcoming, 1))).label("upcoming"),
                          func.count().label("total")), filters)
    query = query.where(engineer.is_not(None)).group_by(engineer)
    total = db.scalar(select(func.count()).select_from(query.subquery()))
    rows = db.execute(query.order_by(engineer).limit(filters.limit).offset(filters.offset))
    return {"total": total, "engineers": [dict(r) for r in rows.mappings()]}


@router.get("/{work_order_id}/history")
def history(work_order_id: UUID, page: Annotated[Page, Query()], db=Depends(get_db), actor=Depends(read)):
    if db.get(WorkOrder, str(work_order_id)) is None:
        raise HTTPException(404, "Work order not found")
    h = WorkOrderHistory
    query = select(h).where(h.order_id == str(work_order_id))
    total = db.scalar(select(func.count()).select_from(query.subquery()))
    rows = db.scalars(query.order_by(h.version, h.sequence).limit(page.limit).offset(page.offset))
    return {"total": total, "history": [{c.name: getattr(r, c.name) for c in h.__table__.columns}
                                        for r in rows]}


@router.get("/{work_order_id}")
def detail(work_order_id: UUID, db=Depends(get_db), actor=Depends(read)):
    row = db.get(WorkOrder, str(work_order_id))
    if row is None:
        raise HTTPException(404, "Work order not found")
    return _out(row)


@router.patch("/{work_order_id}")
def patch(work_order_id: UUID, changes: Patch, db=Depends(get_db), actor=Depends(write)):
    row = db.get(WorkOrder, str(work_order_id), with_for_update=True)
    if row is None:
        raise HTTPException(404, "Work order not found")
    if actor.role != UserRole.ADMIN and (row.assigned_engineer_id != actor.id or "priority" in changes.model_fields_set):
        raise HTTPException(403, "Not authorized to manage this work order")

    if changes.expected_version is not None and changes.expected_version != row.version:
        raise HTTPException(409, "Stale order version")
    if row.status not in TRANSITIONS:
        raise HTTPException(409, "Closed work order")
    fields = changes.model_fields_set
    if changes.planned_date and row.status not in ("planned", "assigned"):
        raise HTTPException(409, "Only pending work can be rescheduled")
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    events = []
    target = changes.status
    if row.status == "completed":
        if actor.role != UserRole.ADMIN or actor.id == row.completed_by:
            raise HTTPException(403, "Independent admin review required")
        if fields - {"review", "status", "expected_version"} or not changes.review:
            raise HTTPException(409, "Completed orders require review")
        outcome = changes.review.outcome
        if outcome == "approved" and not (row.completed_by and row.completed_at and row.completion):
            raise HTTPException(409, "A documented completion is required before approval")
        decision = "verified" if outcome == "approved" else "in_progress"
        if outcome == "rejected" and not row.assigned_engineer_id:
            decision = "planned"
        if target and target != decision:
            raise HTTPException(409, "Review outcome conflicts with status")
        target = decision
        row.reviewed_by, row.reviewed_at = actor.id, now
        row.review = changes.review.model_dump()
        events.append(("verified" if target == "verified" else "rejected", row.review))
    elif changes.review:
        raise HTTPException(409, "Only completed orders can be reviewed")

    if "assigned_engineer_id" in fields:
        engineer = changes.assigned_engineer_id
        if target == "cancelled" or (engineer is None and row.status == "in_progress"):
            raise HTTPException(409, "Incompatible assignment")
        _assignment(db, actor, engineer)
        old = row.assigned_engineer_id
        if old != engineer:
            action = "unassigned" if not engineer else "reassigned" if old else "assigned"
            events.append((action, {"from": old, "to": engineer}))
            row.assigned_engineer_id = engineer
            row.assigned_by = actor.id if engineer else None
            row.assigned_at = now if engineer else None
            if not engineer and row.status == "assigned":
                events.append(("status", {"from": "assigned", "to": "planned"}))
                row.status = "planned"
            if engineer and row.status == "planned" and not target:
                target = "assigned"

    if target in ("assigned", "in_progress") and not changes.review:
        if not row.assigned_engineer_id:
            raise HTTPException(409, "Assignment required")
        _assignment(db, actor, row.assigned_engineer_id)
        if target == "in_progress" and row.status == "planned":
            events.append(("status", {"from": "planned", "to": "assigned"}))
            row.status = "assigned"
    if target and target not in TRANSITIONS[row.status]:
        raise HTTPException(409, "Invalid work order transition")
    if target == "completed":
        if actor.role != UserRole.MAINTENANCE_ENGINEER or actor.id != row.assigned_engineer_id:
            raise HTTPException(403, "Only the assigned engineer can complete work")
        _assignment(db, actor, row.assigned_engineer_id)
        if not changes.completion:
            raise HTTPException(422, "Completion details required")
        row.completed_by, row.completed_at = actor.id, now
        row.completion = changes.completion.model_dump(exclude_none=True)
        row.reviewed_by = row.reviewed_at = row.review = None
        events.append(("completed", row.completion))
    elif changes.completion:
        raise HTTPException(409, "Completion requires completed status")
    if target:
        events.append(("cancelled" if target == "cancelled" else "status",
                       {"from": row.status, "to": target}))
        row.status = target
    for name in ("priority", "planned_date", "description"):
        if name in fields:
            old, new = getattr(row, name), getattr(changes, name)
            if old != new or (name == "priority" and not row.approved_by):
                events.append((name, {"from": str(old), "to": str(new)}))
                setattr(row, name, new)
                if name == "priority":
                    row.approved_by = actor.id
    if not events:
        return _out(row)
    row.updated_at = now
    return _save(db, row, actor, events)
