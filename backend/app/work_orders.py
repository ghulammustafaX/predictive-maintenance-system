"""Module 10 persistence and provisional priority policy."""
import math
import os
import uuid
from datetime import date, datetime
from typing import Literal

from sqlalchemy import CheckConstraint, ForeignKey, Index, JSON, String, text
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base

Priority = Literal["low", "medium", "high", "critical"]
Status = Literal["planned", "assigned", "in_progress", "completed", "verified", "cancelled"]
LEVELS = ("low", "medium", "high", "critical")


def thresholds():
    values = tuple(float(os.getenv("WORK_ORDER_RUL_" + name, default))
                   for name, default in (("CRITICAL", "30"), ("HIGH", "60"), ("MEDIUM", "120")))
    if not 0 <= values[0] < values[1] < values[2] < math.inf:
        raise ValueError("Work order RUL thresholds must be finite, nonnegative and increasing")
    return values


LIMITS = thresholds()


def score(rul, severity):
    if severity is not None and severity not in LEVELS:
        raise ValueError("Invalid anomaly severity")
    if rul is not None and (type(rul) not in (int, float) or not 0 <= rul < math.inf):
        raise ValueError("Invalid remaining useful life")
    rank = 0 if rul is None else sum(rul <= limit for limit in LIMITS)
    anomaly = LEVELS.index(severity) if severity else 0
    winner = "anomaly" if anomaly and anomaly >= rank else "rul" if rank else "planned"
    return LEVELS[max(rank, anomaly)], {
        "basis": winner, "rul_cycles": rul, "anomaly_severity": severity,
        "thresholds": dict(zip(("critical", "high", "medium"), LIMITS)),
    }


class WorkOrder(Base):
    __tablename__ = "work_orders"
    __table_args__ = (
        CheckConstraint("priority IN ('low','medium','high','critical')", name="wo_priority"),
        CheckConstraint("status IN ('planned','assigned','in_progress','completed','verified','cancelled')", name="wo_status"),
        Index("uq_work_order_active", "dataset_id", "unit_id", "run_id", "task_key", unique=True,
              postgresql_where=text("status IN ('planned','assigned','in_progress')"),
              sqlite_where=text("status IN ('planned','assigned','in_progress')")),
        Index("ix_work_orders_load", "assigned_engineer_id", "status", "planned_date"),
        Index("ix_work_orders_history", "created_at", "id"),
        Index("ix_work_orders_filter", "status", "priority"),
    )

    id: Mapped[str] = mapped_column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    dataset_id: Mapped[str]
    unit_id: Mapped[str]
    run_id: Mapped[str]
    title: Mapped[str]
    description: Mapped[str]
    category: Mapped[str]
    task_key: Mapped[str]
    planned_date: Mapped[date]
    created_by: Mapped[str] = mapped_column(ForeignKey("users.id"))
    assigned_engineer_id: Mapped[str | None] = mapped_column(ForeignKey("users.id"))
    anomaly_event_id: Mapped[str | None] = mapped_column(ForeignKey("anomaly_records.event_id"))
    prediction: Mapped[dict | None] = mapped_column(JSON(none_as_null=True))
    priority: Mapped[str]
    original_reason: Mapped[dict] = mapped_column(JSON)
    approved_by: Mapped[str | None] = mapped_column(ForeignKey("users.id"))
    status: Mapped[str] = mapped_column(default="planned")
    created_at: Mapped[datetime]
    updated_at: Mapped[datetime]

    assigned_at: Mapped[datetime | None]
    assigned_by: Mapped[str | None] = mapped_column(ForeignKey("users.id"))
    completed_at: Mapped[datetime | None]
    completed_by: Mapped[str | None] = mapped_column(ForeignKey("users.id"))
    completion: Mapped[dict | None] = mapped_column(JSON(none_as_null=True))
    reviewed_at: Mapped[datetime | None]
    reviewed_by: Mapped[str | None] = mapped_column(ForeignKey("users.id"))
    review: Mapped[dict | None] = mapped_column(JSON(none_as_null=True))
    version: Mapped[int] = mapped_column(default=1)
    __mapper_args__ = {"version_id_col": version}


class WorkOrderHistory(Base):
    __tablename__ = "work_order_history"
    order_id: Mapped[str] = mapped_column(ForeignKey("work_orders.id"), primary_key=True)
    version: Mapped[int] = mapped_column(primary_key=True)
    sequence: Mapped[int] = mapped_column(primary_key=True)
    actor_id: Mapped[str] = mapped_column(ForeignKey("users.id"))
    occurred_at: Mapped[datetime]
    action: Mapped[str]
    details: Mapped[dict] = mapped_column(JSON)
