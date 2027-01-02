"""Shared conversion for InfluxDB timestamps and query results."""

from datetime import datetime, timezone
from typing import Any


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _flux_time(value: datetime) -> str:
    return _utc(value).isoformat().replace("+00:00", "Z")


def _rows(query_api: Any, query: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for table in query_api.query(query):
        for record in table.records:
            values = dict(record.values)
            timestamp = record.get_time()
            values["timestamp"] = _utc(timestamp).isoformat() if timestamp else None
            rows.append(values)
    return rows
