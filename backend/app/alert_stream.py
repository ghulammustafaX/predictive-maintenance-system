"""Consume only the existing single-partition Module 06 output."""
import json
import logging
import os
from datetime import datetime
from threading import Event

from app.rul_alerts import evaluate, prediction

log = logging.getLogger(__name__)


def process(value, sessions, latest, *, historical=False):
    try:
        data = json.loads(value)
        identity, cycle, rul = prediction(data)
        if (not isinstance(data.get("source_timestamp"), str)
                or not data["source_timestamp"].strip()
                or data["dataset_id"] not in {"FD001", "FD002", "FD003", "FD004"}):
            return "invalid"
        for part in identity:
            part.encode("utf-8")
        datetime.fromisoformat(data["source_timestamp"].replace("Z", "+00:00"))
    except (ValueError, TypeError, RecursionError):
        return "invalid"
    if cycle <= latest.get(identity, 0):
        return "stale"
    reason = "historical"
    if not historical:
        with sessions.begin() as db:
            _, reason = evaluate(db, identity, cycle, rul)
    latest[identity] = cycle
    return reason


def consume(consumer, topic, sessions, stop):
    from kafka.consumer.subscription_state import ConsumerRebalanceListener
    from kafka.structs import OffsetAndMetadata

    changed = Event()

    class Assignment(ConsumerRebalanceListener):
        def on_partitions_assigned(self, partitions):
            changed.set()

        def on_partitions_revoked(self, partitions):
            changed.set()

    consumer.subscribe([topic], listener=Assignment())
    latest = {}
    partition = None
    while not stop.is_set():
        batch = consumer.poll(timeout_ms=500, max_records=100)
        if changed.is_set():
            changed.clear()
            assigned = consumer.assignment()
            if not assigned:
                partition = None
                continue
            if len(assigned) != 1 or consumer.partitions_for_topic(topic) != {0}:
                raise RuntimeError("RUL alerts require the single prediction partition")
            partition, = assigned
            boundary = consumer.committed(partition)
            if boundary is None:
                # First deployment starts at the live edge, never mail historical alerts.
                boundary = consumer.end_offsets([partition])[partition]
                consumer.commit({partition: OffsetAndMetadata(boundary, None, -1)})
            # Rebuild high-water cycles (including healthy records) without a new table.
            latest.clear()
            consumer.seek_to_beginning(partition)
            continue
        if not batch:
            continue
        if partition is None or set(batch) != {partition}:
            raise RuntimeError("Unexpected RUL assignment")
        for message in batch[partition]:
            if stop.is_set() or changed.is_set():
                break
            historical = message.offset < boundary
            reason = process(message.value, sessions, latest, historical=historical)
            if not historical:
                if reason == "invalid":
                    log.warning("Invalid RUL prediction at offset %s", message.offset)
                # Commit precisely this record only after successful database work.
                consumer.commit({partition: OffsetAndMetadata(message.offset + 1, None, -1)})


def listen(servers, sessions, stop):
    from kafka import KafkaConsumer

    while not stop.is_set():
        consumer = None
        try:
            consumer = KafkaConsumer(bootstrap_servers=servers, group_id="pms-module09-rul-alerts",
                                     enable_auto_commit=False, auto_offset_reset="earliest")
            consume(consumer, os.getenv("PREDICTION_OUTPUT_TOPIC", "rul-predictions"), sessions, stop)
        except Exception as exc:
            log.error("RUL subscription interrupted (%s)", type(exc).__name__)
        finally:
            if consumer is not None:
                try:
                    consumer.close(autocommit=False, timeout_ms=3000)
                except Exception:
                    log.error("RUL subscription close failed")
        stop.wait(5)
