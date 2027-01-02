"""Best-effort alert mail. The audit primary key provides a one-shot dispatch claim."""
import argparse
import logging
import os
import re
import smtplib
import ssl
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from html import escape
from queue import Empty, Full, Queue
from threading import Event, Lock, Thread
from urllib.parse import urlsplit

from sqlalchemy import event, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import aliased

from app.config import settings
from app.models import Alert, AlertAudit, User, UserRole

log = logging.getLogger(__name__)
ATTEMPTS = int(os.getenv("ALERT_EMAIL_ATTEMPTS", "3"))
TIMEOUT = int(os.getenv("ALERT_EMAIL_TIMEOUT_SECONDS", "10"))
if not 1 <= ATTEMPTS <= 5 or not 1 <= TIMEOUT <= 60:
    raise ValueError("Alert mail requires 1-5 attempts and 1-60 second SMTP timeout")


# Fixed cardinality, process-local counters. Never label metrics by recipient or alert.
_metrics = dict.fromkeys(("queued", "accepted", "failed", "unknown", "retries",
                          "duplicates", "saturated", "recovered", "worker_errors"), 0)
_guard = Lock()


def _count(key):
    with _guard:
        _metrics[key] += 1


def snapshot():
    with _guard:
        return _metrics.copy()


def eligible(alert):
    return ((alert.alert_type == "rul_low" and alert.severity in ("warning", "critical"))
            or (alert.alert_type == "anomaly" and alert.severity in ("high", "critical")))


def render(alert):
    fields = (("Type", alert.alert_type), ("Severity", alert.severity),
              ("Dataset", alert.dataset_id), ("Engine", alert.unit_id),
              ("Run", alert.run_id), ("Cycle", alert.cycle),
              ("Created UTC", alert.created_at.isoformat()), ("Description", alert.message[:500]))
    html = "".join(f"<p>{name}: {escape(str(value))}</p>" for name, value in fields)
    base = (settings.FRONTEND_URL or "").rstrip("/")
    parsed = urlsplit(base)
    if (parsed.scheme in ("http", "https") and parsed.hostname and parsed.username is None
            and not parsed.query and not parsed.fragment):
        url = base.removesuffix("/authentication") + "/dashboard/alerts.html"
        html += f'<p><a href="{escape(url)}">Alert Center</a></p>'
    return f"PMS {alert.severity} alert: {alert.alert_type}", html


def send(address, subject, html, *, claim_id):
    message = EmailMessage()
    message["From"], message["To"], message["Subject"] = settings.SMTP_FROM, address, subject
    message["X-PMS-Claim-ID"] = claim_id
    message.set_content(html, subtype="html")
    for attempt in range(ATTEMPTS):
        if attempt:
            _count("retries")
        submitting = False
        server = None
        try:
            server = smtplib.SMTP(settings.SMTP_HOST, settings.SMTP_PORT, timeout=TIMEOUT)
            server.starttls(context=ssl.create_default_context())
            server.login(settings.SMTP_USER, settings.SMTP_PASSWORD)
            submitting = True
            refused = server.send_message(message, to_addrs=[address])
            return "failed" if refused else "accepted"
        except smtplib.SMTPResponseException as exc:
            if not 400 <= exc.smtp_code < 500:
                return "failed"
        except smtplib.SMTPRecipientsRefused as exc:
            if not all(400 <= code < 500 for code, _ in exc.recipients.values()):
                return "failed"
        except (OSError, smtplib.SMTPException):
            if submitting:
                # A disconnect during DATA can mean acceptance with a lost reply.
                return "unknown"
        finally:
            if server is not None:
                try:
                    server.close()
                except OSError:
                    pass
        if attempt + 1 < ATTEMPTS:
            time.sleep(2 ** attempt)
    return "failed"


def _duplicate(db, alert_id):
    """Record at most one suppressed dispatch for an explicitly queued alert."""
    _count("duplicates")
    marker = str(uuid.uuid5(uuid.NAMESPACE_URL, "pms:email-duplicate:" + alert_id))
    if db.get(AlertAudit, marker) is None and db.scalar(select(AlertAudit.id).where(
        AlertAudit.alert_id == alert_id, AlertAudit.action == "email_pending",
    ).limit(1)):
        try:
            with db.begin_nested():
                db.add(AlertAudit(id=marker, alert_id=alert_id, action="email_duplicate"))
        except IntegrityError:
            if db.get(AlertAudit, marker) is None:
                raise


def dispatch(sessions, alert_id):
    claim = str(uuid.uuid5(uuid.NAMESPACE_URL, "pms:alert-email:" + alert_id))
    try:
        with sessions.begin() as db:
            alert = db.get(Alert, alert_id)
            if not alert or not eligible(alert) or alert.status == "resolved":
                return
            if db.get(AlertAudit, claim) is not None:
                _duplicate(db, alert_id)
                return
            subject, html = render(alert)
            db.add(AlertAudit(id=claim, alert_id=alert_id, action="email_claimed"))
            addresses = db.scalars(select(User.email).where(
                User.is_active.is_(True), User.is_verified.is_(True),
                User.role.in_((UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER)),
            ).order_by(User.id))
            recipients = {}
            for address in addresses:
                recipients.setdefault(address.strip().casefold(), address.strip())
    except IntegrityError:
        # Only the winner of the unique claim may send.
        with sessions.begin() as db:
            if db.get(AlertAudit, claim) is None:
                raise
            _duplicate(db, alert_id)
        return

    counts = {"accepted": 0, "failed": 0, "unknown": 0}
    if not all((settings.SMTP_HOST, settings.SMTP_USER, settings.SMTP_PASSWORD, settings.SMTP_FROM)):
        action = "email_unconfigured"
    elif not recipients:
        action = "email_no_recipients"
    else:
        action = "email_result"
        for address in recipients.values():
            try:
                outcome = send(address, subject, html, claim_id=claim)
            except Exception:
                outcome = "unknown"
            counts[outcome] += 1
            _count(outcome)
    with sessions.begin() as db:
        db.add(AlertAudit(alert_id=alert_id, action=action,
                          detail=" ".join(f"{k}={v}" for k, v in counts.items())))


def pending(sessions, after="", limit=32):
    """Only explicit new intents qualify. Never recover a claimed or historical alert."""
    if not 1 <= limit <= 100:
        raise ValueError("Invalid recovery page size")
    claim = aliased(AlertAudit)
    query = select(AlertAudit.id, AlertAudit.alert_id).join(
        Alert, Alert.id == AlertAudit.alert_id
    ).where(
        AlertAudit.action == "email_pending", AlertAudit.id > after,
        Alert.status.in_(("open", "acknowledged")),
        ~select(claim.id).where(claim.alert_id == AlertAudit.alert_id,
                                claim.action == "email_claimed").exists(),
    ).order_by(AlertAudit.id).limit(limit)
    with sessions() as db:
        return db.execute(query).all()


REVIEW_OUTCOMES = ("accepted", "rejected", "mixed")


def _reviewable():
    cutoff = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=15)
    outcome = aliased(AlertAudit)
    return select(AlertAudit.id, AlertAudit.alert_id, AlertAudit.timestamp).where(
        AlertAudit.action == "email_claimed",
        AlertAudit.timestamp <= cutoff,
        ~select(outcome.id).where(
            outcome.alert_id == AlertAudit.alert_id,
            outcome.action.in_(("email_result", "email_unconfigured", "email_no_recipients", "email_reconciled")),
        ).exists(),
    )


def unresolved_claims(sessions, after="", limit=32):
    """Read-only review queue. An old claim may still be in flight, never resend it."""
    if not 1 <= limit <= 100:
        raise ValueError("Invalid review page size")
    query = _reviewable().where(AlertAudit.id > after).order_by(AlertAudit.id).limit(limit)
    with sessions() as db:
        return db.execute(query).all()


def reconcile(sessions, claim_id, *, outcome, evidence, worker_stopped):
    """Append an operator attestation without modifying the claim or submitting email."""
    if not worker_stopped or outcome not in REVIEW_OUTCOMES:
        raise ValueError("Confirm the worker stopped and all recipients have a known outcome")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", evidence or ""):
        raise ValueError("Supply an opaque operations ticket ID without addresses or message content")
    marker = str(uuid.uuid5(uuid.NAMESPACE_URL, "pms:email-review:" + claim_id))
    try:
        with sessions.begin() as db:
            claim = db.execute(_reviewable().where(AlertAudit.id == claim_id)).one_or_none()
            if claim is None:
                raise ValueError("Claim is missing, recent or already has an outcome")
            # The deterministic audit key also prevents concurrent operators recording
            # conflicting reviews. Any late worker result retains its own audit entry.
            db.add(AlertAudit(id=marker, alert_id=claim.alert_id, action="email_reconciled",
                              detail=f"provider={outcome} evidence={evidence}"))
    except IntegrityError:
        with sessions() as db:
            if db.get(AlertAudit, marker) is None:
                raise
        raise ValueError("Claim has already been reviewed") from None


@contextmanager
def notifications(sessions, *, capacity=512, recovery_seconds=30):
    """Attach only to the API session factory. Queue IDs after the outer commit."""
    if capacity < 1 or recovery_seconds <= 0:
        raise ValueError("Invalid queue configuration")
    queue = Queue(maxsize=capacity)
    stopping = Event()
    key = "module09_pending"

    def collect(db, *_):
        for item in db.new:
            if isinstance(item, Alert) and eligible(item):
                # Persist the intent in the alert transaction. SMTP is always separate.
                db.add(AlertAudit(alert_id=item.id, action="email_pending"))
                db.info.setdefault(key, set()).add(item.id)

    def committed(db):
        if db.in_nested_transaction():
            return
        for alert_id in db.info.pop(key, ()):
            _count("queued")
            try:
                queue.put_nowait(alert_id)
            except Full:
                _count("saturated")
                log.warning("Alert mail queue full, pending recovery")

    def rollback(db):
        db.info.pop(key, None)

    def deliver(alert_id):
        try:
            dispatch(sessions, alert_id)
        except Exception as exc:
            _count("worker_errors")
            log.error("Alert mail processing failed (%s)", type(exc).__name__)

    def worker():
        cursor = ""
        next_scan = next_review = 0
        while not stopping.is_set() or not queue.empty():
            if not stopping.is_set() and time.monotonic() >= next_review:
                try:
                    if unresolved_claims(sessions, limit=1):
                        log.warning("Alert email claims older than 15 minutes lack outcomes. "
                                    "Run python -m app.alert_email to review before any resend.")
                except Exception as exc:
                    _count("worker_errors")
                    log.error("Alert mail review failed (%s)", type(exc).__name__)
                next_review = time.monotonic() + 900
            if not stopping.is_set() and time.monotonic() >= next_scan:
                try:
                    batch = pending(sessions, cursor)
                    for marker, alert_id in batch:
                        if stopping.is_set():
                            break
                        _count("recovered")
                        deliver(alert_id)
                    cursor = batch[-1][0] if len(batch) == 32 else ""
                except Exception as exc:
                    _count("worker_errors")
                    log.error("Alert mail recovery failed (%s)", type(exc).__name__)
                log.info("Alert mail counters %s", snapshot())
                next_scan = time.monotonic() + recovery_seconds
            try:
                alert_id = queue.get(timeout=min(0.2, recovery_seconds))
            except Empty:
                continue
            try:
                deliver(alert_id)
            finally:
                queue.task_done()

    hooks = (("after_flush", collect), ("after_commit", committed), ("after_rollback", rollback))
    for name, callback in hooks:
        event.listen(sessions, name, callback)
    thread = Thread(target=worker, daemon=True, name="alert-email")
    thread.start()
    try:
        yield queue
    finally:
        for name, callback in hooks:
            event.remove(sessions, name, callback)
        stopping.set()
        thread.join(timeout=5)


def main(sessions, argv=None):
    parser = argparse.ArgumentParser(description="Review interrupted PMS email claims. Never sends mail.")
    parser.add_argument("--reconcile", metavar="CLAIM_ID")
    parser.add_argument("--outcome", choices=REVIEW_OUTCOMES)
    parser.add_argument("--evidence", help="Operations ticket ID with provider evidence for all recipients")
    parser.add_argument("--worker-stopped", action="store_true", help="Confirm original delivery stopped")
    args = parser.parse_args(argv)
    if args.reconcile:
        try:
            reconcile(sessions, args.reconcile, outcome=args.outcome, evidence=args.evidence,
                      worker_stopped=args.worker_stopped)
        except ValueError as exc:
            parser.error(str(exc))
        print("Review recorded. No email was sent.")
        return
    if args.outcome or args.evidence or args.worker_stopped:
        parser.error("Review options require --reconcile CLAIM_ID")
    cursor = ""
    while batch := unresolved_claims(sessions, cursor):
        for cursor, alert_id, timestamp in batch:
            print(f"{timestamp.isoformat()}Z  alert={alert_id}  claim={cursor}  delivery unconfirmed")


if __name__ == "__main__":
    from app.database import SessionLocal

    main(SessionLocal)
