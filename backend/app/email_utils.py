"""
Module 8 — Authentication & RBAC
Sub-modules: registration confirmation link delivery, Forgot Password
email delivery.

Uses plain smtplib (no extra dependency) so this works with any SMTP
relay — Gmail app password, Mailtrap, SendGrid SMTP, etc. SMTP delivery failures are recorded without including message contents.
"""

from __future__ import annotations

import logging
import smtplib
import ssl
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from html import escape

from app.config import settings

logger = logging.getLogger("pms.email")


def _send(to_email: str, subject: str, html_body: str) -> None:
    if not settings.SMTP_HOST or not settings.SMTP_USER or not settings.SMTP_PASSWORD:
        logger.warning("SMTP is not configured. Authentication email was not sent.")
        return

    message = MIMEMultipart("alternative")
    message["Subject"] = subject
    message["From"] = settings.SMTP_FROM
    message["To"] = to_email
    message.attach(MIMEText(html_body, "html"))

    try:
        with smtplib.SMTP(settings.SMTP_HOST, settings.SMTP_PORT, timeout=10) as server:
            server.starttls(context=ssl.create_default_context())
            server.login(settings.SMTP_USER, settings.SMTP_PASSWORD)
            server.sendmail(settings.SMTP_FROM, [to_email], message.as_string())
    except (OSError, smtplib.SMTPException):
        logger.warning("Authentication email delivery failed.")


def send_verification_email(to_email: str, full_name: str, token: str) -> None:
    link = f"{settings.FRONTEND_URL}/verify-email.html?token={token}"
    html_body = f"""
    <p>Hi {escape(full_name)},</p>
    <p>Welcome to the Predictive Maintenance System. Please confirm your account
    by clicking the link below (valid for {settings.EMAIL_VERIFICATION_TTL_HOURS} hours):</p>
    <p><a href="{escape(link)}">{escape(link)}</a></p>
    """
    _send(to_email, "Confirm your Predictive Maintenance System account", html_body)


def send_password_reset_email(to_email: str, full_name: str, token: str) -> None:
    link = f"{settings.FRONTEND_URL}/reset-password.html?token={token}"
    html_body = f"""
    <p>Hi {escape(full_name)},</p>
    <p>We received a request to reset your password. This link is valid for
    {settings.PASSWORD_RESET_TTL_MINUTES} minutes:</p>
    <p><a href="{escape(link)}">{escape(link)}</a></p>
    <p>If you didn't request this, you can safely ignore this email.</p>
    """
    _send(to_email, "Reset your Predictive Maintenance System password", html_body)
