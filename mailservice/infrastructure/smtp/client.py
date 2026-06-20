"""SMTP email client (SSL) for transactional notifications."""

from __future__ import annotations

import logging
import smtplib
import ssl
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

from mailservice.config.settings import Settings

logger = logging.getLogger(__name__)


class EmailDeliveryError(Exception):
    """Raised when SMTP delivery fails."""


class MailClient:
    """Build and send plain-text emails via SMTPS."""

    def __init__(self, settings: Settings) -> None:
        self._from_email = settings.smtp_from_email
        self._smtp_host = settings.smtp_host
        self._smtp_port = settings.smtp_port
        self._smtp_password = settings.smtp_password

    def send_email(self, *, to: str, subject: str, text: str) -> None:
        """Build a message and deliver it over SMTPS."""
        message = self._build_message(subject=subject, text=text, to=to)
        logger.debug(
            "Sending email via %s:%s from=%s to=%s subject=%r",
            self._smtp_host,
            self._smtp_port,
            self._from_email,
            to,
            subject,
        )
        self._deliver(message)
        logger.info("Email sent successfully to=%s subject=%r", to, subject)

    def _build_message(self, *, subject: str, text: str, to: str) -> MIMEMultipart:
        message = MIMEMultipart()
        message["From"] = self._from_email
        message["To"] = to
        message["Subject"] = subject
        message.attach(MIMEText(text, _subtype="plain", _charset="utf-8"))
        return message

    def _deliver(self, message: MIMEMultipart) -> None:
        context = ssl.create_default_context()
        try:
            with smtplib.SMTP_SSL(
                self._smtp_host,
                self._smtp_port,
                context=context,
            ) as server:
                server.login(self._from_email, self._smtp_password)
                server.send_message(message)
        except smtplib.SMTPAuthenticationError as exc:
            msg = (
                "SMTP authentication failed: проверьте SMTP_FROM_EMAIL, "
                "пароль приложения «Почта» в Яндекс ID и доступ IMAP/SMTP "
                "в настройках почты"
            )
            logger.exception("SMTP authentication failed for from=%s", self._from_email)
            raise EmailDeliveryError(msg) from exc
        except (OSError, smtplib.SMTPException) as exc:
            logger.exception("SMTP delivery failed")
            raise EmailDeliveryError("SMTP delivery failed") from exc
