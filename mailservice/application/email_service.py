"""Application layer: email delivery use cases."""

from __future__ import annotations

import logging

from mailservice.config.settings import Settings, setting
from mailservice.domain.messages import (
    IncomingMailEnvelope,
    PlainEmailMessage,
    WelcomeEmailMessage,
)
from mailservice.infrastructure.smtp.client import EmailDeliveryError, MailClient

logger = logging.getLogger(__name__)

WELCOME_SUBJECT = "Welcome email"
WELCOME_TEXT = "Welcome to PomodoroTime"


class EmailApplicationService:
    """Orchestrates validation and SMTP delivery for incoming mail jobs."""

    def __init__(
        self,
        settings: Settings | None = None,
        mail_client: MailClient | None = None,
    ) -> None:
        self._settings = settings or setting
        self._mail_client = mail_client or MailClient(self._settings)

    def handle_payload(self, payload: dict[str, object]) -> None:
        """Validate payload and send the corresponding email."""
        if not self._settings.email_enabled:
            logger.warning("Email delivery is disabled (EMAIL_ENABLED=false)")
            return

        if not self._settings.smtp_configured:
            logger.error(
                "SMTP is not configured: set SMTP_FROM_EMAIL and SMTP_PASSWORD"
            )
            raise EmailDeliveryError("SMTP is not configured")

        envelope = IncomingMailEnvelope.from_payload(payload)
        message = envelope.message
        correlation_id = getattr(message, "correlation_id", None)

        if isinstance(message, WelcomeEmailMessage):
            logger.info(
                "Processing welcome email to=%s correlation_id=%s",
                message.to,
                correlation_id,
            )
            self._mail_client.send_email(
                to=message.to,
                subject=WELCOME_SUBJECT,
                text=WELCOME_TEXT,
            )
            return

        if isinstance(message, PlainEmailMessage):
            logger.info(
                "Processing email to=%s subject=%r correlation_id=%s",
                message.to,
                message.subject,
                correlation_id,
            )
            self._mail_client.send_email(
                to=message.to,
                subject=message.subject,
                text=message.text,
            )
            return

        msg = f"Unsupported message type: {type(message).__name__}"
        raise ValueError(msg)
