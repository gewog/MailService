"""Unit tests for email application service."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from mailservice.application.email_service import EmailApplicationService
from mailservice.config.settings import Settings
from mailservice.infrastructure.smtp.client import EmailDeliveryError

pytestmark = pytest.mark.unit


def _settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "email_enabled": True,
        "smtp_from_email": "no-reply@example.com",
        "smtp_password": "secret",
    }
    values.update(overrides)
    return Settings(**values)


def test_handle_welcome_email_payload():
    mail_client = MagicMock()
    service = EmailApplicationService(_settings(), mail_client=mail_client)

    service.handle_payload({"type": "welcome_email", "to": "user@example.com"})

    mail_client.send_email.assert_called_once_with(
        to="user@example.com",
        subject="Welcome email",
        text="Welcome to PomodoroTime",
    )


def test_handle_plain_email_payload():
    mail_client = MagicMock()
    service = EmailApplicationService(_settings(), mail_client=mail_client)

    service.handle_payload(
        {
            "type": "email",
            "to": "user@example.com",
            "subject": "Ping",
            "text": "Hello",
        }
    )

    mail_client.send_email.assert_called_once_with(
        to="user@example.com",
        subject="Ping",
        text="Hello",
    )


def test_handle_payload_raises_when_smtp_not_configured():
    service = EmailApplicationService(_settings(smtp_password=""))

    with pytest.raises(EmailDeliveryError, match="SMTP is not configured"):
        service.handle_payload({"type": "welcome_email", "to": "user@example.com"})


def test_handle_payload_skips_when_email_disabled():
    mail_client = MagicMock()
    service = EmailApplicationService(
        _settings(email_enabled=False),
        mail_client=mail_client,
    )

    service.handle_payload({"type": "welcome_email", "to": "user@example.com"})

    mail_client.send_email.assert_not_called()
