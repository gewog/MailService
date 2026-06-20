"""Unit tests for MailClient."""

from __future__ import annotations

from email.mime.multipart import MIMEMultipart
from unittest.mock import MagicMock, patch

import pytest

from mailservice.config.settings import Settings
from mailservice.infrastructure.smtp.client import EmailDeliveryError, MailClient

pytestmark = pytest.mark.unit


def _settings(**overrides: object) -> Settings:
    return Settings(
        smtp_from_email="no-reply@example.com",
        smtp_host="smtp.yandex.ru",
        smtp_port=465,
        smtp_password="secret",
        **overrides,
    )


def test_build_message_sets_headers_and_plain_body():
    client = MailClient(_settings())
    message = client._build_message(
        subject="Test subject",
        text="Hello",
        to="user@example.com",
    )

    assert isinstance(message, MIMEMultipart)
    assert message["From"] == "no-reply@example.com"
    assert message["To"] == "user@example.com"
    assert message["Subject"] == "Test subject"


@patch("mailservice.infrastructure.smtp.client.smtplib.SMTP_SSL")
@patch("mailservice.infrastructure.smtp.client.ssl.create_default_context")
def test_send_email_uses_smtp_ssl(mock_ssl_context, mock_smtp_ssl):
    mock_server = MagicMock()
    mock_smtp_ssl.return_value.__enter__.return_value = mock_server
    client = MailClient(_settings())

    client.send_email(to="user@example.com", subject="Hi", text="Body")

    mock_smtp_ssl.assert_called_once()
    mock_server.login.assert_called_once_with("no-reply@example.com", "secret")
    mock_server.send_message.assert_called_once()


@patch("mailservice.infrastructure.smtp.client.smtplib.SMTP_SSL")
def test_send_email_wraps_smtp_auth_errors(mock_smtp_ssl):
    import smtplib

    mock_smtp_ssl.return_value.__enter__.return_value.login.side_effect = (
        smtplib.SMTPAuthenticationError(535, b"auth failed")
    )
    client = MailClient(_settings())

    with pytest.raises(EmailDeliveryError, match="SMTP authentication failed"):
        client.send_email(to="user@example.com", subject="Hi", text="Body")
