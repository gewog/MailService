"""Unit tests for Kafka mail consumer."""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from mailservice.config.settings import Settings
from mailservice.infrastructure.messaging.consumer import (
    _handle_message,
    correlation_id_from_headers,
    correlation_id_from_payload,
    resolve_correlation_id,
    run_consumer,
)
from mailservice.infrastructure.smtp.client import EmailDeliveryError

pytestmark = pytest.mark.unit


def _settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "kafka_bootstrap_servers": "localhost:9092",
        "mail_topic": "mail.send",
        "kafka_consumer_group_id": "mailservice-consumer",
    }
    values.update(overrides)
    return Settings(**values)


def _kafka_message(
    *,
    value: bytes,
    headers: list[tuple[str, bytes]] | None = None,
    offset: int = 42,
) -> MagicMock:
    message = MagicMock()
    message.topic = "mail.send"
    message.partition = 0
    message.offset = offset
    message.value = value
    message.headers = headers
    return message


def test_correlation_id_from_headers():
    headers = [("correlation_id", b"hdr-123")]
    assert correlation_id_from_headers(headers) == "hdr-123"


def test_correlation_id_from_headers_returns_none_when_missing():
    assert correlation_id_from_headers(None) is None
    assert correlation_id_from_headers([("other", b"x")]) is None


def test_correlation_id_from_payload():
    assert correlation_id_from_payload({"correlation_id": "pay-456"}) == "pay-456"


def test_correlation_id_from_payload_returns_none_when_missing():
    assert correlation_id_from_payload({"type": "email"}) is None


def test_resolve_correlation_id_prefers_headers():
    message = _kafka_message(
        value=b"{}",
        headers=[("correlation_id", b"hdr-1")],
    )
    assert resolve_correlation_id(message, {"correlation_id": "pay-1"}) == "hdr-1"


def test_resolve_correlation_id_falls_back_to_payload():
    message = _kafka_message(value=b"{}")
    assert resolve_correlation_id(message, {"correlation_id": "pay-2"}) == "pay-2"


@pytest.mark.asyncio
async def test_handle_message_commits_on_success():
    consumer = AsyncMock()
    email_service = MagicMock()
    payload = {"type": "welcome_email", "to": "user@example.com"}
    message = _kafka_message(value=json.dumps(payload).encode("utf-8"))

    await _handle_message(message, email_service, consumer)

    email_service.handle_payload.assert_called_once_with(payload)
    consumer.commit.assert_awaited_once()


@pytest.mark.asyncio
async def test_handle_message_commits_on_invalid_payload():
    consumer = AsyncMock()
    email_service = MagicMock()
    message = _kafka_message(value=b"not-json")

    await _handle_message(message, email_service, consumer)

    email_service.handle_payload.assert_not_called()
    consumer.commit.assert_awaited_once()


@pytest.mark.asyncio
async def test_handle_message_commits_on_unknown_message_type():
    consumer = AsyncMock()
    email_service = MagicMock()
    email_service.handle_payload.side_effect = ValueError("Unsupported message type")
    message = _kafka_message(
        value=json.dumps({"type": "unknown", "to": "user@example.com"}).encode("utf-8"),
    )

    await _handle_message(message, email_service, consumer)

    consumer.commit.assert_awaited_once()


@pytest.mark.asyncio
async def test_handle_message_does_not_commit_on_email_delivery_error():
    consumer = AsyncMock()
    email_service = MagicMock()
    email_service.handle_payload.side_effect = EmailDeliveryError("smtp down")
    message = _kafka_message(
        value=json.dumps({"type": "welcome_email", "to": "user@example.com"}).encode(
            "utf-8",
        ),
    )

    await _handle_message(message, email_service, consumer)

    consumer.commit.assert_not_awaited()


@pytest.mark.asyncio
async def test_handle_message_does_not_commit_on_unexpected_error():
    consumer = AsyncMock()
    email_service = MagicMock()
    email_service.handle_payload.side_effect = RuntimeError("boom")
    message = _kafka_message(
        value=json.dumps({"type": "welcome_email", "to": "user@example.com"}).encode(
            "utf-8",
        ),
    )

    await _handle_message(message, email_service, consumer)

    consumer.commit.assert_not_awaited()


@pytest.mark.asyncio
async def test_run_consumer_starts_consumer_and_processes_messages():
    message = _kafka_message(
        value=json.dumps(
            {"type": "welcome_email", "to": "user@example.com"},
        ).encode("utf-8"),
    )

    class _MessageStream:
        def __init__(self, items: list[MagicMock]) -> None:
            self._items = iter(items)

        def __aiter__(self):
            return self

        async def __anext__(self) -> MagicMock:
            try:
                return next(self._items)
            except StopIteration as exc:
                raise StopAsyncIteration from exc

    mock_consumer = AsyncMock()
    mock_consumer.__aiter__.side_effect = lambda: _MessageStream([message])

    with (
        patch(
            "mailservice.infrastructure.messaging.consumer.AIOKafkaConsumer",
            return_value=mock_consumer,
        ),
        patch(
            "mailservice.infrastructure.messaging.consumer.EmailApplicationService",
        ) as mock_service_cls,
    ):
        mock_service = MagicMock()
        mock_service_cls.return_value = mock_service

        await run_consumer(_settings())

    mock_consumer.start.assert_awaited_once()
    mock_consumer.stop.assert_awaited_once()
    mock_service.handle_payload.assert_called_once()
    mock_consumer.commit.assert_awaited_once()
