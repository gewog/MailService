"""Kafka consumer for mail notifications."""

from __future__ import annotations

import json
import logging
from typing import TYPE_CHECKING

from aiokafka import AIOKafkaConsumer

from mailservice.application.email_service import EmailApplicationService
from mailservice.config.settings import Settings, setting
from mailservice.infrastructure.smtp.client import EmailDeliveryError

if TYPE_CHECKING:
    from aiokafka.structs import ConsumerRecord

logger = logging.getLogger(__name__)


def correlation_id_from_headers(
    headers: list[tuple[str, bytes]] | None,
) -> str | None:
    """Extract correlation_id from Kafka message headers."""
    if not headers:
        return None
    for key, value in headers:
        if key == "correlation_id" and value is not None:
            return value.decode("utf-8")
    return None


def correlation_id_from_payload(payload: dict[str, object]) -> str | None:
    """Extract correlation_id from a parsed JSON payload."""
    correlation_id = payload.get("correlation_id")
    if correlation_id is None:
        return None
    return str(correlation_id)


def resolve_correlation_id(
    message: ConsumerRecord,
    payload: dict[str, object] | None = None,
) -> str | None:
    """Resolve correlation_id from headers first, then JSON payload."""
    correlation_id = correlation_id_from_headers(message.headers)
    if correlation_id is not None:
        return correlation_id
    if payload is not None:
        return correlation_id_from_payload(payload)
    return None


async def _handle_message(
    message: ConsumerRecord,
    email_service: EmailApplicationService,
    consumer: AIOKafkaConsumer,
) -> None:
    offset = message.offset
    partition = message.partition
    correlation_id: str | None = None
    try:
        payload = json.loads(message.value.decode("utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("Message body must be a JSON object")

        correlation_id = resolve_correlation_id(message, payload)
        logger.info(
            "Received message topic=%s partition=%s offset=%s correlation_id=%s type=%s",
            message.topic,
            partition,
            offset,
            correlation_id,
            payload.get("type"),
        )
        email_service.handle_payload(payload)
        await consumer.commit()
        logger.info(
            "Offset committed topic=%s partition=%s offset=%s correlation_id=%s",
            message.topic,
            partition,
            offset,
            correlation_id,
        )
    except (json.JSONDecodeError, ValueError, TypeError) as exc:
        correlation_id = resolve_correlation_id(message)
        logger.error(
            "Invalid message payload topic=%s partition=%s offset=%s error=%s body=%r",
            message.topic,
            partition,
            offset,
            exc,
            message.value[:500],
        )
        await consumer.commit()
        logger.info(
            "Skipped poison message, offset committed topic=%s partition=%s offset=%s",
            message.topic,
            partition,
            offset,
        )
    except EmailDeliveryError:
        logger.exception(
            "Transient SMTP failure, offset not committed topic=%s partition=%s offset=%s correlation_id=%s",
            message.topic,
            partition,
            offset,
            correlation_id,
        )
    except Exception:
        logger.exception(
            "Unexpected error processing topic=%s partition=%s offset=%s correlation_id=%s",
            message.topic,
            partition,
            offset,
            correlation_id,
        )


async def run_consumer(settings: Settings | None = None) -> None:
    """Connect to Kafka and consume mail jobs until interrupted."""
    cfg = settings or setting
    email_service = EmailApplicationService(cfg)

    logger.info(
        "Connecting to Kafka at %s topic=%s group_id=%s",
        cfg.kafka_bootstrap_servers,
        cfg.mail_topic,
        cfg.kafka_consumer_group_id,
    )
    consumer = AIOKafkaConsumer(
        cfg.mail_topic,
        bootstrap_servers=cfg.kafka_bootstrap_servers,
        group_id=cfg.kafka_consumer_group_id,
        enable_auto_commit=False,
    )

    await consumer.start()
    try:
        logger.info("Waiting for mail messages on topic=%s", cfg.mail_topic)
        async for message in consumer:
            await _handle_message(message, email_service, consumer)
    finally:
        await consumer.stop()
        logger.info("Kafka consumer stopped")
