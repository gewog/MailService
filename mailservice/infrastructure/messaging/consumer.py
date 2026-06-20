"""RabbitMQ consumer for mail notifications."""

from __future__ import annotations

import json
import logging

import aio_pika
from aio_pika import ExchangeType, IncomingMessage
from aio_pika.abc import AbstractChannel, AbstractRobustConnection

from mailservice.application.email_service import EmailApplicationService
from mailservice.config.settings import Settings, setting
from mailservice.infrastructure.smtp.client import EmailDeliveryError

logger = logging.getLogger(__name__)


async def declare_topology(
    channel: AbstractChannel,
    settings: Settings,
) -> aio_pika.abc.AbstractQueue:
    """Declare exchange, queue and binding (idempotent)."""
    exchange = await channel.declare_exchange(
        settings.mail_exchange,
        ExchangeType.DIRECT,
        durable=True,
    )
    queue = await channel.declare_queue(settings.mail_queue, durable=True)
    await queue.bind(exchange, routing_key=settings.mail_routing_key)
    logger.info(
        "Topology ready: exchange=%s queue=%s routing_key=%s",
        settings.mail_exchange,
        settings.mail_queue,
        settings.mail_routing_key,
    )
    return queue


async def _handle_message(
    message: IncomingMessage,
    email_service: EmailApplicationService,
) -> None:
    correlation_id = message.correlation_id
    delivery_tag = message.delivery_tag
    try:
        payload = json.loads(message.body.decode("utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("Message body must be a JSON object")

        logger.info(
            "Received message delivery_tag=%s correlation_id=%s type=%s",
            delivery_tag,
            correlation_id,
            payload.get("type"),
        )
        email_service.handle_payload(payload)
        await message.ack()
        logger.info(
            "Message acknowledged delivery_tag=%s correlation_id=%s",
            delivery_tag,
            correlation_id,
        )
    except (json.JSONDecodeError, ValueError, TypeError) as exc:
        logger.error(
            "Invalid message payload delivery_tag=%s error=%s body=%r",
            delivery_tag,
            exc,
            message.body[:500],
        )
        await message.reject(requeue=False)
    except EmailDeliveryError:
        logger.exception(
            "Transient SMTP failure, requeueing delivery_tag=%s correlation_id=%s",
            delivery_tag,
            correlation_id,
        )
        await message.nack(requeue=True)
    except Exception:
        logger.exception(
            "Unexpected error processing delivery_tag=%s correlation_id=%s",
            delivery_tag,
            correlation_id,
        )
        await message.nack(requeue=True)


async def run_consumer(settings: Settings | None = None) -> None:
    """Connect to RabbitMQ and consume mail jobs until interrupted."""
    cfg = settings or setting
    email_service = EmailApplicationService(cfg)

    logger.info("Connecting to RabbitMQ at %s", _safe_amqp_url(cfg.rabbitmq_url))
    connection: AbstractRobustConnection = await aio_pika.connect_robust(
        cfg.rabbitmq_url,
    )

    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=1)
        queue = await declare_topology(channel, cfg)

        logger.info("Waiting for mail messages on queue=%s", cfg.mail_queue)

        async with queue.iterator() as queue_iter:
            async for message in queue_iter:
                await _handle_message(message, email_service)


def _safe_amqp_url(url: str) -> str:
    """Hide credentials in logs."""
    if "@" not in url:
        return url
    scheme, rest = url.split("://", 1)
    if "@" in rest:
        _, host = rest.rsplit("@", 1)
        return f"{scheme}://***@{host}"
    return url
