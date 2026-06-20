"""Application entry point."""

from __future__ import annotations

import asyncio
import logging

from mailservice.infrastructure.messaging.consumer import run_consumer
from mailservice.logging_config import setup_logging


def main() -> None:
    """Start the RabbitMQ consumer loop."""
    setup_logging()
    logger = logging.getLogger(__name__)
    logger.info("Starting MailService consumer")
    try:
        asyncio.run(run_consumer())
    except KeyboardInterrupt:
        logger.info("MailService stopped by user")


if __name__ == "__main__":
    main()
