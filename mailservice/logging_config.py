"""Console logging configuration."""

from __future__ import annotations

import logging
import sys

from mailservice.config.settings import setting


def setup_logging() -> None:
    """Configure root logger for console output."""
    log_level = getattr(logging, setting.log_level.upper(), logging.INFO)
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
        force=True,
    )
    logging.getLogger("aio_pika").setLevel(logging.WARNING)
    logging.getLogger("aiormq").setLevel(logging.WARNING)
