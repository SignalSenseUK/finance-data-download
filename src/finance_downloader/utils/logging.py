"""Logging configuration using loguru."""

from __future__ import annotations

import sys
from typing import Any

from loguru import logger

from finance_downloader.utils.http import redact


def _redact_record(record: dict[str, Any]) -> None:
    """Loguru patcher that redacts secrets and sensitive query params from messages."""
    record["message"] = redact(record["message"])


def setup_logging(level: str = "INFO", log_file: str | None = None) -> None:
    """
    Configure loguru logger for the application.

    Args:
        level: Log level (DEBUG, INFO, WARNING, ERROR).
        log_file: Optional file path for log output with rotation.
    """
    # Remove default handler and install redaction patcher
    logger.remove()
    logger.configure(patcher=_redact_record)

    # Console handler with colour
    fmt = (
        "<green>{time:YYYY-MM-DD HH:mm:ss}</green> | "
        "<level>{level: <8}</level> | "
        "<cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> | "
        "<level>{message}</level>"
    )
    logger.add(sys.stderr, format=fmt, level=level, colorize=True)

    # File handler (optional)
    if log_file:
        logger.add(
            log_file,
            level=level,
            rotation="10 MB",
            retention="30 days",
            format=(
                "{time:YYYY-MM-DD HH:mm:ss} | "
                "{level: <8} | "
                "{name}:{function}:{line} | {message}"
            ),
        )
