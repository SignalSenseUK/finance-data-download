"""Logging configuration using loguru."""

from __future__ import annotations

import sys
from typing import Any

from loguru import logger

from finance_downloader.utils.http import redact


def _redacted_exception(exc: BaseException, seen: dict[int, BaseException]) -> BaseException:
    """Copy an exception chain with every message redacted, keeping type names and tracebacks.

    The copies are instances of a stand-in class named like the original, because rebuilding
    the original type is not possible in general (constructors take arbitrary arguments).
    """
    if id(exc) in seen:
        return seen[id(exc)]
    original = type(exc)
    stand_in = type(original.__name__, (Exception,), {"__module__": original.__module__})
    stand_in.__qualname__ = original.__qualname__
    copy = stand_in(redact(str(exc))).with_traceback(exc.__traceback__)
    notes = getattr(exc, "__notes__", None)
    if notes:
        # Assigned rather than add_note(), which only exists from Python 3.11.
        copy.__notes__ = [redact(str(note)) for note in notes]
    seen[id(exc)] = copy
    if exc.__cause__ is not None:
        copy.__cause__ = _redacted_exception(exc.__cause__, seen)
    if exc.__context__ is not None:
        copy.__context__ = _redacted_exception(exc.__context__, seen)
    copy.__suppress_context__ = exc.__suppress_context__
    return copy


def _redact_record(record: dict[str, Any]) -> None:
    """Loguru patcher that redacts secrets from the message, extra values and exceptions."""
    record["message"] = redact(record["message"])
    for key, value in record["extra"].items():
        if isinstance(value, str):
            record["extra"][key] = redact(value)
    exception = record["exception"]
    if exception is not None and exception.value is not None:
        redacted = _redacted_exception(exception.value, {})
        record["exception"] = exception._replace(type=type(redacted), value=redacted)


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

    # diagnose=False: loguru's diagnose mode prints local variable values in tracebacks,
    # which include request params holding API keys.
    fmt = (
        "<green>{time:YYYY-MM-DD HH:mm:ss}</green> | "
        "<level>{level: <8}</level> | "
        "<cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> | "
        "<level>{message}</level>"
    )
    logger.add(sys.stderr, format=fmt, level=level, colorize=True, diagnose=False)

    # File handler (optional)
    if log_file:
        logger.add(
            log_file,
            level=level,
            rotation="10 MB",
            retention="30 days",
            diagnose=False,
            format=(
                "{time:YYYY-MM-DD HH:mm:ss} | "
                "{level: <8} | "
                "{name}:{function}:{line} | {message}"
            ),
        )
