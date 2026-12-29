"""Shared standard-library logging configuration for StreamForge."""

import logging
import os

DEFAULT_LOG_FORMAT = "%(asctime)s level=%(levelname)s logger=%(name)s event=%(message)s"
_HANDLER_MARKER = "_streamforge_handler"


def configure_logging(level: str | int | None = None) -> logging.Logger:
    """Configure the ``streamforge`` / ``batch`` logger idempotently.

    Safe to invoke multiple times without attaching duplicate handlers.
    """
    resolved_level: str | int
    if level is not None:
        resolved_level = level
    else:
        resolved_level = os.getenv("STREAMFORGE_LOG_LEVEL", "INFO").upper()

    logger = logging.getLogger("batch")
    logger.setLevel(resolved_level)

    if not any(getattr(h, _HANDLER_MARKER, False) for h in logger.handlers):
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter(DEFAULT_LOG_FORMAT))
        setattr(handler, _HANDLER_MARKER, True)
        logger.addHandler(handler)

    logger.propagate = False
    return logger


def get_logger(name: str) -> logging.Logger:
    """Return a module logger scoped under the ``batch`` hierarchy."""
    if name == "batch" or name.startswith("batch."):
        return logging.getLogger(name)
    return logging.getLogger(f"batch.{name}")
