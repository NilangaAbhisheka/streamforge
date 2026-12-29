import logging

import pytest

from batch.logging_config import _HANDLER_MARKER, configure_logging, get_logger


@pytest.mark.unit
def test_configure_logging_is_idempotent() -> None:
    logger = configure_logging("INFO")
    first_count = sum(1 for h in logger.handlers if getattr(h, _HANDLER_MARKER, False))
    configure_logging("DEBUG")
    second_count = sum(1 for h in logger.handlers if getattr(h, _HANDLER_MARKER, False))

    assert first_count == 1
    assert second_count == 1
    assert logger.level == logging.DEBUG
    configure_logging("INFO")


@pytest.mark.unit
def test_get_logger_scopes_under_batch() -> None:
    assert get_logger("batch.load_orders").name == "batch.load_orders"
    assert get_logger("custom_module").name == "batch.custom_module"
