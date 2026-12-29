import importlib

import pytest


@pytest.mark.unit
@pytest.mark.parametrize(
    "module_name",
    [
        "batch.connection",
        "batch.logging_config",
        "batch.ops_repo",
        "batch.generator",
        "batch.load_dimensions",
        "batch.replay_quarantine",
        "batch.customer_readers",
        "batch.customer_validators",
        "batch.order_readers",
        "batch.order_validators",
        "batch.load_customers",
        "batch.load_orders",
        "batch.load_fact_sales",
        "batch.migrate",
    ],
)
def test_loader_and_dependency_imports(
    module_name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    import psycopg

    def _fail_connect(*args: object, **kwargs: object) -> None:
        raise AssertionError("Database connection attempted during module import")

    monkeypatch.setattr(psycopg, "connect", _fail_connect)
    module = importlib.import_module(module_name)
    assert module is not None
