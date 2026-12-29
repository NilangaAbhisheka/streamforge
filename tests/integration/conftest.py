import os
from collections.abc import Generator
from pathlib import Path
from urllib.parse import urlparse

import psycopg
import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SEED_SQL_PATH = REPO_ROOT / "sql" / "seed.sql"


def _assert_safe_test_db_name(db_name: str) -> None:
    if not db_name or "test" not in db_name.lower():
        pytest.fail(
            f"Refusing to run integration tests against non-test database "
            f"{db_name!r}. Use a dedicated disposable database whose name "
            "contains 'test' (e.g. 'streamforge_test')."
        )


def _require_test_dsn() -> str:
    dsn = os.getenv("STREAMFORGE_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip(
            "STREAMFORGE_TEST_DATABASE_URL is not set; skipping PostgreSQL "
            "integration tests to avoid touching any development database."
        )
    parsed = urlparse(dsn)
    _assert_safe_test_db_name((parsed.path or "").lstrip("/"))
    return dsn


@pytest.fixture(scope="session")
def test_db_dsn() -> str:
    return _require_test_dsn()


@pytest.fixture(scope="session")
def test_db_connection(
    test_db_dsn: str,
) -> Generator[psycopg.Connection, None, None]:
    conn = psycopg.connect(test_db_dsn)
    try:
        with conn.cursor() as cursor:
            cursor.execute("SELECT current_database()")
            row = cursor.fetchone()
        _assert_safe_test_db_name(row[0] if row is not None else "")
        yield conn
    finally:
        conn.close()


@pytest.fixture(autouse=True)
def configure_loader_env(
    test_db_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Point batch.connection.get_connection() exclusively at the test DB."""
    parsed = urlparse(test_db_dsn)
    monkeypatch.setenv("POSTGRES_HOST", parsed.hostname or "127.0.0.1")
    monkeypatch.setenv("POSTGRES_PORT", str(parsed.port or 5432))
    monkeypatch.setenv("POSTGRES_DB", (parsed.path or "").lstrip("/"))
    monkeypatch.setenv("POSTGRES_USER", parsed.username or "")
    monkeypatch.setenv("POSTGRES_PASSWORD", parsed.password or "")
