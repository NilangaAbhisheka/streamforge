from pathlib import Path

import psycopg
import pytest

from batch.migrate import apply_migrations
from tests.integration.conftest import SEED_SQL_PATH


@pytest.mark.integration
def test_migrations_apply_and_are_idempotent(
    test_db_connection: psycopg.Connection,
) -> None:
    apply_migrations(test_db_connection)
    second_run = apply_migrations(test_db_connection)
    assert second_run == []

    with test_db_connection.cursor() as cursor:
        cursor.execute("SELECT version FROM schema_migrations ORDER BY version")
        versions = [row[0] for row in cursor.fetchall()]

    assert "001_initial_schema.sql" in versions


@pytest.mark.integration
def test_seed_is_idempotent_and_preserves_reference_data(
    test_db_connection: psycopg.Connection,
) -> None:
    apply_migrations(test_db_connection)
    seed_sql = SEED_SQL_PATH.read_text(encoding="utf-8")

    with test_db_connection.cursor() as cursor:
        cursor.execute(seed_sql)
    test_db_connection.commit()

    with test_db_connection.cursor() as cursor:
        cursor.execute(seed_sql)
    test_db_connection.commit()

    with test_db_connection.cursor() as cursor:
        cursor.execute("SELECT COUNT(*) FROM products")
        assert cursor.fetchone() == (4,)

        cursor.execute("SELECT COUNT(*) FROM stores")
        assert cursor.fetchone() == (3,)

        cursor.execute(
            "SELECT customer_key, customer_id, customer_name, email "
            "FROM dim_customer WHERE customer_key = 0"
        )
        assert cursor.fetchone() == (0, None, "Unknown/Walk-in Customer", None)

        cursor.execute("SELECT COUNT(*) FROM dim_product")
        assert cursor.fetchone() == (4,)

        cursor.execute("SELECT COUNT(*) FROM dim_store")
        assert cursor.fetchone() == (3,)

        cursor.execute(
            "SELECT MIN(full_date)::text, MAX(full_date)::text, COUNT(*) FROM dim_date"
        )
        assert cursor.fetchone() == ("2025-01-01", "2027-12-31", 1095)


@pytest.mark.integration
def test_checksum_mismatch_is_rejected(
    test_db_connection: psycopg.Connection,
    tmp_path: Path,
) -> None:
    apply_migrations(test_db_connection)
    (tmp_path / "001_initial_schema.sql").write_text(
        "-- tampered migration\n", encoding="utf-8"
    )

    with pytest.raises(RuntimeError, match="Checksum mismatch"):
        apply_migrations(test_db_connection, migrations_dir=tmp_path)


@pytest.mark.integration
def test_failed_migration_rolls_back_atomically(
    test_db_connection: psycopg.Connection,
    tmp_path: Path,
) -> None:
    apply_migrations(test_db_connection)
    (tmp_path / "999_invalid.sql").write_text(
        "CREATE TABLE should_not_exist (id INT); SELECT 1 / 0;",
        encoding="utf-8",
    )

    with pytest.raises(psycopg.errors.DivisionByZero):
        apply_migrations(test_db_connection, migrations_dir=tmp_path)

    with test_db_connection.cursor() as cursor:
        cursor.execute(
            "SELECT to_regclass('public.should_not_exist'), "
            "EXISTS(SELECT 1 FROM schema_migrations WHERE version = '999_invalid.sql')"
        )
        row = cursor.fetchone()

    assert row == (None, False)
