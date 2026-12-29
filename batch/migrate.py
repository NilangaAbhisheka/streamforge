"""Minimal versioned SQL migration runner for StreamForge.

Usage (from repository root):
    python -m batch.migrate
    python -m batch.migrate --dry-run

Each SQL file under ``sql/migrations/`` is applied in sorted filename order
inside its own PostgreSQL transaction and recorded in ``schema_migrations``
with a normalized SHA-256 checksum. Re-running skips already-applied
migrations after verifying their checksums match.

For an existing populated database created before migrations were introduced,
verify its schema matches ``001_initial_schema.sql`` before manually recording
that version in ``schema_migrations`` rather than re-running CREATE TABLE.
"""

import argparse
import hashlib
from pathlib import Path

from batch.connection import get_connection


MIGRATIONS_DIR = (
    Path(__file__).resolve().parent.parent / "sql" / "migrations"
)

CREATE_TRACKING_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version VARCHAR(255) PRIMARY KEY,
    checksum VARCHAR(64) NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""


def compute_checksum(sql_text: str) -> str:
    """Return SHA-256 hex digest using LF-normalized line endings."""
    normalized = sql_text.replace("\r\n", "\n").replace("\r", "\n")
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def discover_migrations(migrations_dir: Path = MIGRATIONS_DIR) -> list[Path]:
    """Return migration SQL files sorted deterministically by filename."""
    if not migrations_dir.exists():
        raise FileNotFoundError(
            f"Migrations directory not found: {migrations_dir}"
        )

    return sorted(
        path for path in migrations_dir.iterdir()
        if path.is_file() and path.suffix == ".sql"
    )


def ensure_tracking_table(connection) -> None:
    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute(CREATE_TRACKING_TABLE_SQL)
    if not connection.autocommit:
        connection.commit()


def get_applied_migrations(connection) -> dict[str, str]:
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT version, checksum FROM schema_migrations ORDER BY version"
        )
        return {version: checksum for version, checksum in cursor.fetchall()}


def apply_migrations(
    connection,
    migrations_dir: Path = MIGRATIONS_DIR,
    dry_run: bool = False,
) -> list[str]:
    """Apply all pending SQL migrations and return applied version names."""
    migrations = discover_migrations(migrations_dir)

    if not dry_run:
        ensure_tracking_table(connection)
        applied = get_applied_migrations(connection)
    else:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT to_regclass('public.schema_migrations')"
            )
            exists = cursor.fetchone()[0] is not None
        applied = get_applied_migrations(connection) if exists else {}

    executed: list[str] = []

    for path in migrations:
        version = path.name
        sql_text = path.read_text(encoding="utf-8")
        checksum = compute_checksum(sql_text)

        if version in applied:
            if applied[version] != checksum:
                raise RuntimeError(
                    f"Checksum mismatch for already-applied migration "
                    f"{version}: expected {applied[version]}, got {checksum}"
                )
            print(f"SKIP {version} (already applied)")
            continue

        if dry_run:
            print(f"PENDING {version} (sha256={checksum[:12]}...)")
            continue

        print(f"APPLY {version}...")
        with connection.transaction():
            with connection.cursor() as cursor:
                cursor.execute(sql_text)
                cursor.execute(
                    """
                    INSERT INTO schema_migrations (version, checksum)
                    VALUES (%s, %s)
                    """,
                    (version, checksum),
                )
        if not connection.autocommit:
            connection.commit()

        executed.append(version)
        print(f"APPLIED {version}")

    return executed


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Apply pending StreamForge SQL schema migrations."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="List pending and applied migrations without making changes.",
    )
    args = parser.parse_args()

    connection = get_connection()
    try:
        applied_now = apply_migrations(connection, dry_run=args.dry_run)
        if args.dry_run:
            print("Dry run complete.")
        elif applied_now:
            print(f"Applied {len(applied_now)} migration(s).")
        else:
            print("Database schema is up to date.")
    finally:
        connection.close()


if __name__ == "__main__":
    main()
