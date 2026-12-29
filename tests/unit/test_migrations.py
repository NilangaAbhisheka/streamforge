from pathlib import Path

import pytest

from batch.migrate import (
    MIGRATIONS_DIR,
    compute_checksum,
    discover_migrations,
)


@pytest.mark.unit
def test_discover_migrations_is_sorted_and_includes_baseline() -> None:
    migrations = discover_migrations(MIGRATIONS_DIR)
    names = [path.name for path in migrations]
    assert "001_initial_schema.sql" in names
    assert names == sorted(names)


@pytest.mark.unit
def test_discover_migrations_ignores_non_sql_files(tmp_path: Path) -> None:
    (tmp_path / "002_second.sql").write_text("SELECT 2;", encoding="utf-8")
    (tmp_path / "001_first.sql").write_text("SELECT 1;", encoding="utf-8")
    (tmp_path / "README.md").write_text("notes", encoding="utf-8")

    names = [path.name for path in discover_migrations(tmp_path)]
    assert names == ["001_first.sql", "002_second.sql"]


@pytest.mark.unit
def test_checksum_normalizes_line_endings() -> None:
    lf = "SELECT 1;\nSELECT 2;\n"
    crlf = "SELECT 1;\r\nSELECT 2;\r\n"
    assert compute_checksum(lf) == compute_checksum(crlf)
    assert compute_checksum(lf) != compute_checksum("SELECT 1;\n")
