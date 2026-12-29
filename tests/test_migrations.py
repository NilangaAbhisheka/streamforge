import tempfile
import unittest
from pathlib import Path

from batch.migrate import (
    MIGRATIONS_DIR,
    compute_checksum,
    discover_migrations,
)


class TestMigrationHelpers(unittest.TestCase):
    def test_discover_migrations_is_sorted_and_includes_baseline(self):
        migrations = discover_migrations(MIGRATIONS_DIR)
        names = [path.name for path in migrations]
        self.assertIn("001_initial_schema.sql", names)
        self.assertEqual(names, sorted(names))

    def test_discover_migrations_ignores_non_sql_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            (tmp_path / "002_second.sql").write_text("SELECT 2;", encoding="utf-8")
            (tmp_path / "001_first.sql").write_text("SELECT 1;", encoding="utf-8")
            (tmp_path / "README.md").write_text("notes", encoding="utf-8")

            names = [p.name for p in discover_migrations(tmp_path)]
            self.assertEqual(names, ["001_first.sql", "002_second.sql"])

    def test_checksum_normalizes_line_endings(self):
        lf = "SELECT 1;\nSELECT 2;\n"
        crlf = "SELECT 1;\r\nSELECT 2;\r\n"
        self.assertEqual(compute_checksum(lf), compute_checksum(crlf))
        self.assertNotEqual(compute_checksum(lf), compute_checksum("SELECT 1;\n"))


if __name__ == "__main__":
    unittest.main()
