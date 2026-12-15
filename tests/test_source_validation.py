import csv
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from scripts import validate_source_data as validator


class TestLoadEntity(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.entity_dir = self.root / "crm" / "customers"
        self.entity_dir.mkdir(parents=True)

        self.raw_root_patch = patch.object(
            validator, "RAW_ROOT", self.root
        )
        self.project_root_patch = patch.object(
            validator, "PROJECT_ROOT", self.root
        )

        self.raw_root_patch.start()
        self.project_root_patch.start()

    def tearDown(self):
        self.raw_root_patch.stop()
        self.project_root_patch.stop()
        self.temp_dir.cleanup()

    def write_csv(self, filename, content):
        (self.entity_dir / filename).write_text(
            content,
            encoding="utf-8",
        )

    def test_discovers_all_matching_batch_files(self):
        self.write_csv(
            "batch_001.csv",
            "customer_id,name\nC001,Customer 1\n",
        )
        self.write_csv(
            "batch_002.csv",
            "customer_id,name\nC002,Customer 2\n",
        )
        self.write_csv(
            "batch_003.csv",
            "customer_id,name\nC003,Customer 3\n",
        )

        rows, details, errors, warnings, discovered, readable = (
            validator.load_entity("crm/customers")
        )

        self.assertEqual(discovered, 3)
        self.assertEqual(readable, 3)
        self.assertEqual(len(rows), 3)
        self.assertEqual(len(details), 3)
        self.assertEqual(errors, [])

    def test_skips_leading_blank_lines_before_header(self):
        self.write_csv(
            "batch_001.csv",
            "\n\ncustomer_id,name\nC001,Customer 1\nC002,Customer 2\n",
        )

        rows, details, errors, warnings, discovered, readable = (
            validator.load_entity("crm/customers")
        )

        self.assertEqual(discovered, 1)
        self.assertEqual(readable, 1)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["customer_id"], "C001")
        self.assertEqual(errors, [])

    def test_missing_header_is_reported(self):
        self.write_csv(
            "batch_001.csv",
            "\n\n",
        )

        rows, details, errors, warnings, discovered, readable = (
            validator.load_entity("crm/customers")
        )

        self.assertEqual(discovered, 1)
        self.assertEqual(readable, 0)
        self.assertEqual(len(rows), 0)
        self.assertTrue(
            any("Missing CSV header" in error for error in errors)
        )

    def test_empty_file_is_reported(self):
        (self.entity_dir / "batch_001.csv").write_text(
            "",
            encoding="utf-8",
        )

        rows, details, errors, warnings, discovered, readable = (
            validator.load_entity("crm/customers")
        )

        self.assertEqual(discovered, 1)
        self.assertEqual(readable, 0)
        self.assertEqual(len(rows), 0)
        self.assertTrue(
            any("Empty file" in error for error in errors)
        )


class TestSourceValidation(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.raw_root = self.root / "raw"
        self.raw_root.mkdir()

        self.report_path = self.root / "reports" / "report.json"

        self.config = {
            "crm/customers": {
                "required_columns": ["customer_id", "name"],
                "primary_key": "customer_id",
            }
        }

        self.patches = [
            patch.object(validator, "RAW_ROOT", self.raw_root),
            patch.object(validator, "PROJECT_ROOT", self.root),
            patch.object(validator, "REPORT_PATH", self.report_path),
            patch.object(validator, "ENTITY_CONFIG", self.config),
            patch.object(validator, "FOREIGN_KEYS", []),
        ]

        for item in self.patches:
            item.start()

    def tearDown(self):
        for item in reversed(self.patches):
            item.stop()
        self.temp_dir.cleanup()

    def write_customer_csv(self, filename, content):
        folder = self.raw_root / "crm" / "customers"
        folder.mkdir(parents=True, exist_ok=True)

        (folder / filename).write_text(
            content,
            encoding="utf-8",
        )

    def run_validation(self):
        output = StringIO()

        with redirect_stdout(output):
            exit_code = validator.validate()

        return exit_code

    def test_missing_required_columns_fails_validation(self):
        self.write_customer_csv(
            "batch_001.csv",
            "customer_id\nC001\n",
        )

        exit_code = self.run_validation()

        self.assertEqual(exit_code, 1)

        import json
        report = json.loads(self.report_path.read_text(encoding="utf-8"))

        errors = report["entities"]["crm/customers"]["errors"]

        self.assertTrue(
            any("Missing required columns" in error for error in errors)
        )
        self.assertEqual(report["summary"]["overall_status"], "FAIL")

    def test_duplicate_primary_keys_are_reported_as_warning(self):
        self.write_customer_csv(
            "batch_001.csv",
            "customer_id,name\nC001,Customer 1\nC001,Customer 2\n",
        )

        exit_code = self.run_validation()

        import json
        report = json.loads(self.report_path.read_text(encoding="utf-8"))

        warnings = report["entities"]["crm/customers"]["warnings"]

        self.assertTrue(
            any("Duplicate customer_id values" in warning for warning in warnings)
        )
        self.assertEqual(exit_code, 0)
        self.assertEqual(report["summary"]["overall_status"], "PASS")

    def test_dynamic_file_counts_and_row_counts(self):
        self.write_customer_csv(
            "batch_001.csv",
            "customer_id,name\nC001,Customer 1\n",
        )
        self.write_customer_csv(
            "batch_002.csv",
            "customer_id,name\nC002,Customer 2\n",
        )
        self.write_customer_csv(
            "batch_003.csv",
            "customer_id,name\nC003,Customer 3\n",
        )

        exit_code = self.run_validation()

        import json
        report = json.loads(self.report_path.read_text(encoding="utf-8"))

        summary = report["summary"]

        self.assertEqual(exit_code, 0)
        self.assertEqual(summary["discovered_csv_files"], 3)
        self.assertEqual(summary["readable_csv_files"], 3)
        self.assertEqual(summary["total_rows"], 3)
        self.assertEqual(summary["overall_status"], "PASS")


if __name__ == "__main__":
    unittest.main()
