
import unittest
import tempfile

from datetime import datetime, timezone, timedelta
from pathlib import Path
from uuid import UUID
from unittest.mock import patch

from delta.tables import DeltaTable

from src.ingestion.bronze_ingestion import create_spark_session
from src.orchestration import pipeline_audit as audit


class PipelineAuditTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark_session()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()

        self.audit_path = (
            Path(self.temp_dir.name) / "pipeline_audit"
        )

        self.audit_root_patch = patch.object(
            audit,
            "AUDIT_ROOT",
            self.audit_path,
        )

        self.audit_root_patch.start()

    def tearDown(self):
        self.audit_root_patch.stop()
        self.temp_dir.cleanup()

    def sample_result(self):
        return {
            "entity": "customers",
            "status": "SUCCESS",
            "input": 100,
            "inserted": 80,
            "updated": 10,
            "skipped": 5,
            "invalid": 3,
            "duplicates": 2,
            "quarantine": 3,
            "error_type": None,
            "error_message": None,
        }

    def test_run_id_is_valid_and_unique(self):

        first_id = audit.create_run_id()
        second_id = audit.create_run_id()

        UUID(first_id)
        UUID(second_id)

        self.assertNotEqual(first_id, second_id)

    def test_first_audit_write_creates_delta_table(self):

        started_at = datetime.now(timezone.utc)

        audit.write_entity_audit(
            spark=self.spark,
            run_id="test-run-001",
            batch_id="test-batch-001",
            result=self.sample_result(),
            started_at=started_at,
        )

        self.assertTrue(
            DeltaTable.isDeltaTable(
                self.spark,
                str(self.audit_path),
            )
        )

        audit_df = (
            self.spark.read
            .format("delta")
            .load(str(self.audit_path))
        )

        self.assertEqual(audit_df.count(), 1)

    def test_subsequent_audit_write_appends_record(self):

        started_at = datetime.now(timezone.utc)

        audit.write_entity_audit(
            spark=self.spark,
            run_id="test-run-002",
            batch_id="test-batch-002",
            result=self.sample_result(),
            started_at=started_at,
        )

        second_result = self.sample_result()
        second_result["entity"] = "suppliers"

        audit.write_entity_audit(
            spark=self.spark,
            run_id="test-run-002",
            batch_id="test-batch-002",
            result=second_result,
            started_at=started_at,
        )

        audit_df = (
            self.spark.read
            .format("delta")
            .load(str(self.audit_path))
        )

        self.assertEqual(audit_df.count(), 2)

        entities = {
            row["entity"]
            for row in audit_df.select("entity").collect()
        }

        self.assertEqual(
            entities,
            {"customers", "suppliers"},
        )

    def test_audit_metrics_are_persisted_correctly(self):

        started_at = (
            datetime.now(timezone.utc) - timedelta(seconds=5)
        )

        audit.write_entity_audit(
            spark=self.spark,
            run_id="test-run-003",
            batch_id="test-batch-003",
            result=self.sample_result(),
            started_at=started_at,
        )

        audit_df = (
            self.spark.read
            .format("delta")
            .load(str(self.audit_path))
        )

        row = audit_df.first()

        self.assertEqual(row["input"], 100)
        self.assertEqual(row["inserted"], 80)
        self.assertEqual(row["updated"], 10)
        self.assertEqual(row["skipped"], 5)
        self.assertEqual(row["invalid"], 3)
        self.assertEqual(row["duplicates"], 2)
        self.assertEqual(row["quarantine"], 3)

        self.assertEqual(row["run_id"], "test-run-003")
        self.assertEqual(row["batch_id"], "test-batch-003")
        self.assertEqual(row["status"], "SUCCESS")

    def test_optional_fields_use_expected_defaults(self):

        started_at = datetime.now(timezone.utc)

        minimal_result = {
            "entity": "products",
            "status": "SKIPPED",
        }

        audit.write_entity_audit(
            spark=self.spark,
            run_id="test-run-004",
            batch_id="test-batch-004",
            result=minimal_result,
            started_at=started_at,
        )

        audit_df = (
            self.spark.read
            .format("delta")
            .load(str(self.audit_path))
        )

        row = audit_df.first()

        for column in [
            "input",
            "inserted",
            "updated",
            "skipped",
            "invalid",
            "duplicates",
            "quarantine",
        ]:
            self.assertEqual(row[column], 0)

        self.assertIsNone(row["error_type"])
        self.assertIsNone(row["error_message"])

    def test_audit_timestamps_are_valid(self):

        started_at = (
            datetime.now(timezone.utc) - timedelta(seconds=5)
        )

        audit.write_entity_audit(
            spark=self.spark,
            run_id="test-run-005",
            batch_id="test-batch-005",
            result=self.sample_result(),
            started_at=started_at,
        )

        audit_df = (
            self.spark.read
            .format("delta")
            .load(str(self.audit_path))
        )

        row = audit_df.first()

        self.assertIsNotNone(row["started_at"])
        self.assertIsNotNone(row["completed_at"])

        self.assertLessEqual(
            row["started_at"],
            row["completed_at"],
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
