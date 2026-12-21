
import unittest
import tempfile

from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from delta.tables import DeltaTable

from src.ingestion.bronze_ingestion import create_spark_session
from src.orchestration import gold_batch_control as batch_control


class GoldBatchControlTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark_session()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()

        self.control_path = (
            Path(self.temp_dir.name) / "batch_control"
        )

        self.control_path_patch = patch.object(
            batch_control,
            "BATCH_CONTROL_PATH",
            self.control_path,
        )

        self.control_path_patch.start()

    def tearDown(self):
        self.control_path_patch.stop()
        self.temp_dir.cleanup()

    def test_first_batch_registration_creates_delta_table(self):

        timestamp = datetime(
            2026, 12, 16, 10, 0, 0,
            tzinfo=timezone.utc,
        )

        result = batch_control.get_or_create_batch_timestamp(
            spark=self.spark,
            batch_id="GOLD_BATCH_001",
            effective_timestamp=timestamp,
        )

        self.assertEqual(result, timestamp)

        self.assertTrue(
            DeltaTable.isDeltaTable(
                self.spark,
                str(self.control_path),
            )
        )

        batch_df = (
            self.spark.read
            .format("delta")
            .load(str(self.control_path))
        )

        self.assertEqual(batch_df.count(), 1)

    def test_same_batch_returns_original_timestamp(self):

        timestamp = datetime(
            2026, 12, 16, 10, 0, 0,
            tzinfo=timezone.utc,
        )

        first_result = (
            batch_control.get_or_create_batch_timestamp(
                spark=self.spark,
                batch_id="GOLD_BATCH_002",
                effective_timestamp=timestamp,
            )
        )

        second_result = (
            batch_control.get_or_create_batch_timestamp(
                spark=self.spark,
                batch_id="GOLD_BATCH_002",
            )
        )

        self.assertEqual(first_result, second_result)

    def test_existing_batch_ignores_new_timestamp(self):

        first_timestamp = datetime(
            2026, 12, 16, 10, 0, 0,
            tzinfo=timezone.utc,
        )

        retry_timestamp = datetime(
            2026, 12, 16, 11, 0, 0,
            tzinfo=timezone.utc,
        )

        first_result = (
            batch_control.get_or_create_batch_timestamp(
                spark=self.spark,
                batch_id="GOLD_BATCH_003",
                effective_timestamp=first_timestamp,
            )
        )

        retry_result = (
            batch_control.get_or_create_batch_timestamp(
                spark=self.spark,
                batch_id="GOLD_BATCH_003",
                effective_timestamp=retry_timestamp,
            )
        )

        self.assertEqual(first_result, retry_result)
        self.assertEqual(retry_result, first_timestamp)

    def test_different_batches_get_separate_records(self):

        timestamp = datetime(
            2026, 12, 16, 10, 0, 0,
            tzinfo=timezone.utc,
        )

        batch_control.get_or_create_batch_timestamp(
            spark=self.spark,
            batch_id="GOLD_BATCH_004",
            effective_timestamp=timestamp,
        )

        batch_control.get_or_create_batch_timestamp(
            spark=self.spark,
            batch_id="GOLD_BATCH_005",
            effective_timestamp=timestamp,
        )

        batch_df = (
            self.spark.read
            .format("delta")
            .load(str(self.control_path))
        )

        self.assertEqual(batch_df.count(), 2)

    def test_failed_batch_retry_preserves_timestamp(self):

        timestamp = datetime(
            2026, 12, 16, 10, 0, 0,
            tzinfo=timezone.utc,
        )

        first_result = (
            batch_control.get_or_create_batch_timestamp(
                spark=self.spark,
                batch_id="GOLD_BATCH_006",
                effective_timestamp=timestamp,
            )
        )

        batch_control.update_batch_status(
            spark=self.spark,
            batch_id="GOLD_BATCH_006",
            status="RUNNING",
        )

        batch_control.update_batch_status(
            spark=self.spark,
            batch_id="GOLD_BATCH_006",
            status="FAILED",
        )

        retry_result = (
            batch_control.get_or_create_batch_timestamp(
                spark=self.spark,
                batch_id="GOLD_BATCH_006",
            )
        )

        self.assertEqual(first_result, retry_result)

        record = batch_control.get_batch_record(
            spark=self.spark,
            batch_id="GOLD_BATCH_006",
        )

        self.assertEqual(record["status"], "FAILED")

    def test_batch_status_can_be_updated(self):

        timestamp = datetime.now(timezone.utc)

        batch_control.get_or_create_batch_timestamp(
            spark=self.spark,
            batch_id="GOLD_BATCH_007",
            effective_timestamp=timestamp,
        )

        batch_control.update_batch_status(
            spark=self.spark,
            batch_id="GOLD_BATCH_007",
            status="RUNNING",
        )

        record = batch_control.get_batch_record(
            spark=self.spark,
            batch_id="GOLD_BATCH_007",
        )

        self.assertEqual(record["status"], "RUNNING")
        self.assertIsNone(record["completed_at"])

    def test_success_status_sets_completed_timestamp(self):

        timestamp = datetime.now(timezone.utc)

        batch_control.get_or_create_batch_timestamp(
            spark=self.spark,
            batch_id="GOLD_BATCH_008",
            effective_timestamp=timestamp,
        )

        batch_control.update_batch_status(
            spark=self.spark,
            batch_id="GOLD_BATCH_008",
            status="RUNNING",
        )

        batch_control.update_batch_status(
            spark=self.spark,
            batch_id="GOLD_BATCH_008",
            status="SUCCESS",
        )

        record = batch_control.get_batch_record(
            spark=self.spark,
            batch_id="GOLD_BATCH_008",
        )

        self.assertEqual(record["status"], "SUCCESS")
        self.assertIsNotNone(record["completed_at"])
    
    def test_initial_batch_has_recovery_tracking_fields(self):

        timestamp = datetime.now(timezone.utc)

        batch_control.get_or_create_batch_timestamp(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_001",
            effective_timestamp=timestamp,
        )

        record = batch_control.get_batch_record(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_001",
        )

        self.assertEqual(record["retry_count"], 0)
        self.assertIsNotNone(record["status_updated_at"])
        self.assertEqual(record["status"], "REGISTERED")

    def test_failed_to_running_increments_retry_count(self):

        timestamp = datetime(
            2026, 12, 16, 10, 0, 0,
            tzinfo=timezone.utc,
        )

        batch_control.get_or_create_batch_timestamp(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_002",
            effective_timestamp=timestamp,
        )

        batch_control.update_batch_status(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_002",
            status="RUNNING",
        )

        batch_control.update_batch_status(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_002",
            status="FAILED",
        )

        failed_record = batch_control.get_batch_record(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_002",
        )

        self.assertEqual(failed_record["retry_count"], 0)

        batch_control.update_batch_status(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_002",
            status="RUNNING",
        )

        retry_record = batch_control.get_batch_record(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_002",
        )

        self.assertEqual(retry_record["retry_count"], 1)
        self.assertEqual(retry_record["status"], "RUNNING")
        self.assertEqual(
            retry_record["effective_timestamp"],
            timestamp,
        )

    def test_running_status_clears_completed_timestamp(self):

        batch_control.get_or_create_batch_timestamp(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_003",
        )

        batch_control.update_batch_status(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_003",
            status="RUNNING",
        )

        batch_control.update_batch_status(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_003",
            status="FAILED",
        )

        failed_record = batch_control.get_batch_record(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_003",
        )

        self.assertIsNotNone(
            failed_record["completed_at"]
        )

        batch_control.update_batch_status(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_003",
            status="RUNNING",
        )

        running_record = batch_control.get_batch_record(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_003",
        )

        self.assertIsNone(
            running_record["completed_at"]
        )

    def test_status_update_refreshes_status_updated_at(self):

        batch_control.get_or_create_batch_timestamp(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_004",
        )

        initial_record = batch_control.get_batch_record(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_004",
        )

        batch_control.update_batch_status(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_004",
            status="RUNNING",
        )

        updated_record = batch_control.get_batch_record(
            spark=self.spark,
            batch_id="GOLD_BATCH_RECOVERY_004",
        )

        self.assertIsNotNone(
            updated_record["status_updated_at"]
        )

        self.assertGreaterEqual(
            updated_record["status_updated_at"],
            initial_record["status_updated_at"],
        )

    def test_success_to_running_transition_is_rejected(self):
        batch_control.get_or_create_batch_timestamp(
            spark=self.spark,
            batch_id="GOLD_BATCH_TRANSITION_001",
        )

        batch_control.update_batch_status(
            spark=self.spark,
            batch_id="GOLD_BATCH_TRANSITION_001",
            status="RUNNING",
        )

        batch_control.update_batch_status(
            spark=self.spark,
            batch_id="GOLD_BATCH_TRANSITION_001",
            status="SUCCESS",
        )

        with self.assertRaises(ValueError):
            batch_control.update_batch_status(
                spark=self.spark,
                batch_id="GOLD_BATCH_TRANSITION_001",
                status="RUNNING",
            )

    def test_registered_to_success_transition_is_rejected(self):
        batch_control.get_or_create_batch_timestamp(
            spark=self.spark,
            batch_id="GOLD_BATCH_TRANSITION_002",
        )

        with self.assertRaises(ValueError):
            batch_control.update_batch_status(
                spark=self.spark,
                batch_id="GOLD_BATCH_TRANSITION_002",
                status="SUCCESS",
            )

    def test_empty_batch_id_raises_error(self):

        with self.assertRaises(ValueError):
            batch_control.get_or_create_batch_timestamp(
                spark=self.spark,
                batch_id="",
            )

    def test_whitespace_batch_id_raises_error(self):

        with self.assertRaises(ValueError):
            batch_control.get_or_create_batch_timestamp(
                spark=self.spark,
                batch_id="   ",
            )

    def test_naive_timestamp_raises_error(self):

        timestamp = datetime(2026, 12, 16, 10, 0, 0)

        with self.assertRaises(ValueError):
            batch_control.get_or_create_batch_timestamp(
                spark=self.spark,
                batch_id="GOLD_BATCH_009",
                effective_timestamp=timestamp,
            )

    def test_invalid_status_raises_error(self):

        timestamp = datetime.now(timezone.utc)

        batch_control.get_or_create_batch_timestamp(
            spark=self.spark,
            batch_id="GOLD_BATCH_010",
            effective_timestamp=timestamp,
        )

        with self.assertRaises(ValueError):
            batch_control.update_batch_status(
                spark=self.spark,
                batch_id="GOLD_BATCH_010",
                status="UNKNOWN",
            )

    def test_unregistered_batch_status_update_raises_error(self):

        with self.assertRaises(ValueError):
            batch_control.update_batch_status(
                spark=self.spark,
                batch_id="UNKNOWN_BATCH",
                status="SUCCESS",
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
