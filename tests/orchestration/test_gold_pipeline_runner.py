
import unittest
import tempfile
import shutil
from unittest.mock import patch

from src.orchestration.gold_batch_control import (
    get_or_create_batch_timestamp,
)
from datetime import datetime, timezone, date
from decimal import Decimal
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DateType,
    DecimalType,
    BooleanType,
    TimestampType,
)

from src.ingestion.bronze_ingestion import create_spark_session
from src.orchestration.gold_pipeline_runner import (
    run_gold_customer_pipeline,
)
from config.gold_schemas import CUSTOMER_DIMENSION_SCHEMA


CUSTOMER_SOURCE_SCHEMA = StructType([
    StructField("customer_id", StringType(), True),
    StructField("customer_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("country", StringType(), True),
    StructField("city", StringType(), True),
    StructField("customer_segment", StringType(), True),
    StructField("registration_date", DateType(), True),
    StructField("credit_limit", DecimalType(18, 2), True),
    StructField("is_active", BooleanType(), True),

    # Silver ingestion lineage metadata
    StructField("_batch_id", StringType(), True),
    StructField("_source_file", StringType(), True),
    StructField("_record_hash", StringType(), True),
    StructField("_ingested_at", TimestampType(), True),
])


class GoldPipelineRunnerTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark_session()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory(
            prefix="gold_runner_test_"
        )

        self.root = Path(self.temp_dir.name)

        self.source_path = self.root / "silver_customers"
        self.target_path = self.root / "dim_customer"
        self.control_path = self.root / "batch_control"
        self.audit_path = self.root / "pipeline_audit"

        self._write_source([
            self._customer_record(
                "CUST001",
                "Customer One",
                "one@example.com",
                "Hyderabad",
            ),
            self._customer_record(
                "CUST002",
                "Customer Two",
                "two@example.com",
                "Mumbai",
            ),
        ])

    def tearDown(self):
        self.temp_dir.cleanup()

    def _customer_record(
        self,
        customer_id,
        customer_name,
        email,
        city,
        batch_id="batch_001",
        source_file="file:///test-data/customers/batch_001.csv",
        ingested_at=datetime(2026, 3, 1, 9, 0, 0),
    ):
        return (
            customer_id,
            customer_name,
            email,
            "9000000000",
            "India",
            city,
            "Retail",
            date(2025, 1, 1),
            Decimal("50000.00"),
            True,

            # Silver ingestion lineage metadata
            batch_id,
            source_file,
            f"hash-{customer_id}-{city}",
            ingested_at,
        )

    def _write_source(self, records):
        source_df = self.spark.createDataFrame(
            records,
            CUSTOMER_SOURCE_SCHEMA,
        )

        (
            source_df.write
            .format("delta")
            .mode("overwrite")
            .save(str(self.source_path))
        )

    def _create_empty_gold_dimension(self):
        empty_df = self.spark.createDataFrame(
            [],
            CUSTOMER_DIMENSION_SCHEMA,
        )

        (
            empty_df.write
            .format("delta")
            .mode("errorifexists")
            .save(str(self.target_path))
        )

    def _run_pipeline(self, batch_id):
        return run_gold_customer_pipeline(
            batch_id=batch_id,
            source_path=self.source_path,
            target_path=self.target_path,
            control_path=self.control_path,
            audit_path=self.audit_path,
            spark=self.spark,
        )

    def _read_target(self):
        return (
            self.spark.read
            .format("delta")
            .load(str(self.target_path))
        )

    def _read_batch_control(self):
        return (
            self.spark.read
            .format("delta")
            .load(str(self.control_path))
        )

    # --------------------------------------------------
    # Initial dimension load
    # --------------------------------------------------

    def test_initial_customer_load(self):

        result = self._run_pipeline("BATCH_001")

        target_df = self._read_target()

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["inserted"], 2)

        self.assertEqual(
            result["target_initialization"]["status"],
            "CREATED",
        )

        self.assertEqual(target_df.count(), 2)

        # Verify Silver-to-Gold source lineage propagation.
        customer = (
            target_df
            .filter(F.col("customer_id") == "CUST001")
            .first()
        )

        self.assertEqual(
            customer["source_batch_id"],
            "batch_001"
        )
        self.assertEqual(
            customer["source_file"],
            "file:///test-data/customers/batch_001.csv"
        )
        self.assertEqual(
            customer["source_record_hash"],
            "hash-CUST001-Hyderabad"
        )
        self.assertEqual(
            customer["source_ingested_at"],
            datetime(2026, 3, 1, 9, 0, 0)
        )


        self.assertEqual(
            target_df.filter(
                "is_current = true"
            ).count(),
            2,
        )

        self.assertEqual(
            result["audit_status"],
            "SUCCESS",
        )

    # --------------------------------------------------
    # Idempotent retry
    # --------------------------------------------------

    def test_same_batch_retry_does_not_duplicate_versions(self):

        first_result = self._run_pipeline("BATCH_002")

        first_count = self._read_target().count()

        second_result = self._run_pipeline("BATCH_002")

        second_count = self._read_target().count()

        self.assertEqual(first_result["status"], "SUCCESS")
        self.assertEqual(second_result["status"], "SUCCESS")

        self.assertEqual(first_count, 2)
        self.assertEqual(second_count, 2)

        self.assertEqual(second_result["inserted"], 0)

        self.assertEqual(second_result["skipped"], 2)

    # --------------------------------------------------
    # SCD2 changed attribute
    # --------------------------------------------------

    def test_changed_customer_creates_new_scd2_version(self):

        self._run_pipeline("BATCH_003")

        self._write_source([
            self._customer_record(
                "CUST001",
                "Customer One",
                "one@example.com",
                "Pune",
                batch_id="batch_004",
                source_file="file:///test-data/customers/batch_004.csv",
                ingested_at=datetime(2026, 3, 2, 9, 0, 0),
            ),
            self._customer_record(
                "CUST002",
                "Customer Two",
                "two@example.com",
                "Mumbai",
            ),
        ])

        result = self._run_pipeline("BATCH_004")

        target_df = self._read_target()

        customer_df = target_df.filter(
            "customer_id = 'CUST001'"
        )

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["inserted"], 1)
        self.assertEqual(result["updated"], 1)

        self.assertEqual(customer_df.count(), 2)

        self.assertEqual(
            customer_df.filter(
                "is_current = true AND city = 'Pune'"
            ).count(),
            1,
        )

        self.assertEqual(
            customer_df.filter(
                "is_current = false AND city = 'Hyderabad'"
            ).count(),
            1,
        )


        # Verify lineage preservation across SCD2 versions.
        old_version = (
            customer_df
            .filter(F.col("city") == "Hyderabad")
            .first()
        )

        new_version = (
            customer_df
            .filter(
                (F.col("city") == "Pune")
                & (F.col("is_current") == True)
            )
            .first()
        )

        # Historical version must retain its original lineage.
        self.assertEqual(old_version["source_batch_id"], "batch_001")
        self.assertEqual(
            old_version["source_file"],
            "file:///test-data/customers/batch_001.csv"
        )
        self.assertEqual(
            old_version["source_record_hash"],
            "hash-CUST001-Hyderabad"
        )
        self.assertEqual(
            old_version["source_ingested_at"],
            datetime(2026, 3, 1, 9, 0, 0)
        )

        # New current version must contain the new source lineage.
        self.assertEqual(new_version["source_batch_id"], "batch_004")
        self.assertEqual(
            new_version["source_file"],
            "file:///test-data/customers/batch_004.csv"
        )
        self.assertEqual(
            new_version["source_record_hash"],
            "hash-CUST001-Pune"
        )
        self.assertEqual(
            new_version["source_ingested_at"],
            datetime(2026, 3, 2, 9, 0, 0)
        )

    # --------------------------------------------------
    # Invalid source
    # --------------------------------------------------

    def test_missing_source_table_fails_without_modifying_target(self):

        self._create_empty_gold_dimension()
        self.source_path = self.root / "missing_source"

        with self.assertRaises(ValueError):
            self._run_pipeline("BATCH_005")

        self.assertEqual(
            self._read_target().count(),
            0,
        )

    # --------------------------------------------------
    # Gold target schema mismatch protection
    # --------------------------------------------------

    def test_schema_mismatch_fails_without_modifying_existing_target(self):

        wrong_schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("unexpected_column", StringType(), True),
        ])

        existing_record = ("KEEP001", "preserve-me")

        wrong_df = self.spark.createDataFrame(
            [existing_record],
            wrong_schema,
        )

        (
            wrong_df.write
            .format("delta")
            .mode("errorifexists")
            .save(str(self.target_path))
        )

        with self.assertRaisesRegex(
            ValueError,
            "schema mismatch",
        ):
            self._run_pipeline("BATCH_008")

        preserved_df = (
            self.spark.read
            .format("delta")
            .load(str(self.target_path))
        )

        self.assertEqual(
            preserved_df.columns,
            ["customer_id", "unexpected_column"],
        )

        self.assertEqual(preserved_df.count(), 1)

        preserved_record = preserved_df.first()

        self.assertEqual(preserved_record["customer_id"], "KEEP001")
        self.assertEqual(
            preserved_record["unexpected_column"],
            "preserve-me",
        )

    # --------------------------------------------------
    # Successful replay with missing Gold target
    # --------------------------------------------------

    def test_success_replay_fails_if_gold_target_is_missing(self):

        first_result = self._run_pipeline("BATCH_007")

        self.assertEqual(first_result["status"], "SUCCESS")

        shutil.rmtree(self.target_path)

        with self.assertRaises(RuntimeError):
            self._run_pipeline("BATCH_007")

        self.assertFalse(self.target_path.exists())

    # --------------------------------------------------
    # Audit failure after successful MERGE
    # --------------------------------------------------

    def test_audit_failure_does_not_mark_gold_load_failed(self):

        self.audit_path.write_text(
            "This is deliberately not a Delta table.",
            encoding="utf-8",
        )

        result = self._run_pipeline("BATCH_006")

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["audit_status"], "FAILED")

        self.assertIn("audit_error", result)

        self.assertEqual(
            self._read_target().count(),
            2,
        )

        batch_record = (
            self._read_batch_control()
            .filter("batch_id = 'BATCH_006'")
            .first()
        )

        self.assertEqual(batch_record["status"], "SUCCESS")

    
    # --------------------------------------------------
    # Silver source-version regression tests
    # --------------------------------------------------

    def test_initial_registration_stores_actual_silver_version(self):
        expected_version = (
            DeltaTable.forPath(
                self.spark, str(self.source_path)
            )
            .history(1)
            .select("version")
            .first()["version"]
        )

        result = self._run_pipeline("BATCH_VERSION_001")

        batch_record = (
            self._read_batch_control()
            .filter("batch_id = 'BATCH_VERSION_001'")
            .first()
        )

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(batch_record["source_version"], expected_version)
        self.assertEqual(result["source_version"], expected_version)

    def test_failed_batch_retry_uses_original_silver_version(self):
        original_version = (
            DeltaTable.forPath(
                self.spark, str(self.source_path)
            )
            .history(1)
            .select("version")
            .first()["version"]
        )

        # Force the first execution to fail during SCD2 processing.
        with patch(
            "src.orchestration.gold_pipeline_runner.apply_scd2_merge",
            side_effect=RuntimeError("Simulated SCD2 failure"),
        ):
            with self.assertRaises(RuntimeError):
                self._run_pipeline("BATCH_VERSION_002")

        failed_record = (
            self._read_batch_control()
            .filter("batch_id = 'BATCH_VERSION_002'")
            .first()
        )

        self.assertEqual(failed_record["status"], "FAILED")
        self.assertEqual(
            failed_record["source_version"], original_version
        )

        # Advance Silver to a new Delta version with changed data.
        self._write_source([
            self._customer_record(
                "CUST001",
                "Customer One Updated",
                "updated@example.com",
                "Pune",
                batch_id="batch_002",
                source_file="file:///test-data/customers/batch_002.csv",
                ingested_at=datetime(2026, 3, 2, 9, 0, 0),
            ),
            self._customer_record(
                "CUST002",
                "Customer Two",
                "two@example.com",
                "Mumbai",
            ),
        ])

        advanced_version = (
            DeltaTable.forPath(
                self.spark, str(self.source_path)
            )
            .history(1)
            .select("version")
            .first()["version"]
        )

        self.assertGreater(advanced_version, original_version)

        # Retry the same batch. It must read the original snapshot.
        result = self._run_pipeline("BATCH_VERSION_002")

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["source_version"], original_version)

        customer = (
            self._read_target()
            .filter(
                (F.col("customer_id") == "CUST001")
                & (F.col("is_current") == True)
            )
            .first()
        )

        self.assertEqual(customer["city"], "Hyderabad")
        self.assertEqual(customer["customer_name"], "Customer One")

    def test_success_replay_uses_original_silver_version(self):
        first_result = self._run_pipeline("BATCH_VERSION_003")

        original_version = first_result["source_version"]

        # Advance Silver after the batch has succeeded.
        self._write_source([
            self._customer_record(
                "CUST001",
                "Customer One Updated",
                "updated@example.com",
                "Pune",
                batch_id="batch_003",
                source_file="file:///test-data/customers/batch_003.csv",
                ingested_at=datetime(2026, 3, 3, 9, 0, 0),
            ),
            self._customer_record(
                "CUST002",
                "Customer Two",
                "two@example.com",
                "Mumbai",
            ),
        ])

        advanced_version = (
            DeltaTable.forPath(
                self.spark, str(self.source_path)
            )
            .history(1)
            .select("version")
            .first()["version"]
        )

        self.assertGreater(advanced_version, original_version)

        # Replay must use the original successful batch snapshot.
        replay_result = self._run_pipeline("BATCH_VERSION_003")

        self.assertEqual(replay_result["status"], "SUCCESS")
        self.assertEqual(
            replay_result["source_version"], original_version
        )

        customer = (
            self._read_target()
            .filter(
                (F.col("customer_id") == "CUST001")
                & (F.col("is_current") == True)
            )
            .first()
        )

        self.assertEqual(customer["city"], "Hyderabad")
        self.assertEqual(customer["customer_name"], "Customer One")

        batch_record = (
            self._read_batch_control()
            .filter("batch_id = 'BATCH_VERSION_003'")
            .first()
        )

        self.assertEqual(batch_record["status"], "SUCCESS")
        self.assertEqual(
            batch_record["source_version"], original_version
        )

    def test_legacy_batch_with_null_source_version_fails_safely(self):
        # Create a legacy-style batch without a source version.
        get_or_create_batch_timestamp(
            spark=self.spark,
            batch_id="BATCH_VERSION_LEGACY",
            control_path=self.control_path,
            source_version=None,
        )

        before_record = (
            self._read_batch_control()
            .filter("batch_id = 'BATCH_VERSION_LEGACY'")
            .first()
        )

        self.assertIsNone(before_record["source_version"])
        self.assertEqual(before_record["status"], "REGISTERED")

        with self.assertRaisesRegex(
            RuntimeError,
            "no recorded Silver source version",
        ):
            self._run_pipeline("BATCH_VERSION_LEGACY")

        after_record = (
            self._read_batch_control()
            .filter("batch_id = 'BATCH_VERSION_LEGACY'")
            .first()
        )

        self.assertIsNone(after_record["source_version"])
        self.assertEqual(after_record["status"], "REGISTERED")



if __name__ == "__main__":
    unittest.main()
