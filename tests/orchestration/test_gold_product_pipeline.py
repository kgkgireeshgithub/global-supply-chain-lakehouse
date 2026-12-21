import unittest
import tempfile
import shutil

from datetime import datetime, date
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.orchestration.gold_batch_control import (
    get_or_create_batch_timestamp,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DateType,
    DecimalType,
    BooleanType,
    TimestampType,
    IntegerType,
)

from src.ingestion.bronze_ingestion import create_spark_session
from src.orchestration.gold_product_pipeline import (
    run_gold_product_pipeline,
)
from config.gold_schemas import PRODUCT_DIMENSION_SCHEMA


# --------------------------------------------------
# Silver Product source schema
# --------------------------------------------------

PRODUCT_SOURCE_SCHEMA = StructType([
    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("supplier_id", StringType(), True),
    StructField("unit_cost", DecimalType(18, 2), True),
    StructField("unit_price", DecimalType(18, 2), True),
    StructField("currency_code", StringType(), True),
    StructField("is_active", BooleanType(), True),
    StructField("launch_date", DateType(), True),

    # Silver lineage metadata
    StructField("_source_file", StringType(), True),
    StructField("_batch_id", StringType(), True),
    StructField("_ingested_at", TimestampType(), True),
    StructField("_ingestion_date", DateType(), True),
    StructField("_record_hash", StringType(), True),
    StructField("_duplicate_occurrence", IntegerType(), True),
    StructField("_silver_processed_at", TimestampType(), True),
    StructField("_silver_processing_date", DateType(), True),
])


class GoldProductPipelineTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark_session()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory(
            prefix="gold_product_test_"
        )

        self.root = Path(self.temp_dir.name)

        self.source_path = self.root / "silver_products"
        self.target_path = self.root / "dim_product"
        self.control_path = self.root / "batch_control"
        self.audit_path = self.root / "pipeline_audit"

        self._write_source([
            self._product_record(
                "PROD001",
                "Wireless Mouse",
                "Electronics",
                "SUP001",
            ),
            self._product_record(
                "PROD002",
                "Office Chair",
                "Furniture",
                "SUP002",
            ),
        ])

    def tearDown(self):
        self.temp_dir.cleanup()

    # --------------------------------------------------
    # Test data factory
    # --------------------------------------------------

    def _product_record(
        self,
        product_id,
        product_name,
        category,
        supplier_id,
        unit_cost=Decimal("500.00"),
        unit_price=Decimal("750.00"),
        currency_code="INR",
        is_active=True,
        launch_date=date(2025, 1, 1),
        batch_id="batch_001",
        source_file="file:///test-data/products/batch_001.csv",
        ingested_at=datetime(2026, 3, 1, 9, 0, 0),
    ):
        return (
            product_id,
            product_name,
            category,
            supplier_id,
            unit_cost,
            unit_price,
            currency_code,
            is_active,
            launch_date,

            # Silver lineage metadata
            source_file,
            batch_id,
            ingested_at,
            date(2026, 3, 1),
            f"hash-{product_id}-{product_name}",
            1,
            ingested_at,
            date(2026, 3, 1),
        )

    def _write_source(self, records):
        source_df = self.spark.createDataFrame(
            records,
            PRODUCT_SOURCE_SCHEMA,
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
            PRODUCT_DIMENSION_SCHEMA,
        )

        (
            empty_df.write
            .format("delta")
            .mode("errorifexists")
            .save(str(self.target_path))
        )

    def _run_pipeline(self, batch_id):
        return run_gold_product_pipeline(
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
    # Initial Product dimension load
    # --------------------------------------------------

    def test_initial_product_load(self):

        result = self._run_pipeline("PRODUCT_BATCH_001")

        target_df = self._read_target()

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["input"], 2)
        self.assertEqual(result["inserted"], 2)
        self.assertEqual(result["updated"], 0)
        self.assertEqual(result["skipped"], 0)

        self.assertEqual(
            result["target_initialization"]["status"],
            "CREATED",
        )

        self.assertEqual(target_df.count(), 2)

        self.assertEqual(
            target_df.filter("is_current = true").count(),
            2,
        )

        # Verify Product surrogate keys.
        self.assertEqual(
            target_df.filter(F.col("product_sk").isNull()).count(),
            0,
        )

        self.assertEqual(
            target_df.select("product_sk").distinct().count(),
            2,
        )

        # Verify Silver-to-Gold lineage propagation.
        product = (
            target_df
            .filter(F.col("product_id") == "PROD001")
            .first()
        )

        self.assertEqual(product["source_batch_id"], "batch_001")

        self.assertEqual(
            product["source_file"],
            "file:///test-data/products/batch_001.csv",
        )

        self.assertEqual(
            product["source_record_hash"],
            "hash-PROD001-Wireless Mouse",
        )

        self.assertEqual(
            product["source_ingested_at"],
            datetime(2026, 3, 1, 9, 0, 0),
        )

        self.assertEqual(result["audit_status"], "SUCCESS")

    # --------------------------------------------------
    # Idempotent retry
    # --------------------------------------------------

    def test_same_batch_retry_does_not_duplicate_versions(self):

        first_result = self._run_pipeline("PRODUCT_BATCH_002")
        first_count = self._read_target().count()

        second_result = self._run_pipeline("PRODUCT_BATCH_002")
        second_count = self._read_target().count()

        self.assertEqual(first_result["status"], "SUCCESS")
        self.assertEqual(second_result["status"], "SUCCESS")

        self.assertEqual(first_count, 2)
        self.assertEqual(second_count, 2)

        self.assertEqual(second_result["inserted"], 0)
        self.assertEqual(second_result["updated"], 0)
        self.assertEqual(second_result["skipped"], 2)

        self.assertEqual(
            self._read_batch_control()
            .filter("batch_id = 'PRODUCT_BATCH_002'")
            .first()["status"],
            "SUCCESS",
        )

    # --------------------------------------------------
    # SCD2 changed attribute
    # --------------------------------------------------

    def test_changed_product_creates_new_scd2_version(self):

        self._run_pipeline("PRODUCT_BATCH_003")

        self._write_source([
            self._product_record(
                "PROD001",
                "Wireless Mouse Pro",
                "Electronics",
                "SUP001",
                unit_cost=Decimal("600.00"),
                unit_price=Decimal("950.00"),
                batch_id="batch_004",
                source_file="file:///test-data/products/batch_004.csv",
                ingested_at=datetime(2026, 3, 2, 9, 0, 0),
            ),
            self._product_record(
                "PROD002",
                "Office Chair",
                "Furniture",
                "SUP002",
            ),
        ])

        result = self._run_pipeline("PRODUCT_BATCH_004")

        target_df = self._read_target()

        product_df = target_df.filter(
            F.col("product_id") == "PROD001"
        )

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["inserted"], 1)
        self.assertEqual(result["updated"], 1)
        self.assertEqual(result["skipped"], 1)

        self.assertEqual(product_df.count(), 2)

        self.assertEqual(
            product_df.filter(
                (F.col("is_current") == True)
                & (F.col("product_name") == "Wireless Mouse Pro")
            ).count(),
            1,
        )

        self.assertEqual(
            product_df.filter(
                (F.col("is_current") == False)
                & (F.col("product_name") == "Wireless Mouse")
            ).count(),
            1,
        )

        # Historical version must retain original lineage.
        old_version = (
            product_df
            .filter(F.col("product_name") == "Wireless Mouse")
            .first()
        )

        self.assertEqual(old_version["source_batch_id"], "batch_001")

        self.assertEqual(
            old_version["source_record_hash"],
            "hash-PROD001-Wireless Mouse",
        )

        # New current version must contain new source lineage.
        new_version = (
            product_df
            .filter(
                (F.col("product_name") == "Wireless Mouse Pro")
                & (F.col("is_current") == True)
            )
            .first()
        )

        self.assertEqual(new_version["source_batch_id"], "batch_004")

        self.assertEqual(
            new_version["source_file"],
            "file:///test-data/products/batch_004.csv",
        )

        self.assertEqual(
            new_version["source_record_hash"],
            "hash-PROD001-Wireless Mouse Pro",
        )

        self.assertEqual(
            new_version["source_ingested_at"],
            datetime(2026, 3, 2, 9, 0, 0),
        )

        # Unchanged product must not receive another version.
        unchanged_product = target_df.filter(
            F.col("product_id") == "PROD002"
        )

        self.assertEqual(unchanged_product.count(), 1)

    # --------------------------------------------------
    # Missing source
    # --------------------------------------------------

    def test_missing_source_table_fails_without_modifying_target(self):

        self._create_empty_gold_dimension()

        self.source_path = self.root / "missing_source"

        with self.assertRaises(ValueError):
            self._run_pipeline("PRODUCT_BATCH_005")

        self.assertEqual(self._read_target().count(), 0)

    # --------------------------------------------------
    # Gold target schema mismatch protection
    # --------------------------------------------------

    def test_schema_mismatch_preserves_existing_target(self):

        wrong_schema = StructType([
            StructField("product_id", StringType(), True),
            StructField("unexpected_column", StringType(), True),
        ])

        wrong_df = self.spark.createDataFrame(
            [("KEEP001", "preserve-me")],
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
            self._run_pipeline("PRODUCT_BATCH_006")

        preserved_df = (
            self.spark.read
            .format("delta")
            .load(str(self.target_path))
        )

        self.assertEqual(
            preserved_df.columns,
            ["product_id", "unexpected_column"],
        )

        self.assertEqual(preserved_df.count(), 1)

        preserved_record = preserved_df.first()

        self.assertEqual(preserved_record["product_id"], "KEEP001")
        self.assertEqual(
            preserved_record["unexpected_column"],
            "preserve-me",
        )

    # --------------------------------------------------
    # Successful replay with missing Gold target
    # --------------------------------------------------

    def test_success_replay_fails_if_gold_target_is_missing(self):

        first_result = self._run_pipeline("PRODUCT_BATCH_007")

        self.assertEqual(first_result["status"], "SUCCESS")

        shutil.rmtree(self.target_path)

        with self.assertRaises(RuntimeError):
            self._run_pipeline("PRODUCT_BATCH_007")

        self.assertFalse(self.target_path.exists())

    # --------------------------------------------------
    # Audit failure after successful MERGE
    # --------------------------------------------------

    def test_audit_failure_does_not_mark_gold_load_failed(self):

        self.audit_path.write_text(
            "This is deliberately not a Delta table.",
            encoding="utf-8",
        )

        result = self._run_pipeline("PRODUCT_BATCH_008")

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["audit_status"], "FAILED")

        self.assertIn("audit_error", result)

        self.assertEqual(self._read_target().count(), 2)

        batch_record = (
            self._read_batch_control()
            .filter("batch_id = 'PRODUCT_BATCH_008'")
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

        result = self._run_pipeline("PRODUCT_VERSION_001")

        batch_record = (
            self._read_batch_control()
            .filter("batch_id = 'PRODUCT_VERSION_001'")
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

        with patch(
            "src.orchestration.gold_product_pipeline.apply_scd2_merge",
            side_effect=RuntimeError("Simulated Product SCD2 failure"),
        ):
            with self.assertRaises(RuntimeError):
                self._run_pipeline("PRODUCT_VERSION_002")

        failed_record = (
            self._read_batch_control()
            .filter("batch_id = 'PRODUCT_VERSION_002'")
            .first()
        )

        self.assertEqual(failed_record["status"], "FAILED")
        self.assertEqual(
            failed_record["source_version"], original_version
        )

        # Advance Silver to a new Delta version.
        self._write_source([
            self._product_record(
                "PROD001",
                "Wireless Mouse Updated",
                "Electronics",
                "SUP001",
                batch_id="product_batch_002",
                source_file="file:///test-data/products/batch_002.csv",
                ingested_at=datetime(2026, 3, 2, 9, 0, 0),
            ),
            self._product_record(
                "PROD002",
                "Office Chair",
                "Furniture",
                "SUP002",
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

        result = self._run_pipeline("PRODUCT_VERSION_002")

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["source_version"], original_version)

        product = (
            self._read_target()
            .filter(
                (F.col("product_id") == "PROD001")
                & (F.col("is_current") == True)
            )
            .first()
        )

        self.assertEqual(product["product_name"], "Wireless Mouse")
        self.assertEqual(product["category"], "Electronics")

    def test_success_replay_uses_original_silver_version(self):
        first_result = self._run_pipeline("PRODUCT_VERSION_003")

        original_version = first_result["source_version"]

        # Advance Silver after the successful execution.
        self._write_source([
            self._product_record(
                "PROD001",
                "Wireless Mouse Updated",
                "Electronics",
                "SUP001",
                batch_id="product_batch_003",
                source_file="file:///test-data/products/batch_003.csv",
                ingested_at=datetime(2026, 3, 3, 9, 0, 0),
            ),
            self._product_record(
                "PROD002",
                "Office Chair",
                "Furniture",
                "SUP002",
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

        replay_result = self._run_pipeline("PRODUCT_VERSION_003")

        self.assertEqual(replay_result["status"], "SUCCESS")
        self.assertEqual(
            replay_result["source_version"], original_version
        )

        product = (
            self._read_target()
            .filter(
                (F.col("product_id") == "PROD001")
                & (F.col("is_current") == True)
            )
            .first()
        )

        self.assertEqual(product["product_name"], "Wireless Mouse")

        batch_record = (
            self._read_batch_control()
            .filter("batch_id = 'PRODUCT_VERSION_003'")
            .first()
        )

        self.assertEqual(batch_record["status"], "SUCCESS")
        self.assertEqual(
            batch_record["source_version"], original_version
        )

    def test_legacy_batch_with_null_source_version_fails_safely(self):
        get_or_create_batch_timestamp(
            spark=self.spark,
            batch_id="PRODUCT_VERSION_LEGACY",
            control_path=self.control_path,
            source_version=None,
        )

        before_record = (
            self._read_batch_control()
            .filter("batch_id = 'PRODUCT_VERSION_LEGACY'")
            .first()
        )

        self.assertIsNone(before_record["source_version"])
        self.assertEqual(before_record["status"], "REGISTERED")

        with self.assertRaisesRegex(
            RuntimeError,
            "no recorded Silver source version",
        ):
            self._run_pipeline("PRODUCT_VERSION_LEGACY")

        after_record = (
            self._read_batch_control()
            .filter("batch_id = 'PRODUCT_VERSION_LEGACY'")
            .first()
        )

        self.assertIsNone(after_record["source_version"])
        self.assertEqual(after_record["status"], "REGISTERED")



if __name__ == "__main__":
    unittest.main()
