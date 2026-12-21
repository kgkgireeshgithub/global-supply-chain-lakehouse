
import unittest
import tempfile

from datetime import datetime

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    BooleanType,
    TimestampType,
)

from src.ingestion.bronze_ingestion import create_spark_session

from src.transformations.gold_dimension_utils import (
    initialize_dimension,
    validate_dimension_scd2,
)

from config.gold_schemas import PRODUCT_DIMENSION_SCHEMA


class GoldDimensionUtilsTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark_session()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.temp_directory = tempfile.TemporaryDirectory(
            prefix="gold_dimension_test_"
        )

        self.delta_path = (
            self.temp_directory.name + "/dim_product"
        )

    def tearDown(self):
        self.temp_directory.cleanup()

    def _create_valid_dimension_table(self):
        data = [
            (
                101, "PROD001", "Laptop", "Electronics", "SUP001",
                None, None, "USD", True, None,
                datetime(2026, 1, 1), None, True,
                "batch_001", "products.csv", "hash_001",
                datetime(2026, 1, 1),
            ),
            (
                102, "PROD002", "Phone", "Electronics", "SUP002",
                None, None, "INR", True, None,
                datetime(2026, 1, 1), datetime(2026, 2, 1), False,
                "batch_001", "products.csv", "hash_002",
                datetime(2026, 1, 1),
            ),
            (
                103, "PROD002", "Phone Pro", "Electronics", "SUP002",
                None, None, "INR", True, None,
                datetime(2026, 2, 1), None, True,
                "batch_002", "products.csv", "hash_003",
                datetime(2026, 2, 1),
            ),
        ]

        df = self.spark.createDataFrame(
            data,
            PRODUCT_DIMENSION_SCHEMA,
        )

        (
            df.write
            .format("delta")
            .mode("errorifexists")
            .save(self.delta_path)
        )

    def test_initialize_creates_empty_dimension(self):
        result = initialize_dimension(
            spark=self.spark,
            target_path=self.delta_path,
            dimension_schema=PRODUCT_DIMENSION_SCHEMA,
            dimension_name="product",
        )

        self.assertEqual(result["status"], "CREATED")
        self.assertTrue(result["created"])

        created_df = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
        )

        self.assertEqual(
            created_df.schema,
            PRODUCT_DIMENSION_SCHEMA,
        )

        self.assertEqual(created_df.count(), 0)

    def test_initialize_existing_dimension_without_overwrite(self):
        self._create_valid_dimension_table()

        result = initialize_dimension(
            spark=self.spark,
            target_path=self.delta_path,
            dimension_schema=PRODUCT_DIMENSION_SCHEMA,
            dimension_name="product",
        )

        self.assertEqual(result["status"], "EXISTS")
        self.assertFalse(result["created"])

        existing_count = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
            .count()
        )

        self.assertEqual(existing_count, 3)

    def test_initialize_rejects_schema_mismatch(self):
        wrong_schema = StructType([
            StructField("product_id", StringType(), True),
        ])

        wrong_df = self.spark.createDataFrame(
            [],
            wrong_schema,
        )

        (
            wrong_df.write
            .format("delta")
            .mode("errorifexists")
            .save(self.delta_path)
        )

        with self.assertRaisesRegex(
            ValueError,
            "schema mismatch",
        ):
            initialize_dimension(
                spark=self.spark,
                target_path=self.delta_path,
                dimension_schema=PRODUCT_DIMENSION_SCHEMA,
                dimension_name="product",
            )

    def test_validate_valid_scd2_dimension(self):
        self._create_valid_dimension_table()

        result = validate_dimension_scd2(
            spark=self.spark,
            target_path=self.delta_path,
            dimension_name="product",
            business_key="product_id",
            surrogate_key="product_sk",
        )

        self.assertEqual(result["total_records"], 3)
        self.assertEqual(result["current_records"], 2)
        self.assertEqual(result["historical_records"], 1)

    def test_validate_rejects_duplicate_surrogate_keys(self):
        data = [
            (
                101,
                "PROD001",
                datetime(2026, 1, 1),
                None,
                True,
            ),
            (
                101,
                "PROD002",
                datetime(2026, 1, 1),
                None,
                True,
            ),
        ]

        schema = StructType([
            StructField("product_sk", LongType(), False),
            StructField("product_id", StringType(), False),
            StructField("effective_start_date", TimestampType(), False),
            StructField("effective_end_date", TimestampType(), True),
            StructField("is_current", BooleanType(), False),
        ])

        df = self.spark.createDataFrame(data, schema)

        (
            df.write
            .format("delta")
            .mode("errorifexists")
            .save(self.delta_path)
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "duplicate surrogate keys",
        ):
            validate_dimension_scd2(
                spark=self.spark,
                target_path=self.delta_path,
                dimension_name="product",
                business_key="product_id",
                surrogate_key="product_sk",
            )

    def test_validate_rejects_multiple_current_records(self):
        data = [
            (
                101,
                "PROD001",
                datetime(2026, 1, 1),
                None,
                True,
            ),
            (
                102,
                "PROD001",
                datetime(2026, 2, 1),
                None,
                True,
            ),
        ]

        schema = StructType([
            StructField("product_sk", LongType(), False),
            StructField("product_id", StringType(), False),
            StructField("effective_start_date", TimestampType(), False),
            StructField("effective_end_date", TimestampType(), True),
            StructField("is_current", BooleanType(), False),
        ])

        df = self.spark.createDataFrame(data, schema)

        (
            df.write
            .format("delta")
            .mode("errorifexists")
            .save(self.delta_path)
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "exactly one current",
        ):
            validate_dimension_scd2(
                spark=self.spark,
                target_path=self.delta_path,
                dimension_name="product",
                business_key="product_id",
                surrogate_key="product_sk",
            )

    def test_validate_rejects_invalid_historical_dates(self):
        data = [
            (
                101,
                "PROD001",
                datetime(2026, 2, 1),
                datetime(2026, 1, 1),
                False,
            ),
            (
                102,
                "PROD001",
                datetime(2026, 2, 1),
                None,
                True,
            ),
        ]

        schema = StructType([
            StructField("product_sk", LongType(), False),
            StructField("product_id", StringType(), False),
            StructField("effective_start_date", TimestampType(), False),
            StructField("effective_end_date", TimestampType(), True),
            StructField("is_current", BooleanType(), False),
        ])

        df = self.spark.createDataFrame(data, schema)

        (
            df.write
            .format("delta")
            .mode("errorifexists")
            .save(self.delta_path)
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "invalid effective date ranges",
        ):
            validate_dimension_scd2(
                spark=self.spark,
                target_path=self.delta_path,
                dimension_name="product",
                business_key="product_id",
                surrogate_key="product_sk",
            )


if __name__ == "__main__":
    unittest.main()
