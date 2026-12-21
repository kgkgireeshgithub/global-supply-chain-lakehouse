import unittest
import tempfile

from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType,
    BooleanType
)

from src.ingestion.bronze_ingestion import create_spark_session

from src.transformations.gold_scd2 import (
    classify_scd2_changes,
    validate_scd2_keys,
    apply_scd2_merge,
    _generate_deterministic_surrogate_keys
)


class GoldSCD2Tests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark_session()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):

        # Source records used by classification tests.
        source_data = [
            ("CUST001", "Hyderabad", "customer1@example.com"),
            ("CUST002", "Mumbai", None),
            ("CUST003", "Delhi", "customer3@example.com"),
            ("CUST004", "Pune", "new@example.com")
        ]

        source_columns = [
            "customer_id",
            "city",
            "email"
        ]

        self.source_df = self.spark.createDataFrame(
            source_data,
            source_columns
        )

        # Target records used by classification tests.
        target_data = [
            (
                "CUST001",
                "Bangalore",
                "customer1@example.com",
                False
            ),
            (
                "CUST001",
                "Hyderabad",
                "customer1@example.com",
                True
            ),
            (
                "CUST002",
                "Mumbai",
                None,
                True
            ),
            (
                "CUST004",
                "Pune",
                None,
                True
            )
        ]

        target_columns = [
            "customer_id",
            "city",
            "email",
            "is_current"
        ]

        self.target_df = self.spark.createDataFrame(
            target_data,
            target_columns
        )

        # Create an isolated temporary directory for Delta integration tests.
        self.temp_directory = tempfile.TemporaryDirectory(
            prefix="gold_scd2_test_"
        )

        self.delta_path = self.temp_directory.name + "/dim_customer"
        self._delta_table_created = False

    def tearDown(self):
        self.temp_directory.cleanup()

    def classify(
        self,
        source_df=None,
        target_df=None
    ):
        return classify_scd2_changes(
            source_df=(
                source_df
                if source_df is not None
                else self.source_df
            ),
            target_df=(
                target_df
                if target_df is not None
                else self.target_df
            ),
            business_key="customer_id",
            tracked_columns=["city", "email"]
        )

    def _create_temporary_delta_table(self):
        """
        Create an isolated Delta dimension table.

        This table is created inside a temporary directory.
        It does not access the actual Gold customer dimension.
        """

        schema = StructType([
            StructField("customer_sk", LongType(), False),
            StructField("customer_id", StringType(), False),
            StructField("city", StringType(), True),
            StructField("email", StringType(), True),
            StructField("source_batch_id", StringType(), True),
            StructField("source_file", StringType(), True),
            StructField("source_record_hash", StringType(), True),
            StructField("source_ingested_at", TimestampType(), True),
            StructField("effective_start_date", TimestampType(), False),
            StructField("effective_end_date", TimestampType(), True),
            StructField("is_current", BooleanType(), False)
        ])

        target_data = [
            (
                1,
                "CUST001",
                "Hyderabad",
                "customer1@example.com",
                "batch_legacy_001",
                "customers_2026_01.csv",
                "hash-cust001-hyderabad",
                datetime(2026, 1, 1, 9, 0, 0),
                datetime(2026, 1, 1, 0, 0, 0),
                None,
                True
            ),
            (
                2,
                "CUST002",
                "Bangalore",
                "customer2@example.com",
                "batch_legacy_001",
                "customers_2026_01.csv",
                "hash-cust002-bangalore",
                datetime(2026, 1, 1, 9, 0, 0),
                datetime(2026, 1, 1, 0, 0, 0),
                datetime(2026, 2, 1, 0, 0, 0),
                False
            ),
            (
                3,
                "CUST002",
                "Mumbai",
                "customer2@example.com",
                "batch_legacy_002",
                "customers_2026_02.csv",
                "hash-cust002-mumbai",
                datetime(2026, 2, 1, 9, 0, 0),
                datetime(2026, 2, 1, 0, 0, 0),
                None,
                True
            )
        ]

        target_df = self.spark.createDataFrame(
            target_data,
            schema
        )

        target_df.write \
            .format("delta") \
            .mode("errorifexists") \
            .save(self.delta_path)

    def _source_record(self, customer_id, city, email):
        """Create a single source record with lineage metadata."""

        return self.spark.createDataFrame(
            [(
                customer_id,
                city,
                email,
                "batch_test_001",
                "customers_test.csv",
                f"hash-{customer_id}-{city}",
                datetime(2026, 3, 1, 9, 0, 0),
            )],
            [
                "customer_id",
                "city",
                "email",
                "source_batch_id",
                "source_file",
                "source_record_hash",
                "source_ingested_at",
            ]
        )

    def _execute_merge(self, source_df, timestamp):
        """Execute SCD2 MERGE against the temporary Delta table."""
        if not self._delta_table_created:
            self._create_temporary_delta_table()
            self._delta_table_created = True

        return apply_scd2_merge(
            source_df=source_df,
            target_path=self.delta_path,
            business_key="customer_id",
            tracked_columns=["city", "email"],
            effective_timestamp=timestamp
        )

    # ---------------------------------------------------------
    # Existing classification tests
    # ---------------------------------------------------------

    def test_new_records_detection(self):

        new_records, _, _ = self.classify()

        actual = {
            row["customer_id"]
            for row in new_records.collect()
        }

        self.assertEqual(actual, {"CUST003"})

    def test_changed_records_detection(self):

        _, changed_records, _ = self.classify()

        actual = {
            row["customer_id"]
            for row in changed_records.collect()
        }

        self.assertEqual(actual, {"CUST004"})

    def test_unchanged_records_detection(self):

        _, _, unchanged_records = self.classify()

        actual = {
            row["customer_id"]
            for row in unchanged_records.collect()
        }

        self.assertEqual(
            actual,
            {"CUST001", "CUST002"}
        )

    def test_null_safe_comparison(self):

        _, changed_records, unchanged_records = self.classify()

        changed = {
            row["customer_id"]
            for row in changed_records.collect()
        }

        unchanged = {
            row["customer_id"]
            for row in unchanged_records.collect()
        }

        self.assertIn("CUST004", changed)
        self.assertIn("CUST002", unchanged)

    def test_missing_source_column_raises_error(self):

        invalid_source = self.source_df.drop("email")

        with self.assertRaises(ValueError):
            self.classify(source_df=invalid_source)

    def test_duplicate_tracked_columns_raise_error(self):

        with self.assertRaises(ValueError):

            classify_scd2_changes(
                source_df=self.source_df,
                target_df=self.target_df,
                business_key="customer_id",
                tracked_columns=["city", "city"]
            )

    # ---------------------------------------------------------
    # Existing production-safety tests
    # ---------------------------------------------------------

    def test_duplicate_source_business_keys_raise_error(self):

        duplicate_record = self.source_df.filter(
            F.col("customer_id") == "CUST003"
        )

        duplicate_source = self.source_df.unionByName(
            duplicate_record
        )

        with self.assertRaisesRegex(
            ValueError,
            "duplicate business keys"
        ):
            self.classify(source_df=duplicate_source)

    def test_duplicate_current_target_keys_raise_error(self):

        duplicate_current_record = self.target_df.filter(
            (F.col("customer_id") == "CUST001")
            & (F.col("is_current") == True)
        )

        duplicate_target = self.target_df.unionByName(
            duplicate_current_record
        )

        with self.assertRaisesRegex(
            ValueError,
            "Current target contains"
        ):
            self.classify(target_df=duplicate_target)

    def test_multiple_historical_versions_are_allowed(self):

        validate_scd2_keys(
            source_df=self.source_df,
            target_df=self.target_df,
            business_key="customer_id"
        )

        new_records, changed_records, unchanged_records = (
            self.classify()
        )

        self.assertEqual(new_records.count(), 1)
        self.assertEqual(changed_records.count(), 1)
        self.assertEqual(unchanged_records.count(), 2)

    def test_null_source_business_key_raises_error(self):

        invalid_source = self.source_df.withColumn(
            "customer_id",
            F.when(
                F.col("customer_id") == "CUST003",
                F.lit(None).cast("string")
            ).otherwise(F.col("customer_id"))
        )

        with self.assertRaisesRegex(
            ValueError,
            "Source DataFrame contains NULL"
        ):
            self.classify(source_df=invalid_source)

    def test_null_current_target_business_key_raises_error(self):

        invalid_target = self.target_df.withColumn(
            "customer_id",
            F.when(
                (F.col("customer_id") == "CUST002")
                & (F.col("is_current") == True),
                F.lit(None).cast("string")
            ).otherwise(F.col("customer_id"))
        )

        with self.assertRaisesRegex(
            ValueError,
            "Current target records contain NULL"
        ):
            self.classify(target_df=invalid_target)

    # ---------------------------------------------------------
    # Delta MERGE integration tests
    # ---------------------------------------------------------

    def test_delta_merge_inserts_new_customer(self):

        source_df = self._source_record(
            "CUST003",
            "Delhi",
            "customer3@example.com"
        )

        timestamp = datetime(
            2026, 3, 1, 10, 0, 0,
            tzinfo=timezone.utc
        )

        result = self._execute_merge(
            source_df,
            timestamp
        )

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["new_records"], 1)
        self.assertEqual(result["inserted_versions"], 1)

        actual = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
            .filter(
                F.col("customer_id") == "CUST003"
            )
        )

        self.assertEqual(actual.count(), 1)

        record = actual.first()

        self.assertEqual(record["city"], "Delhi")
        self.assertTrue(record["is_current"])
        self.assertIsNone(record["effective_end_date"])
        self.assertEqual(record["source_batch_id"], "batch_test_001")
        self.assertEqual(record["source_file"], "customers_test.csv")
        self.assertEqual(
            record["source_record_hash"],
            "hash-CUST003-Delhi"
        )
        self.assertEqual(
            record["source_ingested_at"],
            datetime(2026, 3, 1, 9, 0, 0)
        )

    def test_delta_merge_expires_old_version_and_inserts_new_version(self):

        source_df = self._source_record(
            "CUST002",
            "Chennai",
            "customer2@example.com"
        )

        timestamp = datetime(
            2026, 3, 1, 10, 0, 0,
            tzinfo=timezone.utc
        )

        result = self._execute_merge(
            source_df,
            timestamp
        )

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["changed_records"], 1)
        self.assertEqual(result["expired_versions"], 1)
        self.assertEqual(result["inserted_versions"], 1)

        actual = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
            .filter(
                F.col("customer_id") == "CUST002"
            )
            .orderBy("customer_sk")
        )

        self.assertEqual(actual.count(), 3)

        current_records = actual.filter(
            F.col("is_current") == True
        )

        self.assertEqual(current_records.count(), 1)

        current_record = current_records.first()

        self.assertEqual(current_record["city"], "Chennai")
        self.assertIsNone(current_record["effective_end_date"])

        expired_record = actual.filter(
            (F.col("city") == "Mumbai")
            & (F.col("is_current") == False)
        ).first()

        self.assertIsNotNone(
            expired_record["effective_end_date"]
        )

        self.assertEqual(
            expired_record["effective_end_date"],
            timestamp.replace(tzinfo=None)
        )

        # The earlier historical record must remain unchanged.
        historical_record = actual.filter(
            F.col("city") == "Bangalore"
        ).first()

        self.assertFalse(historical_record["is_current"])

        self.assertEqual(
            historical_record["effective_end_date"],
            datetime(2026, 2, 1, 0, 0, 0)
        )

    def test_lineage_only_change_does_not_create_scd2_version(self):

        self._create_temporary_delta_table()
        self._delta_table_created = True

        target_before = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
            .filter(F.col("customer_id") == "CUST001")
            .first()
        )

        source_df = (
            self._source_record(
                "CUST001",
                "Hyderabad",
                "customer1@example.com"
            )
            .withColumn(
                "source_batch_id",
                F.lit("batch_lineage_only_002")
            )
            .withColumn(
                "source_file",
                F.lit("customers_reprocessed.csv")
            )
            .withColumn(
                "source_record_hash",
                F.lit("new-lineage-hash")
            )
            .withColumn(
                "source_ingested_at",
                F.lit(datetime(2026, 3, 2, 9, 0, 0))
            )
        )

        result = self._execute_merge(
            source_df,
            datetime(2026, 3, 2, 10, 0, 0, tzinfo=timezone.utc)
        )

        target_after = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
            .filter(F.col("customer_id") == "CUST001")
            .first()
        )

        self.assertEqual(result["status"], "NO_CHANGES")
        self.assertEqual(result["inserted_versions"], 0)
        self.assertEqual(result["expired_versions"], 0)
        self.assertEqual(result["unchanged_records"], 1)

        self.assertEqual(target_after["source_batch_id"], target_before["source_batch_id"])
        self.assertEqual(target_after["source_file"], target_before["source_file"])
        self.assertEqual(target_after["source_record_hash"], target_before["source_record_hash"])
        self.assertEqual(target_after["source_ingested_at"], target_before["source_ingested_at"])

        self.assertEqual(
            self.spark.read.format("delta").load(self.delta_path).count(),
            3
        )

    def test_missing_source_record_hash_raises_error_without_target_changes(self):

        self._create_temporary_delta_table()
        self._delta_table_created = True

        source_df = (
            self._source_record(
                "CUST002",
                "Chennai",
                "customer2@example.com"
            )
            .drop("source_record_hash")
        )

        before_df = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
        )

        before_count = before_df.count()

        before_current = (
            before_df
            .filter(
                (F.col("customer_id") == "CUST002")
                & (F.col("is_current") == True)
            )
            .first()
        )

        with self.assertRaisesRegex(
            ValueError,
            "source_record_hash"
        ):
            self._execute_merge(
                source_df,
                datetime(
                    2026, 3, 1, 10, 0, 0,
                    tzinfo=timezone.utc
                )
            )

        after_df = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
        )

        after_current = (
            after_df
            .filter(
                (F.col("customer_id") == "CUST002")
                & (F.col("is_current") == True)
            )
            .first()
        )

        self.assertEqual(after_df.count(), before_count)
        self.assertEqual(after_current["customer_sk"], before_current["customer_sk"])
        self.assertEqual(after_current["city"], before_current["city"])
        self.assertEqual(
            after_current["source_record_hash"],
            before_current["source_record_hash"]
        )
        self.assertTrue(after_current["is_current"])


    def test_equal_effective_timestamp_is_rejected(self):

        self._create_temporary_delta_table()
        self._delta_table_created = True

        source_df = self._source_record(
            "CUST002",
            "Chennai",
            "customer2@example.com"
        )

        before_df = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
        )
        before_count = before_df.count()
        before_current = (
            before_df
            .filter(
                (F.col("customer_id") == "CUST002")
                & (F.col("is_current") == True)
            )
            .first()
        )

        with self.assertRaisesRegex(
            ValueError,
            "strictly greater"
        ):
            self._execute_merge(
                source_df,
                datetime(
                    2026, 2, 1, 0, 0, 0,
                    tzinfo=timezone.utc
                )
            )

        after_df = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
        )
        after_current = (
            after_df
            .filter(
                (F.col("customer_id") == "CUST002")
                & (F.col("is_current") == True)
            )
            .first()
        )

        self.assertEqual(after_df.count(), before_count)
        self.assertEqual(
            after_current["customer_sk"],
            before_current["customer_sk"]
        )
        self.assertEqual(
            after_current["effective_start_date"],
            before_current["effective_start_date"]
        )

    def test_earlier_effective_timestamp_is_rejected(self):

        self._create_temporary_delta_table()
        self._delta_table_created = True

        source_df = self._source_record(
            "CUST002",
            "Chennai",
            "customer2@example.com"
        )

        before_count = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
            .count()
        )

        with self.assertRaisesRegex(
            ValueError,
            "strictly greater"
        ):
            self._execute_merge(
                source_df,
                datetime(
                    2026, 1, 31, 23, 59, 59,
                    tzinfo=timezone.utc
                )
            )

        after_count = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
            .count()
        )

        self.assertEqual(after_count, before_count)

    def test_delta_merge_does_not_create_version_for_unchanged_customer(self):

        source_df = self._source_record(
            "CUST001",
            "Hyderabad",
            "customer1@example.com"
        )

        if not self._delta_table_created:
            self._create_temporary_delta_table()
            self._delta_table_created = True
        
        before_count = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
            .count()
        )

        timestamp = datetime(
            2026, 3, 1, 10, 0, 0,
            tzinfo=timezone.utc
        )

        result = self._execute_merge(
            source_df,
            timestamp
        )

        after_df = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
        )

        self.assertEqual(result["status"], "NO_CHANGES")
        self.assertEqual(result["unchanged_records"], 1)
        self.assertEqual(result["inserted_versions"], 0)

        self.assertEqual(
            after_df.count(),
            before_count
        )

    def test_delta_merge_repeated_execution_is_idempotent(self):

        source_df = self._source_record(
            "CUST002",
            "Chennai",
            "customer2@example.com"
        )

        timestamp = datetime(
            2026, 3, 1, 10, 0, 0,
            tzinfo=timezone.utc
        )

        first_result = self._execute_merge(
            source_df,
            timestamp
        )

        first_count = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
            .count()
        )

        second_result = self._execute_merge(
            source_df,
            timestamp
        )

        second_df = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
        )

        self.assertEqual(first_result["status"], "SUCCESS")
        self.assertEqual(second_result["status"], "NO_CHANGES")

        self.assertEqual(
            second_df.count(),
            first_count
        )

        current_record = (
            second_df
            .filter(
                (F.col("customer_id") == "CUST002")
                & (F.col("is_current") == True)
            )
            .first()
        )

        self.assertEqual(current_record["city"], "Chennai")

        current_count = (
            second_df
            .filter(F.col("is_current") == True)
            .groupBy("customer_id")
            .count()
            .filter(F.col("count") != 1)
            .count()
        )

        self.assertEqual(current_count, 0)

    def test_delta_merge_surrogate_keys_remain_unique(self):

        source_df = self.spark.createDataFrame(
            [
                (
                    "CUST003",
                    "Delhi",
                    "customer3@example.com",
                    "batch_test_001",
                    "customers_test.csv",
                    "hash-CUST003-Delhi",
                    datetime(2026, 3, 1, 9, 0, 0),
                ),
                (
                    "CUST004",
                    "Pune",
                    "customer4@example.com",
                    "batch_test_001",
                    "customers_test.csv",
                    "hash-CUST004-Pune",
                    datetime(2026, 3, 1, 9, 0, 0),
                ),
            ],
            [
                "customer_id",
                "city",
                "email",
                "source_batch_id",
                "source_file",
                "source_record_hash",
                "source_ingested_at",
            ]
        )

        timestamp = datetime(
            2026, 3, 1, 10, 0, 0,
            tzinfo=timezone.utc
        )

        self._execute_merge(
            source_df,
            timestamp
        )

        actual = (
            self.spark.read
            .format("delta")
            .load(self.delta_path)
        )

        duplicate_surrogate_keys = (
            actual
            .groupBy("customer_sk")
            .count()
            .filter(F.col("count") > 1)
        )

        self.assertEqual(
            duplicate_surrogate_keys.count(),
            0
        )

        self.assertEqual(
            actual.count(),
            actual.select("customer_sk").distinct().count()
        )


    def test_deterministic_surrogate_key_is_repeatable(self):

        records_df = self.spark.createDataFrame(
            [
                ("CUST100", "Hyderabad"),
                ("CUST200", "Mumbai")
            ],
            ["customer_id", "city"]
        )

        target_df = self.spark.createDataFrame(
            [],
            StructType([
                StructField("customer_sk", LongType(), True)
            ])
        )

        timestamp = datetime(
            2026, 3, 1, 10, 0, 0,
            tzinfo=timezone.utc
        )

        first_result = _generate_deterministic_surrogate_keys(
            records_df=records_df,
            target_df=target_df,
            business_key="customer_id",
            surrogate_key_column="customer_sk",
            effective_timestamp=timestamp
        )

        second_result = _generate_deterministic_surrogate_keys(
            records_df=records_df,
            target_df=target_df,
            business_key="customer_id",
            surrogate_key_column="customer_sk",
            effective_timestamp=timestamp
        )

        first_keys = {
            row["customer_id"]: row["customer_sk"]
            for row in first_result.collect()
        }

        second_keys = {
            row["customer_id"]: row["customer_sk"]
            for row in second_result.collect()
        }

        self.assertEqual(first_keys, second_keys)

    def test_different_business_keys_generate_distinct_keys(self):

        records_df = self.spark.createDataFrame(
            [
                ("CUST100",),
                ("CUST200",),
                ("CUST300",)
            ],
            ["customer_id"]
        )

        target_df = self.spark.createDataFrame(
            [],
            StructType([
                StructField("customer_sk", LongType(), True)
            ])
        )

        timestamp = datetime(
            2026, 3, 1, 10, 0, 0,
            tzinfo=timezone.utc
        )

        result = _generate_deterministic_surrogate_keys(
            records_df=records_df,
            target_df=target_df,
            business_key="customer_id",
            surrogate_key_column="customer_sk",
            effective_timestamp=timestamp
        )

        keys = [
            row["customer_sk"]
            for row in result.select("customer_sk").collect()
        ]

        self.assertEqual(len(keys), len(set(keys)))

        self.assertTrue(
            all(key > 0 for key in keys)
        )

    def test_existing_surrogate_key_collision_raises_error(self):

        records_df = self.spark.createDataFrame(
            [("CUST100",)],
            ["customer_id"]
        )

        empty_target = self.spark.createDataFrame(
            [],
            StructType([
                StructField("customer_sk", LongType(), True)
            ])
        )

        timestamp = datetime(
            2026, 3, 1, 10, 0, 0,
            tzinfo=timezone.utc
        )

        generated = _generate_deterministic_surrogate_keys(
            records_df=records_df,
            target_df=empty_target,
            business_key="customer_id",
            surrogate_key_column="customer_sk",
            effective_timestamp=timestamp
        )

        generated_key = generated.first()["customer_sk"]

        existing_target = self.spark.createDataFrame(
            [(generated_key,)],
            ["customer_sk"]
        )

        with self.assertRaisesRegex(
            ValueError,
            "collision detected against existing target"
        ):
            _generate_deterministic_surrogate_keys(
                records_df=records_df,
                target_df=existing_target,
                business_key="customer_id",
                surrogate_key_column="customer_sk",
                effective_timestamp=timestamp
            )

    def test_duplicate_generated_keys_raise_error(self):

        records_df = self.spark.createDataFrame(
            [
                ("CUST100",),
                ("CUST100",)
            ],
            ["customer_id"]
        )

        target_df = self.spark.createDataFrame(
            [],
            StructType([
                StructField("customer_sk", LongType(), True)
            ])
        )

        timestamp = datetime(
            2026, 3, 1, 10, 0, 0,
            tzinfo=timezone.utc
        )

        with self.assertRaisesRegex(
            ValueError,
            "collision detected within the incoming batch"
        ):
            _generate_deterministic_surrogate_keys(
                records_df=records_df,
                target_df=target_df,
                business_key="customer_id",
                surrogate_key_column="customer_sk",
                effective_timestamp=timestamp
            )


if __name__ == "__main__":
    unittest.main()