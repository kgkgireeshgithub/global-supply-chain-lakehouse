from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.ingestion.bronze_ingestion import create_spark_session


TARGET_PATH = PROJECT_ROOT / "data" / "gold" / "dim_date"


def main():

    spark = create_spark_session()

    try:
        spark.sparkContext.setLogLevel("ERROR")

        if not TARGET_PATH.exists():
            raise FileNotFoundError(
                f"Date Dimension not found: {TARGET_PATH}"
            )

        # Read persisted Delta table.
        df = (
            spark.read
            .format("delta")
            .load(str(TARGET_PATH))
        )

        print("\n========== DATE DIMENSION VALIDATION ==========")

        # 1. Record count
        total_records = df.count()
        print(f"Total records: {total_records}")

        assert total_records == 730

        # 2. Date range
        df.selectExpr(
            "MIN(full_date) AS min_date",
            "MAX(full_date) AS max_date",
        ).show(truncate=False)

        # 3. Duplicate date keys
        duplicate_keys = (
            df.groupBy("date_key")
            .count()
            .filter("count > 1")
            .count()
        )

        print(f"Duplicate date keys: {duplicate_keys}")
        assert duplicate_keys == 0

        # 4. Duplicate dates
        duplicate_dates = (
            df.groupBy("full_date")
            .count()
            .filter("count > 1")
            .count()
        )

        print(f"Duplicate dates: {duplicate_dates}")
        assert duplicate_dates == 0

        # 5. NULL validation
        from pyspark.sql import functions as F

        null_counts = df.select([
            F.count(
                F.when(F.col(column).isNull(), 1)
            ).alias(column)
            for column in df.columns
        ]).first().asDict()

        total_nulls = sum(null_counts.values())

        print(f"Total NULL values: {total_nulls}")
        assert total_nulls == 0

        # 6. Fiscal calendar distribution
        print("\nFiscal year and quarter distribution:")

        (
            df.groupBy("fiscal_year", "fiscal_quarter")
            .count()
            .orderBy("fiscal_year", "fiscal_quarter")
            .show(20, truncate=False)
        )

        # 7. Weekend distribution
        print("Weekend distribution:")

        (
            df.groupBy("is_weekend")
            .count()
            .orderBy("is_weekend")
            .show()
        )

        # 8. Schema
        print("\nPersisted schema:")
        df.printSchema()

        # 9. Delta history
        print("\nDelta transaction history:")

        from delta.tables import DeltaTable

        delta_table = DeltaTable.forPath(
            spark,
            str(TARGET_PATH),
        )

        delta_table.history(5).select(
            "version",
            "operation",
            "operationMetrics",
        ).show(truncate=False)

        print("\nDATE DIMENSION VALIDATION PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()