
import time

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


def _run_timed_phase(
    timings: dict,
    phase_name: str,
    operation,
):
    """Execute an operation and record its elapsed time."""

    started_at = time.perf_counter()

    try:
        return operation()
    finally:
        timings[phase_name] = round(
            time.perf_counter() - started_at,
            3,
        )


def initialize_dimension(
    spark: SparkSession,
    target_path: str,
    dimension_schema: StructType,
    dimension_name: str,
) -> dict:
    """
    Initialize a Gold dimension as an empty Delta table.

    If the target already exists, validate its schema
    without modifying existing data.
    """

    if not target_path or not str(target_path).strip():
        raise ValueError("target_path cannot be empty")

    if not dimension_name or not dimension_name.strip():
        raise ValueError("dimension_name cannot be empty")

    if DeltaTable.isDeltaTable(spark, str(target_path)):
        existing_schema = (
            spark.read
            .format("delta")
            .load(str(target_path))
            .schema
        )

        expected_fields = [
            (field.name, field.dataType)
            for field in dimension_schema.fields
        ]

        actual_fields = [
            (field.name, field.dataType)
            for field in existing_schema.fields
        ]

        if actual_fields != expected_fields:
            raise ValueError(
                f"Gold {dimension_name} dimension schema mismatch. "
                f"Expected: {expected_fields}. "
                f"Actual: {actual_fields}."
            )

        return {
            "status": "EXISTS",
            "created": False,
        }

    empty_df = spark.createDataFrame(
        [],
        dimension_schema,
    )

    (
        empty_df.write
        .format("delta")
        .mode("errorifexists")
        .save(str(target_path))
    )

    return {
        "status": "CREATED",
        "created": True,
    }


def validate_dimension_scd2(
    spark: SparkSession,
    target_path: str,
    dimension_name: str,
    business_key: str,
    surrogate_key: str,
) -> dict:
    """
    Validate generic SCD Type 2 dimension integrity.

    Checks:
        1. Surrogate keys are not NULL.
        2. Surrogate keys are unique.
        3. Each business key has exactly one current record.
        4. Current and historical effective dates are valid.
        5. Returns total, current and historical record counts.
    """

    for name, value in {
        "dimension_name": dimension_name,
        "business_key": business_key,
        "surrogate_key": surrogate_key,
    }.items():
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} must be a non-empty string")

    target_df = (
        spark.read
        .format("delta")
        .load(target_path)
    )

    required_columns = {
        business_key,
        surrogate_key,
        "is_current",
        "effective_start_date",
        "effective_end_date",
    }

    missing_columns = required_columns - set(target_df.columns)

    if missing_columns:
        raise ValueError(
            f"Gold {dimension_name} dimension is missing columns: "
            f"{sorted(missing_columns)}"
        )

    validation_timings = {}

    # 1. NULL surrogate key validation
    null_surrogate_keys = _run_timed_phase(
        validation_timings,
        "null_surrogate_key_check_seconds",
        lambda: (
            target_df
            .filter(F.col(surrogate_key).isNull())
            .limit(1)
            .count()
        ),
    )

    if null_surrogate_keys:
        raise RuntimeError(
            f"{dimension_name} dimension contains NULL surrogate keys"
        )

    # 2. Duplicate surrogate key validation
    duplicate_surrogate_keys = _run_timed_phase(
        validation_timings,
        "duplicate_surrogate_key_check_seconds",
        lambda: (
            target_df
            .groupBy(surrogate_key)
            .count()
            .filter(F.col("count") > 1)
            .limit(1)
            .count()
        ),
    )

    if duplicate_surrogate_keys:
        raise RuntimeError(
            f"{dimension_name} dimension contains duplicate surrogate keys"
        )

    # 3. Exactly one current record per business key
    invalid_business_key_count = _run_timed_phase(
        validation_timings,
        "current_record_count_check_seconds",
        lambda: (
            target_df
            .groupBy(business_key)
            .agg(
                F.sum(
                    F.col("is_current").cast("integer")
                ).alias("current_count")
            )
            .filter(F.col("current_count") != 1)
            .count()
        ),
    )

    if invalid_business_key_count:
        raise RuntimeError(
            f"{invalid_business_key_count} {dimension_name} business keys "
            "do not have exactly one current dimension record"
        )

    # 4. Current record effective date validation
    invalid_current_dates = _run_timed_phase(
        validation_timings,
        "invalid_current_dates_check_seconds",
        lambda: (
            target_df
            .filter(
                (F.col("is_current") == F.lit(True))
                & (
                    F.col("effective_start_date").isNull()
                    | F.col("effective_end_date").isNotNull()
                )
            )
            .limit(1)
            .count()
        ),
    )

    # 5. Historical record effective date validation
    invalid_historical_dates = _run_timed_phase(
        validation_timings,
        "invalid_historical_dates_check_seconds",
        lambda: (
            target_df
            .filter(
                (F.col("is_current") == F.lit(False))
                & (
                    F.col("effective_start_date").isNull()
                    | F.col("effective_end_date").isNull()
                    | (
                        F.col("effective_end_date")
                        <= F.col("effective_start_date")
                    )
                )
            )
            .limit(1)
            .count()
        ),
    )

    if invalid_current_dates or invalid_historical_dates:
        raise RuntimeError(
            f"{dimension_name} dimension contains invalid "
            "effective date ranges"
        )

    # 6. Final dimension record counts
    dimension_counts = _run_timed_phase(
        validation_timings,
        "final_dimension_counts_seconds",
        lambda: (
            target_df
            .agg(
                F.count(F.lit(1)).alias("total_records"),

                F.coalesce(
                    F.sum(
                        F.when(
                            F.col("is_current") == F.lit(True),
                            F.lit(1),
                        ).otherwise(F.lit(0))
                    ),
                    F.lit(0),
                ).alias("current_records"),

                F.coalesce(
                    F.sum(
                        F.when(
                            F.col("is_current") == F.lit(False),
                            F.lit(1),
                        ).otherwise(F.lit(0))
                    ),
                    F.lit(0),
                ).alias("historical_records"),
            )
            .first()
        ),
    )

    return {
        "total_records": dimension_counts["total_records"],
        "current_records": dimension_counts["current_records"],
        "historical_records": dimension_counts["historical_records"],
        "phase_timings_seconds": validation_timings,
    }
