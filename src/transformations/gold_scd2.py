
"""
Reusable Slowly Changing Dimension Type 2 utilities.

This module provides:
    1. Business-key validation.
    2. SCD2 change classification.
    3. Delta Lake SCD2 MERGE processing.

The MERGE function modifies only the Delta table at the supplied target_path.
"""

from datetime import datetime, timezone
from functools import reduce
import time

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _sample_keys(
    dataframe: DataFrame,
    key_column: str,
    limit: int = 5
) -> list:
    """Return a small sample of problematic business keys."""

    return [
        row[key_column]
        for row in (
            dataframe
            .select(key_column)
            .distinct()
            .limit(limit)
            .collect()
        )
    ]


def validate_scd2_keys(
    source_df: DataFrame,
    target_df: DataFrame,
    business_key: str
) -> None:
    """
    Validate business-key integrity before SCD2 classification.

    Multiple historical target records are allowed.
    Only current target records must have unique business keys.
    """

    if not business_key or not business_key.strip():
        raise ValueError("business_key cannot be empty")

    missing_source_columns = (
        {business_key} - set(source_df.columns)
    )

    if missing_source_columns:
        raise ValueError(
            f"Source DataFrame is missing columns: "
            f"{sorted(missing_source_columns)}"
        )

    required_target_columns = {
        business_key,
        "is_current"
    }

    missing_target_columns = (
        required_target_columns - set(target_df.columns)
    )

    if missing_target_columns:
        raise ValueError(
            f"Target DataFrame is missing columns: "
            f"{sorted(missing_target_columns)}"
        )

    current_target = target_df.filter(
        F.col("is_current") == F.lit(True)
    )

    source_null_count = (
        source_df
        .filter(F.col(business_key).isNull())
        .limit(1)
        .count()
    )

    if source_null_count > 0:
        raise ValueError(
            f"Source DataFrame contains NULL values in "
            f"business key '{business_key}'"
        )

    target_null_count = (
        current_target
        .filter(F.col(business_key).isNull())
        .limit(1)
        .count()
    )

    if target_null_count > 0:
        raise ValueError(
            f"Current target records contain NULL values in "
            f"business key '{business_key}'"
        )

    source_duplicates = (
        source_df
        .groupBy(business_key)
        .count()
        .filter(F.col("count") > 1)
    )

    source_duplicate_exists = (
        source_duplicates
        .limit(1)
        .count()
    )

    if source_duplicate_exists:
        sample_keys = _sample_keys(
            source_duplicates,
            business_key
        )

        raise ValueError(
            f"Source DataFrame contains duplicate business keys. "
            f"Sample keys: {sample_keys}"
        )

    target_duplicates = (
        current_target
        .groupBy(business_key)
        .count()
        .filter(F.col("count") > 1)
    )

    target_duplicate_count = target_duplicates.count()

    if target_duplicate_count > 0:
        sample_keys = _sample_keys(
            target_duplicates,
            business_key
        )

        raise ValueError(
            f"Current target contains "
            f"{target_duplicate_count} duplicate business keys. "
            f"Sample keys: {sample_keys}"
        )


def classify_scd2_changes(
    source_df: DataFrame,
    target_df: DataFrame,
    business_key: str,
    tracked_columns: list[str]
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """
    Classify incoming records against current Gold dimension records.

    Returns:
        new_records:
            Business keys not present in current Gold.

        changed_records:
            Existing business keys with changed tracked attributes.

        unchanged_records:
            Existing business keys with no tracked attribute changes.
    """

    if not business_key or not business_key.strip():
        raise ValueError("business_key cannot be empty")

    if not tracked_columns:
        raise ValueError("tracked_columns cannot be empty")

    if business_key in tracked_columns:
        raise ValueError(
            "business_key must not be included in tracked_columns"
        )

    if len(tracked_columns) != len(set(tracked_columns)):
        raise ValueError("tracked_columns contains duplicates")

    required_source_columns = {
        business_key,
        *tracked_columns
    }

    missing_source_columns = (
        required_source_columns - set(source_df.columns)
    )

    if missing_source_columns:
        raise ValueError(
            f"Source DataFrame is missing columns: "
            f"{sorted(missing_source_columns)}"
        )

    required_target_columns = {
        business_key,
        *tracked_columns,
        "is_current"
    }

    missing_target_columns = (
        required_target_columns - set(target_df.columns)
    )

    if missing_target_columns:
        raise ValueError(
            f"Target DataFrame is missing columns: "
            f"{sorted(missing_target_columns)}"
        )

    validate_scd2_keys(
        source_df=source_df,
        target_df=target_df,
        business_key=business_key
    )

    current_target = target_df.filter(
        F.col("is_current") == F.lit(True)
    )

    source = source_df.alias("source")
    target = current_target.alias("target")

    join_condition = (
        F.col(f"source.{business_key}")
        == F.col(f"target.{business_key}")
    )

    joined = source.join(
        target,
        join_condition,
        "left"
    )

    new_records = (
        joined
        .filter(
            F.col(f"target.{business_key}").isNull()
        )
        .select("source.*")
    )

    change_conditions = []

    for column in tracked_columns:
        change_conditions.append(
            ~F.col(f"source.{column}").eqNullSafe(
                F.col(f"target.{column}")
            )
        )

    any_attribute_changed = reduce(
        lambda left, right: left | right,
        change_conditions
    )

    changed_records = (
        joined
        .filter(
            F.col(f"target.{business_key}").isNotNull()
            & any_attribute_changed
        )
        .select("source.*")
    )

    unchanged_records = (
        joined
        .filter(
            F.col(f"target.{business_key}").isNotNull()
            & ~any_attribute_changed
        )
        .select("source.*")
    )

    return (
        new_records,
        changed_records,
        unchanged_records
    )


def _generate_deterministic_surrogate_keys(
    records_df: DataFrame,
    target_df: DataFrame,
    business_key: str,
    surrogate_key_column: str,
    effective_timestamp: datetime,
    validate_business_key: bool = True
) -> DataFrame:
    """
    Generate deterministic surrogate keys for new SCD2 versions.

    Existing surrogate keys are never regenerated.

    The same business key and normalized effective timestamp
    produce the same surrogate key.

    Hash collisions against the existing target or within the
    incoming batch cause the operation to fail.

    This function does not write to the target Delta table.
    """

    # Validate the effective timestamp.
    if effective_timestamp is None:
        raise ValueError("effective_timestamp cannot be None")

    if effective_timestamp.tzinfo is None:
        raise ValueError(
            "effective_timestamp must be timezone-aware"
        )

    effective_timestamp = effective_timestamp.astimezone(
        timezone.utc
    )

    timestamp_value = effective_timestamp.isoformat(
        timespec="microseconds"
    )

    # Validate required columns.
    required_source_columns = {business_key}

    missing_source_columns = (
        required_source_columns - set(records_df.columns)
    )

    if missing_source_columns:
        raise ValueError(
            f"Records DataFrame is missing columns: "
            f"{sorted(missing_source_columns)}"
        )

    required_target_columns = {surrogate_key_column}

    missing_target_columns = (
        required_target_columns - set(target_df.columns)
    )

    if missing_target_columns:
        raise ValueError(
            f"Target DataFrame is missing surrogate key column: "
            f"{sorted(missing_target_columns)}"
        )

    if surrogate_key_column in records_df.columns:
        raise ValueError(
            f"Records DataFrame already contains "
            f"'{surrogate_key_column}'"
        )

    # Reject NULL business keys.
    if validate_business_key:
        null_key_exists = (
            records_df
            .filter(F.col(business_key).isNull())
            .limit(1)
            .count()
        )

        if null_key_exists:
            raise ValueError(
                f"Records DataFrame contains NULL values in "
                f"'{business_key}'"
            )

    # Validate existing target surrogate keys.
    null_target_key_exists = (
        target_df
        .filter(F.col(surrogate_key_column).isNull())
        .limit(1)
        .count()
    )

    if null_target_key_exists:
        raise ValueError(
            f"Target contains NULL values in "
            f"'{surrogate_key_column}'"
        )

    duplicate_target_keys = (
        target_df
        .groupBy(surrogate_key_column)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicate_target_keys:
        raise ValueError(
            f"Target contains duplicate values in "
            f"'{surrogate_key_column}'"
        )

    # Generate a positive deterministic 64-bit key.
    # The modulo range excludes zero and Long.MAX_VALUE.
    max_safe_key = 9223372036854775806

    generated_records = records_df.withColumn(
        surrogate_key_column,
        (
            F.pmod(
                F.xxhash64(
                    F.col(business_key).cast("string"),
                    F.lit(timestamp_value)
                ),
                F.lit(max_safe_key)
            ) + F.lit(1)
        ).cast("long")
    )

    # Detect collisions inside the incoming batch.
    duplicate_generated_keys = (
        generated_records
        .groupBy(surrogate_key_column)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicate_generated_keys:
        raise ValueError(
            "Deterministic surrogate key collision detected "
            "within the incoming batch"
        )

    # Detect collisions against every existing historical version.
    existing_keys = (
        target_df
        .select(surrogate_key_column)
        .distinct()
    )

    generated_keys = (
        generated_records
        .select(surrogate_key_column)
        .distinct()
    )

    existing_key_collision = (
        generated_keys
        .join(
            existing_keys,
            on=surrogate_key_column,
            how="inner"
        )
        .limit(1)
        .count()
    )

    if existing_key_collision:
        raise ValueError(
            "Deterministic surrogate key collision detected "
            "against existing target records"
        )

    return generated_records


def apply_scd2_merge(
    source_df: DataFrame,
    target_path: str,
    business_key: str,
    tracked_columns: list[str],
    effective_timestamp: datetime | None = None,
    surrogate_key_column: str = "customer_sk"
) -> dict:
   
    """
    Apply SCD Type 2 changes to an existing Delta dimension table.

    Required target columns:
        - surrogate_key_column
        - business_key
        - effective_start_date
        - effective_end_date
        - is_current

    Parameters:
        surrogate_key_column:
            Name of the dimension's surrogate key column.
            Defaults to "customer_sk".

    All target business columns, including required source lineage
    metadata columns, must exist in source_df.

    Processing:
        - New records are inserted.
        - Changed current records are expired.
        - New versions of changed records are inserted.
        - Unchanged records are not written.

    This implementation assumes a single writer for the target table.
    """

    if not target_path or not target_path.strip():
        raise ValueError("target_path cannot be empty")
    if (
    not isinstance(surrogate_key_column, str)
    or not surrogate_key_column.strip()
    ):
        raise ValueError(
        "surrogate_key_column must be a non-empty string"
         )

    if surrogate_key_column == business_key:
        raise ValueError(
        "Surrogate key column cannot be the business key"
        )

    if not DeltaTable.isDeltaTable(
        source_df.sparkSession,
        target_path
    ):
        raise ValueError(
            f"Target path is not an existing Delta table: {target_path}"
        )

    delta_target = DeltaTable.forPath(
        source_df.sparkSession,
        target_path
    )
    

    target_df = delta_target.toDF()

    required_scd_columns = {
    surrogate_key_column,
    business_key,
    "effective_start_date",
    "effective_end_date",
    "is_current"
}

    missing_scd_columns = (
        required_scd_columns - set(target_df.columns)
    )

    if missing_scd_columns:
        raise ValueError(
            f"Target Delta table is missing required SCD2 columns: "
            f"{sorted(missing_scd_columns)}"
        )

    # Validate the source and current target before classification.
        
    scd2_timings = {}

    # Measure classification DataFrame construction.
    classification_started = time.perf_counter()

    new_records, changed_records, unchanged_records = (
        classify_scd2_changes(
            source_df=source_df,
            target_df=target_df,
            business_key=business_key,
            tracked_columns=tracked_columns
        )
    )

    scd2_timings["classification_plan_seconds"] = round(
        time.perf_counter() - classification_started,
        3,
    )


    # Calculate all SCD2 classification counts in one Spark action.
    classification_action_started = time.perf_counter()
    
    classification_counts = (
        new_records
        .select(F.lit("NEW").alias("_scd2_type"))
        .unionByName(
            changed_records.select(
                F.lit("CHANGED").alias("_scd2_type")
            )
        )
        .unionByName(
            unchanged_records.select(
                F.lit("UNCHANGED").alias("_scd2_type")
            )
        )
        .groupBy("_scd2_type")
        .count()
        .collect()
    )
    scd2_timings["classification_action_seconds"] = round(
        time.perf_counter() - classification_action_started,
        3,
    )

    counts = {
        row["_scd2_type"]: row["count"]
        for row in classification_counts
    }

    new_count = counts.get("NEW", 0)
    changed_count = counts.get("CHANGED", 0)
    unchanged_count = counts.get("UNCHANGED", 0)

    if new_count == 0 and changed_count == 0:
        return {
            "status": "NO_CHANGES",
            "new_records": 0,
            "changed_records": 0,
            "unchanged_records": unchanged_count,
            "inserted_versions": 0,
            "expired_versions": 0,
            "phase_timings_seconds": scd2_timings,
        }

    if effective_timestamp is None:
        effective_timestamp = datetime.now(timezone.utc)

    if effective_timestamp.tzinfo is None:
        raise ValueError(
            "effective_timestamp must be timezone-aware"
        )

    effective_timestamp = effective_timestamp.astimezone(
        timezone.utc
    )

    # A new SCD2 version must start strictly after the
    # current version's effective_start_date.
    current_start_dates = (
        target_df
        .filter(F.col("is_current") == True)
        .select(
            F.col(business_key).alias("_validation_business_key"),
            F.col("effective_start_date").alias(
                "_current_effective_start_date"
            ),
        )
    )

    invalid_timestamp_records = (
        changed_records
        .select(
            F.col(business_key).alias("_validation_business_key")
        )
        .join(
            current_start_dates,
            on="_validation_business_key",
            how="inner",
        )
        .filter(
            F.lit(effective_timestamp)
            <= F.col("_current_effective_start_date")
        )
        .limit(5)
        .collect()
    )

    if invalid_timestamp_records:
        invalid_keys = [
            row["_validation_business_key"]
            for row in invalid_timestamp_records
        ]
        raise ValueError(
            "effective_timestamp must be strictly greater than "
            "the current effective_start_date for changed records. "
            f"Invalid business keys: {invalid_keys}"
        )

    target_schema = {
        field.name: field.dataType
        for field in target_df.schema.fields
    }

    technical_columns = {
        surrogate_key_column,
        "effective_start_date",
        "effective_end_date",
        "is_current"
    }

    business_columns = [
        column
        for column in target_df.columns
        if column not in technical_columns
    ]

    source_columns = set(source_df.columns)

    missing_business_columns = set(business_columns) - source_columns

    if missing_business_columns:
        raise ValueError(
            f"Source DataFrame is missing required target columns: "
            f"{sorted(missing_business_columns)}"
        )

    def select_business_columns(dataframe: DataFrame) -> DataFrame:
        return dataframe.select(
            *[F.col(column) for column in business_columns]
        )

    # Prepare new and changed records for insertion.
    records_to_insert = (
        select_business_columns(new_records)
        .unionByName(
            select_business_columns(changed_records)
        )
    )

    # Generate deterministic surrogate keys for new SCD2 versions.
    # Existing historical surrogate keys are preserved.
    
    surrogate_key_started = time.perf_counter()

    generated_records = _generate_deterministic_surrogate_keys(
        records_df=records_to_insert,
        target_df=target_df,
        business_key=business_key,
        surrogate_key_column=surrogate_key_column,
        effective_timestamp=effective_timestamp,
        validate_business_key=False
    )

    scd2_timings["surrogate_key_generation_seconds"] = round(
        time.perf_counter() - surrogate_key_started,
        3,
    )

    # Prepare records for the Delta MERGE operation.
    insert_records = (
        generated_records
            .withColumn(
                "_effective_timestamp",
                F.lit(effective_timestamp).cast("timestamp")
            )
            .withColumn(
            "_merge_key",
            F.lit(None).cast(target_schema[business_key])
        )
        .withColumn(
            "_action",
            F.lit("INSERT")
        )
    )

    # A changed record needs an expiry action against its old version.
    expire_records = (
        select_business_columns(changed_records)
        .withColumn(
            surrogate_key_column,
            F.lit(None).cast(target_schema[surrogate_key_column])
        )
        .withColumn(
            "_effective_timestamp",
            F.lit(effective_timestamp).cast("timestamp")
        )
        .withColumn(
            "_merge_key",
            F.col(business_key)
        )
        .withColumn(
            "_action",
            F.lit("EXPIRE")
        )
    )

    # Both branches are processed in one Delta MERGE.
    merge_source = insert_records.unionByName(
        expire_records
    )

    merge_condition = (
        f"target.{business_key} = source._merge_key "
        "AND target.is_current = true"
    )

    insert_values = {
        column: f"source.{column}"
        for column in business_columns
    }

    insert_values.update({
        surrogate_key_column: f"source.{surrogate_key_column}",
        "effective_start_date": "source._effective_timestamp",
        "effective_end_date": "CAST(NULL AS TIMESTAMP)",
        "is_current": "true"
    })

    delta_merge_started = time.perf_counter()

    (
        delta_target.alias("target")
        .merge(
            merge_source.alias("source"),
            merge_condition
        )
        .whenMatchedUpdate(
            condition="source._action = 'EXPIRE'",
            set={
                "effective_end_date": "source._effective_timestamp",
                "is_current": "false"
            }
        )
        .whenNotMatchedInsert(
            condition="source._action = 'INSERT'",
            values=insert_values
        )
        .execute()
    )

    scd2_timings["delta_merge_execution_seconds"] = round(
        time.perf_counter() - delta_merge_started,
        3,
    )

    return {
        "status": "SUCCESS",
        "new_records": new_count,
        "changed_records": changed_count,
        "unchanged_records": unchanged_count,
        "inserted_versions": new_count + changed_count,
        "expired_versions": changed_count,
        "phase_timings_seconds": scd2_timings,
    }
