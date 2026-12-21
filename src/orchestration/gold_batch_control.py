
from datetime import datetime, timezone
from pathlib import Path
import time

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    IntegerType,
    LongType,
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]

BATCH_CONTROL_PATH = (
    PROJECT_ROOT
    / "data"
    / "gold"
    / "_control"
    / "batch_control"
)


BATCH_CONTROL_SCHEMA = StructType([
    StructField("batch_id", StringType(), False),
    StructField("effective_timestamp", TimestampType(), False),
    StructField("status", StringType(), False),
    StructField("created_at", TimestampType(), False),
    StructField("status_updated_at", TimestampType(), False),
    StructField("completed_at", TimestampType(), True),
    StructField("retry_count", IntegerType(), False),
    StructField("source_version", LongType(), True),
])


VALID_BATCH_STATUSES = {
    "REGISTERED",
    "RUNNING",
    "SUCCESS",
    "FAILED",
}


def _normalize_timestamp(
    timestamp: datetime,
) -> datetime:
    """Validate and normalize a timestamp to UTC."""

    if not isinstance(timestamp, datetime):
        raise TypeError(
            "Timestamp must be a datetime object"
        )

    if timestamp.tzinfo is None:
        raise ValueError(
            "Timestamp must be timezone-aware"
        )

    return timestamp.astimezone(timezone.utc)


def _resolve_control_path(
    control_path: str | Path | None = None,
) -> str:
    """Resolve the batch control Delta table path."""

    return str(
        Path(control_path)
        if control_path is not None
        else BATCH_CONTROL_PATH
    )

def _ensure_batch_control_schema(
    spark: SparkSession,
    target_path: str,
) -> None:
    """
    Add newly introduced nullable columns to an existing
    Batch Control Delta table without modifying existing records.
    """

    if not DeltaTable.isDeltaTable(spark, target_path):
        return

    existing_columns = set(
        spark.read
        .format("delta")
        .load(target_path)
        .columns
    )

    if "source_version" not in existing_columns:
        spark.sql(
            f"""
            ALTER TABLE delta.`{target_path}`
            ADD COLUMNS (source_version BIGINT)
            """
        )

        print(
            "BATCH CONTROL SCHEMA MIGRATION: "
            "Added nullable source_version column."
        )


def get_batch_record(
    spark: SparkSession,
    batch_id: str,
    control_path: str | Path | None = None,
) -> dict | None:
    """
    Retrieve the control record for a logical batch.

    Uses one Spark action to check record existence
    and detect duplicate batch records.

    Diagnostic timings measure:
        1. Delta table existence check.
        2. Batch record query and collection.

    Returns None when the batch has not been registered.
    Raises an error if duplicate batch records exist.
    """

    if not isinstance(batch_id, str) or not batch_id.strip():
        raise ValueError("batch_id cannot be empty")

    target_path = _resolve_control_path(control_path)
    # Ensure backward-compatible control table schema.
    _ensure_batch_control_schema(
        spark=spark,
        target_path=target_path,
    )

    # 1. Delta table existence check
    started = time.perf_counter()

    is_delta_table = DeltaTable.isDeltaTable(
        spark,
        target_path,
    )

    existence_check_seconds = round(
        time.perf_counter() - started,
        3,
    )

    if not is_delta_table:
        print(
            "\n===== BATCH RECORD LOOKUP PROFILE ====="
        )
        print(
            f"delta_table_existence_check_seconds: "
            f"{existence_check_seconds:.3f}"
        )
        print("batch_record_query_seconds: Not executed")
        return None

    # 2. Batch record query and collection
    started = time.perf_counter()

    matching_records = (
        spark.read
        .format("delta")
        .load(target_path)
        .filter(F.col("batch_id") == F.lit(batch_id))
        .limit(2)
        .collect()
    )

    query_seconds = round(
        time.perf_counter() - started,
        3,
    )

    print(
        "\n===== BATCH RECORD LOOKUP PROFILE ====="
    )
    print(
        f"delta_table_existence_check_seconds: "
        f"{existence_check_seconds:.3f}"
    )
    print(
        f"batch_record_query_seconds: "
        f"{query_seconds:.3f}"
    )

    if len(matching_records) > 1:
        raise RuntimeError(
            f"Duplicate batch-control records found "
            f"for batch_id: {batch_id}"
        )

    if not matching_records:
        return None

    record = matching_records[0].asDict()

    stored_timestamp = record["effective_timestamp"]

    if stored_timestamp.tzinfo is None:
        stored_timestamp = stored_timestamp.replace(
            tzinfo=timezone.utc
        )
    else:
        stored_timestamp = stored_timestamp.astimezone(
            timezone.utc
        )

    record["effective_timestamp"] = stored_timestamp

    return record


def get_or_create_batch_timestamp(
    spark: SparkSession,
    batch_id: str,
    effective_timestamp: datetime | None = None,
    control_path: str | Path | None = None,
    source_version: int | None = None,
) -> datetime:
    """
    Retrieve an existing batch timestamp or register a new batch.

    An existing batch always retains its original timestamp,
    even when a different timestamp is supplied during retry.

    New control records initialize:
        status = REGISTERED
        retry_count = 0

    Assumption:
        Batch registration uses a single writer.
    """

    if not isinstance(batch_id, str) or not batch_id.strip():
        raise ValueError("batch_id cannot be empty")
    
    if source_version is not None:
        if (
            isinstance(source_version, bool)
            or not isinstance(source_version, int)
            or source_version < 0
        ):
            raise ValueError(
                "source_version must be a non-negative integer or None"
            )

    existing_record = get_batch_record(
        spark=spark,
        batch_id=batch_id,
        control_path=control_path,
    )

    if existing_record is not None:
        return existing_record["effective_timestamp"]

    batch_timestamp = _normalize_timestamp(
        effective_timestamp
        if effective_timestamp is not None
        else datetime.now(timezone.utc)
    )

    target_path = _resolve_control_path(control_path)

    Path(target_path).parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    created_at = datetime.now(timezone.utc)

    record = {
        "batch_id": batch_id,
        "effective_timestamp": batch_timestamp,
        "status": "REGISTERED",
        "created_at": created_at,
        "status_updated_at": created_at,
        "completed_at": None,
        "retry_count": 0,
        "source_version": source_version,
    }

    batch_df = spark.createDataFrame(
        [record],
        schema=BATCH_CONTROL_SCHEMA,
    )

    if DeltaTable.isDeltaTable(spark, target_path):

        (
            batch_df.write
            .format("delta")
            .mode("append")
            .save(target_path)
        )

    else:

        (
            batch_df.write
            .format("delta")
            .mode("errorifexists")
            .save(target_path)
        )

    return batch_timestamp



def update_batch_status(
    spark: SparkSession,
    batch_id: str,
    status: str,
    control_path: str | Path | None = None,
    batch_record_validated: bool = False,
) -> None:
    """
    Update the execution status of a registered batch.

    Allowed transitions:
        REGISTERED -> RUNNING
        RUNNING -> SUCCESS
        RUNNING -> FAILED
        FAILED -> RUNNING

    SUCCESS is a terminal state.

    Status tracking:
        1. status_updated_at changes on every valid transition.
        2. SUCCESS and FAILED receive completed_at timestamps.
        3. RUNNING clears completed_at.
        4. FAILED -> RUNNING increments retry_count.

    The Delta UPDATE condition enforces allowed transitions
    atomically against the current stored status.
    """

    total_started = time.perf_counter()
    timings = {}

    if not isinstance(batch_id, str) or not batch_id.strip():
        raise ValueError("batch_id cannot be empty")

    if status not in VALID_BATCH_STATUSES:
        raise ValueError(f"Invalid batch status: {status}")

    allowed_previous_statuses = {
        "RUNNING": ["REGISTERED", "FAILED"],
        "SUCCESS": ["RUNNING"],
        "FAILED": ["RUNNING"],
    }

    allowed_sources = allowed_previous_statuses.get(status)

    if allowed_sources is None:
        raise ValueError(
            f"No valid transition is defined for status: {status}"
        )

    target_path = _resolve_control_path(control_path)

    # 1. Read current batch state.
    # Required to distinguish invalid transitions from successful updates.
    started = time.perf_counter()

    existing_record = get_batch_record(
        spark=spark,
        batch_id=batch_id,
        control_path=target_path,
    )

    if existing_record is None:
        raise ValueError(f"Batch is not registered: {batch_id}")

    current_status = existing_record["status"]

    if current_status not in allowed_sources:
        raise ValueError(
            f"Invalid batch status transition: "
            f"{current_status} -> {status}. "
            f"Allowed previous statuses: {allowed_sources}"
        )

    timings["batch_lookup_seconds"] = round(
        time.perf_counter() - started,
        3,
    )

    # 2. Initialize Delta table.
    started = time.perf_counter()

    delta_target = DeltaTable.forPath(
        spark,
        target_path,
    )

    timings["delta_initialization_seconds"] = round(
        time.perf_counter() - started,
        3,
    )

    completed_at_expression = (
        F.current_timestamp()
        if status in {"SUCCESS", "FAILED"}
        else F.lit(None).cast("timestamp")
    )

    retry_count_expression = (
        F.when(
            F.col("target.status") == F.lit("FAILED"),
            F.col("target.retry_count") + F.lit(1),
        )
        .otherwise(F.col("target.retry_count"))
    )

    # 3. Atomic transition enforcement and update.
    started = time.perf_counter()

    (
        delta_target.alias("target")
        .update(
            condition=(
                (F.col("target.batch_id") == F.lit(batch_id))
                & F.col("target.status").isin(*allowed_sources)
            ),
            set={
                "status": F.lit(status),
                "status_updated_at": F.current_timestamp(),
                "completed_at": completed_at_expression,
                "retry_count": retry_count_expression,
            },
        )
    )

    timings["delta_update_execution_seconds"] = round(
        time.perf_counter() - started,
        3,
    )

    # 4. Verify final state.
    started = time.perf_counter()

    updated_record = get_batch_record(
        spark=spark,
        batch_id=batch_id,
        control_path=target_path,
    )

    if updated_record is None or updated_record["status"] != status:
        actual_status = (
            updated_record["status"]
            if updated_record is not None
            else "MISSING"
        )

        raise RuntimeError(
            f"Batch status transition was not completed. "
            f"Expected: {status}, Actual: {actual_status}. "
            f"Batch ID: {batch_id}"
        )

    timings["post_update_verification_seconds"] = round(
        time.perf_counter() - started,
        3,
    )

    timings["total_status_update_seconds"] = round(
        time.perf_counter() - total_started,
        3,
    )

    print(
        f"\n===== BATCH STATUS UPDATE PROFILE: {status} ====="
    )

    for phase, duration in timings.items():
        print(f"{phase}: {duration:.3f} seconds")
