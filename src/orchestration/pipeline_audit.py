
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    TimestampType,
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]

AUDIT_ROOT = (
    PROJECT_ROOT
    / "data"
    / "orchestration"
    / "pipeline_audit"
)


AUDIT_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("batch_id", StringType(), False),
    StructField("entity", StringType(), False),
    StructField("status", StringType(), False),
    StructField("input", IntegerType(), True),
    StructField("inserted", IntegerType(), True),
    StructField("updated", IntegerType(), True),
    StructField("skipped", IntegerType(), True),
    StructField("invalid", IntegerType(), True),
    StructField("duplicates", IntegerType(), True),
    StructField("quarantine", IntegerType(), True),
    StructField("error_type", StringType(), True),
    StructField("error_message", StringType(), True),
    StructField("started_at", TimestampType(), False),
    StructField("completed_at", TimestampType(), False),
])


def create_run_id() -> str:
    """Generate a unique pipeline execution ID."""
    return str(uuid4())


def write_entity_audit(
    spark: SparkSession,
    run_id: str,
    batch_id: str,
    result: dict,
    started_at: datetime,
    audit_path: str | Path | None = None,
) -> None:
    """
    Persist one entity execution result into Delta audit table.
    """

    completed_at = datetime.now(timezone.utc)

    row = {
        "run_id": run_id,
        "batch_id": batch_id,
        "entity": result.get("entity"),
        "status": result.get("status"),
        "input": result.get("input", 0),
        "inserted": result.get("inserted", 0),
        "updated": result.get("updated", 0),
        "skipped": result.get("skipped", 0),
        "invalid": result.get("invalid", 0),
        "duplicates": result.get("duplicates", 0),
        "quarantine": result.get("quarantine", 0),
        "error_type": result.get("error_type"),
        "error_message": result.get("error_message"),
        "started_at": started_at,
        "completed_at": completed_at,
    }

    audit_df = spark.createDataFrame(
        [row],
        schema=AUDIT_SCHEMA
    )

    target_path = (
        Path(audit_path)
        if audit_path is not None
        else AUDIT_ROOT
    )

    target_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    target = str(target_path)
    if DeltaTable.isDeltaTable(spark, target):

        (
            audit_df.write
            .format("delta")
            .option("mergeSchema", "true")
            .mode("append")
            .save(target)
        )

    else:

        (
            audit_df.write
            .format("delta")
            .mode("errorifexists")
            .save(target)
        )
