
from datetime import datetime, timezone
from pathlib import Path
import time

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.ingestion.bronze_ingestion import create_spark_session

from src.orchestration.gold_batch_control import (
    get_batch_record,
    get_or_create_batch_timestamp,
    update_batch_status,
)

from src.orchestration.pipeline_audit import (
    create_run_id,
    write_entity_audit,
)

from src.transformations.gold_scd2 import apply_scd2_merge

from src.transformations.gold_dimension_utils import (
    initialize_dimension,
    validate_dimension_scd2,
)

from config.gold_schemas import PRODUCT_DIMENSION_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_PRODUCT_SOURCE_PATH = (
    PROJECT_ROOT / "data" / "silver" / "products"
)

DEFAULT_PRODUCT_TARGET_PATH = (
    PROJECT_ROOT / "data" / "gold" / "dim_product"
)

PRODUCT_BUSINESS_KEY = "product_id"

PRODUCT_SURROGATE_KEY = "product_sk"

PRODUCT_TRACKED_COLUMNS = [
    "product_name",
    "category",
    "supplier_id",
    "unit_cost",
    "unit_price",
    "currency_code",
    "is_active",
    "launch_date",
]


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


def initialize_product_dimension(
    spark: SparkSession,
    target_path: str,
) -> dict:
    """Initialize or validate the Gold Product dimension."""

    return initialize_dimension(
        spark=spark,
        target_path=target_path,
        dimension_schema=PRODUCT_DIMENSION_SCHEMA,
        dimension_name="product",
    )


def validate_product_dimension(
    spark: SparkSession,
    target_path: str,
) -> dict:
    """Validate Gold Product SCD2 integrity."""

    return validate_dimension_scd2(
        spark=spark,
        target_path=target_path,
        dimension_name="product",
        business_key=PRODUCT_BUSINESS_KEY,
        surrogate_key=PRODUCT_SURROGATE_KEY,
    )


def run_gold_product_pipeline(
    batch_id: str,
    source_path: str | Path = DEFAULT_PRODUCT_SOURCE_PATH,
    target_path: str | Path = DEFAULT_PRODUCT_TARGET_PATH,
    spark: SparkSession | None = None,
    control_path: str | Path | None = None,
    audit_path: str | Path | None = None,
) -> dict:
    """
    Execute Product SCD2 processing for one logical batch.

    The complete Silver Product snapshot is processed.

    Batch registration, replay handling, SCD2 processing,
    integrity validation and audit follow the Customer pipeline.

    If a SparkSession is supplied, this function does not stop it.
    Otherwise, the function creates and stops its own session.
    """

    if not isinstance(batch_id, str) or not batch_id.strip():
        raise ValueError("batch_id cannot be empty")

    source_path = str(Path(source_path).resolve())
    target_path = str(Path(target_path).resolve())

    control_path = (
        str(Path(control_path).resolve())
        if control_path is not None
        else None
    )

    audit_path = (
        str(Path(audit_path).resolve())
        if audit_path is not None
        else None
    )

    owns_spark_session = spark is None

    if owns_spark_session:
        spark = create_spark_session()

    run_id = create_run_id()
    started_at = datetime.now(timezone.utc)

    result = {
        "entity": "dim_product",
        "status": "FAILED",
        "input": 0,
        "inserted": 0,
        "updated": 0,
        "skipped": 0,
    }

    batch_registered = False
    is_success_replay = False

    phase_timings = {}
    pipeline_started_at = time.perf_counter()

    try:
        print("=" * 70)
        print("GOLD PRODUCT SCD2 PIPELINE")
        print(f"BATCH ID: {batch_id}")
        print(f"RUN ID: {run_id}")
        print("=" * 70)

                # 1. Validate Silver source Delta table.
        if not DeltaTable.isDeltaTable(spark, source_path):
            raise ValueError(
                f"Silver product source is not a Delta table: "
                f"{source_path}"
            )

        # 2. Capture the latest committed Silver Delta version.
        source_version_row = (
            DeltaTable.forPath(spark, source_path)
            .history(1)
            .select("version")
            .first()
        )

        if source_version_row is None:
            raise RuntimeError(
                "Unable to retrieve Silver product Delta version."
            )

        latest_source_version = int(source_version_row["version"])

        # 3. Register batch and persist its source version.
        effective_timestamp = _run_timed_phase(
            phase_timings,
            "batch_registration_seconds",
            lambda: get_or_create_batch_timestamp(
                spark=spark,
                batch_id=batch_id,
                control_path=control_path,
                source_version=latest_source_version,
            ),
        )

        batch_registered = True

        # 3. Retrieve existing batch status.
        batch_record = _run_timed_phase(
            phase_timings,
            "batch_status_lookup_seconds",
            lambda: get_batch_record(
                spark=spark,
                batch_id=batch_id,
                control_path=control_path,
            ),
        )

        if batch_record is None:
            raise RuntimeError(
                f"Batch registration could not be verified: {batch_id}"
            )

        existing_status = batch_record["status"]

        # 4. Retrieve and validate the original Silver source version.
        source_version = batch_record.get("source_version")

        if source_version is None:
            batch_registered = False

            raise RuntimeError(
                f"Batch {batch_id} has no recorded Silver source version. "
                "Safe replay is not possible. "
                "Register a new batch ID or perform an explicit recovery "
                "using a verified source snapshot."
            )

        source_version = int(source_version)
        result["source_version"] = source_version

        # 5. Handle previously completed or running batches.
        if existing_status == "SUCCESS":
            is_success_replay = True

            print(
                f"INFO: Batch {batch_id} is already SUCCESS. "
                "Running an idempotent replay without changing "
                "batch status."
            )

        elif existing_status == "RUNNING":
            raise ValueError(
                f"Batch {batch_id} is already RUNNING. "
                "Concurrent execution is not allowed."
            )

        elif existing_status in ("REGISTERED", "FAILED"):
            _run_timed_phase(
                phase_timings,
                "batch_running_status_seconds",
                lambda: update_batch_status(
                    spark=spark,
                    batch_id=batch_id,
                    status="RUNNING",
                    control_path=control_path,
                ),
            )

        else:
            raise ValueError(
                f"Unsupported batch status: {existing_status}"
            )

        # 5. Read the complete Silver Product snapshot.
        source_df = (
            spark.read
            .format("delta")
            .option("versionAsOf", source_version)
            .load(source_path)
            .select(
                PRODUCT_BUSINESS_KEY,
                *PRODUCT_TRACKED_COLUMNS,
                F.col("_batch_id").alias("source_batch_id"),
                F.col("_source_file").alias("source_file"),
                F.col("_record_hash").alias("source_record_hash"),
                F.col("_ingested_at").alias("source_ingested_at"),
            )
        )

        # 6. Count source records.
        input_count = _run_timed_phase(
            phase_timings,
            "source_read_and_count_seconds",
            source_df.count,
        )

        result["input"] = input_count

        if input_count == 0:
            raise ValueError(
                "Silver product source contains no records"
            )

        # 7. Initialize or validate Gold target.
        target_exists = DeltaTable.isDeltaTable(
            spark,
            target_path,
        )

        if is_success_replay and not target_exists:
            raise RuntimeError(
                "Gold Product target is missing for an already "
                "SUCCESS batch. Automatic recreation is blocked "
                "because historical SCD2 records cannot be "
                "reconstructed safely from the current Silver snapshot."
            )

        initialization_result = _run_timed_phase(
            phase_timings,
            "target_initialization_seconds",
            lambda: initialize_product_dimension(
                spark=spark,
                target_path=target_path,
            ),
        )

        result["target_initialization"] = initialization_result

        # 8. Execute shared SCD2 processing.
        scd2_result = _run_timed_phase(
            phase_timings,
            "scd2_processing_seconds",
            lambda: apply_scd2_merge(
                source_df=source_df,
                target_path=target_path,
                business_key=PRODUCT_BUSINESS_KEY,
                tracked_columns=PRODUCT_TRACKED_COLUMNS,
                effective_timestamp=effective_timestamp,
                surrogate_key_column=PRODUCT_SURROGATE_KEY,
            ),
        )

        # 9. Validate Product dimension integrity.
        integrity_result = _run_timed_phase(
            phase_timings,
            "integrity_validation_seconds",
            lambda: validate_product_dimension(
                spark=spark,
                target_path=target_path,
            ),
        )

        result.update({
            "status": "SUCCESS",
            "inserted": scd2_result["inserted_versions"],
            "updated": scd2_result["expired_versions"],
            "skipped": scd2_result["unchanged_records"],
            "scd2": scd2_result,
            "integrity": integrity_result,
            "effective_timestamp": effective_timestamp.isoformat(),
        })

        # 10. Include detailed SCD2 timings.
        for phase, duration in scd2_result.get(
            "phase_timings_seconds", {}
        ).items():
            phase_timings[f"scd2_{phase}"] = duration

        # 11. Include detailed integrity validation timings.
        for phase, duration in integrity_result.get(
            "phase_timings_seconds", {}
        ).items():
            phase_timings[f"integrity_{phase}"] = duration

        # 12. Persist audit information.
        result["audit_status"] = "SUCCESS"

        try:
            _run_timed_phase(
                phase_timings,
                "audit_write_seconds",
                lambda: write_entity_audit(
                    spark=spark,
                    run_id=run_id,
                    batch_id=batch_id,
                    result=result,
                    started_at=started_at,
                    audit_path=audit_path,
                ),
            )

        except Exception as audit_exc:
            result["audit_status"] = "FAILED"
            result["audit_error"] = str(audit_exc)

            print(
                "WARNING: Product dimension processing succeeded, "
                "but audit persistence failed."
            )

        # 13. Mark new executions SUCCESS.
        # Preserve SUCCESS during replay.
        if not is_success_replay:
            _run_timed_phase(
                phase_timings,
                "batch_success_status_seconds",
                lambda: update_batch_status(
                    spark=spark,
                    batch_id=batch_id,
                    status="SUCCESS",
                    control_path=control_path,
                ),
            )

        else:
            print(
                "INFO: Existing SUCCESS batch status preserved after replay."
            )

        print("\nGOLD PRODUCT PIPELINE SUCCESS")
        print(f"Input records: {input_count}")
        print(f"Inserted versions: {result['inserted']}")
        print(f"Expired versions: {result['updated']}")
        print(f"Unchanged records: {result['skipped']}")

        print(
            f"Total dimension records: "
            f"{integrity_result['total_records']}"
        )

        print(
            f"Current dimension records: "
            f"{integrity_result['current_records']}"
        )

        print(
            f"Historical dimension records: "
            f"{integrity_result['historical_records']}"
        )

        # 14. Total pipeline execution time.
        phase_timings["total_pipeline_seconds"] = round(
            time.perf_counter() - pipeline_started_at,
            3,
        )

        result["phase_timings_seconds"] = phase_timings

        print("\n===== PIPELINE PHASE TIMINGS =====")

        for phase, duration in phase_timings.items():
            print(f"{phase}: {duration:.3f} seconds")

        return {
            "run_id": run_id,
            "batch_id": batch_id,
            **result,
        }

    except Exception as exc:

        result.update({
            "status": "FAILED",
            "error_type": type(exc).__name__,
            "error_message": str(exc),
        })

        # Do not overwrite an existing SUCCESS batch during replay failure.
        if batch_registered and not is_success_replay:
            try:
                update_batch_status(
                    spark=spark,
                    batch_id=batch_id,
                    status="FAILED",
                    control_path=control_path,
                )

            except Exception as status_exc:
                result["batch_status_error"] = str(status_exc)

        elif is_success_replay:
            print(
                "WARNING: Idempotent replay failed; the existing SUCCESS "
                "batch status was preserved."
            )

        try:
            write_entity_audit(
                spark=spark,
                run_id=run_id,
                batch_id=batch_id,
                result=result,
                started_at=started_at,
                audit_path=audit_path,
            )

        except Exception as audit_exc:
            result["audit_error"] = str(audit_exc)

        raise

    finally:
        if owns_spark_session:
            spark.stop()
