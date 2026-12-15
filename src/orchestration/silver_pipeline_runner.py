
from datetime import datetime, timezone
from src.orchestration.retry_handler import execute_with_retry
from delta.tables import DeltaTable

from src.ingestion.bronze_ingestion import create_spark_session
from src.ingestion.silver_ingestion import (
    ENTITY_ORDER,
    ENTITY_DEPENDENCIES,
    SILVER_ROOT,
    process_incremental_entity,
    read_bronze_entity,
)
from src.orchestration.pipeline_audit import (
    create_run_id,
    write_entity_audit,
)
from config.silver_schemas import PRIMARY_KEYS


def load_parent_reference_data(spark, entity):
    """
    Load accepted parent keys from existing Silver Delta tables.
    """

    reference_data = {}

    dependencies = ENTITY_DEPENDENCIES.get(entity, [])

    for dependency in dependencies:

        dependency_path = SILVER_ROOT / dependency

        if not DeltaTable.isDeltaTable(
            spark,
            str(dependency_path)
        ):
            raise RuntimeError(
                f"Parent Silver table not found: {dependency}"
            )

        primary_keys = PRIMARY_KEYS[dependency]

        if isinstance(primary_keys, str):
            primary_keys = [primary_keys]

        reference_data[dependency] = (
            spark.read
            .format("delta")
            .load(str(dependency_path))
            .select(*primary_keys)
            .distinct()
        )

    return reference_data

def read_bronze_batch_with_retry(
    spark,
    entity: str,
    batch_id: str,
) -> tuple:

    def read_and_count():
        bronze_df = read_bronze_entity(
            spark,
            entity,
            batch_id
        )

        input_count = bronze_df.count()

        return bronze_df, input_count

    return execute_with_retry(
        operation=read_and_count,
        operation_name=f"Bronze read and count: {entity}",
        max_attempts=3,
        initial_delay=2.0,
        backoff_multiplier=2.0,
        jitter_ratio=0.2,
    )


def run_silver_pipeline(batch_id: str) -> dict:
    """
    Execute incremental Silver ingestion for all entities.

    Features:
    - Dependency-aware execution
    - Parent availability checks
    - Foreign-key reference loading
    - Failure propagation
    - Entity-level execution status
    - Persistent Delta audit logging
    - Batch-level summary
    """

    if not batch_id or not batch_id.strip():
        raise ValueError("batch_id cannot be empty")

    spark = create_spark_session()

    results = {}
    summary = []

    audit_failures = 0

    try:

        run_id = create_run_id()

        print("\n" + "=" * 75)
        print("GLOBAL SUPPLY CHAIN - SILVER PIPELINE")
        print(f"BATCH ID: {batch_id}")
        print(f"RUN ID: {run_id}")
        print("=" * 75)

        for entity in ENTITY_ORDER:

            entity_started_at = datetime.now(timezone.utc)

            print("\n" + "-" * 65)
            print(f"ENTITY: {entity.upper()}")
            print("-" * 65)

            result = {
                "entity": entity,
                "status": "FAILED",
                "input": 0,
            }

            try:

                dependencies = ENTITY_DEPENDENCIES.get(
                    entity,
                    []
                )

                # Step 1: Check parent execution status.
                failed_dependencies = [
                    dependency
                    for dependency in dependencies
                    if results.get(dependency, {}).get("status")
                    in {"FAILED", "BLOCKED"}
                ]

                if failed_dependencies:

                    reason = (
                        "Parent execution failed: "
                        + ", ".join(failed_dependencies)
                    )

                    result = {
                        "entity": entity,
                        "status": "BLOCKED",
                        "reason": reason,
                        "error_type": "DependencyFailure",
                        "error_message": reason,
                        "input": 0,
                    }

                    print(f"BLOCKED: {reason}")

                else:

                    # Step 2: Read requested Bronze batch.

                    bronze_df, input_count = read_bronze_batch_with_retry(
                        spark,
                        entity,
                        batch_id
                    )


                    result["input"] = input_count

                    if input_count == 0:

                        result = {
                            "entity": entity,
                            "status": "SKIPPED",
                            "reason": "No records for this batch",
                            "input": 0,
                        }

                        print(
                            "SKIPPED: No records found for this batch"
                        )

                    else:

                        # Step 3: Load parent reference keys.
                        try:

                            reference_data = (
                                load_parent_reference_data(
                                    spark,
                                    entity
                                )
                            )

                        except Exception as exc:

                            reason = str(exc)

                            result = {
                                "entity": entity,
                                "status": "BLOCKED",
                                "reason": reason,
                                "error_type": type(exc).__name__,
                                "error_message": reason,
                                "input": input_count,
                            }

                            print(f"BLOCKED: {reason}")

                        else:

                            # Step 4: Execute incremental processing.
                            try:

                                processing_result = (
                                    process_incremental_entity(
                                        spark,
                                        entity,
                                        batch_id,
                                        reference_data
                                    )
                                )

                                result = {
                                    **processing_result,
                                    "status": "SUCCESS",
                                }

                                print(
                                    f"\nSUCCESS: {entity.upper()}"
                                )

                            except Exception as exc:

                                result = {
                                    "entity": entity,
                                    "status": "FAILED",
                                    "input": input_count,
                                    "error_type": type(exc).__name__,
                                    "error_message": str(exc),
                                    "reason": str(exc),
                                }

                                print(
                                    f"\nFAILED: {entity.upper()}"
                                )
                                print(f"ERROR: {exc}")

            except Exception as exc:

                # Unexpected entity-level failure.
                result = {
                    "entity": entity,
                    "status": "FAILED",
                    "input": result.get("input", 0),
                    "error_type": type(exc).__name__,
                    "error_message": str(exc),
                    "reason": str(exc),
                }

                print(f"\nFAILED: {entity.upper()}")
                print(f"ERROR: {exc}")

            # Step 5: Store entity result.
            results[entity] = result
            summary.append(result)

            # Step 6: Persist entity execution audit.
            try:

                write_entity_audit(
                    spark=spark,
                    run_id=run_id,
                    batch_id=batch_id,
                    result=result,
                    started_at=entity_started_at,
                )

                print(
                    f"AUDIT: {entity.upper()} persisted"
                )

            except Exception as audit_exc:

                audit_failures += 1

                print(
                    f"AUDIT WRITE FAILED: {entity.upper()}"
                )
                print(f"AUDIT ERROR: {audit_exc}")

        # Step 7: Generate pipeline execution summary.
        successful = sum(
            row["status"] == "SUCCESS"
            for row in summary
        )

        skipped = sum(
            row["status"] == "SKIPPED"
            for row in summary
        )

        failed = sum(
            row["status"] == "FAILED"
            for row in summary
        )

        blocked = sum(
            row["status"] == "BLOCKED"
            for row in summary
        )

        overall_status = (
            "FAILED"
            if failed > 0
            or blocked > 0
            or audit_failures > 0
            else "SUCCESS"
        )

        print("\n" + "=" * 75)
        print("SILVER PIPELINE EXECUTION SUMMARY")
        print("=" * 75)

        for row in summary:

            print(
                f"{row['entity']:20} "
                f"{row['status']:10} "
                f"Input: {row.get('input', 0)}"
            )

            if row.get("reason"):
                print(f"  Reason: {row['reason']}")

        print("-" * 75)
        print(f"Run ID              : {run_id}")
        print(f"Successful Entities : {successful}")
        print(f"Skipped Entities    : {skipped}")
        print(f"Failed Entities     : {failed}")
        print(f"Blocked Entities    : {blocked}")
        print(f"Audit Write Failures: {audit_failures}")
        print(f"Overall Status      : {overall_status}")
        print("=" * 75)

        return {
            "run_id": run_id,
            "batch_id": batch_id,
            "status": overall_status,
            "successful": successful,
            "skipped": skipped,
            "failed": failed,
            "blocked": blocked,
            "audit_failures": audit_failures,
            "entities": summary,
        }

    finally:
        spark.stop()
