import sys
from pathlib import Path

from delta.tables import DeltaTable

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.ingestion.bronze_ingestion import create_spark_session
from src.ingestion.silver_ingestion import (
    ENTITY_ORDER,
    ENTITY_DEPENDENCIES,
    SILVER_ROOT,
)
from config.silver_schemas import PRIMARY_KEYS
from src.data_quality.silver_validation import validate_and_split_records


def run_silver_validation():

    spark = create_spark_session()

    results = []
    reference_data = {}

    try:
        for entity in ENTITY_ORDER:

            print("\n" + "=" * 65)
            print(f"VALIDATING SILVER ENTITY: {entity.upper()}")
            print("=" * 65)

            silver_path = SILVER_ROOT / entity

            if not DeltaTable.isDeltaTable(
                spark,
                str(silver_path),
            ):
                raise FileNotFoundError(
                    f"Silver Delta table not found: {silver_path}"
                )

            # Read the existing Silver Delta table.
            silver_df = (
                spark.read
                .format("delta")
                .load(str(silver_path))
            )

            # Load only the validated parent references.
            dependencies = ENTITY_DEPENDENCIES.get(
                entity,
                [],
            )

            entity_reference_data = {}

            for dependency in dependencies:

                if dependency not in reference_data:
                    raise RuntimeError(
                        f"Missing validated parent reference: {dependency}"
                    )

                entity_reference_data[dependency] = (
                    reference_data[dependency]
                )

            # Apply configured data-quality rules.
            valid_df, invalid_df = validate_and_split_records(
                silver_df,
                entity,
                entity_reference_data,
            )

            input_count = silver_df.count()
            valid_count = valid_df.count()
            invalid_count = invalid_df.count()

            accounted_count = valid_count + invalid_count

            if input_count != accounted_count:
                raise RuntimeError(
                    f"Validation reconciliation failed for {entity}: "
                    f"input={input_count}, "
                    f"valid={valid_count}, "
                    f"invalid={invalid_count}"
                )

            # Only validated parent keys are available to child entities.
            primary_keys = PRIMARY_KEYS[entity]

            if isinstance(primary_keys, str):
                primary_keys = [primary_keys]

            reference_data[entity] = (
                valid_df
                .select(*primary_keys)
                .distinct()
            )

            result = {
                "entity": entity,
                "input": input_count,
                "valid": valid_count,
                "invalid": invalid_count,
                "status": "PASS",
            }

            results.append(result)

            print(f"Input Records       : {input_count}")
            print(f"Valid Records       : {valid_count}")
            print(f"Invalid Records     : {invalid_count}")
            print("Reconciliation      : PASS")

        print("\n" + "=" * 65)
        print("SILVER DATA QUALITY VALIDATION SUMMARY")
        print("=" * 65)

        total_input = sum(row["input"] for row in results)
        total_valid = sum(row["valid"] for row in results)
        total_invalid = sum(row["invalid"] for row in results)

        for result in results:
            print(
                f"{result['entity']:<22} "
                f"Input: {result['input']:<6} "
                f"Valid: {result['valid']:<6} "
                f"Invalid: {result['invalid']:<6} "
                f"{result['status']}"
            )

        print("-" * 65)
        print(f"Total Input Records   : {total_input}")
        print(f"Total Valid Records   : {total_valid}")
        print(f"Total Invalid Records : {total_invalid}")

        print("\nSILVER VALIDATION COMPLETED")

    finally:
        spark.stop()


if __name__ == "__main__":
    run_silver_validation()
