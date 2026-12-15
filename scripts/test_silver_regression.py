import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from src.ingestion.bronze_ingestion import (
    create_spark_session,
    BRONZE_ROOT,
    ENTITY_CONFIG
)

from src.transformations.silver_transformations import (
    standardize_strings,
    cast_to_silver_schema_with_failures
)

from src.data_quality.silver_validation import (
    validate_and_split_records
)

from config.silver_rules import REQUIRED_COLUMNS
from config.silver_schemas import PRIMARY_KEYS, SILVER_SCHEMAS

'''
from src.ingestion.bronze_ingestion import (
    # existing functions
)
'''



def run_regression_test():

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        bronze_data = {}
        reference_data = {}

        print("\n========== BRONZE DATA LOADING ==========\n")

        # Load and cast all Bronze entities first.
        for entity, source_path in ENTITY_CONFIG.items():

            bronze_path = BRONZE_ROOT / entity

            df = spark.read.format("delta").load(
                str(bronze_path)
            )

            df = standardize_strings(df)

            df = cast_to_silver_schema_with_failures(
                df,
                entity
            )

            bronze_data[entity] = df

            # Parent reference data uses casted keys.
            primary_key = {
                "customers": "customer_id",
                "suppliers": "supplier_id",
                "products": "product_id",
                "warehouses": "warehouse_id",
                "orders": "order_id",
                "order_items": "order_item_id",
                "shipments": "shipment_id",
                "shipment_events": "event_id",
                "invoices": "invoice_id",
                "payments": "payment_id"
            }[entity]

            reference_data[entity] = (
                df.select(primary_key)
                .filter(df[primary_key].isNotNull())
                .dropDuplicates()
            )

            print(f"{entity}: {df.count()} records loaded")

        print("\n========== SILVER REGRESSION ==========\n")

        results = []
        total_input = 0
        total_valid = 0
        total_invalid = 0

        for entity, df in bronze_data.items():

            valid_df, invalid_df = validate_and_split_records(
                df,
                entity,
                reference_data
            )

            input_count = df.count()
            valid_count = valid_df.count()
            invalid_count = invalid_df.count()

            reconciled = (
                input_count == valid_count + invalid_count
            )

            results.append({
                "entity": entity,
                "input": input_count,
                "valid": valid_count,
                "invalid": invalid_count,
                "reconciliation": reconciled
            })

            total_input += input_count
            total_valid += valid_count
            total_invalid += invalid_count

            print(
                f"{entity:20} "
                f"Input={input_count:5} "
                f"Valid={valid_count:5} "
                f"Invalid={invalid_count:5} "
                f"Reconciliation={'PASS' if reconciled else 'FAIL'}"
            )

        print("\n========== FINAL SUMMARY ==========\n")

        for result in results:
            assert result["reconciliation"], (
                f"Reconciliation failed: {result['entity']}"
            )

        print("Total Input :", total_input)
        print("Total Valid :", total_valid)
        print("Total Invalid:", total_invalid)

        print(
            "Total Reconciliation:",
            "PASS" if total_input == total_valid + total_invalid
            else "FAIL"
        )

        assert total_input == total_valid + total_invalid

        print("\nALL SILVER REGRESSION TESTS PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    run_regression_test()
