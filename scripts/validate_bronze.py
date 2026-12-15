

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from delta.tables import DeltaTable

from src.ingestion.bronze_ingestion import (
    BRONZE_ROOT,
    ENTITY_CONFIG,
    create_spark_session,
)



REQUIRED_METADATA = [
    "_source_file",
    "_batch_id",
    "_ingested_at",
    "_ingestion_date",
    "_record_hash",
    "_duplicate_occurrence",
]


def validate_bronze():
    spark = create_spark_session()
    results = []

    try:
        print("\n========== BRONZE VALIDATION ==========")

        for entity_name in ENTITY_CONFIG:
            path = str(BRONZE_ROOT / entity_name)

            df = spark.read.format("delta").load(path)
            row_count = df.count()

            missing_columns = [
                column
                for column in REQUIRED_METADATA
                if column not in df.columns
            ]

            null_hash_count = (
                df.filter(df["_record_hash"].isNull()).count()
                if "_record_hash" in df.columns
                else -1
            )

            history = (
                DeltaTable.forPath(spark, path)
                .history(5)
                .select("version", "operation", "timestamp")
                .collect()
            )

            latest = history[0]

            status = (
                "PASS"
                if not missing_columns and null_hash_count == 0
                else "FAIL"
            )

            results.append(status)

            print(f"\nEntity             : {entity_name}")
            print(f"Rows               : {row_count}")
            print(f"Missing metadata   : {missing_columns}")
            print(f"Null record hashes : {null_hash_count}")
            print(f"Latest version     : {latest['version']}")
            print(f"Latest operation   : {latest['operation']}")
            print(f"Validation         : {status}")

        print("\n========== FINAL RESULT ==========")
        print(f"Entities validated : {len(results)}")
        print(f"Passed             : {results.count('PASS')}")
        print(f"Failed             : {results.count('FAIL')}")

    finally:
        spark.stop()


if __name__ == "__main__":
    validate_bronze()
