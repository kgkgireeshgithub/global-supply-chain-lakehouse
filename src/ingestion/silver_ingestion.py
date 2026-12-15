
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.ingestion.bronze_ingestion import create_spark_session
from src.transformations.silver_transformations import (
    transform_bronze_to_silver
)
from config.silver_schemas import PRIMARY_KEYS


PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_ROOT = PROJECT_ROOT / "data" / "bronze"
SILVER_ROOT = PROJECT_ROOT / "data" / "silver"
QUARANTINE_ROOT = PROJECT_ROOT / "data" / "quarantine"


# Parent entities must be processed before their child entities.
ENTITY_ORDER = [
    "customers",
    "suppliers",
    "products",
    "warehouses",
    "orders",
    "order_items",
    "shipments",
    "shipment_events",
    "invoices",
    "payments"
]


# Foreign Key dependencies.
ENTITY_DEPENDENCIES = {
    "products": ["suppliers"],
    "orders": ["customers"],
    "order_items": ["orders", "products"],
    "shipments": ["orders", "warehouses"],
    "shipment_events": ["shipments"],
    "invoices": ["orders"],
    "payments": ["invoices"]
}


# Columns used to identify the original Bronze record.
LINEAGE_COLUMNS = [
    "_source_file",
    "_record_hash",
    "_duplicate_occurrence",
    "_batch_id",
    "_ingested_at"
]

'''
def read_bronze_entity(
    spark,
    entity: str
) -> DataFrame:
    """Read one Bronze Delta table."""

    path = BRONZE_ROOT / entity

    if not DeltaTable.isDeltaTable(spark, str(path)):
        raise FileNotFoundError(
            f"Bronze Delta table not found: {path}"
        )

    return (
        spark.read
        .format("delta")
        .load(str(path))
    )
'''
def read_bronze_entity(
    spark,
    entity: str,
    batch_id: str | None = None
) -> DataFrame:
    """Read a Bronze Delta table, optionally for one batch."""

    path = BRONZE_ROOT / entity

    if not DeltaTable.isDeltaTable(spark, str(path)):
        raise FileNotFoundError(
            f"Bronze Delta table not found: {path}"
        )

    df = (
        spark.read
        .format("delta")
        .load(str(path))
    )

    if batch_id is not None:
        df = df.filter(
            F.col("_batch_id") == batch_id
        )

    return df

def split_duplicate_primary_keys(
    df: DataFrame,
    entity: str
) -> tuple[DataFrame, DataFrame]:

    primary_key_columns = PRIMARY_KEYS[entity]

    if isinstance(primary_key_columns, str):
        primary_key_columns = [primary_key_columns]

    ordering_columns = [
        column
        for column in LINEAGE_COLUMNS
        if column in df.columns
    ]

    if not ordering_columns:
        raise ValueError(
            f"No lineage columns available for deduplication: {entity}"
        )

    ordering = [
        F.col(column).desc_nulls_last()
        for column in ordering_columns
    ]

    window_spec = (
        Window
        .partitionBy(*primary_key_columns)
        .orderBy(*ordering)
    )

    ranked_df = df.withColumn(
        "_duplicate_rank",
        F.row_number().over(window_spec)
    )

    unique_df = (
        ranked_df
        .filter(F.col("_duplicate_rank") == 1)
        .drop("_duplicate_rank")
    )

    duplicate_df = (
        ranked_df
        .filter(F.col("_duplicate_rank") > 1)
        .drop("_duplicate_rank")
        .withColumn(
            "_quarantine_reasons",
            F.lit(
                "DUPLICATE_PRIMARY_KEY:"
                + ",".join(primary_key_columns)
            )
        )
    )

    return unique_df, duplicate_df

'''
def split_duplicate_primary_keys(
    df: DataFrame,
    entity: str
) -> tuple[DataFrame, DataFrame]:
    """
    Keep the latest record for each Primary Key.
    Send additional records to duplicate quarantine.
    """

    primary_key = PRIMARY_KEYS[entity]

    ordering_columns = [
        column
        for column in LINEAGE_COLUMNS
        if column in df.columns
    ]

    if not ordering_columns:
        raise ValueError(
            f"No lineage columns available for deduplication: {entity}"
        )

    ordering = [
        F.col(column).desc_nulls_last()
        for column in ordering_columns
    ]

    window_spec = (
        Window
        .partitionBy(primary_key)
        .orderBy(*ordering)
    )

    ranked_df = df.withColumn(
        "_duplicate_rank",
        F.row_number().over(window_spec)
    )

    unique_df = (
        ranked_df
        .filter(F.col("_duplicate_rank") == 1)
        .drop("_duplicate_rank")
    )

    duplicate_df = (
        ranked_df
        .filter(F.col("_duplicate_rank") > 1)
        .drop("_duplicate_rank")
        .withColumn(
            "_quarantine_reasons",
            F.lit(f"DUPLICATE_PRIMARY_KEY:{primary_key}")
        )
    )

    return unique_df, duplicate_df
'''

def create_quarantine_id(
    df: DataFrame,
    entity: str
) -> DataFrame:

    primary_key_columns = PRIMARY_KEYS[entity]

    if isinstance(primary_key_columns, str):
        primary_key_columns = [primary_key_columns]

    identity_columns = (
        primary_key_columns
        + [
            column
            for column in LINEAGE_COLUMNS
            if column in df.columns
        ]
        + ["_quarantine_reasons"]
    )

    # Remove repeated column names while preserving order.
    identity_columns = list(dict.fromkeys(identity_columns))

    identity_struct = F.struct(
        *[
            F.col(column)
            for column in identity_columns
        ]
    )

    return df.withColumn(
        "_quarantine_id",
        F.sha2(
            F.concat(
                F.lit(entity),
                F.to_json(identity_struct)
            ),
            256
        )
    )
'''
def create_quarantine_id(
    df: DataFrame,
    entity: str
) -> DataFrame:
    """
    Generate a deterministic identifier for each quarantined record.
    """

    primary_key = PRIMARY_KEYS[entity]

    identity_columns = [
        primary_key
    ] + [
        column
        for column in LINEAGE_COLUMNS
        if column in df.columns
    ] + [
        "_quarantine_reasons"
    ]

    identity_struct = F.struct(
        *[
            F.col(column)
            for column in identity_columns
        ]
    )

    return df.withColumn(
        "_quarantine_id",
        F.sha2(
            F.concat(
                F.lit(entity),
                F.to_json(identity_struct)
            ),
            256
        )
    )
'''

def merge_into_delta(
    spark,
    source_df: DataFrame,
    target_path: Path,
    merge_key
) -> None:

    if isinstance(merge_key, str):
        merge_keys = [merge_key]
    else:
        merge_keys = merge_key

    target_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    target = str(target_path)

    if not DeltaTable.isDeltaTable(spark, target):

        if target_path.exists() and any(target_path.iterdir()):
            raise RuntimeError(
                f"Target exists but is not a Delta table: {target}"
            )

        (
            source_df.write
            .format("delta")
            .mode("errorifexists")
            .save(target)
        )

        return

    delta_table = DeltaTable.forPath(
        spark,
        target
    )

    merge_condition = " AND ".join(
        [
            f"target.`{key}` = source.`{key}`"
            for key in merge_keys
        ]
    )

    (
        delta_table.alias("target")
        .merge(
            source_df.alias("source"),
            merge_condition
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
'''
def merge_into_delta(
    spark,
    source_df: DataFrame,
    target_path: Path,
    merge_key: str
) -> None:
    """
    Create a Delta table if absent.
    Otherwise perform an upsert using Delta MERGE.
    """

    target_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    target = str(target_path)

    if not DeltaTable.isDeltaTable(spark, target):

        if target_path.exists() and any(target_path.iterdir()):
            raise RuntimeError(
                f"Target exists but is not a Delta table: {target}"
            )

        (
            source_df.write
            .format("delta")
            .mode("errorifexists")
            .save(target)
        )

        return

    delta_table = DeltaTable.forPath(
        spark,
        target
    )

    merge_condition = (
        f"target.{merge_key} = source.{merge_key}"
    )

    (
        delta_table.alias("target")
        .merge(
            source_df.alias("source"),
            merge_condition
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
'''
def load_reference_keys(
    spark,
    entity: str,
    current_valid_df: DataFrame
) -> DataFrame:

    primary_key_columns = PRIMARY_KEYS[entity]

    if isinstance(primary_key_columns, str):
        primary_key_columns = [primary_key_columns]

    silver_path = SILVER_ROOT / entity

    if DeltaTable.isDeltaTable(
        spark,
        str(silver_path)
    ):
        return (
            spark.read
            .format("delta")
            .load(str(silver_path))
            .select(*primary_key_columns)
            .distinct()
        )

    return (
        current_valid_df
        .select(*primary_key_columns)
        .distinct()
    )

'''
def load_reference_keys(
    spark,
    entity: str,
    current_valid_df: DataFrame
) -> DataFrame:
    """
    Load all currently accepted parent keys from Silver.

    If the Silver table does not exist yet, use the current
    validated records.
    """

    primary_key = PRIMARY_KEYS[entity]
    silver_path = SILVER_ROOT / entity

    if DeltaTable.isDeltaTable(
        spark,
        str(silver_path)
    ):
        return (
            spark.read
            .format("delta")
            .load(str(silver_path))
            .select(primary_key)
            .distinct()
        )

    return (
        current_valid_df
        .select(primary_key)
        .distinct()
    )
'''

def process_entity(
    spark,
    entity: str,
    reference_data: dict[str, DataFrame]
) -> dict:
    """Transform, validate, deduplicate and write one entity."""

    print("\n" + "=" * 65)
    print(f"PROCESSING ENTITY: {entity.upper()}")
    print("=" * 65)

    bronze_df = read_bronze_entity(
        spark,
        entity
    )

    input_count = bronze_df.count()

    # Step 1: Bronze to Silver transformation and validation.
    valid_df, invalid_df = transform_bronze_to_silver(
        bronze_df,
        entity,
        reference_data
    )

    # Step 2: Duplicate Primary Key detection.
    unique_df, duplicate_df = split_duplicate_primary_keys(
        valid_df,
        entity
    )

    # Step 3: Add duplicates to the quarantine records.
    quarantine_df = invalid_df.unionByName(
        duplicate_df,
        allowMissingColumns=True
    )

    # Step 4: Count records before writing.
    valid_count = unique_df.count()
    invalid_count = invalid_df.count()
    duplicate_count = duplicate_df.count()
    quarantine_count = quarantine_df.count()

    # Step 5: Reconciliation.
    accounted_count = (
        valid_count
        + invalid_count
        + duplicate_count
    )

    if input_count != accounted_count:
        raise RuntimeError(
            f"Reconciliation failed for {entity}: "
            f"input={input_count}, "
            f"valid={valid_count}, "
            f"invalid={invalid_count}, "
            f"duplicates={duplicate_count}"
        )

    # Step 6: Write valid records to Silver.
    if valid_count > 0:
        merge_into_delta(
            spark,
            unique_df,
            SILVER_ROOT / entity,
            PRIMARY_KEYS[entity]
        )

    # Step 7: Write invalid and duplicate records to Quarantine.
    if quarantine_count > 0:
        quarantine_df = create_quarantine_id(
            quarantine_df,
            entity
        )

        quarantine_df = quarantine_df.withColumn(
            "_quarantined_at",
            F.current_timestamp()
        )

        merge_into_delta(
            spark,
            quarantine_df,
            QUARANTINE_ROOT / entity,
            "_quarantine_id"
        )

    print(f"Input Records       : {input_count}")
    print(f"Valid Records       : {valid_count}")
    print(f"Invalid Records     : {invalid_count}")
    print(f"Duplicate Records   : {duplicate_count}")
    print(f"Quarantine Records  : {quarantine_count}")
    print(f"Reconciliation      : PASS")

    return {
        "entity": entity,
        "input": input_count,
        "valid": valid_count,
        "invalid": invalid_count,
        "duplicates": duplicate_count,
        "quarantine": quarantine_count
    }


def process_incremental_entity(
    spark,
    entity: str,
    batch_id: str,
    reference_data: dict[str, DataFrame]
) -> dict:
    """Process one Bronze batch incrementally into Silver."""

    print("\n" + "=" * 65)
    print(f"INCREMENTAL PROCESSING: {entity.upper()}")
    print(f"BATCH ID: {batch_id}")
    print("=" * 65)

    # Step 1: Read only the requested Bronze batch.
    bronze_df = read_bronze_entity(
        spark,
        entity,
        batch_id
    )

    input_count = bronze_df.count()

    if input_count == 0:
        raise RuntimeError(
            f"No records found for {entity}, batch {batch_id}"
        )

    # Step 2: Transform and validate.
    valid_df, invalid_df = transform_bronze_to_silver(
        bronze_df,
        entity,
        reference_data
    )

    # Step 3: Separate duplicate primary keys.
    unique_df, duplicate_df = split_duplicate_primary_keys(
        valid_df,
        entity
    )

    primary_key_columns = PRIMARY_KEYS[entity]

    if isinstance(primary_key_columns, str):
        primary_key_columns = [primary_key_columns]

    # Step 4: Compare incoming records with existing Silver records.
    silver_path = SILVER_ROOT / entity

    if DeltaTable.isDeltaTable(spark, str(silver_path)):

        existing_df = (
            spark.read
            .format("delta")
            .load(str(silver_path))
        )

        if "_record_hash" not in existing_df.columns:
            raise RuntimeError(
                f"_record_hash missing in Silver table: {entity}"
            )

        existing_keys = (
            existing_df
            .select(
                *primary_key_columns,
                F.col("_record_hash").alias(
                    "_existing_record_hash"
                ),
                F.lit(True).alias("_existing_match")
            )
            .alias("existing")
        )

        incoming = unique_df.alias("incoming")

        joined_df = incoming.join(
            existing_keys,
            on=primary_key_columns,
            how="left"
        )

        # New primary keys.
        new_df = (
            joined_df
            .filter(F.col("_existing_match").isNull())
            .select("incoming.*")
        )

        # Existing primary keys with changed business data.
        changed_df = (
            joined_df
            .filter(
                F.col("_existing_match").isNotNull()
                & (
                    ~F.col("incoming._record_hash").eqNullSafe(
                        F.col("_existing_record_hash")
                    )
                )
            )
            .select("incoming.*")
        )

        # Existing primary keys with identical business data.
        unchanged_df = (
            joined_df
            .filter(
                F.col("_existing_match").isNotNull()
                & F.col("incoming._record_hash").eqNullSafe(
                    F.col("_existing_record_hash")
                )
            )
            .select("incoming.*")
        )

    else:
        # If Silver does not exist, every valid unique record is new.
        new_df = unique_df
        changed_df = unique_df.limit(0)
        unchanged_df = unique_df.limit(0)

    # Step 5: Calculate INSERT, UPDATE and SKIP counts.
    insert_count = new_df.count()
    update_count = changed_df.count()
    skip_count = unchanged_df.count()

    valid_count = (
        insert_count
        + update_count
        + skip_count
    )

    invalid_count = invalid_df.count()
    duplicate_count = duplicate_df.count()

    # Step 6: Combine new and changed records for MERGE.
    upsert_df = new_df.unionByName(
        changed_df,
        allowMissingColumns=True
    )

    if insert_count + update_count > 0:
        merge_into_delta(
            spark,
            upsert_df,
            silver_path,
            primary_key_columns
        )

    # Step 7: Quarantine invalid and duplicate records.
    quarantine_df = invalid_df.unionByName(
        duplicate_df,
        allowMissingColumns=True
    )

    quarantine_count = quarantine_df.count()

    if quarantine_count > 0:

        quarantine_df = create_quarantine_id(
            quarantine_df,
            entity
        )

        quarantine_df = quarantine_df.withColumn(
            "_quarantined_at",
            F.current_timestamp()
        )

        merge_into_delta(
            spark,
            quarantine_df,
            QUARANTINE_ROOT / entity,
            "_quarantine_id"
        )

    # Step 8: Reconciliation.
    accounted_count = (
        insert_count
        + update_count
        + skip_count
        + invalid_count
        + duplicate_count
    )

    if input_count != accounted_count:
        raise RuntimeError(
            f"Incremental reconciliation failed for {entity}: "
            f"input={input_count}, "
            f"inserted={insert_count}, "
            f"updated={update_count}, "
            f"skipped={skip_count}, "
            f"invalid={invalid_count}, "
            f"duplicates={duplicate_count}"
        )

    print(f"Input Records       : {input_count}")
    print(f"Inserted Records    : {insert_count}")
    print(f"Updated Records     : {update_count}")
    print(f"Skipped Records     : {skip_count}")
    print(f"Invalid Records     : {invalid_count}")
    print(f"Duplicate Records   : {duplicate_count}")
    print(f"Quarantine Records  : {quarantine_count}")
    print("Reconciliation      : PASS")

    return {
        "entity": entity,
        "batch_id": batch_id,
        "input": input_count,
        "inserted": insert_count,
        "updated": update_count,
        "skipped": skip_count,
        "invalid": invalid_count,
        "duplicates": duplicate_count,
        "quarantine": quarantine_count
    }


def run_silver_batch_ingestion(
    entity: str,
    batch_id: str
) -> dict:
    """Run incremental Silver ingestion for one entity and batch."""

    if entity not in ENTITY_ORDER:
        raise ValueError(
            f"Unknown entity: {entity}"
        )

    spark = create_spark_session()

    try:
        reference_data = {}

        # Load accepted parent keys for foreign-key validation.
        dependencies = ENTITY_DEPENDENCIES.get(
            entity,
            []
        )

        for dependency in dependencies:

            dependency_path = SILVER_ROOT / dependency

            if not DeltaTable.isDeltaTable(
                spark,
                str(dependency_path)
            ):
                raise RuntimeError(
                    f"Parent Silver table not found: {dependency}"
                )

            dependency_keys = PRIMARY_KEYS[dependency]

            if isinstance(dependency_keys, str):
                dependency_keys = [dependency_keys]

            reference_data[dependency] = (
                spark.read
                .format("delta")
                .load(str(dependency_path))
                .select(*dependency_keys)
                .distinct()
            )

        result = process_incremental_entity(
            spark,
            entity,
            batch_id,
            reference_data
        )

        print("\nINCREMENTAL SILVER INGESTION COMPLETED")

        return result

    finally:
        spark.stop()



def run_silver_ingestion() -> None:
    """Run the complete Bronze-to-Silver ingestion pipeline."""

    spark = create_spark_session()

    results = []

    # Holds accepted Silver primary keys for FK validation.
    reference_data = {}

    try:
        for entity in ENTITY_ORDER:

            dependencies = ENTITY_DEPENDENCIES.get(
                entity,
                []
            )

            missing_dependencies = [
                dependency
                for dependency in dependencies
                if dependency not in reference_data
            ]

            if missing_dependencies:
                raise RuntimeError(
                    f"Missing parent references for {entity}: "
                    f"{missing_dependencies}"
                )

            entity_reference_data = {
                dependency: reference_data[dependency]
                for dependency in dependencies
            }

            result = process_entity(
                spark,
                entity,
                entity_reference_data
            )

            results.append(result)

            # Load accepted parent keys for subsequent entities.
            reference_data[entity] = load_reference_keys(
                spark,
                entity,
                read_current_silver_or_valid(
                    spark,
                    entity
                )
            )

        print("\n" + "=" * 65)
        print("SILVER INGESTION SUMMARY")
        print("=" * 65)

        total_input = sum(row["input"] for row in results)
        total_valid = sum(row["valid"] for row in results)
        total_invalid = sum(row["invalid"] for row in results)
        total_duplicates = sum(row["duplicates"] for row in results)

        print(f"Total Input Records     : {total_input}")
        print(f"Total Valid Records     : {total_valid}")
        print(f"Total Invalid Records   : {total_invalid}")
        print(f"Total Duplicate Records : {total_duplicates}")

        print(
            "Overall Reconciliation : "
            + (
                "PASS"
                if total_input == (
                    total_valid
                    + total_invalid
                    + total_duplicates
                )
                else "FAIL"
            )
        )

        print("\nSILVER INGESTION COMPLETED")

    finally:
        spark.stop()


def read_current_silver_or_valid(
    spark,
    entity: str
) -> DataFrame:
    """
    Read the Silver table after processing.
    If no Silver table exists, return an empty DataFrame
    with the current Bronze schema as a fallback.
    """

    silver_path = SILVER_ROOT / entity

    if DeltaTable.isDeltaTable(
        spark,
        str(silver_path)
    ):
        return (
            spark.read
            .format("delta")
            .load(str(silver_path))
        )

    # This case occurs when an entity has no valid records
    # and no previous Silver table.
    bronze_df = read_bronze_entity(
        spark,
        entity
    )

    return bronze_df.limit(0)


if __name__ == "__main__":
    run_silver_ingestion()
