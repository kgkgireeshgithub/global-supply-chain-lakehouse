
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_ROOT = PROJECT_ROOT / "data" / "raw"
BRONZE_ROOT = PROJECT_ROOT / "data" / "bronze"

ENTITY_CONFIG = {
    "customers": "crm/customers",
    "suppliers": "erp/suppliers",
    "products": "erp/products",
    "warehouses": "wms/warehouses",
    "orders": "erp/orders",
    "order_items": "erp/order_items",
    "shipments": "wms/shipments",
    "shipment_events": "logistics/shipment_events",
    "invoices": "erp/invoices",
    "payments": "erp/payments",
}


def create_spark_session():

    builder = (
        SparkSession.builder
        .appName("GlobalSupplyChain-BronzeIngestion")
        .master("local[2]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    return spark

'''
def read_source_data(spark, entity_name, source_folder):
    source_path = RAW_ROOT / source_folder
    file_pattern = str(source_path / "batch_*.csv")
'''

def read_source_data(
    spark,
    entity_name,
    source_folder,
    batch_id=None,

):
    source_path = RAW_ROOT / source_folder

    if batch_id:
        source_file = source_path / f"{batch_id}.csv"

        if not source_file.exists():
            raise FileNotFoundError(
                f"Source batch not found: {source_file}"
            )

        file_pattern = str(source_file)

    else:
        file_pattern = str(source_path / "batch_*.csv")

    df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "PERMISSIVE")
        .load(file_pattern)
    )

    raw_columns = df.columns

    if not raw_columns:
        raise ValueError(
            f"No columns found for entity: {entity_name}"
        )

    # Capture source-file and ingestion metadata.
    df = (
        df
        .withColumn("_source_file", F.input_file_name())
        .withColumn(
            "_batch_id",
            F.regexp_extract(
                F.input_file_name(),
                r"(batch_\d+)\.csv",
                1,
            ),
        )
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_ingestion_date", F.current_date())
        .withColumn(
            "_record_hash",
            F.sha2(
                F.to_json(
                    F.struct(*[F.col(c) for c in raw_columns])
                ),
                256,
            ),
        )
    )

    # Preserve exact duplicate source records.
    # The occurrence number distinguishes identical rows in the same file.
    duplicate_window = (
        Window
        .partitionBy("_source_file", "_record_hash")
        .orderBy(*[F.col(c).asc_nulls_first() for c in raw_columns])
    )

    df = df.withColumn(
        "_duplicate_occurrence",
        F.row_number().over(duplicate_window),
    )

    return df


def write_to_bronze(df, entity_name):
    target_path = BRONZE_ROOT / entity_name
    target_path_string = str(target_path)

    if DeltaTable.isDeltaTable(df.sparkSession, target_path_string):
        delta_table = DeltaTable.forPath(
            df.sparkSession,
            target_path_string,
        )

        (
            delta_table.alias("target")
            .merge(
                df.alias("source"),
                """
                target._source_file = source._source_file
                AND target._record_hash = source._record_hash
                AND target._duplicate_occurrence =
                    source._duplicate_occurrence
                """,
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        operation = "MERGE"

    else:
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .save(target_path_string)
        )

        operation = "INITIAL WRITE"

    return operation, target_path_string


#def ingest_entity(spark, entity_name, source_folder):
def ingest_entity(
    spark,
    entity_name,
    source_folder,
    batch_id=None
):
    print(f"\nProcessing entity: {entity_name}")

    df = read_source_data(
        spark,
        entity_name,
        source_folder,
          batch_id=batch_id,
    )

    source_count = df.count()

    operation, target_path = write_to_bronze(
        df,
        entity_name,
    )

    bronze_df = spark.read.format("delta").load(target_path)
    bronze_count = bronze_df.count()

    print(f"Operation       : {operation}")
    print(f"Source rows     : {source_count}")
    print(f"Bronze rows     : {bronze_count}")
    print(f"Delta location  : {target_path}")

    return {
        "entity": entity_name,
        "source_rows": source_count,
        "bronze_rows": bronze_count,
        "operation": operation,
        "status": "SUCCESS",
    }


def run_bronze_ingestion():
    spark = create_spark_session()
    results = []

    try:
        for entity_name, source_folder in ENTITY_CONFIG.items():
            result = ingest_entity(
                spark,
                entity_name,
                source_folder,
            )
            results.append(result)

        print("\n========== BRONZE INGESTION SUMMARY ==========")

        for result in results:
            print(
                f"{result['entity']:<22} "
                f"Source: {result['source_rows']:<6} "
                f"Bronze: {result['bronze_rows']:<6} "
                f"{result['status']}"
            )

        print("==============================================")

    finally:
        spark.stop()

def run_bronze_batch_ingestion(entity_name, batch_id):
    if entity_name not in ENTITY_CONFIG:
        raise ValueError(
            f"Unsupported entity: {entity_name}"
        )

    spark = create_spark_session()

    try:
        source_folder = ENTITY_CONFIG[entity_name]

        print("\n========== INCREMENTAL BRONZE INGESTION ==========")
        print(f"Entity          : {entity_name}")
        print(f"Batch           : {batch_id}")

        result = ingest_entity(
            spark,
            entity_name,
            source_folder,
            batch_id=batch_id,
        )

        print("\n========== BATCH INGESTION SUMMARY ==========")
        print(f"Entity          : {result['entity']}")
        print(f"Source rows     : {result['source_rows']}")
        print(f"Bronze rows     : {result['bronze_rows']}")
        print(f"Operation       : {result['operation']}")
        print(f"Status          : {result['status']}")

        return result

    finally:
        spark.stop()
