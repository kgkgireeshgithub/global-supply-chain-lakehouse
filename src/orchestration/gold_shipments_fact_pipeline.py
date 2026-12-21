from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.ingestion.bronze_ingestion import create_spark_session
from config.gold_schemas import FACT_SHIPMENT_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_SHIPMENTS_PATH = PROJECT_ROOT / "data" / "silver" / "shipments"
DEFAULT_FACT_SHIPMENTS_PATH = PROJECT_ROOT / "data" / "gold" / "fact_shipments"


def run_gold_shipments_fact_pipeline(
    spark: SparkSession | None = None,
    shipments_path: str | Path = DEFAULT_SHIPMENTS_PATH,
    target_path: str | Path = DEFAULT_FACT_SHIPMENTS_PATH,
) -> dict:

    owns_spark = spark is None

    if owns_spark:
        spark = create_spark_session()

    shipments_path = str(Path(shipments_path).resolve())
    target_path = str(Path(target_path).resolve())

    try:
        print("=" * 70)
        print("GOLD FACT SHIPMENTS PIPELINE")
        print("=" * 70)

        if not DeltaTable.isDeltaTable(spark, shipments_path):
            raise ValueError(
                f"Silver Shipments Delta table not found: {shipments_path}"
            )

        shipments_df = (
            spark.read.format("delta")
            .load(shipments_path)
            .select(
                "shipment_id",
                "order_id",
                "warehouse_id",
                "shipment_date",
                "expected_delivery_date",
                "actual_delivery_date",
                "shipment_status",
                "carrier_name",
                "tracking_number",
                F.col("_batch_id").alias("source_batch_id"),
                F.col("_source_file").alias("source_file"),
                F.col("_record_hash").alias("source_record_hash"),
                F.col("_ingested_at").alias("source_ingested_at"),
            )
        )

        source_count = shipments_df.count()

        if source_count == 0:
            raise ValueError("Silver shipments contains no records.")

        invalid_count = (
            shipments_df
            .filter(
                F.col("shipment_id").isNull()
                | F.col("order_id").isNull()
                | F.col("warehouse_id").isNull()
                | F.col("shipment_date").isNull()
                | F.col("expected_delivery_date").isNull()
                | F.col("shipment_status").isNull()
                | F.col("carrier_name").isNull()
                | F.col("tracking_number").isNull()
            )
            .count()
        )

        if invalid_count:
            raise ValueError(
                f"Invalid shipment records found: {invalid_count}"
            )

        duplicate_count = (
            shipments_df
            .groupBy("shipment_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        if duplicate_count:
            raise ValueError(
                f"Duplicate shipment_id values found: {duplicate_count}"
            )

        fact_df = (
            shipments_df
            .withColumn(
                "shipment_date_key",
                F.date_format("shipment_date", "yyyyMMdd").cast("int"),
            )
            .withColumn(
                "expected_delivery_date_key",
                F.date_format(
                    "expected_delivery_date", "yyyyMMdd"
                ).cast("int"),
            )
            .withColumn(
                "actual_delivery_date_key",
                F.date_format(
                    "actual_delivery_date", "yyyyMMdd"
                ).cast("int"),
            )
            .withColumn(
                "delivery_days",
                F.when(
                    F.col("actual_delivery_date").isNotNull(),
                    F.datediff(
                        "actual_delivery_date", "shipment_date"
                    ),
                ).otherwise(F.lit(None).cast("int")),
            )
            .withColumn(
                "delivery_delay_days",
                F.when(
                    F.col("actual_delivery_date").isNotNull(),
                    F.datediff(
                        "actual_delivery_date",
                        "expected_delivery_date",
                    ),
                ).otherwise(F.lit(None).cast("int")),
            )
            .withColumn(
                "is_delivered_on_time",
                F.when(
                    F.col("actual_delivery_date").isNotNull(),
                    F.col("delivery_delay_days") <= 0,
                ).otherwise(F.lit(None).cast("boolean")),
            )
            .withColumn(
                "is_delivered_late",
                F.when(
                    F.col("actual_delivery_date").isNotNull(),
                    F.col("delivery_delay_days") > 0,
                ).otherwise(F.lit(None).cast("boolean")),
            )
        )

        fact_df = fact_df.select(
            *[field.name for field in FACT_SHIPMENT_SCHEMA.fields]
        )

        output_count = fact_df.count()

        if source_count != output_count:
            raise ValueError(
                f"Shipment reconciliation failed. "
                f"Source={source_count}, Output={output_count}"
            )

        (
            fact_df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(target_path)
        )

        print("GOLD FACT SHIPMENTS COMPLETED")

        return {
            "status": "SUCCESS",
            "source_shipments": source_count,
            "fact_shipment_records": output_count,
            "target_path": target_path,
            "grain": "One row per shipment_id",
        }

    finally:
        if owns_spark:
            spark.stop()
