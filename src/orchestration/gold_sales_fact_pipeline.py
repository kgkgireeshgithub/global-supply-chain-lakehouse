
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.ingestion.bronze_ingestion import create_spark_session
from src.transformations.gold_date_dimension import build_date_dimension

from config.gold_schemas import FACT_SALES_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_ORDERS_PATH = PROJECT_ROOT / "data" / "silver" / "orders"
DEFAULT_ORDER_ITEMS_PATH = PROJECT_ROOT / "data" / "silver" / "order_items"

DEFAULT_CUSTOMER_DIMENSION_PATH = (
    PROJECT_ROOT / "data" / "gold" / "dim_customer_v2"
)

DEFAULT_PRODUCT_DIMENSION_PATH = (
    PROJECT_ROOT / "data" / "gold" / "dim_product"
)

DEFAULT_DATE_DIMENSION_PATH = (
    PROJECT_ROOT / "data" / "gold" / "dim_date"
)

DEFAULT_FACT_SALES_PATH = (
    PROJECT_ROOT / "data" / "gold" / "fact_sales"
)


def run_gold_sales_fact_pipeline(
    spark: SparkSession | None = None,
    orders_path: str | Path = DEFAULT_ORDERS_PATH,
    order_items_path: str | Path = DEFAULT_ORDER_ITEMS_PATH,
    customer_dimension_path: str | Path = DEFAULT_CUSTOMER_DIMENSION_PATH,
    product_dimension_path: str | Path = DEFAULT_PRODUCT_DIMENSION_PATH,
    date_dimension_path: str | Path = DEFAULT_DATE_DIMENSION_PATH,
    target_path: str | Path = DEFAULT_FACT_SALES_PATH,
) -> dict:
    """
    Build Gold Fact Sales.

    Grain:
        One row per order_item_id.

    Dimension assignment:
        Current SCD2 dimension versions at fact build time.

    Measures:
        gross_amount = quantity * unit_price
        net_amount = gross_amount - discount_amount
    """

    owns_spark = spark is None

    if owns_spark:
        spark = create_spark_session()

    orders_path = str(Path(orders_path).resolve())
    order_items_path = str(Path(order_items_path).resolve())
    customer_dimension_path = str(
        Path(customer_dimension_path).resolve()
    )
    product_dimension_path = str(
        Path(product_dimension_path).resolve()
    )
    date_dimension_path = str(Path(date_dimension_path).resolve())
    target_path = str(Path(target_path).resolve())

    try:
        print("=" * 70)
        print("GOLD SALES FACT PIPELINE")
        print("=" * 70)

        # 1. Validate required Delta tables.
        required_paths = {
            "Silver Orders": orders_path,
            "Silver Order Items": order_items_path,
            "Customer Dimension": customer_dimension_path,
            "Product Dimension": product_dimension_path,
        }

        for table_name, path in required_paths.items():
            if not DeltaTable.isDeltaTable(spark, path):
                raise ValueError(
                    f"{table_name} Delta table not found: {path}"
                )

        # 2. Read Silver source tables.
        orders_df = (
            spark.read.format("delta")
            .load(orders_path)
            .select(
                "order_id",
                "customer_id",
                "order_date",
                "order_status",
                "currency_code",
                "sales_channel",
            )
        )

        order_items_df = (
            spark.read.format("delta")
            .load(order_items_path)
            .select(
                "order_item_id",
                "order_id",
                "product_id",
                "quantity",
                "unit_price",
                "discount_amount",
                F.col("_batch_id").alias("source_batch_id"),
                F.col("_source_file").alias("source_file"),
                F.col("_record_hash").alias("source_record_hash"),
                F.col("_ingested_at").alias("source_ingested_at"),
            )
        )

        # 3. Read current Customer and Product dimension versions.
        customers_df = (
            spark.read.format("delta")
            .load(customer_dimension_path)
            .filter(F.col("is_current") == True)
            .select(
                "customer_id",
                "customer_sk",
            )
        )

        products_df = (
            spark.read.format("delta")
            .load(product_dimension_path)
            .filter(F.col("is_current") == True)
            .select(
                "product_id",
                "product_sk",
            )
        )

        # 4. Validate source data.
        source_count = order_items_df.count()

        if source_count == 0:
            raise ValueError(
                "Silver order_items contains no records."
            )

        invalid_source_count = (
            order_items_df
            .filter(
                F.col("order_item_id").isNull()
                | F.col("order_id").isNull()
                | F.col("product_id").isNull()
                | F.col("quantity").isNull()
                | (F.col("quantity") <= 0)
                | F.col("unit_price").isNull()
                | (F.col("unit_price") < 0)
            )
            .count()
        )

        if invalid_source_count:
            raise ValueError(
                f"Invalid order item records found: "
                f"{invalid_source_count}"
            )

        duplicate_count = (
            order_items_df
            .groupBy("order_item_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        if duplicate_count:
            raise ValueError(
                f"Duplicate order_item_id values found: "
                f"{duplicate_count}"
            )

        # 5. Join order items to order headers.
        sales_df = (
            order_items_df.alias("oi")
            .join(
                orders_df.alias("o"),
                F.col("oi.order_id") == F.col("o.order_id"),
                "inner",
            )
            .select(
                F.col("oi.order_item_id"),
                F.col("oi.order_id"),
                F.col("o.customer_id"),
                F.col("oi.product_id"),
                F.col("o.order_date"),
                F.col("o.order_status"),
                F.col("o.currency_code"),
                F.col("o.sales_channel"),
                F.col("oi.quantity"),
                F.col("oi.unit_price"),
                F.coalesce(
                    F.col("oi.discount_amount"),
                    F.lit(0).cast("decimal(18,2)"),
                ).alias("discount_amount"),
                F.col("oi.source_batch_id"),
                F.col("oi.source_file"),
                F.col("oi.source_record_hash"),
                F.col("oi.source_ingested_at"),
            )
        )

        # 6. Assign current Customer and Product surrogate keys.
        sales_df = (
            sales_df
            .join(
                customers_df,
                on="customer_id",
                how="inner",
            )
            .join(
                products_df,
                on="product_id",
                how="inner",
            )
        )

        # 7. Calculate sales measures.
        sales_df = (
            sales_df
            .withColumn(
                "gross_amount",
                (
                    F.col("quantity").cast("decimal(18,2)")
                    * F.col("unit_price")
                ).cast("decimal(18,2)"),
            )
            .withColumn(
                "net_amount",
                (
                    F.col("gross_amount")
                    - F.col("discount_amount")
                ).cast("decimal(18,2)"),
            )
            .withColumn(
                "dimension_key_assignment_method",
                F.lit("CURRENT_VERSION_AT_BUILD"),
            )
        )

        # 8. Build and persist the Date dimension.
        date_bounds = sales_df.agg(
            F.min("order_date").alias("min_date"),
            F.max("order_date").alias("max_date"),
        ).first()

        if date_bounds["min_date"] is None:
            raise ValueError(
                "No valid order dates found."
            )

        date_dimension_df = build_date_dimension(
            spark=spark,
            start_date=date_bounds["min_date"].isoformat(),
            end_date=date_bounds["max_date"].isoformat(),
        )

        (
            date_dimension_df.write
            .format("delta")
            .mode("overwrite")
            .save(date_dimension_path)
        )

        dates_df = (
            spark.read.format("delta")
            .load(date_dimension_path)
            .select(
                "full_date",
                "date_key",
            )
        )

        # 9. Assign date keys.
        sales_df = (
            sales_df
            .join(
                dates_df,
                sales_df["order_date"] == dates_df["full_date"],
                "inner",
            )
            .drop("full_date", "order_date")
        )

        # 10. Enforce the canonical Gold schema.
        fact_sales_df = sales_df.select(
            *[
                F.col(field.name).cast(field.dataType)
                for field in FACT_SALES_SCHEMA.fields
            ]
        )

        # 11. Validate dimension key assignments.
        invalid_keys = fact_sales_df.filter(
            F.col("customer_sk").isNull()
            | F.col("product_sk").isNull()
            | F.col("date_key").isNull()
        ).count()

        if invalid_keys:
            raise ValueError(
                f"Missing dimension keys in fact records: "
                f"{invalid_keys}"
            )

        output_count = fact_sales_df.count()

        if output_count != source_count:
            raise ValueError(
                "Fact row count does not match Silver order item count. "
                f"Source={source_count}, Fact={output_count}. "
                "Check missing order headers or dimension records."
            )

        # 12. Write Gold Fact Sales as Delta.
        (
            fact_sales_df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(target_path)
        )

        # 13. Final validation.
        stored_df = (
            spark.read.format("delta")
            .load(target_path)
        )

        stored_count = stored_df.count()

        if stored_count != source_count:
            raise RuntimeError(
                "Fact Sales post-write count validation failed."
            )

        result = {
            "status": "SUCCESS",
            "source_order_items": source_count,
            "fact_sales_records": stored_count,
            "target_path": target_path,
            "date_dimension_path": date_dimension_path,
            "grain": "One row per order_item_id",
            "dimension_assignment": "CURRENT_VERSION_AT_BUILD",
        }

        print("=" * 70)
        print("GOLD SALES FACT COMPLETED")
        print(result)
        print("=" * 70)

        return result

    finally:
        if owns_spark:
            spark.stop()
