from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    IntegerType,
    DateType,
    DecimalType,
    BooleanType,
    TimestampType,
)
from pyspark.sql.types import IntegerType


CUSTOMER_DIMENSION_SCHEMA = StructType([
    StructField("customer_sk", LongType(), True),
    StructField("customer_id", StringType(), True),

    StructField("customer_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("country", StringType(), True),
    StructField("city", StringType(), True),
    StructField("customer_segment", StringType(), True),
    StructField("registration_date", DateType(), True),
    StructField("credit_limit", DecimalType(18, 2), True),
    StructField("is_active", BooleanType(), True),

    StructField("effective_start_date", TimestampType(), True),
    StructField("effective_end_date", TimestampType(), True),
    StructField("is_current", BooleanType(), True),

    StructField("source_batch_id", StringType(), True),
    StructField("source_file", StringType(), True),
    StructField("source_record_hash", StringType(), True),
    StructField("source_ingested_at", TimestampType(), True),
])

PRODUCT_DIMENSION_SCHEMA = StructType([
    StructField("product_sk", LongType(), True),
    StructField("product_id", StringType(), True),

    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("supplier_id", StringType(), True),
    StructField("unit_cost", DecimalType(18, 2), True),
    StructField("unit_price", DecimalType(18, 2), True),
    StructField("currency_code", StringType(), True),
    StructField("is_active", BooleanType(), True),
    StructField("launch_date", DateType(), True),

    StructField("effective_start_date", TimestampType(), True),
    StructField("effective_end_date", TimestampType(), True),
    StructField("is_current", BooleanType(), True),

    StructField("source_batch_id", StringType(), True),
    StructField("source_file", StringType(), True),
    StructField("source_record_hash", StringType(), True),
    StructField("source_ingested_at", TimestampType(), True),
])

DATE_DIMENSION_SCHEMA = StructType([
    StructField("date_key", IntegerType(), False),
    StructField("full_date", DateType(), False),

    StructField("calendar_year", IntegerType(), False),
    StructField("calendar_quarter", IntegerType(), False),

    StructField("month_number", IntegerType(), False),
    StructField("month_name", StringType(), False),

    StructField("week_of_year", IntegerType(), False),
    StructField("day_of_month", IntegerType(), False),
    StructField("day_of_year", IntegerType(), False),

    StructField("day_of_week", IntegerType(), False),
    StructField("day_name", StringType(), False),
    StructField("is_weekend", BooleanType(), False),

    StructField("fiscal_year", IntegerType(), False),
    StructField("fiscal_quarter", IntegerType(), False),
    StructField("fiscal_month_number", IntegerType(), False),
])

# Fact Sales: Grain = One row per order_item_id
FACT_SALES_SCHEMA = StructType([
    # Business identifiers and dimension keys
    StructField("order_item_id", StringType(), False),
    StructField("order_id", StringType(), False),
    StructField("customer_sk", LongType(), False),
    StructField("product_sk", LongType(), False),
    StructField("date_key", IntegerType(), False),

    # Business identifiers
    StructField("customer_id", StringType(), False),
    StructField("product_id", StringType(), False),

    # Sales measures
    StructField("quantity", IntegerType(), False),
    StructField("unit_price", DecimalType(18, 2), False),
    StructField("gross_amount", DecimalType(18, 2), False),
    StructField("discount_amount", DecimalType(18, 2), False),
    StructField("net_amount", DecimalType(18, 2), False),

    # Transaction context
    StructField("currency_code", StringType(), False),
    StructField("order_status", StringType(), False),
    StructField("sales_channel", StringType(), True),

    # Dimension key assignment transparency
    StructField(
        "dimension_key_assignment_method",
        StringType(),
        False,
    ),

    # Source lineage
    StructField("source_batch_id", StringType(), True),
    StructField("source_file", StringType(), True),
    StructField("source_record_hash", StringType(), True),
    StructField("source_ingested_at", TimestampType(), True),
])

# Fact Shipments: Grain = One row per shipment_id
FACT_SHIPMENT_SCHEMA = StructType([
    # Business identifiers
    StructField("shipment_id", StringType(), False),
    StructField("order_id", StringType(), False),
    StructField("warehouse_id", StringType(), False),

    # Shipment dates
    StructField("shipment_date_key", IntegerType(), False),
    StructField("expected_delivery_date_key", IntegerType(), False),
    StructField("actual_delivery_date_key", IntegerType(), True),

    StructField("shipment_date", DateType(), False),
    StructField("expected_delivery_date", DateType(), False),
    StructField("actual_delivery_date", DateType(), True),

    # Shipment context
    StructField("shipment_status", StringType(), False),
    StructField("carrier_name", StringType(), False),
    StructField("tracking_number", StringType(), False),

    # Delivery performance measures
    StructField("delivery_days", IntegerType(), True),
    StructField("delivery_delay_days", IntegerType(), True),
    StructField("is_delivered_on_time", BooleanType(), True),
    StructField("is_delivered_late", BooleanType(), True),

    # Source lineage
    StructField("source_batch_id", StringType(), True),
    StructField("source_file", StringType(), True),
    StructField("source_record_hash", StringType(), True),
    StructField("source_ingested_at", TimestampType(), True),
])