
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DecimalType,
    DateType,
    TimestampType,
    BooleanType,
)


# All source fields are initially nullable.
# Data quality rules will identify invalid or missing values
# before records are accepted into Silver tables.

SILVER_SCHEMAS = {

    "customers": StructType([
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
    ]),

    "suppliers": StructType([
        StructField("supplier_id", StringType(), True),
        StructField("supplier_name", StringType(), True),
        StructField("country", StringType(), True),
        StructField("contact_email", StringType(), True),
        StructField("supplier_status", StringType(), True),
        StructField("onboarded_date", DateType(), True),
    ]),

    "products": StructType([
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("supplier_id", StringType(), True),
        StructField("unit_cost", DecimalType(18, 2), True),
        StructField("unit_price", DecimalType(18, 2), True),
        StructField("currency_code", StringType(), True),
        StructField("is_active", BooleanType(), True),
        StructField("launch_date", DateType(), True),
    ]),

    "warehouses": StructType([
        StructField("warehouse_id", StringType(), True),
        StructField("warehouse_name", StringType(), True),
        StructField("country", StringType(), True),
        StructField("city", StringType(), True),
        StructField("warehouse_status", StringType(), True),
    ]),

    "orders": StructType([
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_date", DateType(), True),
        StructField("order_status", StringType(), True),
        StructField("currency_code", StringType(), True),
        StructField("sales_channel", StringType(), True),
    ]),

    "order_items": StructType([
        StructField("order_item_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DecimalType(18, 2), True),
        StructField("discount_amount", DecimalType(18, 2), True),
    ]),

    "shipments": StructType([
        StructField("shipment_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("warehouse_id", StringType(), True),
        StructField("shipment_date", DateType(), True),
        StructField("expected_delivery_date", DateType(), True),
        StructField("actual_delivery_date", DateType(), True),
        StructField("shipment_status", StringType(), True),
        StructField("carrier_name", StringType(), True),
        StructField("tracking_number", StringType(), True),
    ]),

    "shipment_events": StructType([
        StructField("event_id", StringType(), True),
        StructField("shipment_id", StringType(), True),
        StructField("source_event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_time", TimestampType(), True),
        StructField("event_location", StringType(), True),
        StructField("event_description", StringType(), True),
    ]),

    "invoices": StructType([
        StructField("invoice_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("invoice_date", DateType(), True),
        StructField("due_date", DateType(), True),
        StructField("invoice_amount", DecimalType(18, 2), True),
        StructField("currency_code", StringType(), True),
        StructField("invoice_status", StringType(), True),
    ]),

    "payments": StructType([
        StructField("payment_id", StringType(), True),
        StructField("invoice_id", StringType(), True),
        StructField("payment_date", DateType(), True),
        StructField("payment_amount", DecimalType(18, 2), True),
        StructField("payment_method", StringType(), True),
        StructField("payment_status", StringType(), True),
        StructField("transaction_reference", StringType(), True),
    ]),
}


# Primary keys for Silver deduplication and validation.
PRIMARY_KEYS = {
    "customers": ["customer_id"],
    "suppliers": ["supplier_id"],
    "products": ["product_id"],
    "warehouses": ["warehouse_id"],
    "orders": ["order_id"],
    "order_items": ["order_item_id"],
    "shipments": ["shipment_id"],
    "shipment_events": ["event_id"],
    "invoices": ["invoice_id"],
    "payments": ["payment_id"],
}
