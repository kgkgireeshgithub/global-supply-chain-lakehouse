
"""
Project: Global Supply Chain & Revenue Intelligence Platform
Module : Spark Environment Validation
Purpose: Validate SparkSession, DataFrame operations,
         schema enforcement, data quality and aggregations.

Execution:
    python scripts/test_spark.py
"""

import logging
import sys
from datetime import date
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    sum as spark_sum,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DateType,
    DecimalType,
    BooleanType,
)


# --------------------------------------------------
# 1. Logging Configuration
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)

logger = logging.getLogger("GlobalSupplyChain")


# --------------------------------------------------
# 2. Spark Session Creation
# --------------------------------------------------

def create_spark_session() -> SparkSession:

    logger.info("Initializing Spark Session")

    spark = (
        SparkSession.builder
        .appName("GlobalSupplyChain_EnvironmentValidation")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    logger.info("Spark Session initialized successfully")
    logger.info("Spark Version: %s", spark.version)

    return spark


# --------------------------------------------------
# 3. Explicit Customer Schema
# --------------------------------------------------

def get_customer_schema() -> StructType:

    return StructType([
        StructField("customer_id", IntegerType(), False),
        StructField("customer_name", StringType(), False),
        StructField("country", StringType(), False),
        StructField("city", StringType(), False),
        StructField("registration_date", DateType(), False),
        StructField("customer_segment", StringType(), False),
        StructField("credit_limit", DecimalType(12, 2), False),
        StructField("is_active", BooleanType(), False),
    ])


# --------------------------------------------------
# 4. Sample Customer Data
# --------------------------------------------------

def get_sample_customer_data():

    return [
        (
            101,
            "Global Retail India",
            "India",
            "Mumbai",
            date(2024, 1, 15),
            "Enterprise",
            Decimal("50000.00"),
            True,
        ),
        (
            102,
            "American Trading Co",
            "USA",
            "New York",
            date(2024, 2, 20),
            "Corporate",
            Decimal("75000.00"),
            True,
        ),
        (
            103,
            "European Logistics GmbH",
            "Germany",
            "Berlin",
            date(2024, 3, 10),
            "Enterprise",
            Decimal("65000.00"),
            True,
        ),
    ]


# --------------------------------------------------
# 5. DataFrame Creation
# --------------------------------------------------

def create_customer_dataframe(spark: SparkSession):

    logger.info("Creating customer DataFrame")

    schema = get_customer_schema()
    data = get_sample_customer_data()

    customer_df = spark.createDataFrame(
        data=data,
        schema=schema,
    )

    logger.info("Customer DataFrame created successfully")

    return customer_df


# --------------------------------------------------
# 6. Basic Data Quality Validation
# --------------------------------------------------

def validate_customer_data(customer_df):

    logger.info("Starting customer data quality checks")

    total_records = customer_df.count()

    duplicate_records = (
        total_records
        - customer_df.select("customer_id").distinct().count()
    )

    null_records = customer_df.filter(
        col("customer_id").isNull()
        | col("customer_name").isNull()
        | col("country").isNull()
        | col("credit_limit").isNull()
    ).count()

    invalid_credit_records = customer_df.filter(
        col("credit_limit") <= 0
    ).count()

    validation_results = {
        "total_records": total_records,
        "duplicate_records": duplicate_records,
        "null_records": null_records,
        "invalid_credit_records": invalid_credit_records,
    }

    logger.info("Data Quality Results: %s", validation_results)

    if duplicate_records > 0:
        raise ValueError("Duplicate customer IDs detected")

    if null_records > 0:
        raise ValueError("Mandatory customer fields contain NULL")

    if invalid_credit_records > 0:
        raise ValueError("Invalid customer credit limits detected")

    logger.info("All customer data quality checks passed")

    return validation_results


# --------------------------------------------------
# 7. Business Aggregation
# --------------------------------------------------

def calculate_customer_metrics(customer_df):

    logger.info("Calculating customer metrics")

    country_metrics = (
        customer_df
        .groupBy("country")
        .agg(
            count("customer_id").alias("total_customers"),
            spark_sum("credit_limit").alias("total_credit_exposure"),
        )
        .orderBy("country")
    )

    return country_metrics


# --------------------------------------------------
# 8. Main Application
# --------------------------------------------------

def main():

    spark = None

    try:

        spark = create_spark_session()

        logger.info("Creating customer dataset")

        customer_df = create_customer_dataframe(spark)

        print("\n========== CUSTOMER DATA ==========")

        customer_df.show(truncate=False)

        print("\n========== CUSTOMER SCHEMA ==========")

        customer_df.printSchema()

        print("\n========== DATA QUALITY VALIDATION ==========")

        validation_results = validate_customer_data(customer_df)

        print("\n========== COUNTRY-WISE METRICS ==========")

        country_metrics = calculate_customer_metrics(customer_df)

        country_metrics.show(truncate=False)

        expected_credit_exposure = Decimal("190000.00")

        actual_credit_exposure = (
            customer_df
            .agg(spark_sum("credit_limit").alias("total"))
            .first()["total"]
        )

        if actual_credit_exposure != expected_credit_exposure:
            raise ValueError("Credit exposure reconciliation failed")

        logger.info(
            "Credit exposure reconciliation successful: %s",
            actual_credit_exposure,
        )

        logger.info("Total customer records: %s",
                    validation_results["total_records"])

        logger.info("Spark application completed successfully")

    except Exception:

        logger.exception("Spark application failed")

        raise

    finally:

        if spark is not None:

            logger.info("Stopping Spark Session")

            spark.stop()

            logger.info("Spark Session stopped")


if __name__ == "__main__":
    main()
