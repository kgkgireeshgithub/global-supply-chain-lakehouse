
import logging
import shutil
from pathlib import Path
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DecimalType
)

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable


# --------------------------------------------------
# Logging Configuration
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("DeltaLakeTest")


# --------------------------------------------------
# Project Paths
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DELTA_PATH = (
    PROJECT_ROOT / "data" / "delta_test" / "customers"
)


# --------------------------------------------------
# Spark Session Configuration
# --------------------------------------------------

def create_spark_session():

    logger.info("Initializing Spark with Delta Lake support")

    builder = (
        SparkSession.builder
        .appName("GlobalSupplyChainDeltaValidation")
        .master("local[2]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    logger.info("Spark Version: %s", spark.version)

    return spark


# --------------------------------------------------
# Customer Schema
# --------------------------------------------------

def get_customer_schema():

    return StructType([
        StructField("customer_id", IntegerType(), False),
        StructField("customer_name", StringType(), False),
        StructField("country", StringType(), False),
        StructField("credit_limit", DecimalType(12, 2), False)
    ])


# --------------------------------------------------
# Create Initial Dataset
# --------------------------------------------------

def create_initial_dataframe(spark):

    schema = get_customer_schema()

    data = [
        (101, "Global Retail India", "India", Decimal("50000.00")),
        (102, "American Trading Co", "USA", Decimal("75000.00")),
        (103, "European Logistics GmbH", "Germany", Decimal("65000.00"))
    ]

    return spark.createDataFrame(data, schema)


# --------------------------------------------------
# Delta Table Validation
# --------------------------------------------------

def validate_delta_table(spark):

    logger.info("Creating initial customer DataFrame")

    initial_df = create_initial_dataframe(spark)

    # Initial Delta write
    logger.info("Writing initial data to Delta table")

    (
        initial_df.write
        .format("delta")
        .mode("overwrite")
        .save(str(DELTA_PATH))
    )

    logger.info("Initial Delta write completed")

    # Read Delta table
    logger.info("Reading Delta table")

    delta_df = (
        spark.read
        .format("delta")
        .load(str(DELTA_PATH))
    )

    delta_df.show(truncate=False)

    print("\n========== DELTA TABLE SCHEMA ==========")
    delta_df.printSchema()

    # Append new record
    new_customer = [
        (104, "Asia Pacific Traders", "Singapore", Decimal("40000.00"))
    ]

    new_df = spark.createDataFrame(
        new_customer,
        get_customer_schema()
    )

    logger.info("Appending new customer record")

    (
        new_df.write
        .format("delta")
        .mode("append")
        .save(str(DELTA_PATH))
    )

    # Validate appended data
    current_df = (
        spark.read
        .format("delta")
        .load(str(DELTA_PATH))
    )

    print("\n========== CURRENT DELTA DATA ==========")
    current_df.show(truncate=False)

    logger.info("Current record count: %s", current_df.count())

    # Schema enforcement test
    print("\n========== SCHEMA ENFORCEMENT TEST ==========")

    incompatible_df = current_df.withColumnRenamed(
        "customer_name",
        "customer_full_name"
    )

    try:

        (
            incompatible_df.write
            .format("delta")
            .mode("append")
            .save(str(DELTA_PATH))
        )

        raise AssertionError(
            "Schema enforcement test failed: incompatible schema was accepted"
        )

    except AssertionError:
        raise

    except Exception as exc:

        logger.info(
            "Schema enforcement working: incompatible schema rejected"
        )

        print("Expected schema rejection:", type(exc).__name__)

    # Delta table history
    print("\n========== DELTA TABLE HISTORY ==========")

    delta_table = DeltaTable.forPath(
        spark,
        str(DELTA_PATH)
    )

    delta_table.history().select(
        "version",
        "operation",
        "operationMetrics"
    ).show(truncate=False)

    # Time Travel: Read version 0
    print("\n========== TIME TRAVEL: VERSION 0 ==========")

    historical_df = (
        spark.read
        .format("delta")
        .option("versionAsOf", 0)
        .load(str(DELTA_PATH))
    )

    historical_df.show(truncate=False)

    logger.info(
        "Historical version 0 record count: %s",
        historical_df.count()
    )

    # Final validation
    assert initial_df.count() == 3
    assert current_df.count() == 4
    assert historical_df.count() == 3

    logger.info("All Delta Lake validations passed")


# --------------------------------------------------
# Main Execution
# --------------------------------------------------

def main():

    spark = None

    try:

        # Clean only this dedicated test table
        if DELTA_PATH.exists():
            shutil.rmtree(DELTA_PATH)

        DELTA_PATH.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        spark = create_spark_session()

        validate_delta_table(spark)

        logger.info("Delta Lake application completed successfully")

    except Exception:

        logger.exception("Delta Lake validation failed")

        raise

    finally:

        if spark is not None:

            logger.info("Stopping Spark Session")

            spark.stop()

            logger.info("Spark Session stopped")


if __name__ == "__main__":
    main()
