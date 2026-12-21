import os

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

HOST = os.environ["MSSQL_HOST"]
PASSWORD = os.environ["MSSQL_PASSWORD"]

JDBC_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
JDBC_JAR = "drivers/mssql-jdbc-13.6.3.jre11.jar"

JDBC_URL = (
    f"jdbc:sqlserver://{HOST}:1433;"
    "databaseName=GlobalSupplyChainDW;"
    "encrypt=true;"
    "trustServerCertificate=true;"
)

TABLES = [
    "dim_customer",
    "dim_product",
    "dim_date",
    "fact_sales",
    "fact_shipments"
]

builder = (
    SparkSession.builder
    .appName("Publish-Gold-To-MSSQL")
    .config("spark.jars", JDBC_JAR)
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

try:
    for table in TABLES:
        source_path = f"data/gold/{table}"
        target_table = f"dbo.{table}"

        print(f"\nPublishing {table}...")

        df = spark.read.format("delta").load(source_path)
        source_count = df.count()

        (
            df.write
            .format("jdbc")
            .option("url", JDBC_URL)
            .option("dbtable", target_table)
            .option("user", "gsc_etl_user")
            .option("password", PASSWORD)
            .option("driver", JDBC_DRIVER)
            .option("batchsize", "1000")
            .mode("overwrite")
            .save()
        )

        print(
            f"SUCCESS: {target_table} | "
            f"Rows published: {source_count}"
        )

    print("\nALL GOLD TABLES PUBLISHED SUCCESSFULLY")

finally:
    spark.stop()
