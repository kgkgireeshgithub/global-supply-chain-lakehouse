import os
from pyspark.sql import SparkSession

host = os.environ["MSSQL_HOST"]
password = os.environ["MSSQL_PASSWORD"]

spark = (
    SparkSession.builder
    .appName("MSSQL-JDBC-Connection-Test")
    .config(
        "spark.jars",
        "drivers/mssql-jdbc-13.6.3.jre11.jar"
    )
    .getOrCreate()
)

url = (
    f"jdbc:sqlserver://{host}:1433;"
    "databaseName=GlobalSupplyChainDW;"
    "encrypt=true;"
    "trustServerCertificate=true;"
)

try:
    df = (
        spark.read.format("jdbc")
        .option("url", url)
        .option("query", "SELECT @@SERVERNAME AS ServerName, DB_NAME() AS DatabaseName")
        .option("user", "gsc_etl_user")
        .option("password", password)
        .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
        .load()
    )

    df.show(truncate=False)
    print("MSSQL JDBC CONNECTION SUCCESS")

finally:
    spark.stop()
