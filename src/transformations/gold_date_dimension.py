from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.gold_schemas import DATE_DIMENSION_SCHEMA


def build_date_dimension(
    spark: SparkSession,
    start_date: str,
    end_date: str,
) -> DataFrame:
    """
    Build a continuous Type 0 calendar dimension.

    Fiscal calendar:
        April to March.
        Fiscal year is identified by its ending year.

    Example:
        2025-04-01 belongs to FY2026.
    """

    if not isinstance(start_date, str) or not start_date.strip():
        raise ValueError("start_date must be a non-empty YYYY-MM-DD string")

    if not isinstance(end_date, str) or not end_date.strip():
        raise ValueError("end_date must be a non-empty YYYY-MM-DD string")

    try:
        start = date.fromisoformat(start_date)
        end = date.fromisoformat(end_date)
    except ValueError as exc:
        raise ValueError("Dates must use valid YYYY-MM-DD format") from exc

    if start > end:
        raise ValueError("start_date cannot be greater than end_date")

    # Generate every calendar date, including both boundaries.
    dates_df = (
        spark.range(1)
        .select(
            F.explode(
                F.sequence(
                    F.to_date(F.lit(start_date)),
                    F.to_date(F.lit(end_date)),
                    F.expr("INTERVAL 1 DAY"),
                )
            ).alias("full_date")
        )
    )

    # Calendar attributes.
    df = (
        dates_df
        .withColumn(
            "date_key",
            F.date_format("full_date", "yyyyMMdd").cast("integer"),
        )
        .withColumn(
            "calendar_year",
            F.year("full_date"),
        )
        .withColumn(
            "calendar_quarter",
            F.quarter("full_date"),
        )
        .withColumn(
            "month_number",
            F.month("full_date"),
        )
        .withColumn(
            "month_name",
            F.date_format("full_date", "MMMM"),
        )
        .withColumn(
            "week_of_year",
            F.weekofyear("full_date"),
        )
        .withColumn(
            "day_of_month",
            F.dayofmonth("full_date"),
        )
        .withColumn(
            "day_of_year",
            F.dayofyear("full_date"),
        )
        # Spark dayofweek: Sunday=1, Monday=2, ..., Saturday=7.
        # Convert to ISO numbering: Monday=1, Sunday=7.
        .withColumn(
            "day_of_week",
            (
                (F.dayofweek("full_date") + F.lit(5)) % F.lit(7)
                + F.lit(1)
            ).cast("integer"),
        )
        .withColumn(
            "day_name",
            F.date_format("full_date", "EEEE"),
        )
        .withColumn(
            "is_weekend",
            F.dayofweek("full_date").isin(1, 7),
        )
    )

    # April-March fiscal calendar.
    df = (
        df
        .withColumn(
            "fiscal_year",
            F.when(
                F.month("full_date") >= 4,
                F.year("full_date") + 1,
            ).otherwise(F.year("full_date")),
        )
        .withColumn(
            "fiscal_month_number",
            (
                (F.month("full_date") - F.lit(4) + F.lit(12))
                % F.lit(12)
                + F.lit(1)
            ).cast("integer"),
        )
        .withColumn(
            "fiscal_quarter",
            (
                F.floor(
                    (
                        F.col("fiscal_month_number") - F.lit(1)
                    ) / F.lit(3)
                ) + F.lit(1)
            ).cast("integer"),
        )
    )

    # Enforce the canonical schema and column order.
    return df.select(
        *[
            F.col(field.name).cast(field.dataType)
            for field in DATE_DIMENSION_SCHEMA.fields
        ]
    )