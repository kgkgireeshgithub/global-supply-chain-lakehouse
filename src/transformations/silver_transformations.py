
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from src.data_quality.silver_validation import validate_and_split_records

from config.silver_schemas import SILVER_SCHEMAS, PRIMARY_KEYS
from config.silver_rules import REQUIRED_COLUMNS


def standardize_strings(df: DataFrame) -> DataFrame:
    """
    Trim whitespace and convert empty strings to NULL
    for all string columns.
    """

    for field in df.schema.fields:
        if field.dataType.simpleString() == "string":
            column_name = field.name

            df = df.withColumn(
                column_name,
                F.when(
                    F.trim(F.col(column_name)) == "",
                    F.lit(None)
                ).otherwise(F.trim(F.col(column_name)))
            )

    return df


def cast_to_silver_schema(
    df: DataFrame,
    entity: str
) -> DataFrame:
    """
    Cast Bronze source columns into the defined Silver schema.
    Invalid casts become NULL and are handled by validation.
    """

    schema = SILVER_SCHEMAS[entity]

    for field in schema.fields:
        column_name = field.name

        if column_name in df.columns:
            df = df.withColumn(
                column_name,
                F.col(column_name).cast(field.dataType)
            )

    return df

'''
def cast_to_silver_schema_with_failures(
    df: DataFrame,
    entity: str
) -> DataFrame:
    """
    Cast Bronze columns into the Silver schema.

    Detect values that were non-null before casting
    but became NULL after casting.

    Failed column names are stored in:
    _cast_failure_columns
    """

    schema = SILVER_SCHEMAS[entity]

    cast_failure_expressions = []

    for field in schema.fields:

        column_name = field.name

        if column_name not in df.columns:
            continue

        original_value = F.col(column_name)

        casted_value = original_value.cast(field.dataType)

        cast_failure_expressions.append(
            F.when(
                original_value.isNotNull() &
                casted_value.isNull(),
                F.lit(column_name)
            )
        )

        df = df.withColumn(
            column_name,
            casted_value
        )

    df = df.withColumn(
        "_cast_failure_columns",
        F.filter(
            F.array(*cast_failure_expressions),
            lambda x: x.isNotNull()
        )
    )

    return df '''
def cast_to_silver_schema_with_failures(
    df: DataFrame,
    entity: str
) -> DataFrame:
    """
    Cast Bronze columns into the Silver schema.

    Detect values that were non-null before casting
    but became NULL after casting.

    Failed column names are stored in:
    _cast_failure_columns
    """

    schema = SILVER_SCHEMAS[entity]

    # Step 1: Detect cast failures BEFORE replacing source columns.
    cast_failure_expressions = []

    for field in schema.fields:

        column_name = field.name

        if column_name not in df.columns:
            continue

        original_value = F.col(column_name)
        casted_value = original_value.cast(field.dataType)

        cast_failure_expressions.append(
            F.when(
                original_value.isNotNull() &
                casted_value.isNull(),
                F.lit(column_name)
            )
        )

    if cast_failure_expressions:
        df = df.withColumn(
            "_cast_failure_columns",
            F.filter(
                F.array(*cast_failure_expressions),
                lambda x: x.isNotNull()
            )
        )
    else:
        df = df.withColumn(
            "_cast_failure_columns",
            F.array().cast("array<string>")
        )

    # Step 2: Cast columns after capturing failures.
    for field in schema.fields:

        column_name = field.name

        if column_name in df.columns:
            df = df.withColumn(
                column_name,
                F.col(column_name).cast(field.dataType)
            )

    return df


def add_quality_metadata(df: DataFrame) -> DataFrame:
    """
    Add Silver processing metadata.
    """

    return (
        df
        .withColumn("_silver_processed_at", F.current_timestamp())
        .withColumn("_silver_processing_date", F.current_date())
    )



def deduplicate_by_primary_key(
    df: DataFrame,
    entity: str
) -> DataFrame:
    """
    Retain the latest record for each valid primary key.
    Use metadata columns as deterministic tie-breakers.
    """

    primary_keys = PRIMARY_KEYS[entity]

    ordering_columns = []

    for column_name in [
        "_ingested_at",
        "_batch_id",
        "_source_file",
        "_record_hash",
    ]:
        if column_name in df.columns:
            ordering_columns.append(
                F.col(column_name).desc_nulls_last()
            )

    if not ordering_columns:
        raise ValueError(
            f"No deterministic ordering columns available for {entity}"
        )

    window_spec = (
        Window
        .partitionBy(*primary_keys)
        .orderBy(*ordering_columns)
    )

    return (
        df
        .withColumn("_dedup_rank", F.row_number().over(window_spec))
        .filter(F.col("_dedup_rank") == 1)
        .drop("_dedup_rank")
    )


def identify_required_field_failures(
    df: DataFrame,
    entity: str
) -> DataFrame:
    """
    Identify records with missing mandatory fields.
    """

    required_columns = REQUIRED_COLUMNS[entity]

    failure_conditions = [
        F.col(column_name).isNull()
        for column_name in required_columns
    ]

    combined_condition = failure_conditions[0]

    for condition in failure_conditions[1:]:
        combined_condition = combined_condition | condition

    return (
        df
        .filter(combined_condition)
        .withColumn(
            "_quarantine_reason",
            F.lit("MISSING_REQUIRED_FIELD")
        )
    )


def split_valid_and_invalid_records(
    df: DataFrame,
    entity: str
) -> tuple[DataFrame, DataFrame]:
    """
    Split records into valid and invalid datasets
    based on mandatory field validation.
    """

    required_columns = REQUIRED_COLUMNS[entity]

    invalid_condition = F.lit(False)

    for column_name in required_columns:
        invalid_condition = (
            invalid_condition | F.col(column_name).isNull()
        )

    valid_df = df.filter(~invalid_condition)

    invalid_df = (
        df
        .filter(invalid_condition)
        .withColumn(
            "_quarantine_reason",
            F.lit("MISSING_REQUIRED_FIELD")
        )
    )

    return valid_df, invalid_df


'''
def transform_bronze_to_silver(
    bronze_df: DataFrame,
    entity: str
) -> tuple[DataFrame, DataFrame]:
    """
    Main transformation entry point.

    Processing order:
    1. Validate entity.
    2. Standardize strings.
    3. Cast data types.
    4. Separate mandatory-field failures.
    5. Deduplicate only valid records.
    6. Add Silver metadata.
    """

    if entity not in SILVER_SCHEMAS:
        raise ValueError(f"Unsupported entity: {entity}")

    df = standardize_strings(bronze_df)

    df = cast_to_silver_schema(df, entity)

    valid_df, invalid_df = split_valid_and_invalid_records(
        df,
        entity
    )

    valid_df = deduplicate_by_primary_key(
        valid_df,
        entity
    )

    valid_df = add_quality_metadata(valid_df)

    return valid_df, invalid_df
'''

def transform_bronze_to_silver(
    bronze_df: DataFrame,
    entity: str,
    reference_data: dict[str, DataFrame] | None = None
) -> tuple[DataFrame, DataFrame]:
    """
    Transform Bronze records into Silver-ready valid and invalid records.

    Processing order:
    1. Validate entity.
    2. Standardize string columns.
    3. Cast columns and capture cast failures.
    4. Apply all configured data quality rules.
    5. Add Silver metadata to valid records.

    Returns:
        valid_df: Records passing all validation rules.
        invalid_df: Records failing one or more validation rules.
    """

    if entity not in SILVER_SCHEMAS:
        raise ValueError(f"Unsupported entity: {entity}")

    if reference_data is None:
        reference_data = {}

    # Step 1: Standardize source values.
    df = standardize_strings(bronze_df)

    # Step 2: Cast values and capture conversion failures.
    df = cast_to_silver_schema_with_failures(df, entity)

    # Step 3: Apply unified data quality validation.
    valid_df, invalid_df = validate_and_split_records(
        df,
        entity,
        reference_data
    )

    # Step 4: Add processing metadata to valid records.
    valid_df = add_quality_metadata(valid_df)

    return valid_df, invalid_df