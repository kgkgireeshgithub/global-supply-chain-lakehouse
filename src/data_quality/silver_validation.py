from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from config.silver_schemas import SILVER_SCHEMAS

from config.silver_rules import (
    REQUIRED_COLUMNS,
    ALLOWED_VALUES,
    NUMERIC_RULES,
    DATE_RULES,
    FOREIGN_KEYS,
)


def validate_required_columns(
    df: DataFrame,
    entity: str
) -> DataFrame:

    conditions = [
        F.col(column).isNull()
        for column in REQUIRED_COLUMNS[entity]
    ]

    invalid_condition = reduce(
        lambda a, b: a | b,
        conditions
    )

    return df.filter(invalid_condition)


def validate_numeric_rules(
    df: DataFrame,
    entity: str
) -> DataFrame:

    rules = NUMERIC_RULES.get(entity, {})
    invalid_condition = F.lit(False)

    for column, constraints in rules.items():

        if "min" in constraints:
            invalid_condition = (
                invalid_condition |
                (
                    F.col(column).isNotNull() &
                    (F.col(column) < constraints["min"])
                )
            )

    return df.filter(invalid_condition)


def validate_date_rules(
    df: DataFrame,
    entity: str
) -> DataFrame:

    rules = DATE_RULES.get(entity, [])
    invalid_condition = F.lit(False)

    for later_date, earlier_date in rules:

        invalid_condition = (
            invalid_condition |
            (
                F.col(later_date).isNotNull() &
                F.col(earlier_date).isNotNull() &
                (F.col(later_date) < F.col(earlier_date))
            )
        )

    return df.filter(invalid_condition)


def validate_allowed_values(
    df: DataFrame
) -> DataFrame:

    invalid_condition = F.lit(False)

    for column, allowed_values in ALLOWED_VALUES.items():

        if column in df.columns:
            invalid_condition = (
                invalid_condition |
                (
                    F.col(column).isNotNull() &
                    (~F.col(column).isin(allowed_values))
                )
            )

    return df.filter(invalid_condition)


def validate_foreign_keys(
    df: DataFrame,
    entity: str,
    reference_data: dict[str, DataFrame]
) -> DataFrame:
    """
    Identify records containing invalid foreign keys.

    Uses distributed LEFT ANTI joins.
    No driver-side collect() operation.
    """

    relationships = FOREIGN_KEYS.get(entity, {})

    invalid_records = []

    for source_column, reference in relationships.items():

        reference_entity, reference_column = reference

        if reference_entity not in reference_data:
            raise ValueError(
                f"Missing reference data: {reference_entity}"
            )

        parent_df = (
            reference_data[reference_entity]
            .select(reference_column)
            .filter(F.col(reference_column).isNotNull())
            .dropDuplicates()
        )

        child_df = df.filter(
            F.col(source_column).isNotNull()
        )

        invalid_df = (
            child_df
            .join(
                parent_df,
                child_df[source_column] == parent_df[reference_column],
                "left_anti"
            )
            .withColumn(
                "_quarantine_reason",
                F.lit(f"INVALID_FOREIGN_KEY:{source_column}")
            )
        )

        invalid_records.append(invalid_df)

    if not invalid_records:
        return (
            df.limit(0)
            .withColumn(
                "_quarantine_reason",
                F.lit(None).cast("string")
            )
        )

    result = invalid_records[0]

    for invalid_df in invalid_records[1:]:
        result = result.unionByName(invalid_df)

    return result.dropDuplicates()


def validate_and_split_records(
    df: DataFrame,
    entity: str,
    reference_data: dict[str, DataFrame]
) -> tuple[DataFrame, DataFrame]:
    """
    Apply all configured Silver data-quality rules.

    Returns:
        valid_df: Records that pass every applicable check.
        invalid_df: Records that fail one or more checks,
                    with all failure reasons in
                    _quarantine_reasons.

    Each input record is returned in exactly one output DataFrame.
    """

    if entity not in REQUIRED_COLUMNS:
        raise ValueError(f"Unknown entity: {entity}")

    working_df = df.drop("_quarantine_reasons")

    # Check that configured rule columns exist.
    required_rule_columns = set(REQUIRED_COLUMNS.get(entity, []))

    for column in NUMERIC_RULES.get(entity, {}):
        required_rule_columns.add(column)

    for later_date, earlier_date in DATE_RULES.get(entity, []):
        required_rule_columns.add(later_date)
        required_rule_columns.add(earlier_date)

    for column in ALLOWED_VALUES:
        if column in working_df.columns:
            required_rule_columns.add(column)

    for source_column in FOREIGN_KEYS.get(entity, {}):
        required_rule_columns.add(source_column)

    missing_columns = (
        required_rule_columns - set(working_df.columns)
    )

    if missing_columns:
        raise ValueError(
            f"{entity}: Missing columns required for validation: "
            f"{sorted(missing_columns)}"
        )

    reason_expressions = []
    # Detect data type conversion failures
    if "_cast_failure_columns" in working_df.columns:
        for field in SILVER_SCHEMAS[entity].fields:
            reason_expressions.append(
                F.when(
                    F.array_contains(
                        F.col("_cast_failure_columns"),
                        field.name
                    ),
                    F.lit(f"CAST_FAILURE:{field.name}")
                )
            )

    # 1. Required field validation
    for column in REQUIRED_COLUMNS.get(entity, []):

        reason_expressions.append(
            F.when(
                F.col(column).isNull(),
                F.lit(f"MISSING_REQUIRED_FIELD:{column}")
            )
        )

    # 2. Numeric validation
    for column, constraints in NUMERIC_RULES.get(entity, {}).items():

        if "min" in constraints:

            minimum = constraints["min"]

            reason_expressions.append(
                F.when(
                    F.col(column).isNotNull() &
                    (F.col(column) < F.lit(minimum)),
                    F.lit(f"NUMERIC_MIN_VIOLATION:{column}")
                )
            )

    # 3. Date relationship validation
    for later_date, earlier_date in DATE_RULES.get(entity, []):

        reason_expressions.append(
            F.when(
                F.col(later_date).isNotNull() &
                F.col(earlier_date).isNotNull() &
                (F.col(later_date) < F.col(earlier_date)),
                F.lit(
                    f"DATE_ORDER_VIOLATION:"
                    f"{later_date}_BEFORE_{earlier_date}"
                )
            )
        )

    # 4. Allowed-value validation
    for column, allowed_values in ALLOWED_VALUES.items():

        if column in working_df.columns:

            reason_expressions.append(
                F.when(
                    F.col(column).isNotNull() &
                    (~F.col(column).isin(allowed_values)),
                    F.lit(f"INVALID_ALLOWED_VALUE:{column}")
                )
            )

    # 5. Foreign-key validation using distributed LEFT JOINs
    temporary_columns = []

    for index, (source_column, reference) in enumerate(
        FOREIGN_KEYS.get(entity, {}).items()
    ):

        reference_entity, reference_column = reference

        if reference_entity not in reference_data:
            raise ValueError(
                f"Missing reference data: {reference_entity}"
            )

        temporary_key = f"__dq_reference_key_{index}"
        temporary_flag = f"__dq_invalid_fk_{index}"

        if temporary_key in working_df.columns:
            raise ValueError(
                f"Temporary column already exists: {temporary_key}"
            )

        if temporary_flag in working_df.columns:
            raise ValueError(
                f"Temporary column already exists: {temporary_flag}"
            )

        parent_df = (
            reference_data[reference_entity]
            .select(
                F.col(reference_column).alias(temporary_key)
            )
            .filter(F.col(temporary_key).isNotNull())
            .dropDuplicates()
        )

        working_df = (
            working_df
            .join(
                parent_df,
                working_df[source_column] == parent_df[temporary_key],
                "left"
            )
            .withColumn(
                temporary_flag,
                F.col(source_column).isNotNull() &
                F.col(temporary_key).isNull()
            )
            .drop(temporary_key)
        )

        temporary_columns.append(temporary_flag)

        reason_expressions.append(
            F.when(
                F.col(temporary_flag),
                F.lit(f"INVALID_FOREIGN_KEY:{source_column}")
            )
        )

    # 6. Combine every failure reason into one column
    working_df = working_df.withColumn(
        "_quarantine_reasons",
        F.concat_ws(
            "|",
            F.array(*reason_expressions)
        )
    )

    # Remove internal validation columns
    '''
    if temporary_columns:
        working_df = working_df.drop(*temporary_columns)

    # 7. Split records without duplicating them
    invalid_df = working_df.filter(
        F.col("_quarantine_reasons") != ""
    )

    valid_df = working_df.filter(
        F.col("_quarantine_reasons") == ""
    ).drop("_quarantine_reasons")

    return valid_df, invalid_df
    '''

    # Remove internal validation columns
    columns_to_drop = temporary_columns.copy()

    if "_cast_failure_columns" in working_df.columns:
        columns_to_drop.append("_cast_failure_columns")

    if columns_to_drop:
        working_df = working_df.drop(*columns_to_drop)

    # 7. Split records without duplicating them
    invalid_df = working_df.filter(
        F.col("_quarantine_reasons") != ""
    )

    valid_df = (
        working_df
        .filter(F.col("_quarantine_reasons") == "")
        .drop("_quarantine_reasons")
    )

    return valid_df, invalid_df
