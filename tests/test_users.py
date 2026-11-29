import pytest

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    IntegerType,
    DoubleType,
)

from processing.schemas import USER_SCHEMA
from processing.users import cast_user_columns, validate_users


def create_raw_users(spark, records):
    schema = StructType([
        StructField(field.name, StringType(), True)
        for field in USER_SCHEMA.fields
    ])

    rows = []

    for record in records:
        values = []

        for field in USER_SCHEMA.fields:
            default = (
                "high"
                if isinstance(field.dataType, StringType)
                else "1"
            )
            values.append(record.get(field.name, default))

        rows.append(tuple(values))

    return spark.createDataFrame(rows, schema)


def create_validation_df(raw_df):
    df = raw_df

    numeric_fields = [
        field
        for field in USER_SCHEMA.fields
        if not isinstance(field.dataType, StringType)
    ]

    for field in numeric_fields:
        df = df.withColumnRenamed(
            field.name,
            f"raw_{field.name}"
        )

    for field in numeric_fields:
        column = field.name

        if isinstance(field.dataType, LongType):
            sql_type = "BIGINT"
        elif isinstance(field.dataType, IntegerType):
            sql_type = "INT"
        elif isinstance(field.dataType, DoubleType):
            sql_type = "DOUBLE"
        else:
            continue

        df = df.withColumn(
            column,
            F.expr(f"try_cast(`raw_{column}` AS {sql_type})")
        )

    return df


def test_cast_user_columns(spark):
    raw_df = create_raw_users(spark, [
        {"user_id": "100", "follow_user_num": "25"}
    ])

    result = cast_user_columns(raw_df)

    assert isinstance(result.schema["user_id"].dataType, LongType)
    assert isinstance(
        result.schema["follow_user_num"].dataType,
        IntegerType
    )
    assert result.first()["user_id"] == 100


def test_cast_user_columns_invalid_numeric(spark):
    raw_df = create_raw_users(spark, [
        {"user_id": "invalid"}
    ])

    result = cast_user_columns(raw_df)

    assert result.first()["user_id"] is None


def test_validate_users_success(spark):
    raw_df = create_raw_users(spark, [
        {"user_id": "100"},
        {"user_id": "200"},
    ])

    df = create_validation_df(raw_df)

    validate_users(df, raw_df)


def test_validate_users_null_id(spark):
    raw_df = create_raw_users(spark, [
        {"user_id": None}
    ])

    df = create_validation_df(raw_df)

    with pytest.raises(ValueError, match="null user IDs"):
        validate_users(df, raw_df)


def test_validate_users_duplicate_id(spark):
    raw_df = create_raw_users(spark, [
        {"user_id": "100"},
        {"user_id": "100"},
    ])

    df = create_validation_df(raw_df)

    with pytest.raises(ValueError, match="duplicate user IDs"):
        validate_users(df, raw_df)


def test_validate_users_conversion_failure(spark):
    raw_df = create_raw_users(spark, [
        {"user_id": "100", "follow_user_num": "invalid"}
    ])

    df = create_validation_df(raw_df)

    with pytest.raises(ValueError, match="Numeric conversion failures"):
        validate_users(df, raw_df)
