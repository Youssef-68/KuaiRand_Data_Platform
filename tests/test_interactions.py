from datetime import date

import pytest

from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    IntegerType,
    StringType,
    DateType,
)

from processing.interactions import validate_interactions


ACTION_COLUMNS = [
    "is_click",
    "is_like",
    "is_follow",
    "is_comment",
    "is_forward",
    "is_hate",
    "long_view",
    "is_profile_enter",
    "is_rand",
]


INTERACTION_SCHEMA = StructType([
    StructField("user_id", LongType(), True),
    StructField("video_id", LongType(), True),
    StructField("date", StringType(), True),
    StructField("event_date", DateType(), True),
    StructField("hourmin", IntegerType(), True),
    StructField("time_ms", LongType(), True),
    *[
        StructField(column, IntegerType(), True)
        for column in ACTION_COLUMNS
    ],
    StructField("expected_is_rand", IntegerType(), True),
])


def create_interactions(spark, records):
    default = {
        "user_id": 100,
        "video_id": 200,
        "date": "20220422",
        "event_date": date(2022, 4, 22),
        "hourmin": 1200,
        "time_ms": 1000,
        "expected_is_rand": 1,
    }

    for column in ACTION_COLUMNS:
        default[column] = 0

    rows = []

    for record in records:
        row = default.copy()
        row.update(record)
        rows.append(tuple(
            row[field.name]
            for field in INTERACTION_SCHEMA.fields
        ))

    return spark.createDataFrame(rows, INTERACTION_SCHEMA)


def test_validate_interactions_success(spark):
    df = create_interactions(spark, [
        {"is_rand": 1, "expected_is_rand": 1}
    ])

    validate_interactions(df)


def test_validate_interactions_invalid_action(spark):
    df = create_interactions(spark, [
        {"is_like": 2}
    ])

    with pytest.raises(ValueError, match="invalid action values"):
        validate_interactions(df)


def test_validate_interactions_missing_required_field(spark):
    df = create_interactions(spark, [
        {"user_id": None}
    ])

    with pytest.raises(ValueError, match="invalid required fields"):
        validate_interactions(df)


def test_validate_interactions_source_mismatch(spark):
    df = create_interactions(spark, [
        {"is_rand": 0, "expected_is_rand": 1}
    ])

    with pytest.raises(ValueError, match="source flag mismatches"):
        validate_interactions(df)
