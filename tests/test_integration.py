import pytest

from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
)

from processing.integration import (
    validate_unique_key,
    build_video_dimension,
    build_integrated_dataset,
)


def make_df(spark, columns, rows):
    schema = StructType([
        StructField(name, data_type, nullable=True)
        for name, data_type in columns
    ])
    return spark.createDataFrame(rows, schema)


# --------------------------------------------------
# validate_unique_key
# --------------------------------------------------

def test_validate_unique_key_success(spark):
    df = make_df(
        spark,
        [("user_id", IntegerType())],
        [(1,), (2,), (3,)],
    )

    assert validate_unique_key(df, "user_id", "test_users") == 3


def test_validate_unique_key_null(spark):
    df = make_df(
        spark,
        [("user_id", IntegerType())],
        [(1,), (None,)],
    )

    with pytest.raises(ValueError, match="null user_id"):
        validate_unique_key(df, "user_id", "test_users")


def test_validate_unique_key_duplicate(spark):
    df = make_df(
        spark,
        [("user_id", IntegerType())],
        [(1,), (2,), (1,)],
    )

    with pytest.raises(ValueError, match="duplicate user_id"):
        validate_unique_key(df, "user_id", "test_users")


# --------------------------------------------------
# build_video_dimension
# --------------------------------------------------

def test_build_video_dimension_success(spark):
    videos_basic = make_df(
        spark,
        [
            ("video_id", IntegerType()),
            ("category", StringType()),
        ],
        [
            (101, "music"),
            (102, "sports"),
        ],
    )

    videos_stats = make_df(
        spark,
        [
            ("video_id", IntegerType()),
            ("view_count", IntegerType()),
        ],
        [
            (101, 500),
            (102, 800),
        ],
    )

    result = build_video_dimension(videos_basic, videos_stats)

    assert result.count() == 2
    assert set(result.columns) == {
        "video_id",
        "category",
        "view_count",
    }

    assert result.filter("video_id = 101").first()["view_count"] == 500


def test_build_video_dimension_different_row_counts(spark):
    videos_basic = make_df(
        spark,
        [("video_id", IntegerType())],
        [(101,), (102,)],
    )

    videos_stats = make_df(
        spark,
        [("video_id", IntegerType())],
        [(101,)],
    )

    with pytest.raises(ValueError, match="different row counts"):
        build_video_dimension(videos_basic, videos_stats)


def test_build_video_dimension_mismatched_ids(spark):
    videos_basic = make_df(
        spark,
        [("video_id", IntegerType())],
        [(101,), (102,)],
    )

    videos_stats = make_df(
        spark,
        [("video_id", IntegerType())],
        [(101,), (103,)],
    )

    with pytest.raises(ValueError, match="row count changed"):
        build_video_dimension(videos_basic, videos_stats)


# --------------------------------------------------
# build_integrated_dataset
# --------------------------------------------------

def test_build_integrated_dataset_success(spark):
    interactions = make_df(
        spark,
        [
            ("user_id", IntegerType()),
            ("video_id", IntegerType()),
            ("play_time", IntegerType()),
        ],
        [
            (1, 101, 30),
            (2, 102, 45),
        ],
    )

    users = make_df(
        spark,
        [
            ("user_id", IntegerType()),
            ("age", IntegerType()),
        ],
        [
            (1, 22),
            (2, 25),
        ],
    )

    video_dimension = make_df(
        spark,
        [
            ("video_id", IntegerType()),
            ("category", StringType()),
        ],
        [
            (101, "music"),
            (102, "sports"),
        ],
    )

    result = build_integrated_dataset(
        interactions,
        users,
        video_dimension,
    )

    assert result.count() == 2

    assert result.columns == [
        "user_id",
        "video_id",
        "play_time",
        "age",
        "video_category",
    ]

    first_row = result.filter("user_id = 1").first()

    assert first_row["age"] == 22
    assert first_row["video_category"] == "music"


def test_build_integrated_dataset_preserves_unmatched_interactions(spark):
    interactions = make_df(
        spark,
        [
            ("user_id", IntegerType()),
            ("video_id", IntegerType()),
            ("play_time", IntegerType()),
        ],
        [
            (1, 101, 30),
            (999, 102, 45),
            (2, 999, 60),
        ],
    )

    users = make_df(
        spark,
        [
            ("user_id", IntegerType()),
            ("age", IntegerType()),
        ],
        [
            (1, 22),
            (2, 25),
        ],
    )

    video_dimension = make_df(
        spark,
        [
            ("video_id", IntegerType()),
            ("category", StringType()),
        ],
        [
            (101, "music"),
            (102, "sports"),
        ],
    )

    result = build_integrated_dataset(
        interactions,
        users,
        video_dimension,
    )

    rows = result.collect()

    assert len(rows) == 3

    unmatched_user = result.filter("user_id = 999").first()
    assert unmatched_user["play_time"] == 45
    assert unmatched_user["age"] is None
    assert unmatched_user["video_category"] == "sports"

    unmatched_video = result.filter(
        "user_id = 2"
    ).first()

    assert unmatched_video["play_time"] == 60
    assert unmatched_video["age"] == 25
    assert unmatched_video["video_category"] is None
