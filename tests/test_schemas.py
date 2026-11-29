from pyspark.sql.types import (
    LongType,
    IntegerType,
    DoubleType,
    DateType,
    StringType,
)

from processing.schemas import (
    INTERACTIONS_SCHEMA,
    USER_SCHEMA,
    VIDEO_BASIC_SCHEMA,
    VIDEO_STATISTICS_SCHEMA,
    VIDEO_STATISTICS_COLUMNS,
)


def test_interactions_schema():
    fields = {
        field.name: field.dataType
        for field in INTERACTIONS_SCHEMA.fields
    }

    assert len(fields) == 19
    assert fields["user_id"] == LongType()
    assert fields["video_id"] == LongType()
    assert fields["date"] == StringType()
    assert fields["is_rand"] == IntegerType()


def test_user_schema():
    fields = {
        field.name: field.dataType
        for field in USER_SCHEMA.fields
    }

    assert len(fields) == 31
    assert fields["user_id"] == LongType()
    assert fields["is_live_streamer"] == IntegerType()
    assert fields["user_active_degree"] == StringType()

    for i in range(18):
        assert fields[f"onehot_feat{i}"] == DoubleType()


def test_video_basic_schema():
    fields = {
        field.name: field.dataType
        for field in VIDEO_BASIC_SCHEMA.fields
    }

    assert len(fields) == 12
    assert fields["video_id"] == LongType()
    assert fields["author_id"] == LongType()
    assert fields["upload_dt"] == DateType()
    assert fields["video_duration"] == DoubleType()


def test_video_statistics_schema():
    fields = {
        field.name: field.dataType
        for field in VIDEO_STATISTICS_SCHEMA.fields
    }

    assert len(fields) == 52
    assert fields["video_id"] == LongType()
    assert fields["counts"] == LongType()

    for column in VIDEO_STATISTICS_COLUMNS:
        assert column in fields
        assert fields[column] == DoubleType()
