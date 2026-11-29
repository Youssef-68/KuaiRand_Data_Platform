import pytest

from pathlib import Path

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    IntegerType,
    DoubleType,
    DateType,
)

from processing.videos import (
    read_raw_csv,
    cast_columns,
    validate_video_data,
    process_video_dataset,
)


def make_schema():
    return StructType([
        StructField("video_id", LongType(), True),
        StructField("video_type", IntegerType(), True),
        StructField("video_duration", DoubleType(), True),
        StructField("upload_dt", DateType(), True),
        StructField("tag", StringType(), True),
    ])


def make_raw_df(spark, records):
    schema = StructType([
        StructField(field.name, StringType(), True)
        for field in make_schema().fields
    ])

    return spark.createDataFrame(records, schema)


def test_cast_columns_success(spark):
    raw_df = make_raw_df(spark, [
        ("100", "720.0", "35.5", "2022-04-22", "music")
    ])

    result = cast_columns(raw_df, make_schema())
    row = result.first()

    assert row["video_id"] == 100
    assert row["video_type"] == 720
    assert row["video_duration"] == 35.5
    assert str(row["upload_dt"]) == "2022-04-22"
    assert row["tag"] == "music"


def test_cast_columns_invalid_integer(spark):
    raw_df = make_raw_df(spark, [
        ("100", "720.5", "35.5", "2022-04-22", "music")
    ])

    result = cast_columns(raw_df, make_schema())

    assert result.first()["video_type"] is None


def test_cast_columns_invalid_date(spark):
    raw_df = make_raw_df(spark, [
        ("100", "720", "35.5", "invalid-date", "music")
    ])

    result = cast_columns(raw_df, make_schema())

    assert result.first()["upload_dt"] is None


def test_validate_video_data_success(spark):
    raw_df = make_raw_df(spark, [
        ("100", "1", "35.5", "2022-04-22", "music"),
        ("200", "2", "40.0", "2022-04-23", "sports"),
    ])

    df = cast_columns(raw_df, make_schema())

    assert validate_video_data(
        df,
        make_schema(),
        "test_videos",
    ) == 2


def test_validate_video_data_null_id(spark):
    raw_df = make_raw_df(spark, [
        (None, "1", "35.5", "2022-04-22", "music")
    ])

    df = cast_columns(raw_df, make_schema())

    with pytest.raises(ValueError, match="null video IDs"):
        validate_video_data(df, make_schema(), "test_videos")


def test_validate_video_data_duplicate_id(spark):
    raw_df = make_raw_df(spark, [
        ("100", "1", "35.5", "2022-04-22", "music"),
        ("100", "2", "40.0", "2022-04-23", "sports"),
    ])

    df = cast_columns(raw_df, make_schema())

    with pytest.raises(ValueError, match="duplicate video IDs"):
        validate_video_data(df, make_schema(), "test_videos")


def test_validate_video_data_conversion_failure(spark):
    raw_df = make_raw_df(spark, [
        ("100", "invalid", "35.5", "2022-04-22", "music")
    ])

    df = cast_columns(raw_df, make_schema())

    with pytest.raises(ValueError, match="Conversion failures"):
        validate_video_data(df, make_schema(), "test_videos")


def test_read_raw_csv(spark, tmp_path):
    file_path = tmp_path / "videos.csv"

    file_path.write_text(
        "video_id,video_type,video_duration,upload_dt,tag\n"
        "100,1,35.5,2022-04-22,music\n",
        encoding="utf-8",
    )

    result = read_raw_csv(spark, file_path, make_schema())

    assert result.count() == 1
    assert isinstance(result.schema["video_id"].dataType, StringType)
    assert result.first()["video_id"] == "100"


def test_process_video_dataset(spark, tmp_path, monkeypatch):
    source_file = "videos.csv"

    file_path = tmp_path / source_file

    file_path.write_text(
        "video_id,video_type,video_duration,upload_dt,tag\n"
        "100,1,35.5,2022-04-22,music\n"
        "200,2,40.0,2022-04-23,sports\n",
        encoding="utf-8",
    )

    monkeypatch.setattr(
        "processing.videos.BRONZE_DIR",
        tmp_path,
    )

    output_dir = tmp_path / "silver" / "videos"

    rows = process_video_dataset(
        spark=spark,
        source_file=source_file,
        target_schema=make_schema(),
        output_dir=output_dir,
        dataset_name="test_videos",
    )

    assert rows == 2
    assert output_dir.exists()

    saved_df = spark.read.parquet(str(output_dir))

    assert saved_df.count() == 2
    assert saved_df.columns == make_schema().fieldNames()
