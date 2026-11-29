from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType,
    LongType,
    IntegerType,
    DoubleType,
    DateType,
    StructType,
    StructField,
)

from processing.schemas import (
    VIDEO_BASIC_SCHEMA,
    VIDEO_STATISTICS_SCHEMA,
)
from utils.spark_session import get_spark


PROJECT_DIR = Path(__file__).resolve().parent.parent
BRONZE_DIR = PROJECT_DIR / "data" / "bronze"

BASIC_SOURCE = "video_features_basic_1k.csv"
STATS_SOURCE = "video_features_statistic_1k.csv"

BASIC_SILVER_DIR = PROJECT_DIR / "data" / "silver" / "videos_basic"
STATS_SILVER_DIR = PROJECT_DIR / "data" / "silver" / "videos_statistics"


def read_raw_csv(spark, file_path, target_schema):
    """Read all CSV columns as strings before applying explicit types."""

    raw_schema = StructType([
        StructField(field.name, StringType(), True)
        for field in target_schema.fields
    ])

    return (
        spark.read
        .option("header", True)
        .option("encoding", "UTF-8")
        .option("mode", "FAILFAST")
        .schema(raw_schema)
        .csv(str(file_path))
    )


def cast_columns(raw_df, target_schema):
    """Cast raw string columns according to the target schema."""

    raw_columns = [
        F.col(field.name).alias(f"raw_{field.name}")
        for field in target_schema.fields
    ]

    df = raw_df.select(*raw_columns)

    for field in target_schema.fields:
        column = field.name
        raw_column = F.col(f"raw_{column}")
        data_type = field.dataType

        if isinstance(data_type, StringType):
            df = df.withColumn(column, raw_column)

        elif isinstance(data_type, LongType):
            df = df.withColumn(
                column,
                F.expr(f"try_cast(`raw_{column}` AS BIGINT)")
            )

        elif isinstance(data_type, IntegerType):
            numeric_value = f"try_cast(`raw_{column}` AS DOUBLE)"

            df = df.withColumn(
                column,
                F.expr(
                    f"""
                    CASE
                        WHEN {numeric_value} IS NOT NULL
                        AND {numeric_value} = FLOOR({numeric_value})
                        THEN try_cast({numeric_value} AS INT)
                        ELSE NULL
                    END
                    """
                )
            )

        elif isinstance(data_type, DoubleType):
            df = df.withColumn(
                column,
                F.expr(f"try_cast(`raw_{column}` AS DOUBLE)")
            )

        elif isinstance(data_type, DateType):
            df = df.withColumn(
                column,
                F.expr(f"try_to_date(`raw_{column}`, 'yyyy-MM-dd')")
            )

        else:
            raise TypeError(
                f"Unsupported data type for {column}: {data_type}"
            )

    return df


def validate_video_data(df, target_schema, dataset_name):
    """Validate IDs, duplicates, and type conversion results."""

    print(f"\n{dataset_name.upper()} VALIDATION:")

    total_rows = df.count()

    null_ids = df.filter(
        F.col("video_id").isNull()
    ).count()

    distinct_ids = df.select(
        "video_id"
    ).distinct().count()

    duplicate_count = total_rows - distinct_ids

    print(f"Total rows: {total_rows:,}")
    print(f"Distinct video IDs: {distinct_ids:,}")
    print(f"Null video IDs: {null_ids:,}")
    print(f"Duplicate video IDs: {duplicate_count:,}")

    # Check failed conversions for non-string columns.
    conversion_expressions = []

    for field in target_schema.fields:
        if isinstance(field.dataType, StringType):
            continue

        column = field.name

        failed_conversion = (
            F.col(column).isNull()
            & F.col(f"raw_{column}").isNotNull()
            & (F.trim(F.col(f"raw_{column}")) != "")
        )

        conversion_expressions.append(
            F.sum(
                F.when(failed_conversion, 1).otherwise(0)
            ).alias(column)
        )

    if conversion_expressions:
        conversion_results = (
            df.agg(*conversion_expressions)
            .first()
            .asDict()
        )

        print("\nNumeric/date conversion failures:")

        for column, count in conversion_results.items():
            print(f"{column}: {count or 0:,}")

        failed_columns = {
            column: count
            for column, count in conversion_results.items()
            if count and count > 0
        }
    else:
        failed_columns = {}

    # Basic integrity checks.
    if null_ids > 0:
        raise ValueError(
            f"{dataset_name}: Found null video IDs."
        )

    if duplicate_count > 0:
        raise ValueError(
            f"{dataset_name}: Found duplicate video IDs."
        )

    if failed_columns:
        raise ValueError(
            f"{dataset_name}: Conversion failures: {failed_columns}"
        )

    print(f"\nAll {dataset_name} checks passed.")

    return total_rows


def process_video_dataset(
    spark,
    source_file,
    target_schema,
    output_dir,
    dataset_name,
):
    """Read, cast, validate, and save one video dataset."""

    print(f"\nPROCESSING {dataset_name.upper()}:")

    source_path = BRONZE_DIR / source_file

    raw_df = read_raw_csv(
        spark,
        source_path,
        target_schema,
    )

    print("Raw data loaded.")

    df = cast_columns(
        raw_df,
        target_schema,
    )

    total_rows = validate_video_data(
        df,
        target_schema,
        dataset_name,
    )

    # Remove temporary raw columns before saving.
    silver_df = df.select([
        field.name for field in target_schema.fields
    ])

    print("\nFinal schema:")
    silver_df.printSchema()

    print("\nSample rows:")
    silver_df.show(5, truncate=False)

    print(f"\nSaving {dataset_name}...")

    (
        silver_df.write
        .mode("overwrite")
        .parquet(str(output_dir))
    )

    print(f"Saved to: {output_dir}")
    print(f"Saved rows: {total_rows:,}")

    return total_rows


def main():
    spark = get_spark("KuaiRand-Silver-Videos")

    try:
        print("\nSTARTING VIDEO PROCESSING")

        basic_rows = process_video_dataset(
            spark=spark,
            source_file=BASIC_SOURCE,
            target_schema=VIDEO_BASIC_SCHEMA,
            output_dir=BASIC_SILVER_DIR,
            dataset_name="videos_basic",
        )

        stats_rows = process_video_dataset(
            spark=spark,
            source_file=STATS_SOURCE,
            target_schema=VIDEO_STATISTICS_SCHEMA,
            output_dir=STATS_SILVER_DIR,
            dataset_name="videos_statistics",
        )

        print("\nVIDEO PROCESSING SUMMARY")
        print(f"Basic video rows: {basic_rows:,}")
        print(f"Video statistics rows: {stats_rows:,}")

        if basic_rows != stats_rows:
            raise ValueError(
                "Basic videos and statistics have different row counts."
            )

        print("\nVideo processing completed successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()