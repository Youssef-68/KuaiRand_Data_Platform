from pathlib import Path
from pyspark.sql import SparkSession, functions as F


PROJECT_DIR = Path(__file__).resolve().parent.parent
BRONZE_DIR = PROJECT_DIR / "data" / "bronze"

LOG_FILES = [
    "log_random_4_22_to_5_08_1k.csv",
    "log_standard_4_08_to_4_21_1k.csv",
    "log_standard_4_22_to_5_08_1k.csv",
]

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

NUMERIC_LOG_COLUMNS = [
    "user_id",
    "video_id",
    "date",
    "hourmin",
    "time_ms",
    "play_time_ms",
    "duration_ms",
    "profile_stay_time",
    "comment_stay_time",
]

def create_spark():
    return (
        SparkSession.builder
        .appName("KuaiRand-Quality-Checks")
        .master("local[2]")
        .getOrCreate()
    )


def read_csv(spark, filename):
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("encoding", "UTF-8")
        .csv(str(BRONZE_DIR / filename))
    )


def check_logs(spark):
    for filename in LOG_FILES:
        print("\n" + "=" * 80)
        print(f"LOG QUALITY CHECK: {filename}")
        print("=" * 80)

        df = read_csv(spark, filename)

        expressions = [F.count("*").alias("row_count")]

        for column in ACTION_COLUMNS:
            value = F.trim(F.col(column))
            expressions.append(
                F.sum(
                    F.when(
                        value.isNull() | (~value.isin("0", "1")),
                        1
                    ).otherwise(0)
                ).alias(f"{column}_invalid_count")
            )

        for column in NUMERIC_LOG_COLUMNS:
            value = F.trim(F.col(column))
            expressions.append(
                F.sum(
                    F.when(
                        value.isNotNull() &
                        (F.expr(f"try_cast(trim(`{column}`) AS DOUBLE)").isNull()),
                        1
                    ).otherwise(0)
                ).alias(f"{column}_non_numeric_count")
            )

            for column in ACTION_COLUMNS:
                expressions.append(
                    F.collect_set(F.trim(F.col(column))).alias(
                        f"{column}_values"
                    )
                )

            df.agg(*expressions).show(truncate=False)


def check_users(spark):
    filename = "user_features_1k.csv"

    print("\n" + "=" * 80)
    print("USER FEATURES QUALITY CHECK")
    print("=" * 80)

    df = read_csv(spark, filename)

    df.agg(
        F.count("*").alias("row_count"),
        F.countDistinct("user_id").alias("distinct_users"),
        F.sum(
            F.when(F.col("user_id").isNull(), 1).otherwise(0)
        ).alias("null_user_ids"),
        F.sum(
            F.when(F.col("is_live_streamer").isNull(), 1).otherwise(0)
        ).alias("null_live_streamer"),
    ).show(truncate=False)

    print("--- is_live_streamer values ---")
    df.groupBy("is_live_streamer").count().orderBy(
        F.desc("count")
    ).show(30, truncate=False)

    print("--- onehot feature null counts ---")
    onehot_columns = [
        column for column in df.columns
        if column.startswith("onehot_feat")
    ]

    df.select([
        F.sum(
            F.when(
                F.col(column).isNull() | (F.trim(F.col(column)) == ""),
                1
            ).otherwise(0)
        ).alias(column)
        for column in onehot_columns
    ]).show(truncate=False)

    print("--- Duplicate user IDs ---")
    df.groupBy("user_id").count().filter(
        F.col("count") > 1
    ).show(10, truncate=False)


def check_videos_basic(spark):
    filename = "video_features_basic_1k.csv"

    print("\n" + "=" * 80)
    print("VIDEO BASIC QUALITY CHECK")
    print("=" * 80)

    df = read_csv(spark, filename)

    df.agg(
        F.count("*").alias("row_count"),
        F.countDistinct("video_id").alias("distinct_video_ids"),
        F.sum(
            F.when(F.col("video_id").isNull(), 1).otherwise(0)
        ).alias("null_video_ids"),
    ).show(truncate=False)

    print("--- Duplicate video IDs ---")
    df.groupBy("video_id").count().filter(
        F.col("count") > 1
    ).show(10, truncate=False)

    print("--- Tag samples ---")
    df.select("tag").distinct().show(20, truncate=False)

    print("--- Numeric conversion failures ---")
    numeric_columns = [
        "author_id",
        "visible_status",
        "video_duration",
        "server_width",
        "server_height",
        "music_id",
        "music_type",
    ]

    expressions = []

    for column in numeric_columns:
        expressions.append(
            F.sum(
                F.when(
                    F.col(column).isNotNull() &
                    F.expr(f"try_cast(trim(`{column}`) AS DOUBLE)").isNull(),
                    1
                ).otherwise(0)
            ).alias(f"{column}_non_numeric")
        )

    df.agg(*expressions).show(truncate=False)


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        check_users(spark)
        check_videos_basic(spark)
        check_logs(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
