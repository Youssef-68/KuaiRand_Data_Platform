from pathlib import Path
from pyspark.sql import functions as F
from utils.spark_session import get_spark


PROJECT_DIR = Path(__file__).resolve().parent.parent

INTERACTIONS_PATH = (
    PROJECT_DIR / "data" / "silver" / "integrated_interactions"
)

USERS_PATH = PROJECT_DIR / "data" / "silver" / "users"

VIDEOS_BASIC_PATH = PROJECT_DIR / "data" / "silver" / "videos_basic"

VIDEOS_STATISTICS_PATH = (
    PROJECT_DIR / "data" / "silver" / "videos_statistics"
)

GOLD_DIR = PROJECT_DIR / "data" / "gold"


# Helper functions

def validate_columns(df, required_columns, dataset_name):
    missing = [
        column
        for column in required_columns
        if column not in df.columns
    ]

    if missing:
        raise ValueError(
            f"{dataset_name} is missing columns: {missing}"
        )


def sum_flag(column_name):
    return F.sum(
        F.when(F.col(column_name) == 1, 1).otherwise(0)
    ).cast("long")


def safe_ratio(numerator, denominator):
    return (
        F.when(
            denominator > 0,
            numerator / denominator
        )
        .otherwise(F.lit(None).cast("double"))
    )


def save_gold(df, dataset_name, small_dataset=False):
    output_path = GOLD_DIR / dataset_name

    if small_dataset:
        output_df = df.coalesce(4)
    else:
        output_df = df

    (
        output_df.write
        .mode("overwrite")
        .parquet(str(output_path))
    )

    print(f"Saved: {output_path}")


# 1. User Engagement

def build_user_engagement(spark):

    print("\nUSER ENGAGEMENT =")

    required = [
        "user_id",
        "video_id",
        "event_date",
        "is_click",
        "is_like",
        "is_comment",
        "is_forward",
        "is_follow",
        "long_view",
        "play_time_ms",
        "duration_ms",
        "is_rand",
    ]

    interactions = (
        spark.read.parquet(str(INTERACTIONS_PATH))
        .select(*required)
    )

    validate_columns(
        interactions,
        required,
        "Integrated interactions"
    )

    grouped = (
        interactions
        .groupBy("user_id")
        .agg(
            F.count("*").alias("total_interactions"),
            F.countDistinct("video_id").alias("unique_videos"),
            F.countDistinct("event_date").alias("active_days"),

            sum_flag("is_click").alias("click_count"),
            sum_flag("is_like").alias("like_count"),
            sum_flag("is_comment").alias("comment_count"),
            sum_flag("is_forward").alias("forward_count"),
            sum_flag("is_follow").alias("follow_count"),
            sum_flag("long_view").alias("long_view_count"),

            F.sum("play_time_ms").alias("total_play_time_ms"),
            F.avg("play_time_ms").alias("avg_play_time_ms"),

            F.avg(
                F.when(
                    F.col("duration_ms") > 0,
                    F.col("play_time_ms") / F.col("duration_ms")
                )
            ).alias("avg_play_duration_ratio"),

            F.sum(
                F.when(F.col("is_rand") == 1, 1).otherwise(0)
            ).alias("random_interactions"),

            F.sum(
                F.when(F.col("is_rand") == 0, 1).otherwise(0)
            ).alias("standard_interactions"),
        )
    )

    result = (
        grouped
        .withColumn(
            "click_rate",
            safe_ratio(
                F.col("click_count"),
                F.col("total_interactions")
            )
        )
        .withColumn(
            "like_rate",
            safe_ratio(
                F.col("like_count"),
                F.col("total_interactions")
            )
        )
        .withColumn(
            "comment_rate",
            safe_ratio(
                F.col("comment_count"),
                F.col("total_interactions")
            )
        )
    )

    save_gold(
        result,
        "user_engagement",
        small_dataset=True
    )


# 2. Video Performance

def build_video_performance(spark):

    print("\nVIDEO PERFORMANCE =")

    interaction_columns = [
        "video_id",
        "user_id",
        "is_click",
        "is_like",
        "is_comment",
        "is_forward",
        "is_follow",
        "long_view",
        "play_time_ms",
        "duration_ms",
        "is_rand",
    ]

    interactions = (
        spark.read.parquet(str(INTERACTIONS_PATH))
        .select(*interaction_columns)
    )

    validate_columns(
        interactions,
        interaction_columns,
        "Integrated interactions"
    )

    interaction_metrics = (
        interactions
        .groupBy("video_id")
        .agg(
            F.count("*").alias("interaction_count"),
            F.countDistinct("user_id").alias("unique_users"),

            sum_flag("is_click").alias("click_count"),
            sum_flag("is_like").alias("like_count"),
            sum_flag("is_comment").alias("comment_count"),
            sum_flag("is_forward").alias("forward_count"),
            sum_flag("is_follow").alias("follow_count"),
            sum_flag("long_view").alias("long_view_count"),

            F.sum("play_time_ms").alias("total_play_time_ms"),
            F.avg("play_time_ms").alias("avg_play_time_ms"),

            F.avg(
                F.when(
                    F.col("duration_ms") > 0,
                    F.col("play_time_ms") / F.col("duration_ms")
                )
            ).alias("avg_play_duration_ratio"),

            F.sum(
                F.when(F.col("is_rand") == 1, 1).otherwise(0)
            ).alias("random_interactions"),

            F.sum(
                F.when(F.col("is_rand") == 0, 1).otherwise(0)
            ).alias("standard_interactions"),
        )
    )

    interaction_metrics = (
        interaction_metrics
        .withColumn(
            "click_rate",
            safe_ratio(
                F.col("click_count"),
                F.col("interaction_count")
            )
        )
        .withColumn(
            "like_rate",
            safe_ratio(
                F.col("like_count"),
                F.col("interaction_count")
            )
        )
    )

    # Read video-level metadata from Silver dimensions.
    # These tables have one row per video_id.

    basic = spark.read.parquet(str(VIDEOS_BASIC_PATH))

    statistics = spark.read.parquet(
        str(VIDEOS_STATISTICS_PATH)
    )

    basic_columns = [
        "video_id",
        "author_id",
        "video_type",
        "upload_dt",
        "upload_type",
        "visible_status",
        "video_duration",
        "server_width",
        "server_height",
        "music_type",
        "tag",
    ]

    statistics_columns = [
        "video_id",
        "counts",
        "show_cnt",
        "show_user_num",
        "play_cnt",
        "play_user_num",
        "complete_play_cnt",
        "valid_play_cnt",
        "play_progress",
        "like_cnt",
        "comment_cnt",
        "follow_cnt",
        "share_cnt",
        "collect_cnt",
    ]

    validate_columns(
        basic,
        basic_columns,
        "Silver videos basic"
    )

    validate_columns(
        statistics,
        statistics_columns,
        "Silver videos statistics"
    )

    basic = basic.select(*basic_columns)

    statistics = statistics.select(*statistics_columns)

    # Rename platform-level statistics to distinguish
    # them from interaction-derived metrics.

    for column in statistics_columns:
        if column != "video_id":
            statistics = statistics.withColumnRenamed(
                column,
                f"platform_{column}"
            )

    video_dimension = basic.join(
        statistics,
        on="video_id",
        how="inner"
    )

    result = interaction_metrics.join(
        video_dimension,
        on="video_id",
        how="left"
    )

    save_gold(
        result,
        "video_performance"
    )


# 3. Daily Activity

def build_daily_activity(spark):

    print("\nDAILY ACTIVITY =")

    required = [
        "event_date",
        "user_id",
        "video_id",
        "is_click",
        "is_like",
        "is_comment",
        "is_forward",
        "is_follow",
        "long_view",
        "play_time_ms",
        "is_rand",
    ]

    interactions = (
        spark.read.parquet(str(INTERACTIONS_PATH))
        .select(*required)
    )

    validate_columns(
        interactions,
        required,
        "Integrated interactions"
    )

    result = (
        interactions
        .groupBy("event_date")
        .agg(
            F.count("*").alias("total_interactions"),
            F.countDistinct("user_id").alias("active_users"),
            F.countDistinct("video_id").alias("active_videos"),

            sum_flag("is_click").alias("click_count"),
            sum_flag("is_like").alias("like_count"),
            sum_flag("is_comment").alias("comment_count"),
            sum_flag("is_forward").alias("forward_count"),
            sum_flag("is_follow").alias("follow_count"),
            sum_flag("long_view").alias("long_view_count"),

            F.sum("play_time_ms").alias("total_play_time_ms"),
            F.avg("play_time_ms").alias("avg_play_time_ms"),

            F.sum(
                F.when(F.col("is_rand") == 1, 1).otherwise(0)
            ).alias("random_interactions"),

            F.sum(
                F.when(F.col("is_rand") == 0, 1).otherwise(0)
            ).alias("standard_interactions"),
        )
    )

    result = result.withColumn(
        "click_rate",
        safe_ratio(
            F.col("click_count"),
            F.col("total_interactions")
        )
    )

    save_gold(
        result,
        "daily_activity",
        small_dataset=True
    )


# 4. Random Exposure Analysis

def build_random_exposure_analysis(spark):

    print("\nRANDOM EXPOSURE ANALYSIS =")

    required = [
        "event_date",
        "is_rand",
        "user_id",
        "video_id",
        "is_click",
        "is_like",
        "is_comment",
        "is_forward",
        "long_view",
        "play_time_ms",
    ]

    interactions = (
        spark.read.parquet(str(INTERACTIONS_PATH))
        .select(*required)
    )

    validate_columns(
        interactions,
        required,
        "Integrated interactions"
    )

    result = (
        interactions
        .groupBy("event_date", "is_rand")
        .agg(
            F.count("*").alias("total_interactions"),
            F.countDistinct("user_id").alias("unique_users"),
            F.countDistinct("video_id").alias("unique_videos"),

            sum_flag("is_click").alias("click_count"),
            sum_flag("is_like").alias("like_count"),
            sum_flag("is_comment").alias("comment_count"),
            sum_flag("is_forward").alias("forward_count"),
            sum_flag("long_view").alias("long_view_count"),

            F.sum("play_time_ms").alias("total_play_time_ms"),
            F.avg("play_time_ms").alias("avg_play_time_ms"),
        )
    )

    result = (
        result
        .withColumn(
            "exposure_group",
            F.when(
                F.col("is_rand") == 1,
                F.lit("random")
            ).otherwise(F.lit("standard"))
        )
        .withColumn(
            "click_rate",
            safe_ratio(
                F.col("click_count"),
                F.col("total_interactions")
            )
        )
        .withColumn(
            "like_rate",
            safe_ratio(
                F.col("like_count"),
                F.col("total_interactions")
            )
        )
    )

    save_gold(
        result,
        "random_exposure_analysis",
        small_dataset=True
    )


# Main

def main():

    spark = get_spark("KuaiRand-Gold-Analytics")

    # More shuffle partitions for the video-level aggregation.
    spark.conf.set("spark.sql.shuffle.partitions", "32")

    try:

        print("Starting Gold Analytics Pipeline...")
        build_user_engagement(spark)
        build_video_performance(spark)
        build_daily_activity(spark)
        build_random_exposure_analysis(spark)
        print("Gold Analytics completed successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()