from pathlib import Path
from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast
from utils.spark_session import get_spark


PROJECT_DIR = Path(__file__).resolve().parent.parent
SILVER_DIR = PROJECT_DIR / "data" / "silver"

INTERACTIONS_PATH = SILVER_DIR / "interactions"
USERS_PATH = SILVER_DIR / "users"
VIDEOS_BASIC_PATH = SILVER_DIR / "videos_basic"
VIDEOS_STATS_PATH = SILVER_DIR / "videos_statistics"

OUTPUT_PATH = SILVER_DIR / "integrated_interactions"


def validate_unique_key(df, key, dataset_name):
    """Check that a dataset has no null or duplicate keys."""

    result = df.agg(
        F.count("*").alias("total_rows"),
        F.count(key).alias("non_null_keys"),
        F.countDistinct(key).alias("distinct_keys"),
    ).first()

    total_rows = result["total_rows"]
    non_null_keys = result["non_null_keys"]
    distinct_keys = result["distinct_keys"]

    print(f"\n{dataset_name}:")
    print(f"Rows: {total_rows:,}")
    print(f"Non-null {key}: {non_null_keys:,}")
    print(f"Distinct {key}: {distinct_keys:,}")

    if total_rows != non_null_keys:
        raise ValueError(f"{dataset_name} contains null {key} values.")

    if total_rows != distinct_keys:
        raise ValueError(f"{dataset_name} contains duplicate {key} values.")

    return total_rows


def build_video_dimension(videos_basic, videos_stats):
    """Combine basic and statistical video attributes."""

    print("\nBUILDING VIDEO DIMENSION =")

    basic_count = validate_unique_key(
        videos_basic,
        "video_id",
        "Videos Basic"
    )

    stats_count = validate_unique_key(
        videos_stats,
        "video_id",
        "Videos Statistics"
    )

    if basic_count != stats_count:
        raise ValueError("Video datasets have different row counts.")

    video_dimension = videos_basic.join(
        videos_stats,
        on="video_id",
        how="inner"
    )

    dimension_count = video_dimension.count()

    print(f"\nCombined video dimension rows: {dimension_count:,}")

    if dimension_count != basic_count:
        raise ValueError(
            "Video dimension row count changed after joining."
        )

    print("Video dimension built successfully.")

    return video_dimension


def build_integrated_dataset(
    interactions,
    users,
    video_dimension
):
    """Join interactions with user and video attributes."""

    print("\nBUILDING INTEGRATED DATASET =")

    interaction_alias = interactions.alias("i")
    user_alias = users.alias("u")
    video_alias = video_dimension.alias("v")

    # Users contains only 1,000 rows, so broadcasting avoids
    # a shuffle for the user join.
    joined_df = (
        interaction_alias
        .join(
            broadcast(user_alias),
            F.col("i.user_id") == F.col("u.user_id"),
            "left"
        )
        .join(
            video_alias,
            F.col("i.video_id") == F.col("v.video_id"),
            "left"
        )
    )

    # Keep the original interaction columns.
    # Exclude duplicate user_id and video_id columns from dimensions.
    selected_columns = []

    selected_columns.extend(
        F.col(f"i.`{column}`")
        for column in interactions.columns
    )

    selected_columns.extend(
        F.col(f"u.`{column}`").alias(column)
        for column in users.columns
        if column != "user_id"
    )

    selected_columns.extend(
        F.col(f"v.`{column}`").alias(f"video_{column}")
        for column in video_dimension.columns
        if column != "video_id"
    )

    integrated_df = joined_df.select(*selected_columns)

    expected_columns = (
        len(interactions.columns)
        + len(users.columns) - 1
        + len(video_dimension.columns) - 1
    )

    actual_columns = len(integrated_df.columns)

    print(f"Expected columns: {expected_columns}")
    print(f"Actual columns: {actual_columns}")

    if actual_columns != expected_columns:
        raise ValueError("Unexpected number of integrated columns.")

    return integrated_df


def main():
    spark = get_spark("KuaiRand-Integration")

    try:
        print("\nSTARTING INTEGRATION PROCESSING")

        # Load Silver datasets.
        interactions = spark.read.parquet(str(INTERACTIONS_PATH))
        users = spark.read.parquet(str(USERS_PATH))
        videos_basic = spark.read.parquet(str(VIDEOS_BASIC_PATH))
        videos_stats = spark.read.parquet(str(VIDEOS_STATS_PATH))

        print("\nAll Silver datasets loaded.")

        # Validate the user dimension key.
        validate_unique_key(
            users,
            "user_id",
            "Users"
        )

        # Build a one-row-per-video dimension.
        video_dimension = build_video_dimension(
            videos_basic,
            videos_stats
        )

        # Get the original interaction count.
        expected_rows = interactions.count()

        print(f"\nOriginal interaction rows: {expected_rows:,}")

        # Perform the LEFT JOIN operations.
        integrated_df = build_integrated_dataset(
            interactions,
            users,
            video_dimension
        )

        # Save the integrated dataset.
        print("\nSAVING INTEGRATED DATASET =")

        # Reduce Parquet writer memory pressure.
        spark.conf.set(
            "spark.sql.parquet.enableDictionary",
            "false"
        )

        print("Parquet dictionary encoding: disabled")
        print("Output partitions: 32")

        (
            integrated_df
            .repartition(32)
            .write
            .mode("overwrite")
            .parquet(str(OUTPUT_PATH))
        )

        print(f"Saved to: {OUTPUT_PATH}")

        # Read the saved output to verify the result.
        saved_df = spark.read.parquet(str(OUTPUT_PATH))

        actual_rows = saved_df.count()
        actual_columns = len(saved_df.columns)

        print("\nFINAL INTEGRATION VALIDATION =")
        print(f"Original interaction rows: {expected_rows:,}")
        print(f"Integrated rows: {actual_rows:,}")
        print(f"Integrated columns: {actual_columns}")

        if actual_rows != expected_rows:
            raise ValueError(
                "Row count changed after integration. "
                "Possible join fanout or missing records."
            )

        if actual_columns != 113:
            raise ValueError(
                f"Expected 113 columns, found {actual_columns}."
            )

        print("\nSample integrated records:")
        saved_df.show(5, truncate=False)

        print("\nFinal schema:")
        saved_df.printSchema()

        print("\nIntegration completed successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()