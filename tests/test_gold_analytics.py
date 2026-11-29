import pytest

from pyspark.sql import functions as F

import processing.gold_analytics as gold


# --------------------------------------------------
# Helper functions
# --------------------------------------------------

def test_validate_columns_success(spark):
    df = spark.createDataFrame(
        [(1, "music")],
        ["video_id", "category"],
    )

    gold.validate_columns(
        df,
        ["video_id", "category"],
        "test_dataset",
    )


def test_validate_columns_missing_column(spark):
    df = spark.createDataFrame(
        [(1,)],
        ["video_id"],
    )

    with pytest.raises(ValueError, match="missing columns"):
        gold.validate_columns(
            df,
            ["video_id", "category"],
            "test_dataset",
        )


def test_safe_ratio(spark):
    df = spark.createDataFrame(
        [(2, 4), (1, 0)],
        ["numerator", "denominator"],
    )

    result = df.select(
        gold.safe_ratio(
            F.col("numerator"),
            F.col("denominator"),
        ).alias("ratio")
    ).collect()

    assert result[0]["ratio"] == pytest.approx(0.5)
    assert result[1]["ratio"] is None


# --------------------------------------------------
# Gold Analytics integration test
# --------------------------------------------------

def test_build_all_gold_datasets(spark, tmp_path, monkeypatch):

    # 1. Create a small integrated interactions dataset.

    interactions = spark.createDataFrame(
        [
            (1, 101, "2026-01-01", 1, 1, 0, 0, 1, 1, 50, 100, 1),
            (1, 102, "2026-01-01", 0, 0, 1, 0, 0, 0, 200, 100, 0),
            (2, 101, "2026-01-02", 1, 0, 0, 1, 0, 1, 100, 200, 0),
            (2, 103, "2026-01-02", 1, 1, 0, 0, 0, 0, 0, 0, 1),
        ],
        [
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
        ],
    )

    # 2. Create video basic metadata.

    videos_basic = spark.createDataFrame(
        [
            (101, 10, "short", "2026-01-01", 1, 1, 30, 720, 1280, 1, "music"),
            (102, 20, "short", "2026-01-02", 1, 1, 45, 720, 1280, 2, "sports"),
            (103, 30, "long", "2026-01-03", 2, 1, 60, 1080, 1920, 3, "education"),
        ],
        [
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
        ],
    )

    # 3. Create video statistical metadata.

    videos_statistics = spark.createDataFrame(
        [
            (101, 1000, 500, 300, 250, 200, 100, 150, 0.8, 50, 10, 5, 20, 15),
            (102, 2000, 800, 500, 400, 350, 200, 300, 0.7, 80, 20, 10, 30, 25),
            (103, 3000, 900, 600, 500, 450, 250, 350, 0.9, 100, 30, 15, 40, 35),
        ],
        [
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
        ],
    )

    # 4. Write temporary input datasets.

    interactions_path = tmp_path / "integrated_interactions"
    videos_basic_path = tmp_path / "videos_basic"
    videos_statistics_path = tmp_path / "videos_statistics"

    interactions.write.parquet(str(interactions_path))
    videos_basic.write.parquet(str(videos_basic_path))
    videos_statistics.write.parquet(str(videos_statistics_path))

    # 5. Redirect the production paths to temporary paths.

    gold_dir = tmp_path / "gold"

    monkeypatch.setattr(
        gold,
        "INTERACTIONS_PATH",
        interactions_path,
    )

    monkeypatch.setattr(
        gold,
        "VIDEOS_BASIC_PATH",
        videos_basic_path,
    )

    monkeypatch.setattr(
        gold,
        "VIDEOS_STATISTICS_PATH",
        videos_statistics_path,
    )

    monkeypatch.setattr(
        gold,
        "GOLD_DIR",
        gold_dir,
    )

    # 6. Build all four Gold datasets.

    gold.build_user_engagement(spark)
    gold.build_video_performance(spark)
    gold.build_daily_activity(spark)
    gold.build_random_exposure_analysis(spark)

    # 7. Read generated Gold datasets.

    user_engagement = spark.read.parquet(
        str(gold_dir / "user_engagement")
    )

    video_performance = spark.read.parquet(
        str(gold_dir / "video_performance")
    )

    daily_activity = spark.read.parquet(
        str(gold_dir / "daily_activity")
    )

    random_exposure = spark.read.parquet(
        str(gold_dir / "random_exposure_analysis")
    )

    # --------------------------------------------------
    # User Engagement assertions
    # --------------------------------------------------

    assert user_engagement.count() == 2

    user_1 = user_engagement.filter(
        F.col("user_id") == 1
    ).first()

    assert user_1["total_interactions"] == 2
    assert user_1["unique_videos"] == 2
    assert user_1["active_days"] == 1
    assert user_1["click_count"] == 1
    assert user_1["like_count"] == 1
    assert user_1["comment_count"] == 1
    assert user_1["total_play_time_ms"] == 250
    assert user_1["random_interactions"] == 1
    assert user_1["standard_interactions"] == 1
    assert user_1["click_rate"] == pytest.approx(0.5)

    # The ratio is allowed to exceed 1.
    assert user_1["avg_play_duration_ratio"] == pytest.approx(1.25)

    # --------------------------------------------------
    # Video Performance assertions
    # --------------------------------------------------

    assert video_performance.count() == 3

    video_101 = video_performance.filter(
        F.col("video_id") == 101
    ).first()

    assert video_101["interaction_count"] == 2
    assert video_101["unique_users"] == 2
    assert video_101["click_count"] == 2
    assert video_101["click_rate"] == pytest.approx(1.0)
    assert video_101["platform_show_cnt"] == 500

    video_103 = video_performance.filter(
        F.col("video_id") == 103
    ).first()

    assert video_103["interaction_count"] == 1
    assert video_103["avg_play_duration_ratio"] is None

    # --------------------------------------------------
    # Daily Activity assertions
    # --------------------------------------------------

    assert daily_activity.count() == 2

    day_1 = daily_activity.filter(
        F.col("event_date") == "2026-01-01"
    ).first()

    assert day_1["total_interactions"] == 2
    assert day_1["active_users"] == 1
    assert day_1["active_videos"] == 2
    assert day_1["click_count"] == 1
    assert day_1["click_rate"] == pytest.approx(0.5)

    # --------------------------------------------------
    # Random Exposure assertions
    # --------------------------------------------------

    assert random_exposure.count() == 4

    random_day_1 = random_exposure.filter(
        (F.col("event_date") == "2026-01-01")
        & (F.col("is_rand") == 1)
    ).first()

    standard_day_1 = random_exposure.filter(
        (F.col("event_date") == "2026-01-01")
        & (F.col("is_rand") == 0)
    ).first()

    assert random_day_1["total_interactions"] == 1
    assert random_day_1["exposure_group"] == "random"
    assert random_day_1["click_rate"] == pytest.approx(1.0)

    assert standard_day_1["total_interactions"] == 1
    assert standard_day_1["exposure_group"] == "standard"
    assert standard_day_1["click_rate"] == pytest.approx(0.0)

    # All Gold interaction totals must reconcile to the input.
    assert user_engagement.agg(
        F.sum("total_interactions")
    ).first()[0] == 4

    assert video_performance.agg(
        F.sum("interaction_count")
    ).first()[0] == 4

    assert daily_activity.agg(
        F.sum("total_interactions")
    ).first()[0] == 4

    assert random_exposure.agg(
        F.sum("total_interactions")
    ).first()[0] == 4
