from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    DoubleType,
    DateType,
)


# Interaction Logs Schema

INTERACTIONS_SCHEMA = StructType([
    StructField("user_id", LongType(), True),
    StructField("video_id", LongType(), True),
    StructField("date", StringType(), True),
    StructField("hourmin", IntegerType(), True),
    StructField("time_ms", LongType(), True),

    StructField("is_click", IntegerType(), True),
    StructField("is_like", IntegerType(), True),
    StructField("is_follow", IntegerType(), True),
    StructField("is_comment", IntegerType(), True),
    StructField("is_forward", IntegerType(), True),
    StructField("is_hate", IntegerType(), True),
    StructField("long_view", IntegerType(), True),

    StructField("play_time_ms", LongType(), True),
    StructField("duration_ms", LongType(), True),
    StructField("profile_stay_time", DoubleType(), True),
    StructField("comment_stay_time", DoubleType(), True),

    StructField("is_profile_enter", IntegerType(), True),
    StructField("is_rand", IntegerType(), True),
    StructField("tab", StringType(), True),
])


# User Features Schema

USER_SCHEMA = StructType([
    StructField("user_id", LongType(), True),
    StructField("user_active_degree", StringType(), True),
    StructField("is_lowactive_period", IntegerType(), True),
    StructField("is_live_streamer", IntegerType(), True),
    StructField("is_video_author", IntegerType(), True),

    StructField("follow_user_num", IntegerType(), True),
    StructField("follow_user_num_range", StringType(), True),

    StructField("fans_user_num", IntegerType(), True),
    StructField("fans_user_num_range", StringType(), True),

    StructField("friend_user_num", IntegerType(), True),
    StructField("friend_user_num_range", StringType(), True),

    StructField("register_days", IntegerType(), True),
    StructField("register_days_range", StringType(), True),

    *[
        StructField(f"onehot_feat{i}", DoubleType(), True)
        for i in range(18)
    ],
])


# Basic Video Features Schema

VIDEO_BASIC_SCHEMA = StructType([
    StructField("video_id", LongType(), True),
    StructField("author_id", LongType(), True),
    StructField("video_type", StringType(), True),
    StructField("upload_dt", DateType(), True),
    StructField("upload_type", StringType(), True),
    StructField("visible_status", DoubleType(), True),
    StructField("video_duration", DoubleType(), True),
    StructField("server_width", IntegerType(), True),
    StructField("server_height", IntegerType(), True),
    StructField("music_id", LongType(), True),
    StructField("music_type", IntegerType(), True),
    StructField("tag", StringType(), True),
])


# Video Statistics Schema

VIDEO_STATISTICS_COLUMNS = [
    "show_cnt",
    "show_user_num",
    "play_cnt",
    "play_user_num",
    "play_duration",
    "complete_play_cnt",
    "complete_play_user_num",
    "valid_play_cnt",
    "valid_play_user_num",
    "long_time_play_cnt",
    "long_time_play_user_num",
    "short_time_play_cnt",
    "short_time_play_user_num",
    "play_progress",
    "comment_stay_duration",
    "like_cnt",
    "like_user_num",
    "click_like_cnt",
    "double_click_cnt",
    "cancel_like_cnt",
    "cancel_like_user_num",
    "comment_cnt",
    "comment_user_num",
    "direct_comment_cnt",
    "reply_comment_cnt",
    "delete_comment_cnt",
    "delete_comment_user_num",
    "comment_like_cnt",
    "comment_like_user_num",
    "follow_cnt",
    "follow_user_num",
    "cancel_follow_cnt",
    "cancel_follow_user_num",
    "share_cnt",
    "share_user_num",
    "download_cnt",
    "download_user_num",
    "report_cnt",
    "report_user_num",
    "reduce_similar_cnt",
    "reduce_similar_user_num",
    "collect_cnt",
    "collect_user_num",
    "cancel_collect_cnt",
    "cancel_collect_user_num",
    "direct_comment_user_num",
    "reply_comment_user_num",
    "share_all_cnt",
    "share_all_user_num",
    "outsite_share_all_cnt",
]

VIDEO_STATISTICS_SCHEMA = StructType([
    StructField("video_id", LongType(), True),
    StructField("counts", LongType(), True),

    *[
        StructField(column, DoubleType(), True)
        for column in VIDEO_STATISTICS_COLUMNS
    ],
])