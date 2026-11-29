-- 1. ANALYTICS TABLES

CREATE TABLE IF NOT EXISTS analytics.user_engagement (
    user_id BIGINT PRIMARY KEY,
    total_interactions BIGINT,
    unique_videos BIGINT,
    active_days BIGINT,
    click_count BIGINT,
    like_count BIGINT,
    comment_count BIGINT,
    forward_count BIGINT,
    follow_count BIGINT,
    long_view_count BIGINT,
    total_play_time_ms BIGINT,
    avg_play_time_ms DOUBLE PRECISION,
    avg_play_duration_ratio DOUBLE PRECISION,
    random_interactions BIGINT,
    standard_interactions BIGINT,
    click_rate DOUBLE PRECISION,
    like_rate DOUBLE PRECISION,
    comment_rate DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS analytics.video_performance (
    video_id BIGINT PRIMARY KEY,
    interaction_count BIGINT,
    unique_users BIGINT,
    click_count BIGINT,
    like_count BIGINT,
    comment_count BIGINT,
    forward_count BIGINT,
    follow_count BIGINT,
    long_view_count BIGINT,
    total_play_time_ms BIGINT,
    avg_play_time_ms DOUBLE PRECISION,
    avg_play_duration_ratio DOUBLE PRECISION,
    random_interactions BIGINT,
    standard_interactions BIGINT,
    click_rate DOUBLE PRECISION,
    like_rate DOUBLE PRECISION,

    author_id BIGINT,
    video_type TEXT,
    upload_dt DATE,
    upload_type TEXT,
    visible_status DOUBLE PRECISION,
    video_duration DOUBLE PRECISION,
    server_width INTEGER,
    server_height INTEGER,
    music_type INTEGER,
    tag TEXT,

    platform_counts BIGINT,
    platform_show_cnt DOUBLE PRECISION,
    platform_show_user_num DOUBLE PRECISION,
    platform_play_cnt DOUBLE PRECISION,
    platform_play_user_num DOUBLE PRECISION,
    platform_complete_play_cnt DOUBLE PRECISION,
    platform_valid_play_cnt DOUBLE PRECISION,
    platform_play_progress DOUBLE PRECISION,
    platform_like_cnt DOUBLE PRECISION,
    platform_comment_cnt DOUBLE PRECISION,
    platform_follow_cnt DOUBLE PRECISION,
    platform_share_cnt DOUBLE PRECISION,
    platform_collect_cnt DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS analytics.daily_activity (
    event_date DATE PRIMARY KEY,
    total_interactions BIGINT,
    active_users BIGINT,
    active_videos BIGINT,
    click_count BIGINT,
    like_count BIGINT,
    comment_count BIGINT,
    forward_count BIGINT,
    follow_count BIGINT,
    long_view_count BIGINT,
    total_play_time_ms BIGINT,
    avg_play_time_ms DOUBLE PRECISION,
    random_interactions BIGINT,
    standard_interactions BIGINT,
    click_rate DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS analytics.random_exposure_analysis (
    event_date DATE NOT NULL,
    is_rand INTEGER NOT NULL CHECK (is_rand IN (0, 1)),
    total_interactions BIGINT,
    unique_users BIGINT,
    unique_videos BIGINT,
    click_count BIGINT,
    like_count BIGINT,
    comment_count BIGINT,
    forward_count BIGINT,
    long_view_count BIGINT,
    total_play_time_ms BIGINT,
    avg_play_time_ms DOUBLE PRECISION,
    exposure_group TEXT,
    click_rate DOUBLE PRECISION,
    like_rate DOUBLE PRECISION,

    PRIMARY KEY (event_date, is_rand)
);

-- 2. METADATA TABLES

CREATE TABLE IF NOT EXISTS metadata.source_files (
    source_file_id BIGSERIAL PRIMARY KEY,
    file_name TEXT NOT NULL,
    source_path TEXT,
    file_size_bytes BIGINT,
    checksum_sha256 TEXT,
    row_count BIGINT,
    ingestion_status TEXT,
    first_seen_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    last_processed_at TIMESTAMPTZ,

    UNIQUE (file_name, source_path)
);

CREATE TABLE IF NOT EXISTS metadata.dataset_schemas (
    schema_id BIGSERIAL PRIMARY KEY,
    dataset_name TEXT NOT NULL,
    data_layer TEXT NOT NULL,
    schema_version INTEGER NOT NULL DEFAULT 1,
    schema_definition JSONB NOT NULL,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    UNIQUE (dataset_name, data_layer, schema_version)
);

-- 3. PIPELINE MONITORING TABLES

CREATE TABLE IF NOT EXISTS pipeline.pipeline_runs (
    run_id BIGSERIAL PRIMARY KEY,
    pipeline_name TEXT NOT NULL,
    run_type TEXT DEFAULT 'batch',
    status TEXT NOT NULL DEFAULT 'running',
    started_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMPTZ,
    records_read BIGINT DEFAULT 0,
    records_written BIGINT DEFAULT 0,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS pipeline.pipeline_tasks (
    task_id BIGSERIAL PRIMARY KEY,
    run_id BIGINT NOT NULL
        REFERENCES pipeline.pipeline_runs(run_id)
        ON DELETE CASCADE,
    task_name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    records_read BIGINT DEFAULT 0,
    records_written BIGINT DEFAULT 0,
    error_message TEXT
);

-- 4. INDEXES

CREATE INDEX IF NOT EXISTS idx_video_author
    ON analytics.video_performance(author_id);

CREATE INDEX IF NOT EXISTS idx_video_upload_date
    ON analytics.video_performance(upload_dt);

CREATE INDEX IF NOT EXISTS idx_daily_activity_date
    ON analytics.daily_activity(event_date);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_status
    ON pipeline.pipeline_runs(status);

CREATE INDEX IF NOT EXISTS idx_pipeline_tasks_run_id
    ON pipeline.pipeline_tasks(run_id);