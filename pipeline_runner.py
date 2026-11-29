from ingestion.validator import validate_bronze

from processing import (
    interactions,
    users,
    videos,
    integration,
    gold_analytics,
    gold_quality_checks,
)

from database import loader as db_loader


# Processing stages executed before loading data into PostgreSQL.
PROCESSING_STAGES = [
    ("validate_bronze", validate_bronze),
    ("process_interactions", interactions.main),
    ("process_users", users.main),
    ("process_videos", videos.main),
    ("integrate_data", integration.main),
    ("build_gold_analytics", gold_analytics.main),
    ("validate_gold_quality", gold_quality_checks.main),
]

# Gold tables loaded into PostgreSQL.
DATABASE_TABLES = [
    "user_engagement",
    "video_performance",
    "daily_activity",
    "random_exposure_analysis",
]


def execute_task(conn, run_id, task_name, task_function):
    """Execute one task and record its status in PostgreSQL."""

    task_id = db_loader.create_task(conn, run_id, task_name)

    try:
        result = task_function()

        records_read = 0
        records_written = 0

        # Database loading tasks return (records_read, records_written).
        if isinstance(result, tuple) and len(result) == 2:
            records_read, records_written = result

        db_loader.finish_task(
            conn,
            task_id,
            status="success",
            records_read=records_read,
            records_written=records_written,
        )

        print(f"[SUCCESS] {task_name}")

        return records_read, records_written

    except Exception as error:
        try:
            db_loader.finish_task(
                conn,
                task_id,
                status="failed",
                error_message=str(error)[:4000],
            )
        except Exception as logging_error:
            print(f"[WARNING] Could not record task failure: {logging_error}")

        print(f"[FAILED] {task_name}: {error}")
        raise


def run_pipeline():
    """Run the complete KuaiRand pipeline."""

    conn = db_loader.get_connection()
    run_id = None

    total_records_read = 0
    total_records_written = 0

    try:
        run_id = db_loader.create_pipeline_run(conn)

        print("\n========== KUairand PIPELINE STARTED ==========")
        print(f"Pipeline run ID: {run_id}")

        # Run ingestion, processing, integration, and quality checks.
        for task_name, task_function in PROCESSING_STAGES:
            records_read, records_written = execute_task(
                conn,
                run_id,
                task_name,
                task_function,
            )

            total_records_read += records_read
            total_records_written += records_written

        # Load each Gold dataset into its PostgreSQL table.
        for table_name in DATABASE_TABLES:
            task_name = f"load_{table_name}"

            records_read, records_written = execute_task(
                conn,
                run_id,
                task_name,
                lambda table=table_name: db_loader.load_table(conn, table),
            )

            total_records_read += records_read
            total_records_written += records_written

        db_loader.finish_pipeline_run(
            conn,
            run_id,
            status="success",
            records_read=total_records_read,
            records_written=total_records_written,
        )

        print("\n========== PIPELINE COMPLETED ==========")
        print(f"Pipeline run ID: {run_id}")
        print(f"Records read from Gold: {total_records_read:,}")
        print(f"Records written to PostgreSQL: {total_records_written:,}")

    except Exception as error:
        if run_id is not None:
            try:
                db_loader.finish_pipeline_run(
                    conn,
                    run_id,
                    status="failed",
                    records_read=total_records_read,
                    records_written=total_records_written,
                    error_message=str(error)[:4000],
                )
            except Exception as logging_error:
                print(
                    f"[WARNING] Could not record pipeline failure: "
                    f"{logging_error}"
                )

        print("\n========== PIPELINE FAILED ==========")
        raise

    finally:
        conn.close()


def main():
    run_pipeline()


if __name__ == "__main__":
    main()
