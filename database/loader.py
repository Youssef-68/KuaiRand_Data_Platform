import argparse
import os
from pathlib import Path

import pyarrow.dataset as ds
import psycopg
from dotenv import load_dotenv
from psycopg import sql


PROJECT_DIR = Path(__file__).resolve().parent.parent
GOLD_DIR = PROJECT_DIR / "data" / "gold"

load_dotenv(PROJECT_DIR / ".env")

BATCH_SIZE = 5000

TABLES = {
    "user_engagement": {
        "source": GOLD_DIR / "user_engagement",
        "schema": "analytics",
        "table": "user_engagement",
    },
    "video_performance": {
        "source": GOLD_DIR / "video_performance",
        "schema": "analytics",
        "table": "video_performance",
    },
    "daily_activity": {
        "source": GOLD_DIR / "daily_activity",
        "schema": "analytics",
        "table": "daily_activity",
    },
    "random_exposure_analysis": {
        "source": GOLD_DIR / "random_exposure_analysis",
        "schema": "analytics",
        "table": "random_exposure_analysis",
    },
}


def get_connection():
    return psycopg.connect(
        host=os.getenv("KUAI_DB_HOST", "localhost"),
        port=os.getenv("KUAI_DB_PORT", "5432"),
        dbname=os.getenv("KUAI_DB_NAME"),
        user=os.getenv("KUAI_DB_USER"),
        password=os.getenv("KUAI_DB_PASSWORD"),
        autocommit=True,
    )


def create_pipeline_run(conn):
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO pipeline.pipeline_runs
                (pipeline_name, run_type, status)
            VALUES
                (%s, %s, %s)
            RETURNING run_id;
            """,
            ("kuairand_gold_to_postgres", "batch", "running"),
        )
        return cur.fetchone()[0]


def create_task(conn, run_id, task_name):
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO pipeline.pipeline_tasks
                (run_id, task_name, status, started_at)
            VALUES
                (%s, %s, %s, CURRENT_TIMESTAMP)
            RETURNING task_id;
            """,
            (run_id, task_name, "running"),
        )
        return cur.fetchone()[0]


def finish_task(
    conn,
    task_id,
    status,
    records_read=0,
    records_written=0,
    error_message=None,
):
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE pipeline.pipeline_tasks
            SET
                status = %s,
                finished_at = CURRENT_TIMESTAMP,
                records_read = %s,
                records_written = %s,
                error_message = %s
            WHERE task_id = %s;
            """,
            (
                status,
                records_read,
                records_written,
                error_message,
                task_id,
            ),
        )


def finish_pipeline_run(
    conn,
    run_id,
    status,
    records_read=0,
    records_written=0,
    error_message=None,
):
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE pipeline.pipeline_runs
            SET
                status = %s,
                finished_at = CURRENT_TIMESTAMP,
                records_read = %s,
                records_written = %s,
                error_message = %s
            WHERE run_id = %s;
            """,
            (
                status,
                records_read,
                records_written,
                error_message,
                run_id,
            ),
        )


def get_table_columns(conn, schema_name, table_name):
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = %s
              AND table_name = %s
            ORDER BY ordinal_position;
            """,
            (schema_name, table_name),
        )
        return [row[0] for row in cur.fetchall()]


def validate_columns(source_columns, target_columns, table_name):
    if source_columns != target_columns:
        raise ValueError(
            f"Column mismatch for {table_name}.\n"
            f"Source columns: {source_columns}\n"
            f"Target columns: {target_columns}"
        )


def build_copy_query(schema_name, table_name, columns):
    return sql.SQL("COPY {}.{} ({}) FROM STDIN").format(
        sql.Identifier(schema_name),
        sql.Identifier(table_name),
        sql.SQL(", ").join(
            sql.Identifier(column) for column in columns
        ),
    )


def load_table(conn, table_key):
    config = TABLES[table_key]

    source_path = config["source"]
    schema_name = config["schema"]
    table_name = config["table"]

    print(f"\nLoading: {table_key}")
    print(f"Source: {source_path}")
    print(f"Target: {schema_name}.{table_name}")

    if not source_path.exists():
        raise FileNotFoundError(
            f"Gold dataset not found: {source_path}"
        )

    dataset = ds.dataset(str(source_path), format="parquet")

    source_columns = dataset.schema.names

    target_columns = get_table_columns(
        conn, schema_name, table_name
    )

    validate_columns(
        source_columns, target_columns, table_name
    )

    records_read = dataset.count_rows()
    records_loaded = 0

    copy_query = build_copy_query(
        schema_name, table_name, source_columns
    )

    # Each table load is an independent transaction.
    # If COPY fails, the previous table contents are preserved.
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL("TRUNCATE TABLE {}.{}").format(
                    sql.Identifier(schema_name),
                    sql.Identifier(table_name),
                )
            )

            with cur.copy(copy_query) as copy:
                scanner = dataset.scanner(
                    batch_size=BATCH_SIZE
                )

                for batch in scanner.to_batches():
                    for row in batch.to_pylist():
                        copy.write_row(
                            tuple(row[column] for column in source_columns)
                        )
                        records_loaded += 1

    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
                sql.Identifier(schema_name),
                sql.Identifier(table_name),
            )
        )
        database_count = cur.fetchone()[0]

    if database_count != records_loaded:
        raise RuntimeError(
            f"Database count mismatch: "
            f"loaded={records_loaded}, database={database_count}"
        )

    if records_loaded != records_read:
        raise RuntimeError(
            f"Source count mismatch: "
            f"source={records_read}, loaded={records_loaded}"
        )

    print(f"Rows loaded: {records_loaded:,}")
    print(f"Successfully loaded {records_loaded:,} rows.")

    return records_read, records_loaded


def run_pipeline(table_keys):
    conn = get_connection()

    run_id = None
    total_read = 0
    total_written = 0

    try:
        run_id = create_pipeline_run(conn)
        print(f"\nPipeline run ID: {run_id}")

        for table_key in table_keys:
            task_name = f"load_{table_key}"
            task_id = create_task(conn, run_id, task_name)

            print(f"Task ID: {task_id}")

            try:
                records_read, records_written = load_table(
                    conn, table_key
                )

                finish_task(
                    conn,
                    task_id,
                    "success",
                    records_read,
                    records_written,
                )

                total_read += records_read
                total_written += records_written

            except Exception as exc:
                error_message = str(exc)[:4000]

                finish_task(
                    conn,
                    task_id,
                    "failed",
                    error_message=error_message,
                )

                finish_pipeline_run(
                    conn,
                    run_id,
                    "failed",
                    total_read,
                    total_written,
                    error_message,
                )

                print(f"\nTask failed: {task_name}")
                raise

        finish_pipeline_run(
            conn,
            run_id,
            "success",
            total_read,
            total_written,
        )

        print("\nPipeline completed successfully.")
        print(f"Total records read: {total_read:,}")
        print(f"Total records written: {total_written:,}")

    except Exception:
        print("\nPipeline failed.")
        raise

    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(
        description="Load KuaiRand Gold datasets into PostgreSQL."
    )

    group = parser.add_mutually_exclusive_group(required=True)

    group.add_argument(
        "--table",
        choices=list(TABLES.keys()),
        help="Load one Gold table.",
    )

    group.add_argument(
        "--all",
        action="store_true",
        help="Load all Gold tables in one pipeline run.",
    )

    args = parser.parse_args()

    if args.all:
        table_keys = list(TABLES.keys())
    else:
        table_keys = [args.table]

    run_pipeline(table_keys)


if __name__ == "__main__":
    main()