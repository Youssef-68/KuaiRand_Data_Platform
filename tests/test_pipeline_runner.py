import pytest

import pipeline_runner


class FakeConnection:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


def setup_fake_database(monkeypatch):
    connection = FakeConnection()
    task_log = []
    pipeline_log = []

    monkeypatch.setattr(
        pipeline_runner.db_loader,
        "get_connection",
        lambda: connection,
    )

    monkeypatch.setattr(
        pipeline_runner.db_loader,
        "create_pipeline_run",
        lambda conn: 101,
    )

    monkeypatch.setattr(
        pipeline_runner.db_loader,
        "create_task",
        lambda conn, run_id, task_name: task_name,
    )

    def finish_task(conn, task_id, status, **kwargs):
        task_log.append((task_id, status))

    def finish_pipeline_run(conn, run_id, status, **kwargs):
        pipeline_log.append((run_id, status))

    monkeypatch.setattr(
        pipeline_runner.db_loader,
        "finish_task",
        finish_task,
    )

    monkeypatch.setattr(
        pipeline_runner.db_loader,
        "finish_pipeline_run",
        finish_pipeline_run,
    )

    return connection, task_log, pipeline_log


def test_pipeline_runner_success(monkeypatch):
    connection, task_log, pipeline_log = setup_fake_database(monkeypatch)

    monkeypatch.setattr(
        pipeline_runner,
        "PROCESSING_STAGES",
        [("test_processing", lambda: None)],
    )

    monkeypatch.setattr(
        pipeline_runner,
        "DATABASE_TABLES",
        ["user_engagement"],
    )

    monkeypatch.setattr(
        pipeline_runner.db_loader,
        "load_table",
        lambda conn, table: (100, 100),
    )

    pipeline_runner.run_pipeline()

    assert task_log == [
        ("test_processing", "success"),
        ("load_user_engagement", "success"),
    ]

    assert pipeline_log == [(101, "success")]
    assert connection.closed is True


def test_pipeline_runner_stops_after_failure(monkeypatch):
    connection, task_log, pipeline_log = setup_fake_database(monkeypatch)

    executed_stages = []

    def failing_stage():
        executed_stages.append("failing_stage")
        raise ValueError("Test failure")

    def stage_after_failure():
        executed_stages.append("stage_after_failure")

    monkeypatch.setattr(
        pipeline_runner,
        "PROCESSING_STAGES",
        [
            ("failing_stage", failing_stage),
            ("stage_after_failure", stage_after_failure),
        ],
    )

    monkeypatch.setattr(pipeline_runner, "DATABASE_TABLES", [])

    with pytest.raises(ValueError, match="Test failure"):
        pipeline_runner.run_pipeline()

    assert executed_stages == ["failing_stage"]
    assert task_log == [("failing_stage", "failed")]
    assert pipeline_log == [(101, "failed")]
    assert connection.closed is True

def test_pipeline_runner_stops_after_database_load_failure(monkeypatch):
    connection, task_log, pipeline_log = setup_fake_database(monkeypatch)

    loaded_tables = []

    monkeypatch.setattr(
        pipeline_runner,
        "PROCESSING_STAGES",
        [("test_processing", lambda: None)],
    )

    monkeypatch.setattr(
        pipeline_runner,
        "DATABASE_TABLES",
        ["user_engagement", "video_performance"],
    )

    def failing_load_table(conn, table):
        loaded_tables.append(table)

        if table == "user_engagement":
            raise ValueError("Database loading failed")

        return 100, 100

    monkeypatch.setattr(
        pipeline_runner.db_loader,
        "load_table",
        failing_load_table,
    )

    with pytest.raises(ValueError, match="Database loading failed"):
        pipeline_runner.run_pipeline()

    assert loaded_tables == ["user_engagement"]

    assert task_log == [
        ("test_processing", "success"),
        ("load_user_engagement", "failed"),
    ]

    assert pipeline_log == [(101, "failed")]
    assert connection.closed is True
