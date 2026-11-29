
import processing.gold_quality_checks as checks


# --------------------------------------------------
# Helpers
# --------------------------------------------------

def write_gold_dataset(spark, tmp_path, monkeypatch, rows):
    gold_dir = tmp_path / "gold"
    dataset_path = gold_dir / "test_dataset"

    df = spark.createDataFrame(
        rows,
        schema=[
            "user_id",
            "total_interactions",
            "click_rate",
        ],
    )

    df.write.mode("overwrite").parquet(str(dataset_path))

    monkeypatch.setattr(checks, "GOLD_DIR", gold_dir)
    monkeypatch.setattr(checks, "EXPECTED_INTERACTIONS", 3)

    config = {
        "keys": ["user_id"],
        "rates": ["click_rate"],
        "interaction_column": "total_interactions",
    }

    return config


# --------------------------------------------------
# Tests
# --------------------------------------------------

def test_check_dataset_success(spark, tmp_path, monkeypatch):
    config = write_gold_dataset(
        spark,
        tmp_path,
        monkeypatch,
        [
            (1, 2, 0.5),
            (2, 1, 1.0),
        ],
    )

    result = checks.check_dataset(
        spark,
        "test_dataset",
        config,
    )

    assert result is True


def test_check_dataset_duplicate_keys(spark, tmp_path, monkeypatch):
    config = write_gold_dataset(
        spark,
        tmp_path,
        monkeypatch,
        [
            (1, 2, 0.5),
            (1, 1, 0.7),
        ],
    )

    result = checks.check_dataset(
        spark,
        "test_dataset",
        config,
    )

    assert result is False


def test_check_dataset_null_keys(spark, tmp_path, monkeypatch):
    config = write_gold_dataset(
        spark,
        tmp_path,
        monkeypatch,
        [
            (1, 2, 0.5),
            (None, 1, 0.7),
        ],
    )

    result = checks.check_dataset(
        spark,
        "test_dataset",
        config,
    )

    assert result is False


def test_check_dataset_invalid_rates(spark, tmp_path, monkeypatch):
    config = write_gold_dataset(
        spark,
        tmp_path,
        monkeypatch,
        [
            (1, 2, 0.5),
            (2, 1, 1.5),
        ],
    )

    result = checks.check_dataset(
        spark,
        "test_dataset",
        config,
    )

    assert result is False


def test_check_dataset_interaction_total_mismatch(
    spark,
    tmp_path,
    monkeypatch,
):
    config = write_gold_dataset(
        spark,
        tmp_path,
        monkeypatch,
        [
            (1, 2, 0.5),
            (2, 2, 0.7),
        ],
    )

    result = checks.check_dataset(
        spark,
        "test_dataset",
        config,
    )

    assert result is False
