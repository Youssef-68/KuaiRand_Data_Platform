import pytest
from ingestion import validator

def create_csv(path, content):
    path.write_text(content, encoding="utf-8")


def test_validate_file_success(tmp_path):
    file_path = tmp_path / "sample.csv"
    create_csv(file_path, "user_id,video_id\n1,100\n")

    result = validator.validate_file(file_path, 2)

    assert result["file"] == "sample.csv"
    assert result["columns"] == 2
    assert result["status"] == "VALID"


def test_validate_file_missing(tmp_path):
    file_path = tmp_path / "missing.csv"

    with pytest.raises(FileNotFoundError):
        validator.validate_file(file_path, 2)


def test_validate_file_empty(tmp_path):
    file_path = tmp_path / "empty.csv"
    file_path.write_text("", encoding="utf-8")

    with pytest.raises(ValueError, match="Empty file"):
        validator.validate_file(file_path, 2)


def test_validate_file_wrong_column_count(tmp_path):
    file_path = tmp_path / "wrong_columns.csv"
    create_csv(file_path, "user_id,video_id\n1,100\n")

    with pytest.raises(ValueError, match="Unexpected column count"):
        validator.validate_file(file_path, 3)


def test_validate_file_empty_column_name(tmp_path):
    file_path = tmp_path / "empty_header.csv"
    create_csv(file_path, "user_id,\n1,100\n")

    with pytest.raises(ValueError, match="Empty column name"):
        validator.validate_file(file_path, 2)


def test_validate_file_without_data(tmp_path):
    file_path = tmp_path / "header_only.csv"
    create_csv(file_path, "user_id,video_id\n")

    with pytest.raises(ValueError, match="No data rows"):
        validator.validate_file(file_path, 2)


def test_validate_file_invalid_first_row(tmp_path):
    file_path = tmp_path / "invalid_row.csv"
    create_csv(file_path, "user_id,video_id\n1\n")

    with pytest.raises(ValueError, match="Invalid first row"):
        validator.validate_file(file_path, 2)


def test_validate_bronze_all_files(tmp_path, monkeypatch):
    expected_files = {
        "interactions.csv": 2,
        "users.csv": 3,
    }

    for filename, columns_count in expected_files.items():
        header = ",".join(
            f"column_{i}" for i in range(columns_count)
        )
        row = ",".join("1" for _ in range(columns_count))

        create_csv(
            tmp_path / filename,
            f"{header}\n{row}\n",
        )

    monkeypatch.setattr(validator, "BRONZE_DIR", tmp_path)
    monkeypatch.setattr(validator, "EXPECTED_FILES", expected_files)

    results = validator.validate_bronze()

    assert len(results) == 2
    assert all(result["status"] == "VALID" for result in results)
