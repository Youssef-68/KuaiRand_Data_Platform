import csv
from pathlib import Path


PROJECT_DIR = Path(__file__).resolve().parent.parent
BRONZE_DIR = PROJECT_DIR / "data" / "bronze"


EXPECTED_FILES = {
    "log_random_4_22_to_5_08_1k.csv": 19,
    "log_standard_4_08_to_4_21_1k.csv": 19,
    "log_standard_4_22_to_5_08_1k.csv": 19,
    "user_features_1k.csv": 31,
    "video_features_basic_1k.csv": 12,
    "video_features_statistic_1k.csv": 52,
}


def validate_file(file_path: Path, expected_columns: int):
    if not file_path.exists():
        raise FileNotFoundError(f"Missing file: {file_path.name}")

    if file_path.stat().st_size == 0:
        raise ValueError(f"Empty file: {file_path.name}")

    with file_path.open(
        "r", encoding="utf-8-sig", newline=""
    ) as file:
        reader = csv.reader(file)

        header = next(reader, None)

        if header is None:
            raise ValueError(f"Missing header: {file_path.name}")

        if len(header) != expected_columns:
            raise ValueError(
                f"Unexpected column count in {file_path.name}: "
                f"expected {expected_columns}, got {len(header)}"
            )

        if not all(header):
            raise ValueError(f"Empty column name: {file_path.name}")

        first_row = next(reader, None)

        if first_row is None:
            raise ValueError(f"No data rows: {file_path.name}")

        if len(first_row) != len(header):
            raise ValueError(f"Invalid first row: {file_path.name}")

    return {
        "file": file_path.name,
        "columns": len(header),
        "size_mb": round(file_path.stat().st_size / (1024**2), 2),
        "status": "VALID",
    }


def validate_bronze():
    results = []

    for filename, expected_columns in EXPECTED_FILES.items():
        file_path = BRONZE_DIR / filename

        result = validate_file(file_path, expected_columns)
        results.append(result)

    return results


if __name__ == "__main__":
    print("Starting Bronze validation...\n")

    results = validate_bronze()

    for result in results:
        print(
            f"[{result['status']}] "
            f"{result['file']} | "
            f"{result['columns']} columns | "
            f"{result['size_mb']} MB"
        )

    print("\nAll Bronze files passed validation.")