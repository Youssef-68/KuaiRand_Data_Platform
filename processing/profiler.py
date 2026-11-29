from pathlib import Path
from pyspark.sql import SparkSession


PROJECT_DIR = Path(__file__).resolve().parent.parent
BRONZE_DIR = PROJECT_DIR / "data" / "bronze"

DATASETS = {
    "random_log": "log_random_4_22_to_5_08_1k.csv",
    "standard_log_old": "log_standard_4_08_to_4_21_1k.csv",
    "standard_log_new": "log_standard_4_22_to_5_08_1k.csv",
    "users": "user_features_1k.csv",
    "videos_basic": "video_features_basic_1k.csv",
    "videos_statistics": "video_features_statistic_1k.csv",
}


def create_spark_session():
    return (
        SparkSession.builder
        .appName("KuaiRand-Data-Profiler")
        .master("local[2]")
        .getOrCreate()
    )


def load_dataset(spark, filename):
    file_path = BRONZE_DIR / filename

    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("encoding", "UTF-8")
        .option("mode", "PERMISSIVE")
        .csv(str(file_path))
    )


def profile_dataset(spark, dataset_name, filename, sample_rows=5):
    print("\n" + "=" * 80)
    print(f"DATASET: {dataset_name}")
    print(f"FILE: {filename}")
    print("=" * 80)

    df = load_dataset(spark, filename)

    print("\n--- SCHEMA ---")
    df.printSchema()

    print("\n--- COLUMNS ---")
    print(f"Total columns: {len(df.columns)}")
    print(df.columns)

    print(f"\n--- FIRST {sample_rows} ROWS ---")
    df.show(sample_rows, truncate=False, vertical=False)

    print("\n--- SAMPLE NULL COUNTS ---")
    sample_df = df.limit(sample_rows)

    for column in df.columns:
        null_count = sample_df.filter(
            sample_df[column].isNull() |
            (sample_df[column] == "")
        ).count()

        if null_count > 0:
            print(f"{column}: {null_count}/{sample_rows}")

    print("\n--- END OF DATASET PROFILE ---")


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        for dataset_name, filename in DATASETS.items():
            profile_dataset(
                spark,
                dataset_name,
                filename,
                sample_rows=5
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()