from pathlib import Path
from pyspark.sql import SparkSession, functions as F


PROJECT_DIR = Path(__file__).resolve().parent.parent
BRONZE_DIR = PROJECT_DIR / "data" / "bronze"

FILENAME = "video_features_statistic_1k.csv"


def create_spark():
    return (
        SparkSession.builder
        .appName("KuaiRand-Statistics-Checks")
        .master("local[2]")
        .getOrCreate()
    )


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        path = str(BRONZE_DIR / FILENAME)

        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .option("encoding", "UTF-8")
            .csv(path)
        )

        print("\nBASIC INFORMATION =")
        print("Columns:", len(df.columns))
        print("Schema:")
        df.printSchema()

        print("\nROW AND ID COUNTS =")
        df.agg(
            F.count("*").alias("row_count"),
            F.countDistinct("video_id").alias("distinct_video_ids"),
            F.sum(
                F.when(
                    F.col("video_id").isNull()
                    | (F.trim(F.col("video_id")) == ""),
                    1
                ).otherwise(0)
            ).alias("null_video_ids")
        ).show(truncate=False)

        print("\nDUPLICATE VIDEO IDS =")
        df.groupBy("video_id") \
            .count() \
            .filter(F.col("count") > 1) \
            .orderBy(F.desc("count")) \
            .show(10, truncate=False)

        print("\nNULL COUNTS =")
        df.select([
            F.sum(
                F.when(
                    F.col(c).isNull() | (F.trim(F.col(c)) == ""),
                    1
                ).otherwise(0)
            ).alias(c)
            for c in df.columns
        ]).show(truncate=False)

        print("\nSAMPLE ROWS =")
        df.show(5, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()