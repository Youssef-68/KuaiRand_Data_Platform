from pathlib import Path
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType,
    IntegerType,
    LongType,
    DoubleType,
    StructType,
    StructField,
)

from processing.schemas import USER_SCHEMA
from utils.spark_session import get_spark


# Project Paths

PROJECT_DIR = Path(__file__).resolve().parent.parent

BRONZE_DIR = PROJECT_DIR / "data" / "bronze"
SILVER_DIR = PROJECT_DIR / "data" / "silver" / "users"

SOURCE_FILE = "user_features_1k.csv"


# Read Raw Data

def read_users(spark):

    file_path = str(BRONZE_DIR / SOURCE_FILE)

    # Read all columns as strings first.
    raw_schema = StructType([
        StructField(field.name, StringType(), True)
        for field in USER_SCHEMA.fields
    ])

    df = (
        spark.read
        .option("header", True)
        .option("encoding", "UTF-8")
        .option("mode", "FAILFAST")
        .schema(raw_schema)
        .csv(file_path)
    )

    return df


# Type Conversion

def cast_user_columns(df):

    for field in USER_SCHEMA.fields:

        column = field.name
        data_type = field.dataType

        if isinstance(data_type, StringType):
            continue

        if isinstance(data_type, LongType):
            sql_type = "BIGINT"

        elif isinstance(data_type, IntegerType):
            sql_type = "INT"

        elif isinstance(data_type, DoubleType):
            sql_type = "DOUBLE"

        else:
            continue

        # try_cast prevents malformed values from stopping the job.
        df = df.withColumn(
            column,
            F.expr(f"try_cast(`{column}` AS {sql_type})")
        )

    return df


# Data Quality Checks

def validate_users(df, raw_df):

    print("\nUSERS VALIDATION =")

    total_rows = df.count()
    distinct_users = df.select("user_id").distinct().count()

    null_user_ids = df.filter(
        F.col("user_id").isNull()
    ).count()

    duplicate_users = (
        df.groupBy("user_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print("Total rows:", f"{total_rows:,}")
    print("Distinct users:", f"{distinct_users:,}")
    print("Null user IDs:", null_user_ids)
    print("Duplicate user IDs:", duplicate_users)

    # Check failed numeric conversions.
    numeric_columns = [
        field.name
        for field in USER_SCHEMA.fields
        if not isinstance(field.dataType, StringType)
    ]

    conversion_failures = []

    for column in numeric_columns:

        conversion_failures.append(
            F.sum(
                F.when(
                    F.col(column).isNull()
                    & F.col(f"raw_{column}").isNotNull()
                    & (F.trim(F.col(f"raw_{column}")) != ""),
                    1
                ).otherwise(0)
            ).alias(column)
        )

    print("\nNumeric conversion failures:")

    df.agg(*conversion_failures).show(truncate=False)

    # Inspect special categorical values.
    print("\nis_live_streamer distribution:")

    df.groupBy("is_live_streamer") \
        .count() \
        .orderBy("is_live_streamer") \
        .show(truncate=False)

    # Inspect missing one-hot features.
    onehot_columns = [
        f"onehot_feat{i}"
        for i in range(18)
    ]

    print("\nOne-hot feature null counts:")

    df.select([
        F.sum(
            F.when(F.col(c).isNull(), 1).otherwise(0)
        ).alias(c)
        for c in onehot_columns
    ]).show(truncate=False)

    # Required ID checks.
    if null_user_ids > 0:
        raise ValueError("Found null user IDs.")

    if duplicate_users > 0:
        raise ValueError("Found duplicate user IDs.")

    if total_rows != distinct_users:
        raise ValueError("User row count does not match distinct user count.")

    # Check conversion failures.
    failures = df.agg(*conversion_failures).first().asDict()

    failed_columns = {
        column: count
        for column, count in failures.items()
        if count is not None and count > 0
    }

    if failed_columns:
        raise ValueError(
            f"Numeric conversion failures detected: {failed_columns}"
        )

    print("\nAll required user checks passed.")


# Main Processing

def main():

    spark = get_spark("KuaiRand-Silver-Users")

    try:

        print("\nSTARTING USERS PROCESSING =")

        raw_df = read_users(spark)

        print("Raw rows:", f"{raw_df.count():,}")

        # Preserve original numeric values for conversion checks.
        df = raw_df

        numeric_columns = [
            field.name
            for field in USER_SCHEMA.fields
            if not isinstance(field.dataType, StringType)
        ]

        for column in numeric_columns:
            df = df.withColumnRenamed(
                column,
                f"raw_{column}"
            )

        for field in USER_SCHEMA.fields:
            if isinstance(field.dataType, StringType):
                continue

            column = field.name
            raw_column = f"raw_{column}"

            data_type = field.dataType

            if isinstance(data_type, LongType):
                sql_type = "BIGINT"
            elif isinstance(data_type, IntegerType):
                sql_type = "INT"
            elif isinstance(data_type, DoubleType):
                sql_type = "DOUBLE"
            else:
                continue

            df = df.withColumn(
                column,
                F.expr(f"try_cast(`{raw_column}` AS {sql_type})")
            )

        # Validate before removing helper columns.
        validate_users(df, raw_df=raw_df)

        # Select only the final schema columns.
        silver_df = df.select([
            field.name
            for field in USER_SCHEMA.fields
        ])

        print("\nFINAL SCHEMA =")
        silver_df.printSchema()

        print("\nSAMPLE ROWS =")
        silver_df.show(5, truncate=False)

        # Save Silver output.
        print("\nSAVING SILVER USERS")

        (
            silver_df.write
            .mode("overwrite")
            .parquet(str(SILVER_DIR))
        )

        print("Saved to:", SILVER_DIR)
        print("Saved rows:", f"{silver_df.count():,}")

        print("\nUsers processing completed successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()