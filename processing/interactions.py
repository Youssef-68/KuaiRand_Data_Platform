from pathlib import Path
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    DoubleType,
)

from processing.schemas import INTERACTIONS_SCHEMA
from utils.spark_session import get_spark


# Project Paths

PROJECT_DIR = Path(__file__).resolve().parent.parent

BRONZE_DIR = PROJECT_DIR / "data" / "bronze"
SILVER_DIR = PROJECT_DIR / "data" / "silver" / "interactions"


# Source Files

SOURCE_FILES = {
    "log_random_4_22_to_5_08_1k.csv": 1,
    "log_standard_4_08_to_4_21_1k.csv": 0,
    "log_standard_4_22_to_5_08_1k.csv": 0,
}


# Helper Functions

def read_interaction_file(spark, filename, expected_is_rand):

    file_path = str(BRONZE_DIR / filename)

    # Read all columns as strings first.
    raw_schema = StructType([
        StructField(field.name, StringType(), True)
        for field in INTERACTIONS_SCHEMA.fields
    ])

    df = (
        spark.read
        .option("header", True)
        .option("encoding", "UTF-8")
        .option("mode", "FAILFAST")
        .schema(raw_schema)
        .csv(file_path)
    )

    # Add source information.
    df = df.withColumn(
        "source_file",
        F.lit(filename)
    )

    # Convert columns according to the defined schema.
    for field in INTERACTIONS_SCHEMA.fields:

        column = field.name
        data_type = field.dataType

        if isinstance(data_type, (IntegerType, LongType, DoubleType)):
            df = df.withColumn(
                column,
                F.col(column).cast(data_type)
            )

    # Parse the event date without replacing the original column.
    df = df.withColumn(
        "event_date",
        F.to_date(F.col("date"), "yyyyMMdd")
    )

    # Validate the random/standard source flag.
    df = df.withColumn(
        "expected_is_rand",
        F.lit(expected_is_rand)
    )

    return df


def validate_interactions(df):

    print("\nINTERACTIONS VALIDATION =")

    # Required columns.
    required_columns = [
        "user_id",
        "video_id",
        "date",
        "event_date",
        "hourmin",
        "time_ms",
        "is_rand",
    ]

    required_nulls = df.select([
        F.sum(
            F.when(F.col(c).isNull(), 1).otherwise(0)
        ).alias(c)
        for c in required_columns
    ])

    print("\nRequired column null counts:")
    required_nulls.show(truncate=False)

    # Check action columns.
    action_columns = [
        "is_click",
        "is_like",
        "is_follow",
        "is_comment",
        "is_forward",
        "is_hate",
        "long_view",
        "is_profile_enter",
        "is_rand",
    ]

    invalid_actions = []

    for column in action_columns:
        invalid_actions.append(
            F.sum(
                F.when(
                    F.col(column).isNull()
                    | (~F.col(column).isin(0, 1)),
                    1
                ).otherwise(0)
            ).alias(column)
        )

    print("\nInvalid action values:")
    df.agg(*invalid_actions).show(truncate=False)

    # Check consistency between source and is_rand.
    source_mismatches = df.filter(
        F.col("is_rand") != F.col("expected_is_rand")
    ).count()

    print("Source flag mismatches:", source_mismatches)

    # Check required fields.
    invalid_required = df.filter(
        F.col("user_id").isNull()
        | F.col("video_id").isNull()
        | F.col("event_date").isNull()
        | F.col("hourmin").isNull()
        | F.col("time_ms").isNull()
        | F.col("is_rand").isNull()
    ).count()

    invalid_action_rows = df.filter(
        F.expr(
            " OR ".join([
                f"{column} IS NULL OR {column} NOT IN (0, 1)"
                for column in action_columns
            ])
        )
    ).count()

    if invalid_required > 0:
        raise ValueError(
            f"Found {invalid_required} rows with invalid required fields."
        )

    if invalid_action_rows > 0:
        raise ValueError(
            f"Found {invalid_action_rows} rows with invalid action values."
        )

    if source_mismatches > 0:
        raise ValueError(
            f"Found {source_mismatches} source flag mismatches."
        )

    print("\nAll required interaction checks passed.")


# Main Processing

def main():

    spark = get_spark("KuaiRand-Silver-Interactions")

    try:

        print("\nSTARTING INTERACTIONS PROCESSING =")

        dataframes = []

        # Read all source files.
        for filename, expected_is_rand in SOURCE_FILES.items():

            print(f"\nReading: {filename}")

            df = read_interaction_file(
                spark,
                filename,
                expected_is_rand
            )

            row_count = df.count()

            print("Rows:", f"{row_count:,}")

            dataframes.append(df)

        # Combine all interaction logs.
        print("\nCOMBINING FILES =")

        interactions_df = dataframes[0]

        for df in dataframes[1:]:
            interactions_df = interactions_df.unionByName(df)

        total_rows = interactions_df.count()

        print("Combined rows:", f"{total_rows:,}")

        # Validate the combined dataset.
        validate_interactions(interactions_df)

        # Final summary.
        print("\nFINAL SUMMARY =")

        interactions_df.groupBy(
            "source_file",
            "is_rand"
        ).count().orderBy(
            "source_file"
        ).show(truncate=False)

        interactions_df.groupBy(
            "event_date"
        ).count().orderBy(
            "event_date"
        ).show(10, truncate=False)

        print("\nFINAL SCHEMA =")
        interactions_df.printSchema()

        # Remove helper column before saving.
        silver_df = interactions_df.drop("expected_is_rand")

        # Save as Parquet.
        print("\nSAVING SILVER DATA =")

        (
            silver_df.write
            .mode("overwrite")
            .parquet(str(SILVER_DIR))
        )

        print("Saved to:", SILVER_DIR)
        print("Total saved rows:", f"{total_rows:,}")

        print("\nInteractions processing completed successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()