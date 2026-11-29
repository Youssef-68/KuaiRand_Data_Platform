from pathlib import Path
from pyspark.sql import functions as F
from utils.spark_session import get_spark


PROJECT_DIR = Path(__file__).resolve().parent.parent

SILVER_PATH = (
    PROJECT_DIR / "data" / "silver" / "integrated_interactions"
)

GOLD_DIR = PROJECT_DIR / "data" / "gold"

EXPECTED_INTERACTIONS = 11_756_073


DATASETS = {
    "user_engagement": {
        "keys": ["user_id"],
        "rates": ["click_rate", "like_rate", "comment_rate"],
        "interaction_column": "total_interactions",
    },
    "video_performance": {
        "keys": ["video_id"],
        "rates": ["click_rate", "like_rate"],
        "interaction_column": "interaction_count",
    },
    "daily_activity": {
        "keys": ["event_date"],
        "rates": ["click_rate"],
        "interaction_column": "total_interactions",
    },
    "random_exposure_analysis": {
        "keys": ["event_date", "is_rand"],
        "rates": ["click_rate", "like_rate"],
        "interaction_column": "total_interactions",
    },
}


def check_dataset(spark, dataset_name, config):

    print(f"\n{dataset_name.upper()}:")

    path = GOLD_DIR / dataset_name
    df = spark.read.parquet(str(path))

    keys = config["keys"]
    rates = config["rates"]
    interaction_column = config["interaction_column"]

    # Build one aggregation for dataset-level quality metrics.
    expressions = [
        F.count("*").alias("row_count"),
        F.countDistinct(*keys).alias("distinct_keys"),
        F.sum(
            F.when(
                F.expr(
                    " OR ".join(
                        [f"`{key}` IS NULL" for key in keys]
                    )
                ),
                1
            ).otherwise(0)
        ).alias("null_key_rows"),
        F.sum(interaction_column).alias("total_interactions"),
    ]

    for rate in rates:
        expressions.append(
            F.sum(
                F.when(
                    (F.col(rate) < 0) | (F.col(rate) > 1),
                    1
                ).otherwise(0)
            ).alias(f"invalid_{rate}")
        )

    metrics = df.agg(*expressions).first().asDict()

    row_count = metrics["row_count"]
    distinct_keys = metrics["distinct_keys"]
    null_key_rows = metrics["null_key_rows"] or 0
    total_interactions = metrics["total_interactions"] or 0

    print(f"Rows: {row_count:,}")
    print(f"Distinct keys: {distinct_keys:,}")
    print(f"Null key rows: {null_key_rows:,}")
    print(f"Total interactions: {total_interactions:,}")

    errors = []

    if row_count != distinct_keys:
        errors.append("Duplicate keys detected")

    if null_key_rows > 0:
        errors.append("Null keys detected")

    if total_interactions != EXPECTED_INTERACTIONS:
        errors.append("Interaction total does not match Silver")

    for rate in rates:
        invalid_count = metrics[f"invalid_{rate}"] or 0

        print(f"Invalid {rate}: {invalid_count:,}")

        if invalid_count > 0:
            errors.append(f"Invalid values in {rate}")

    if errors:
        print("FAILED:")
        for error in errors:
            print(f" - {error}")
        return False

    print("PASSED")
    return True


def main():

    spark = get_spark("KuaiRand-Gold-Quality-Checks")

    try:

        print("Starting Gold Quality Checks...")

        silver = spark.read.parquet(str(SILVER_PATH))

        silver_count = silver.count()

        print(
            f"\nSilver integrated interactions: "
            f"{silver_count:,}"
        )

        if silver_count != EXPECTED_INTERACTIONS:
            raise ValueError(
                "Silver interaction count differs from "
                "the expected baseline."
            )

        results = {}

        for dataset_name, config in DATASETS.items():

            results[dataset_name] = check_dataset(
                spark,
                dataset_name,
                config
            )

        print("\nFINAL RESULTS =")

        for dataset_name, passed in results.items():
            status = "PASSED" if passed else "FAILED"
            print(f"{dataset_name}: {status}")

        if all(results.values()):
            print("\nAll Gold quality checks passed.")
        else:
            raise ValueError(
                "One or more Gold quality checks failed."
            )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()