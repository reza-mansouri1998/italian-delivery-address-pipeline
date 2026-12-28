"""Gold address reconciliation layer."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

PHARMACIES_TABLE = "italian_delivery.silver.pharmacies"
ADDRESSES_TABLE = "italian_delivery.silver.addresses"

MATCH_KEYS = [
    "municipality_code",
    "street_name",
    "civic_number",
    "suffix",
]

REVIEW_STATUSES = [
    "SOURCE_CONFLICT",
    "MISSING_ADDRESS",
    "UNSUPPORTED_FORMAT",
]


def find_address_candidates(
    pharmacies: DataFrame,
    addresses: DataFrame,
) -> DataFrame:
    """Count eligible official reference rows for each pharmacy."""

    eligible = pharmacies.filter(F.col("pre_match_status") == "READY_FOR_MATCH").select(
        "pharmacy_id", *MATCH_KEYS
    )

    # Broadcast the smaller pharmacy key dataset.
    matches = addresses.join(
        F.broadcast(eligible),
        on=MATCH_KEYS,
        how="inner",
    )

    # Count reference rows, not distinct IDs.
    return matches.groupBy("pharmacy_id").agg(
        F.count("*").alias("candidate_count"),
        F.max("access_id").alias("candidate_access_id"),
        F.max(
            F.when(
                F.trim(F.col("specificita")) != "",
                1,
            ).otherwise(0)
        ).alias("has_special_numbering"),
    )


def classify_delivery_sites(
    pharmacies: DataFrame,
    candidates: DataFrame,
) -> DataFrame:
    """Return one reconciliation result per prepared pharmacy."""

    # Retain pharmacies that have no matching reference row.
    result = pharmacies.join(
        candidates,
        on="pharmacy_id",
        how="left",
    ).withColumn(
        "candidate_count",
        F.coalesce(F.col("candidate_count"), F.lit(0)).cast("bigint"),
    )

    result = result.withColumn(
        "resolution",
        F.when(
            F.col("pre_match_status").isin(*REVIEW_STATUSES),
            F.col("pre_match_status"),
        )
        .when(F.col("candidate_count") == 0, "NO_EXACT_MATCH")
        .when(F.col("candidate_count") > 1, "MULTIPLE_MATCHES")
        .when(F.col("has_special_numbering") == 1, "SPECIAL_NUMBERING")
        .otherwise("UNIQUE_MATCH"),
    )

    # Only unambiguous ordinary addresses receive an official access ID.
    result = result.withColumn(
        "access_id",
        F.when(
            F.col("resolution") == "UNIQUE_MATCH",
            F.col("candidate_access_id"),
        ).cast("bigint"),
    )

    return result.select(
        "pharmacy_id",
        "municipality_code",
        "source_address",
        "candidate_count",
        "resolution",
        "access_id",
    )


def main() -> None:
    """Execute the Gold matching preview without publishing a table."""

    print("Starting Gold address reconciliation preview.")

    spark = SparkSession.builder.getOrCreate()

    pharmacies = spark.table(PHARMACIES_TABLE)
    addresses = spark.table(ADDRESSES_TABLE)

    valid_statuses = ["READY_FOR_MATCH", *REVIEW_STATUSES]

    unexpected = pharmacies.filter(
        F.col("pre_match_status").isNull() | ~F.col("pre_match_status").isin(*valid_statuses)
    )

    if unexpected.limit(1).count() > 0:
        raise ValueError("Unexpected pharmacy pre-match status.")

    candidates = find_address_candidates(pharmacies, addresses)

    print("\n--- MATCHING EXECUTION PLAN ---")
    candidates.explain(mode="formatted")

    result = classify_delivery_sites(pharmacies, candidates)

    print("\n--- GOLD RESOLUTION COUNTS ---")
    result.groupBy("resolution").count().orderBy("resolution").show(truncate=False)

    print("\n--- RECONCILIATION EXAMPLES ---")
    result.filter(F.col("pharmacy_id").isin("336", "2676", "17744", "15335")).orderBy(
        "pharmacy_id"
    ).show(truncate=False)

    print("Gold matching preview completed successfully.")
    print("No Gold table has been published.")


if __name__ == "__main__":
    main()
