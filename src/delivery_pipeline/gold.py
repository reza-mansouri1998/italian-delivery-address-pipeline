"""Gold address reconciliation layer."""

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

PHARMACIES_TABLE = "italian_delivery.silver.pharmacies"
ADDRESSES_TABLE = "italian_delivery.silver.addresses"

GOLD_SCHEMA = [
    ("pharmacy_id", "string"),
    ("municipality_code", "string"),
    ("source_address", "string"),
    ("candidate_count", "bigint"),
    ("resolution", "string"),
    ("access_id", "bigint"),
]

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


def validate_gold_candidates(
    spark: SparkSession,
    pharmacies: DataFrame,
    result: DataFrame,
    project_root: Path,
) -> None:
    """Stop publication when the output violates the data contract."""

    if result.dtypes != GOLD_SCHEMA:
        raise ValueError(f"Unexpected Gold schema: {result.dtypes}")

    pharmacies.select(
        "pharmacy_id",
        "pre_match_status",
    ).createOrReplaceTempView("selected_pharmacies")

    result.createOrReplaceTempView("gold_candidates")

    checks_path = project_root / "sql" / "quality_checks.sql"
    checks_sql = checks_path.read_text(encoding="utf-8")

    metrics = spark.sql(checks_sql).first()

    if metrics is None:
        raise ValueError("Gold quality checks returned no result.")

    values = metrics.asDict()
    selected_rows = values.pop("selected_rows")
    candidate_rows = values.pop("candidate_rows")

    print("\n--- MANDATORY GOLD QUALITY CHECKS ---")
    print(f"Selected pharmacy rows: {selected_rows:,}")
    print(f"Gold candidate rows: {candidate_rows:,}")

    row_count_ok = selected_rows > 0 and candidate_rows == selected_rows
    failures = []

    for check_name, violations in values.items():
        status = "PASS" if violations == 0 else "FAIL"
        print(f"{status}: {check_name} = {violations}")

        if violations != 0:
            failures.append(check_name)

    if not row_count_ok:
        failures.append("nonempty_and_equal_row_counts")

    if failures:
        raise ValueError("Gold quality checks failed: " + ", ".join(failures))

    print("All mandatory Gold quality checks passed.")


def main() -> None:
    """Execute the Gold matching preview without publishing a table."""

    parser = argparse.ArgumentParser(
        description="Preview and validate Gold reconciliation results."
    )
    parser.add_argument("--project-root", required=True, type=Path)
    args = parser.parse_args()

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

    validate_gold_candidates(spark, pharmacies, result, args.project_root)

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
