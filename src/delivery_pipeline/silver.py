"""Silver transformation layer."""

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Configuration
PHARMACIES_TABLE = "italian_delivery.bronze.pharmacies_raw"
CUTOFF_DATE = date(2026, 12, 24)
DATE_FORMAT = "dd/MM/yyyy"

ADDRESS_PATTERN = r"^([^,]+), *([0-9]+) *(?:/? *([A-Z]))?$"


def select_valid_pharmacies(
    df: DataFrame,
    cutoff: date,
) -> DataFrame:
    """Select pharmacy records valid on the cutoff date."""

    df = df.select(
        "cod_farmacia",
        "cod_comune",
        "indirizzo",
        "data_inizio_validita",
        "data_fine_validita",
    )

    df = df.withColumn(
        "valid_from",
        F.try_to_timestamp(
            F.col("data_inizio_validita"),
            F.lit(DATE_FORMAT),
        ).cast("date"),
    ).withColumn(
        "valid_to",
        F.try_to_timestamp(
            F.col("data_fine_validita"),
            F.lit(DATE_FORMAT),
        ).cast("date"),
    )

    invalid_dates = df.filter(
        F.col("valid_from").isNull()
        | F.col("data_fine_validita").isNull()
        | ((F.col("data_fine_validita") != "-") & F.col("valid_to").isNull())
    )

    invalid_count = invalid_dates.count()

    if invalid_count > 0:
        raise ValueError(f"Found {invalid_count} records with invalid validity dates.")

    selected = df.filter(
        (F.col("valid_from") <= F.lit(cutoff))
        & ((F.col("data_fine_validita") == "-") | (F.col("valid_to") >= F.lit(cutoff)))
    )

    invalid_ids = selected.filter(
        F.col("cod_farmacia").isNull() | (F.trim(F.col("cod_farmacia")) == "")
    )

    if invalid_ids.limit(1).count() > 0:
        raise ValueError("Selected pharmacy records have missing identifiers.")

    return selected


def prepare_pharmacies(df: DataFrame) -> DataFrame:
    """Detect conflicts and prepare pharmacy address matching keys."""

    # Create one record per pharmacy identifier.
    grouped = df.groupBy("cod_farmacia").agg(
        F.count("*").alias("source_record_count"),
        F.when(
            F.count("*") == 1,
            F.max("cod_comune"),
        ).alias("municipality_code"),
        F.when(
            F.count("*") == 1,
            F.max("indirizzo"),
        ).alias("source_address"),
    )

    grouped = grouped.withColumnRenamed(
        "cod_farmacia",
        "pharmacy_id",
    )

    # Normalize addresses without modifying original values.
    normalized = grouped.withColumn(
        "normalized_address",
        F.upper(
            F.trim(
                F.regexp_replace(
                    F.col("source_address"),
                    r" +",
                    " ",
                )
            )
        ),
    )

    # Classify addresses before matching.
    classified = normalized.withColumn(
        "pre_match_status",
        F.when(
            F.col("source_record_count") > 1,
            "SOURCE_CONFLICT",
        )
        .when(
            F.col("normalized_address").isNull() | F.col("normalized_address").isin("", "-"),
            "MISSING_ADDRESS",
        )
        .when(
            ~F.col("normalized_address").rlike(ADDRESS_PATTERN),
            "UNSUPPORTED_FORMAT",
        )
        .otherwise("READY_FOR_MATCH"),
    )

    # Extract matching components only from eligible addresses.
    ready = F.col("pre_match_status") == "READY_FOR_MATCH"

    prepared = (
        classified.withColumn(
            "street_name",
            F.when(
                ready,
                F.trim(
                    F.regexp_extract(
                        "normalized_address",
                        ADDRESS_PATTERN,
                        1,
                    )
                ),
            ),
        )
        .withColumn(
            "civic_number",
            F.when(
                ready,
                F.regexp_extract(
                    "normalized_address",
                    ADDRESS_PATTERN,
                    2,
                ),
            ),
        )
        .withColumn(
            "suffix",
            F.when(
                ready,
                F.regexp_extract(
                    "normalized_address",
                    ADDRESS_PATTERN,
                    3,
                ),
            ),
        )
    )

    return prepared


def main() -> None:
    """Execute Silver pharmacy transformations."""

    print("Starting Silver transformation.")
    print(f"Snapshot cutoff: {CUTOFF_DATE}")

    spark = SparkSession.builder.getOrCreate()

    pharmacies = spark.table(PHARMACIES_TABLE)

    print(f"Bronze pharmacy records: {pharmacies.count():,}")

    selected = select_valid_pharmacies(
        pharmacies,
        CUTOFF_DATE,
    )

    print(f"Valid pharmacy records: {selected.count():,}")

    prepared = prepare_pharmacies(selected)

    print(f"Prepared pharmacy records: {prepared.count():,}")

    print("\n--- PHARMACY PRE-MATCH VALIDATION ---")

    prepared.groupBy("pre_match_status").count().orderBy("pre_match_status").show(truncate=False)

    print("\n--- CONFLICTING RECORDS ---")

    prepared.filter(F.col("pre_match_status") == "SOURCE_CONFLICT").show(truncate=False)

    print("Silver pharmacy transformation completed successfully.")


if __name__ == "__main__":
    main()
