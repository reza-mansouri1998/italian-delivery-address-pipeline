"""Silver transformation layer."""

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Configuration
PHARMACIES_TABLE = "italian_delivery.bronze.pharmacies_raw"
CUTOFF_DATE = date(2026, 12, 24)
DATE_FORMAT = "dd/MM/yyyy"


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

    # Convert source strings into proper dates.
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

    # Detect malformed or missing validity dates.
    invalid_dates = df.filter(
        F.col("valid_from").isNull()
        | F.col("data_fine_validita").isNull()
        | ((F.col("data_fine_validita") != "-") & F.col("valid_to").isNull())
    )

    invalid_count = invalid_dates.count()

    if invalid_count > 0:
        raise ValueError(f"Found {invalid_count} records with invalid validity dates.")

    # Apply the snapshot validity conditions.
    selected = df.filter(
        (F.col("valid_from") <= F.lit(cutoff))
        & ((F.col("data_fine_validita") == "-") | (F.col("valid_to") >= F.lit(cutoff)))
    )

    # Reject missing pharmacy identifiers.
    invalid_ids = selected.filter(
        F.col("cod_farmacia").isNull() | (F.trim(F.col("cod_farmacia")) == "")
    )

    if invalid_ids.limit(1).count() > 0:
        raise ValueError("Selected pharmacy records have missing identifiers.")

    return selected


def main() -> None:
    """Execute the current Silver transformation step."""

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

    grouped = selected.groupBy("cod_farmacia").count()

    print(f"Distinct pharmacy IDs: {grouped.count():,}")

    conflicts = grouped.filter(F.col("count") > 1)

    print(f"Conflicting pharmacy IDs: {conflicts.count():,}")

    print("Silver pharmacy selection completed successfully.")


if __name__ == "__main__":
    main()
