"""Silver transformation layer."""

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Configuration
ADDRESSES_TABLE = "italian_delivery.bronze.addresses_raw"
PHARMACIES_TABLE = "italian_delivery.bronze.pharmacies_raw"

SILVER_ADDRESSES_TABLE = "italian_delivery.silver.addresses"
SILVER_PHARMACIES_TABLE = "italian_delivery.silver.pharmacies"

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


def prepare_addresses(df: DataFrame) -> DataFrame:
    """Prepare eligible national reference addresses."""

    eligible = df.filter(
        F.col("METRICO").isNull() & F.col("PROGRESSIVO_SNC").isNull() & F.col("CIVICO").isNotNull()
    )

    # Convert the official access identifier to BIGINT.
    eligible = eligible.withColumn(
        "access_id",
        F.expr("try_cast(PROGRESSIVO_ACCESSO AS BIGINT)"),
    )

    # Reject malformed non-null access identifiers.
    invalid_ids = eligible.filter(
        F.col("PROGRESSIVO_ACCESSO").isNotNull() & F.col("access_id").isNull()
    )

    if invalid_ids.limit(1).count() > 0:
        raise ValueError("Invalid national reference access identifiers.")

    prepared = eligible.select(
        F.col("CODICE_ISTAT").alias("municipality_code"),
        F.upper(
            F.trim(
                F.regexp_replace(
                    F.col("ODONIMO"),
                    r" +",
                    " ",
                )
            )
        ).alias("street_name"),
        F.col("CIVICO").alias("civic_number"),
        F.coalesce(
            F.upper(F.trim(F.col("ESPONENTE"))),
            F.lit(""),
        ).alias("suffix"),
        F.col("SPECIFICITA").alias("specificita"),
        F.col("access_id"),
    )

    return prepared


def write_silver_table(
    spark: SparkSession,
    df: DataFrame,
    table_name: str,
    expected_rows: int,
) -> None:
    """Write and validate a Silver Delta table."""

    if expected_rows == 0:
        raise ValueError(f"Cannot write empty table: {table_name}")

    # Prevent unexpected schema changes on subsequent runs.
    if spark.catalog.tableExists(table_name):
        existing_schema = spark.table(table_name).dtypes

        if existing_schema != df.dtypes:
            raise ValueError(f"Schema mismatch: {table_name}")

    print(f"\nWriting Delta table: {table_name}")

    df.write.format("delta").mode("overwrite").saveAsTable(table_name)

    actual_rows = spark.table(table_name).count()

    if actual_rows != expected_rows:
        raise ValueError(
            f"Row count mismatch for {table_name}: expected {expected_rows}, found {actual_rows}"
        )

    print(f"PASS: {table_name}")
    print(f"Rows: {actual_rows:,}")
    print(f"Columns: {len(df.columns)}")


def main() -> None:
    """Execute Silver transformations and write Delta tables."""

    print("Starting Silver transformation.")
    print(f"Snapshot cutoff: {CUTOFF_DATE}")

    spark = SparkSession.builder.getOrCreate()

    # Read Bronze tables.
    pharmacies = spark.table(PHARMACIES_TABLE)
    addresses = spark.table(ADDRESSES_TABLE)

    print("\n--- PHARMACY TRANSFORMATION ---")
    print(f"Bronze pharmacy records: {pharmacies.count():,}")

    selected = select_valid_pharmacies(
        pharmacies,
        CUTOFF_DATE,
    )

    selected_count = selected.count()

    print(f"Valid pharmacy records: {selected_count:,}")

    prepared_pharmacies = prepare_pharmacies(selected)

    prepared_pharmacies = prepared_pharmacies.withColumn(
        "snapshot_cutoff",
        F.lit(CUTOFF_DATE),
    )

    pharmacy_count = prepared_pharmacies.count()

    print(f"Prepared pharmacy records: {pharmacy_count:,}")

    prepared_pharmacies.groupBy("pre_match_status").count().orderBy("pre_match_status").show(
        truncate=False
    )

    print("\n--- CONFLICTING RECORDS ---")

    prepared_pharmacies.filter(F.col("pre_match_status") == "SOURCE_CONFLICT").show(truncate=False)

    # Prepare the national address reference.
    print("\n--- NATIONAL ADDRESS TRANSFORMATION ---")
    print(f"Bronze address records: {addresses.count():,}")

    prepared_addresses = prepare_addresses(addresses)

    address_count = prepared_addresses.count()

    print(f"Eligible address records: {address_count:,}")

    missing_access_ids = prepared_addresses.filter(F.col("access_id").isNull()).count()

    print(f"Missing reference access IDs: {missing_access_ids:,}")

    # Validate that both outputs contain records before writing.
    if pharmacy_count == 0 or address_count == 0:
        raise ValueError("Silver preparation produced an empty dataset.")

    # Publish both Silver tables.
    print("\n--- SILVER DELTA TABLES ---")

    write_silver_table(
        spark,
        prepared_addresses,
        SILVER_ADDRESSES_TABLE,
        address_count,
    )

    write_silver_table(
        spark,
        prepared_pharmacies,
        SILVER_PHARMACIES_TABLE,
        pharmacy_count,
    )

    print("\nSilver transformation completed successfully.")


if __name__ == "__main__":
    main()
