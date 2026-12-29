"""Silver transformation layer."""

import argparse
import logging
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

LOGGER = logging.getLogger("delivery_pipeline.silver")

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
    batch_id: str,
    reference_batch_id: str,
    migrate_legacy: bool,
) -> None:
    """Publish the selected Silver snapshot with its upstream identity."""
    overwrite_schema = False
    if spark.catalog.tableExists(table_name):
        existing_schema = spark.table(table_name).dtypes
        if existing_schema != df.dtypes:
            if not migrate_legacy or existing_schema != df.dtypes[:-2]:
                raise ValueError(f"Schema mismatch: {table_name}; check migration parameters")
            overwrite_schema = True
    if expected_rows <= 0:
        raise ValueError(f"Cannot write empty table: {table_name}")
    LOGGER.info("Writing Delta table: %s", table_name)
    writer = df.write.format("delta").mode("overwrite")
    if overwrite_schema:
        writer = writer.option("overwriteSchema", True)
    writer.saveAsTable(table_name)
    saved = spark.table(table_name)
    invalid = ~F.col("_batch_id").eqNullSafe(F.lit(batch_id)) | ~F.col(
        "_reference_batch_id"
    ).eqNullSafe(F.lit(reference_batch_id))
    metrics = saved.agg(
        F.count("*").alias("rows"),
        F.count(F.when(invalid, 1)).alias("invalid_metadata"),
    ).first()
    if (
        saved.dtypes != df.dtypes
        or metrics is None
        or metrics.rows != expected_rows
        or metrics.invalid_metadata
    ):
        raise ValueError(f"Silver publication validation failed: {table_name}")
    LOGGER.info(
        "PASS: %s | Rows: %s | Columns: %s",
        table_name,
        format(metrics.rows, ","),
        len(df.columns),
    )


def require_count(actual: int, expected: int, label: str) -> None:
    if actual != expected:
        raise ValueError(f"{label}: expected {expected:,}, got {actual:,}")
    LOGGER.info("PASS: %s: %s", label, format(actual, ","))


def main() -> None:
    """Process only the verified batches selected by the trusted manifest."""
    parser = argparse.ArgumentParser(description="Prepare a verified Silver snapshot.")
    parser.add_argument("--project-root", required=True, type=Path)
    parser.add_argument("--snapshot-cutoff")
    parser.add_argument("--mode", choices=["full", "sample"], default="full")
    parser.add_argument("--migrate-legacy", action="store_true")
    args = parser.parse_args()

    sys.path.insert(0, str(args.project_root / "src"))

    from delivery_pipeline.utils.exceptions import DataQualityError
    from delivery_pipeline.utils.logger import configure_logging

    configure_logging()

    try:
        run_transformation(args)
    except (ValueError, FileNotFoundError) as exc:
        LOGGER.error("Silver transformation failed: %s", exc)
        raise DataQualityError(str(exc)) from exc
    except Exception as exc:
        LOGGER.error("Unexpected Silver transformation failure: %s", exc)
        raise


def run_transformation(args: argparse.Namespace) -> None:
    """Execute the verified Silver snapshot transformation."""
    from delivery_pipeline.bronze import (
        ADDRESS_COLUMNS,
        PHARMACY_COLUMNS,
        read_verified_batch,
    )
    from delivery_pipeline.config import DEFAULT_CUTOFF, load_config

    config = load_config(args.project_root, args.snapshot_cutoff or DEFAULT_CUTOFF, args.mode)
    LOGGER.info("Execution mode: %s", config.mode)
    spark = SparkSession.builder.getOrCreate()
    cutoff = config.pharmacies.source_date
    pharmacy_batch = config.pharmacies.batch_id
    reference_batch = config.reference.batch_id
    LOGGER.info("Starting Silver transformation. Snapshot cutoff: %s", cutoff)
    LOGGER.info("Pharmacy batch: %s", pharmacy_batch)
    LOGGER.info("Reference batch: %s", reference_batch)

    # Reject missing/incomplete source batches even when running Silver alone.
    pharmacies = read_verified_batch(
        spark, config.bronze_pharmacies, config.pharmacies, PHARMACY_COLUMNS
    )
    addresses = read_verified_batch(
        spark, config.bronze_addresses, config.reference, ADDRESS_COLUMNS
    )

    LOGGER.info("--- PHARMACY TRANSFORMATION ---")
    selected = select_valid_pharmacies(pharmacies, cutoff)
    if config.pharmacies.expected_selected_rows is None:
        raise ValueError("Missing selected pharmacy row expectation")
    require_count(
        selected.count(), config.pharmacies.expected_selected_rows, "Valid pharmacy records"
    )
    prepared_pharmacies = (
        prepare_pharmacies(selected)
        .withColumn("snapshot_cutoff", F.lit(cutoff))
        .withColumn("_batch_id", F.lit(pharmacy_batch))
        .withColumn("_reference_batch_id", F.lit(reference_batch))
    )
    require_count(
        prepared_pharmacies.count(),
        config.pharmacies.expected_prepared_rows,
        "Prepared pharmacy records",
    )
    prepared_pharmacies.groupBy("pre_match_status").count().orderBy("pre_match_status").show(
        truncate=False
    )
    LOGGER.info("--- CONFLICTING RECORDS ---")
    prepared_pharmacies.filter(F.col("pre_match_status") == "SOURCE_CONFLICT").show(truncate=False)

    LOGGER.info("--- NATIONAL ADDRESS TRANSFORMATION ---")
    prepared_addresses = (
        prepare_addresses(addresses)
        .withColumn("_batch_id", F.lit(reference_batch))
        .withColumn("_reference_batch_id", F.lit(reference_batch))
    )
    require_count(
        prepared_addresses.count(),
        config.reference.expected_prepared_rows,
        "Eligible reference records",
    )
    missing = prepared_addresses.filter(F.col("access_id").isNull()).count()
    LOGGER.info("Missing reference access IDs: %s", format(missing, ","))
    if missing:
        raise ValueError("Missing access identifiers in the eligible reference")

    # Validate both destination schemas before writing either one.
    outputs = [
        (
            prepared_addresses,
            config.silver_addresses,
            config.reference.expected_prepared_rows,
            reference_batch,
        ),
        (
            prepared_pharmacies,
            config.silver_pharmacies,
            config.pharmacies.expected_prepared_rows,
            pharmacy_batch,
        ),
    ]
    for df, table, _, _ in outputs:
        if spark.catalog.tableExists(table):
            existing = spark.table(table).dtypes
            if existing != df.dtypes and (not args.migrate_legacy or existing != df.dtypes[:-2]):
                raise ValueError(f"Unexpected Silver schema: {table}")

    for df, table, expected, batch in outputs:
        write_silver_table(spark, df, table, expected, batch, reference_batch, args.migrate_legacy)
    LOGGER.info("Silver transformation completed successfully.")


if __name__ == "__main__":
    main()
