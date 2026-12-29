"""Bronze ingestion layer."""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import logging
import shutil
import sys
import tempfile
import zipfile
from pathlib import Path
from typing import TYPE_CHECKING

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

if TYPE_CHECKING:
    from delivery_pipeline.config import Source

LOGGER = logging.getLogger("delivery_pipeline.bronze")

CHUNK_SIZE = 8 * 1024 * 1024
METADATA_SCHEMA = [
    ("_batch_id", "string"),
    ("_source_file", "string"),
    ("_source_sha256", "string"),
    ("_source_date", "date"),
    ("_ingested_at", "timestamp"),
]


# Original address dataset columns

ADDRESS_COLUMNS = [
    "CODICE_COMUNE",
    "CODICE_ISTAT",
    "PROGRESSIVO_NAZIONALE",
    "CODICE_COMUNALE",
    "ODONIMO",
    "LOCALITA'",
    "DIZIONE_LINGUA1",
    "DIZIONE_LINGUA2",
    "PROGRESSIVO_ACCESSO",
    "CODICE_COMUNALE_ACCESSO",
    "CIVICO",
    "ESPONENTE",
    "SPECIFICITA",
    "METRICO",
    "PROGRESSIVO_SNC",
    "COORD_X_COMUNE",
    "COORD_Y_COMUNE",
    "QUOTA",
    "METODO",
]


# Original pharmacy dataset columns

PHARMACY_COLUMNS = [
    "cod_farmacia",
    "cod_farmacia_asl",
    "indirizzo",
    "descrizione_farmacia",
    "p_iva",
    "cap",
    "cod_comune",
    "comune",
    "frazione",
    "cod_provincia",
    "sigla_provincia",
    "provincia",
    "cod_regione",
    "regione",
    "data_inizio_validita",
    "data_fine_validita",
    "descrizione_tipologia",
    "codice_tipologia",
    "latitudine",
    "longitudine",
    "localizzazione",
]


def validate_file(path: Path, source: Source) -> None:
    """Validate file existence, size and SHA-256 hash."""

    if not path.is_file():
        raise FileNotFoundError(f"Missing source file: {path}")

    actual_size = path.stat().st_size

    if actual_size != source.size_bytes:
        raise ValueError(f"File size mismatch: {path.name}")

    with path.open("rb") as file:
        actual_hash = hashlib.file_digest(file, "sha256").hexdigest()

    if actual_hash != source.sha256:
        raise ValueError(f"SHA-256 mismatch: {path.name}")

    LOGGER.info("PASS: %s", path.name)
    LOGGER.info("Size: %s bytes", format(actual_size, ","))
    LOGGER.info("SHA-256: %s", actual_hash)


def prepare_archive(
    zip_path: Path,
    output_path: Path,
    archive_member: str,
    expected_size: int,
) -> None:
    """Convert the ZIP member into Gzip using small chunks."""

    LOGGER.info("--- COMPRESSED FILE PROCESSING ---")

    bytes_processed = 0

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with tempfile.TemporaryDirectory() as temp_dir:
        temp_path = Path(temp_dir) / output_path.name

        with zipfile.ZipFile(zip_path, "r") as archive:
            members = [member.filename for member in archive.infolist() if not member.is_dir()]

            if members != [archive_member]:
                raise ValueError(f"Unexpected archive contents: {members}")

            if archive.getinfo(archive_member).file_size != expected_size:
                raise ValueError("Unexpected ZIP member size")

            with (
                archive.open(archive_member) as source,
                gzip.open(
                    temp_path,
                    "wb",
                    compresslevel=1,
                ) as target,
            ):
                while chunk := source.read(CHUNK_SIZE):
                    target.write(chunk)
                    bytes_processed += len(chunk)

        if bytes_processed != expected_size:
            raise ValueError("Unexpected decompressed file size")

        with temp_path.open("rb") as source:
            with output_path.open("wb") as target:
                shutil.copyfileobj(
                    source,
                    target,
                    length=CHUNK_SIZE,
                )

        if output_path.stat().st_size != temp_path.stat().st_size:
            raise ValueError("Staged Gzip file size mismatch")

    LOGGER.info("Compressed file preparation completed.")
    LOGGER.info("Processed bytes: %s", format(bytes_processed, ","))
    LOGGER.info("Output size: %s bytes", format(output_path.stat().st_size, ","))
    LOGGER.info("Output path: %s", output_path)


def create_schema(columns: list[str]) -> StructType:
    """Define all original Bronze columns as strings."""

    return StructType(
        [
            StructField(
                name,
                StringType(),
                nullable=True,
            )
            for name in columns
        ]
    )


def validate_header(
    path: Path,
    expected_columns: list[str],
    *,
    optional_columns: tuple[str, ...] = (),
) -> list[str]:
    """Validate required and explicitly approved optional columns."""
    canonical_columns = expected_columns + list(optional_columns)

    if len(canonical_columns) != len(set(canonical_columns)):
        raise ValueError("Invalid column contract: duplicate columns")

    opener = gzip.open if path.suffix == ".gz" else open

    with opener(
        path,
        mode="rt",
        encoding="utf-8-sig",
        newline="",
    ) as file:
        reader = csv.reader(file, delimiter=";")
        actual_columns = next(reader, [])

    actual = set(actual_columns)
    required = set(expected_columns)
    allowed = set(canonical_columns)

    if (
        len(actual_columns) != len(actual)
        or not required.issubset(actual)
        or not actual.issubset(allowed)
    ):
        raise ValueError(
            f"Unexpected CSV header in {path.name}. "
            f"Required: {expected_columns}. "
            f"Optional: {list(optional_columns)}. "
            f"Actual: {actual_columns}."
        )

    LOGGER.info("PASS: Header validation for %s", path.name)
    return actual_columns


def read_csv(
    spark: SparkSession,
    path: Path,
    columns: list[str],
    *,
    optional_columns: tuple[str, ...] = (),
) -> DataFrame:
    """Read CSV using an explicit and controlled source schema."""

    LOGGER.info("Reading: %s", path)

    actual_columns = validate_header(
        path,
        columns,
        optional_columns=optional_columns,
    )

    dataframe = (
        spark.read.format("csv")
        .option("header", True)
        .option("sep", ";")
        .option("encoding", "UTF-8")
        .option("enforceSchema", False)
        .option("mode", "FAILFAST")
        .option("quote", '"')
        .option("escape", '"')
        .option("nullValue", "")
        .option("ignoreLeadingWhiteSpace", False)
        .option("ignoreTrailingWhiteSpace", False)
        .schema(create_schema(actual_columns))
        .load(str(path))
    )

    canonical_columns = columns + list(optional_columns)

    actual = set(actual_columns)

    dataframe = dataframe.select(
        *[
            F.col(column) if column in actual else F.lit(None).cast("string").alias(column)
            for column in canonical_columns
        ]
    )

    dataframe.printSchema()

    return dataframe


def write_parquet(
    dataframe: DataFrame,
    output_path: Path,
    partitions: int,
) -> None:
    """Convert the DataFrame into compressed Parquet."""

    LOGGER.info("Writing Parquet: %s", output_path)

    (
        dataframe.repartition(partitions)
        .write.mode("overwrite")
        .option("compression", "snappy")
        .parquet(str(output_path))
    )

    LOGGER.info("Parquet conversion completed.")


def validate_dataset(
    dataframe: DataFrame,
    expected_columns: list[str],
    expected_rows: int,
    dataset_name: str,
) -> None:
    """Validate the schema and number of records."""

    if dataframe.columns != expected_columns:
        raise ValueError(f"Unexpected columns in {dataset_name}")

    if any(not isinstance(field.dataType, StringType) for field in dataframe.schema.fields):
        raise ValueError(f"Unexpected data types in {dataset_name}")

    actual_rows = dataframe.count()

    if actual_rows != expected_rows:
        raise ValueError(
            f"Row count mismatch for {dataset_name}. "
            f"Expected: {expected_rows:,}. "
            f"Actual: {actual_rows:,}."
        )

    LOGGER.info("PASS: %s", dataset_name)
    LOGGER.info("Rows: %s", format(actual_rows, ","))
    LOGGER.info("Columns: %s", len(dataframe.columns))


def raw_schema(columns: list[str]) -> list[tuple[str, str]]:
    return [(column, "string") for column in columns]


def validate_batch(df: DataFrame, source: Source, columns: list[str]) -> None:
    """Assert a complete batch with exact expected source metadata."""
    if df.dtypes != raw_schema(columns) + METADATA_SCHEMA:
        raise ValueError(f"Unexpected Bronze schema for {source.kind}: {df.dtypes}")
    invalid = (
        ~F.col("_batch_id").eqNullSafe(F.lit(source.batch_id))
        | ~F.col("_source_file").eqNullSafe(F.lit(source.filename))
        | ~F.col("_source_sha256").eqNullSafe(F.lit(source.sha256))
        | ~F.col("_source_date").eqNullSafe(F.lit(source.source_date))
        | F.col("_ingested_at").isNull()
    )
    metrics = df.agg(
        F.count("*").alias("rows"),
        F.count(F.when(invalid, 1)).alias("invalid_metadata"),
    ).first()
    if metrics is None or metrics.rows != source.expected_rows or metrics.invalid_metadata:
        raise ValueError(f"Incomplete or invalid Bronze batch: {source.batch_id}; {metrics}")
    LOGGER.info("PASS: %s: %s verified Bronze rows", source.batch_id, format(metrics.rows, ","))


def read_verified_batch(
    spark: SparkSession, table_name: str, source: Source, columns: list[str]
) -> DataFrame:
    """Read only the requested batch, rejecting missing or partial inputs."""
    table = spark.table(table_name)
    if table.dtypes != raw_schema(columns) + METADATA_SCHEMA:
        raise ValueError(f"Unexpected or legacy Bronze schema: {table_name}")
    batch = table.filter(F.col("_batch_id") == source.batch_id)
    validate_batch(batch, source, columns)
    return batch


def inspect_table(
    spark: SparkSession,
    table_name: str,
    source: Source,
    columns: list[str],
    migrate_legacy: bool,
) -> str:
    """Choose create, explicit legacy migration, append or skip."""
    if not spark.catalog.tableExists(table_name):
        return "create"
    df = spark.table(table_name)
    if df.dtypes == raw_schema(columns):
        if not migrate_legacy:
            raise ValueError(f"Legacy table {table_name}; explicit --migrate-legacy required")
        validate_dataset(df, columns, source.expected_rows, table_name)
        return "migrate"
    if df.dtypes != raw_schema(columns) + METADATA_SCHEMA:
        raise ValueError(f"Unexpected schema: {table_name}")
    if df.filter(F.col("_batch_id") == source.batch_id).limit(1).count():
        read_verified_batch(spark, table_name, source, columns)
        return "skip"
    # Never silently replace a different file for the same logical source date.
    if df.filter(F.col("_source_date") == source.source_date).limit(1).count():
        raise ValueError(f"A different batch already exists for {source.source_date}: {table_name}")
    return "append"


def add_metadata(df: DataFrame, source: Source) -> DataFrame:
    return (
        df.withColumn("_batch_id", F.lit(source.batch_id))
        .withColumn("_source_file", F.lit(source.filename))
        .withColumn("_source_sha256", F.lit(source.sha256))
        .withColumn("_source_date", F.lit(source.source_date))
        .withColumn("_ingested_at", F.current_timestamp().cast("timestamp"))
    )


def write_verified_batch(
    spark: SparkSession,
    df: DataFrame,
    table_name: str,
    source: Source,
    columns: list[str],
    action: str,
) -> None:
    """Write whole datasets atomically per Delta table; preserve other batches."""
    if action == "skip":
        return
    writer = add_metadata(df, source).write.format("delta")
    if action == "migrate":
        # Only allowed for the exact old raw schema after explicit operator approval.
        writer.mode("overwrite").option("overwriteSchema", True).saveAsTable(table_name)
    elif action == "create":
        writer.mode("error").saveAsTable(table_name)
    elif action == "append":
        writer.mode("append").saveAsTable(table_name)
    else:
        raise ValueError(f"Unexpected ingestion action: {action}")
    read_verified_batch(spark, table_name, source, columns)
    LOGGER.info("PASS: %s %s", action.upper(), table_name)


def stage_source(
    spark: SparkSession, source: Source, columns: list[str], landing: Path, staging: Path
) -> DataFrame:
    """Convert the verified raw file into a batch-specific Parquet stage."""
    batch_path = staging / source.kind / source.source_date.isoformat() / source.sha256
    csv_path = landing / source.filename
    compressed_csv = None
    if source.archive_member is not None:
        if source.uncompressed_bytes is None:
            raise ValueError("Missing archive size")
        compressed_csv = batch_path / f"{source.archive_member}.gz"
        prepare_archive(csv_path, compressed_csv, source.archive_member, source.uncompressed_bytes)
        csv_path = compressed_csv
    parquet_path = batch_path / "parquet"
    df = read_csv(spark, csv_path, columns)
    write_parquet(df, parquet_path, partitions=16 if source.kind == "addresses" else 2)
    staged = spark.read.parquet(str(parquet_path))
    validate_dataset(staged, columns, source.expected_rows, source.kind)
    # Detect accidental modification of the landing object during staging.
    validate_file(landing / source.filename, source)
    if compressed_csv is not None:
        compressed_csv.unlink(missing_ok=True)
    return staged


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest verified source batches into Bronze.")
    parser.add_argument("--project-root", required=True, type=Path)
    parser.add_argument("--snapshot-cutoff")
    parser.add_argument("--mode", choices=["full", "sample"], default="full")
    parser.add_argument("--migrate-legacy", action="store_true")
    args = parser.parse_args()

    # Workspace Python tasks do not guarantee the current working directory.
    sys.path.insert(0, str(args.project_root / "src"))

    from delivery_pipeline.utils.exceptions import DataIngestionError
    from delivery_pipeline.utils.logger import configure_logging

    configure_logging()

    try:
        run_ingestion(args)
    except (ValueError, FileNotFoundError) as exc:
        LOGGER.error("Bronze ingestion failed: %s", exc)
        raise DataIngestionError(str(exc)) from exc
    except Exception as exc:
        LOGGER.error("Unexpected Bronze ingestion failure: %s", exc)
        raise


def run_ingestion(args: argparse.Namespace) -> None:
    """Execute the verified Bronze ingestion workflow."""
    from delivery_pipeline.config import DEFAULT_CUTOFF, load_config

    config = load_config(args.project_root, args.snapshot_cutoff or DEFAULT_CUTOFF, args.mode)
    LOGGER.info("Execution mode: %s", config.mode)
    spark = SparkSession.builder.getOrCreate()
    LOGGER.info("Starting Bronze ingestion. Snapshot: %s", config.pharmacies.source_date)
    entries = [
        (config.reference, ADDRESS_COLUMNS, config.bronze_addresses),
        (config.pharmacies, PHARMACY_COLUMNS, config.bronze_pharmacies),
    ]

    # Both original files must pass validation before any table writes.
    for source, _, _ in entries:
        validate_file(config.landing_path / source.filename, source)

    plan = []
    for source, columns, table in entries:
        action = inspect_table(spark, table, source, columns, args.migrate_legacy)
        LOGGER.info("%s: %s | %s", action.upper(), table, source.batch_id)
        plan.append((source, columns, table, action))

    # Validate both staged datasets before publishing either one.
    staged = {}
    for source, columns, table, action in plan:
        if action != "skip":
            staged[table] = stage_source(
                spark, source, columns, config.landing_path, config.staging_path
            )

    for source, columns, table, action in plan:
        if action != "skip":
            write_verified_batch(spark, staged[table], table, source, columns, action)
        else:
            LOGGER.info("PASS: SKIP existing verified batch %s", table)

    LOGGER.info("Bronze ingestion completed successfully.")


if __name__ == "__main__":
    main()
