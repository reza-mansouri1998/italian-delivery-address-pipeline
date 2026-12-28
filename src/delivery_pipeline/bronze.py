"""Bronze ingestion layer."""

import argparse
import csv
import gzip
import hashlib
import json
import shutil
import tempfile
import zipfile
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StringType, StructField, StructType

# Configuration

STAGING_PATH = Path("/Volumes/italian_delivery/bronze/staging/full")

ADDRESSES_TABLE = "italian_delivery.bronze.addresses_raw"
PHARMACIES_TABLE = "italian_delivery.bronze.pharmacies_raw"

ADDRESS_ARCHIVE = "indirizzarioItalia.zip"
ADDRESS_CSV = "INDIR_ITA_20261201.csv"
PHARMACY_CSV = "FRM_FARMA_5_20261228.csv"

EXPECTED_ARCHIVE_CONTENT_SIZE = 2_208_112_426
CHUNK_SIZE = 8 * 1024 * 1024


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


def load_manifest(project_root: Path) -> dict:
    """Load the original dataset manifest."""

    manifest_path = project_root / "resources" / "raw-input-manifest.json"

    if not manifest_path.is_file():
        raise FileNotFoundError(f"Missing manifest: {manifest_path}")

    return json.loads(manifest_path.read_text(encoding="utf-8"))


def validate_file(path: Path, metadata: dict) -> None:
    """Validate file existence, size and SHA-256 hash."""

    if not path.is_file():
        raise FileNotFoundError(f"Missing source file: {path}")

    actual_size = path.stat().st_size

    if actual_size != metadata["size_bytes"]:
        raise ValueError(f"File size mismatch: {path.name}")

    with path.open("rb") as file:
        actual_hash = hashlib.file_digest(file, "sha256").hexdigest()

    if actual_hash != metadata["sha256"]:
        raise ValueError(f"SHA-256 mismatch: {path.name}")

    print(f"PASS: {path.name}")
    print(f"Size: {actual_size:,} bytes")
    print(f"SHA-256: {actual_hash}")


def prepare_archive(
    zip_path: Path,
    output_path: Path,
) -> None:
    """Convert the ZIP member into Gzip using small chunks."""

    print("\n--- COMPRESSED FILE PROCESSING ---")

    bytes_processed = 0

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with tempfile.TemporaryDirectory() as temp_dir:
        temp_path = Path(temp_dir) / output_path.name

        with zipfile.ZipFile(zip_path, "r") as archive:
            members = [member.filename for member in archive.infolist() if not member.is_dir()]

            if members != [ADDRESS_CSV]:
                raise ValueError(f"Unexpected archive contents: {members}")

            if archive.getinfo(ADDRESS_CSV).file_size != EXPECTED_ARCHIVE_CONTENT_SIZE:
                raise ValueError("Unexpected ZIP member size")

            with (
                archive.open(ADDRESS_CSV) as source,
                gzip.open(
                    temp_path,
                    "wb",
                    compresslevel=1,
                ) as target,
            ):
                while chunk := source.read(CHUNK_SIZE):
                    target.write(chunk)
                    bytes_processed += len(chunk)

        if bytes_processed != EXPECTED_ARCHIVE_CONTENT_SIZE:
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

    print("Compressed file preparation completed.")
    print(f"Processed bytes: {bytes_processed:,}")
    print(f"Output size: {output_path.stat().st_size:,} bytes")
    print(f"Output path: {output_path}")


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
) -> None:
    """Validate original CSV column names and order."""

    opener = gzip.open if path.suffix == ".gz" else open

    with opener(
        path,
        mode="rt",
        encoding="utf-8-sig",
        newline="",
    ) as file:
        reader = csv.reader(file, delimiter=";")
        actual_columns = next(reader, [])

    if actual_columns != expected_columns:
        raise ValueError(
            f"Unexpected CSV header in {path.name}. "
            f"Expected: {expected_columns}. "
            f"Actual: {actual_columns}."
        )

    print(f"PASS: Header validation for {path.name}")


def read_csv(
    spark: SparkSession,
    path: Path,
    columns: list[str],
) -> DataFrame:
    """Read CSV data using an explicit raw schema."""

    print(f"\nReading: {path}")

    validate_header(path, columns)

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
        .schema(create_schema(columns))
        .load(str(path))
    )

    dataframe.printSchema()

    return dataframe


def write_parquet(
    dataframe: DataFrame,
    output_path: Path,
    partitions: int,
) -> None:
    """Convert the DataFrame into compressed Parquet."""

    print(f"\nWriting Parquet: {output_path}")

    (
        dataframe.repartition(partitions)
        .write.mode("overwrite")
        .option("compression", "snappy")
        .parquet(str(output_path))
    )

    print("Parquet conversion completed.")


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

    print(f"PASS: {dataset_name}")
    print(f"Rows: {actual_rows:,}")
    print(f"Columns: {len(dataframe.columns)}")


def write_delta(
    dataframe: DataFrame,
    table_name: str,
) -> None:
    """Create or refresh a managed Bronze Delta table."""

    print(f"\nWriting Delta table: {table_name}")

    (dataframe.write.format("delta").mode("overwrite").saveAsTable(table_name))

    print(f"Delta table created or refreshed: {table_name}")


def main() -> None:

    parser = argparse.ArgumentParser()

    parser.add_argument("--project-root", required=True)

    args = parser.parse_args()
    project_root = Path(args.project_root)

    print("Starting Bronze ingestion pipeline.")

    # Step 1: Load manifest

    manifest = load_manifest(project_root)
    landing_path = Path(manifest["landing_path"])

    # Step 2: Validate source files

    print("\n--- SOURCE FILE VALIDATION ---")

    expected_files = {ADDRESS_ARCHIVE, PHARMACY_CSV}

    if set(manifest["files"]) != expected_files:
        raise ValueError("Unexpected files in manifest")

    for filename, metadata in manifest["files"].items():
        validate_file(landing_path / filename, metadata)

    print("All raw source files passed validation.")

    # Step 3: Process compressed address dataset

    archive_path = landing_path / ADDRESS_ARCHIVE

    compressed_csv_path = STAGING_PATH / f"{ADDRESS_CSV}.gz"

    prepare_archive(
        archive_path,
        compressed_csv_path,
    )

    # Step 4: Initialize Spark

    spark = SparkSession.builder.getOrCreate()

    print(f"\nSpark version: {spark.version}")

    # Step 5: Read original source data

    addresses_df = read_csv(
        spark,
        compressed_csv_path,
        ADDRESS_COLUMNS,
    )

    pharmacies_df = read_csv(
        spark,
        landing_path / PHARMACY_CSV,
        PHARMACY_COLUMNS,
    )

    # Step 6: Define Parquet destinations

    addresses_parquet_path = STAGING_PATH / "parquet" / "addresses"

    pharmacies_parquet_path = STAGING_PATH / "parquet" / "pharmacies"

    # Step 7: Convert CSV datasets into Parquet

    write_parquet(
        addresses_df,
        addresses_parquet_path,
        partitions=16,
    )

    write_parquet(
        pharmacies_df,
        pharmacies_parquet_path,
        partitions=2,
    )

    # Step 8: Read generated Parquet datasets

    addresses_parquet_df = spark.read.parquet(str(addresses_parquet_path))

    pharmacies_parquet_df = spark.read.parquet(str(pharmacies_parquet_path))

    # Step 9: Validate Parquet datasets

    print("\n--- PARQUET VALIDATION ---")

    expected_addresses = manifest["files"][ADDRESS_ARCHIVE]["expected_rows"]

    expected_pharmacies = manifest["files"][PHARMACY_CSV]["expected_rows"]

    validate_dataset(
        addresses_parquet_df,
        ADDRESS_COLUMNS,
        expected_addresses,
        "addresses",
    )

    validate_dataset(
        pharmacies_parquet_df,
        PHARMACY_COLUMNS,
        expected_pharmacies,
        "pharmacies",
    )

    # Step 10: Create Bronze Delta tables

    print("\n--- BRONZE DELTA TABLES ---")

    write_delta(
        addresses_parquet_df,
        ADDRESSES_TABLE,
    )

    write_delta(
        pharmacies_parquet_df,
        PHARMACIES_TABLE,
    )

    # Step 11: Verify final tables

    print("\n--- FINAL BRONZE VALIDATION ---")

    validate_dataset(
        spark.table(ADDRESSES_TABLE),
        ADDRESS_COLUMNS,
        expected_addresses,
        ADDRESSES_TABLE,
    )

    validate_dataset(
        spark.table(PHARMACIES_TABLE),
        PHARMACY_COLUMNS,
        expected_pharmacies,
        PHARMACIES_TABLE,
    )

    # Step 12: Clean up intermediate Gzip file

    compressed_csv_path.unlink(missing_ok=True)

    print("\nBronze ingestion pipeline completed successfully.")


if __name__ == "__main__":
    main()
