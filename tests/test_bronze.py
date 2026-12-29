"""Regression tests for the verified Bronze batch contract."""

from dataclasses import replace
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from delivery_pipeline.bronze import (
    PHARMACY_COLUMNS,
    add_metadata,
    inspect_table,
    read_verified_batch,
    validate_batch,
)
from delivery_pipeline.config import load_config

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def verified_pharmacies(spark):
    """Build a tiny batch with the same schema and metadata as Bronze."""
    source = load_config(ROOT, "2026-12-01", "sample").pharmacies
    raw = spark.range(source.expected_rows).select(
        *[
            (
                F.col("id").cast("string")
                if column == "cod_farmacia"
                else F.lit(None).cast("string")
            ).alias(column)
            for column in PHARMACY_COLUMNS
        ]
    )
    return source, add_metadata(raw, source)


def test_complete_batch_accepted(verified_pharmacies):
    source, batch = verified_pharmacies
    validate_batch(batch, source, PHARMACY_COLUMNS)


@pytest.mark.parametrize("problem", ["incomplete", "metadata", "schema"])
def test_invalid_batch_rejected(verified_pharmacies, problem):
    source, batch = verified_pharmacies
    if problem == "incomplete":
        invalid = batch.limit(source.expected_rows - 1)
        message = "Incomplete or invalid Bronze batch"
    elif problem == "metadata":
        invalid = batch.withColumn("_source_sha256", F.lit("incorrect"))
        message = "Incomplete or invalid Bronze batch"
    else:
        invalid = batch.drop("_ingested_at")
        message = "Unexpected Bronze schema"

    with pytest.raises(ValueError, match=message):
        validate_batch(invalid, source, PHARMACY_COLUMNS)


def test_existing_verified_batch_skipped(spark, verified_pharmacies):
    source, batch = verified_pharmacies
    view = "test_bronze_verified_pharmacies"
    batch.createOrReplaceTempView(view)
    try:
        assert inspect_table(spark, view, source, PHARMACY_COLUMNS, False) == "skip"
        verified = read_verified_batch(spark, view, source, PHARMACY_COLUMNS)
        assert verified.count() == source.expected_rows

        # A later independent snapshot can append; a changed file for
        # the same logical source date must not silently replace it.
        later = load_config(ROOT, "2026-12-24", "sample").pharmacies
        assert inspect_table(spark, view, later, PHARMACY_COLUMNS, False) == "append"

        changed = replace(source, sha256="0" * 64)
        with pytest.raises(ValueError, match="A different batch already exists"):
            inspect_table(spark, view, changed, PHARMACY_COLUMNS, False)
    finally:
        spark.catalog.dropTempView(view)
