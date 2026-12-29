"""Tests for explicitly approved source schema evolution."""

import csv

import pytest

from delivery_pipeline.bronze import (
    PHARMACY_COLUMNS,
    read_csv,
    validate_dataset,
    validate_header,
)


def write_fixture(path, columns, values):
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=columns,
            delimiter=";",
        )
        writer.writeheader()
        writer.writerow(values)


def test_controlled_optional_column(spark, tmp_path):
    old_path = tmp_path / "schema_v1.csv"
    new_path = tmp_path / "schema_v2.csv"

    optional = ("source_note",)
    evolved_columns = PHARMACY_COLUMNS + list(optional)

    write_fixture(
        old_path,
        PHARMACY_COLUMNS,
        {
            "cod_farmacia": "0007",
            "indirizzo": "Via Roma, 13",
        },
    )

    write_fixture(
        new_path,
        evolved_columns,
        {
            "cod_farmacia": "0008",
            "indirizzo": "Via Milano, 10",
            "source_note": "Reception",
        },
    )

    # The original contract must reject the new column.
    with pytest.raises(ValueError, match="Unexpected CSV header"):
        read_csv(spark, new_path, PHARMACY_COLUMNS)

    # Explicit approval enables the evolved source contract.
    old = read_csv(
        spark,
        old_path,
        PHARMACY_COLUMNS,
        optional_columns=optional,
    )

    new = read_csv(
        spark,
        new_path,
        PHARMACY_COLUMNS,
        optional_columns=optional,
    )

    validate_dataset(old, evolved_columns, 1, "schema_v1")
    validate_dataset(new, evolved_columns, 1, "schema_v2")

    rows = (
        old.unionByName(new).select("cod_farmacia", "source_note").orderBy("cod_farmacia").collect()
    )

    assert rows[0].cod_farmacia == "0007"
    assert rows[0].source_note is None

    assert rows[1].cod_farmacia == "0008"
    assert rows[1].source_note == "Reception"


def test_unapproved_column_rejected(tmp_path):
    path = tmp_path / "unexpected.csv"

    path.write_text(
        "id;address;source_note;unknown\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="Unexpected CSV header"):
        validate_header(
            path,
            ["id", "address"],
            optional_columns=("source_note",),
        )


def test_incompatible_identifier_type(spark):
    dataframe = spark.sql("SELECT CAST(7 AS BIGINT) AS cod_farmacia")

    with pytest.raises(ValueError, match="Unexpected data types"):
        validate_dataset(
            dataframe,
            ["cod_farmacia"],
            1,
            "invalid_identifier",
        )
