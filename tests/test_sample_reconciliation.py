"""Local integration tests for synthetic address reconciliation."""

import zipfile
from datetime import date
from pathlib import Path

import pytest

from delivery_pipeline.bronze import (
    ADDRESS_COLUMNS,
    PHARMACY_COLUMNS,
    read_csv,
)
from delivery_pipeline.gold import (
    GOLD_SCHEMA,
    classify_delivery_sites,
    find_address_candidates,
    validate_gold_candidates,
)
from delivery_pipeline.silver import (
    prepare_addresses,
    prepare_pharmacies,
    select_valid_pharmacies,
)

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data" / "sample" / "raw"


@pytest.mark.parametrize(
    ("cutoff", "selected_count", "prepared_count"),
    [
        ("2026-12-01", 11, 11),
        ("2026-12-24", 14, 13),
    ],
)
def test_sample_reconciliation(
    spark,
    tmp_path,
    cutoff,
    selected_count,
    prepared_count,
):
    address_path = tmp_path / "addresses.csv"

    with zipfile.ZipFile(DATA / "synthetic_addresses.zip") as archive:
        address_path.write_bytes(archive.read("SYNTHETIC_ADDRESSES.csv"))

    pharmacy_path = DATA / f"synthetic_pharmacies_{cutoff.replace('-', '')}.csv"

    raw_addresses = read_csv(spark, address_path, ADDRESS_COLUMNS)

    raw_pharmacies = read_csv(spark, pharmacy_path, PHARMACY_COLUMNS)

    selected = select_valid_pharmacies(
        raw_pharmacies,
        date.fromisoformat(cutoff),
    )

    assert selected.count() == selected_count

    pharmacies = prepare_pharmacies(selected)
    addresses = prepare_addresses(raw_addresses)

    assert pharmacies.count() == prepared_count
    assert addresses.count() == 10

    candidates = find_address_candidates(pharmacies, addresses)

    result = classify_delivery_sites(pharmacies, candidates)

    assert result.dtypes == GOLD_SCHEMA
    validate_gold_candidates(spark, pharmacies, result, ROOT)

    rows = result.collect()

    assert len(rows) == prepared_count

    actual = {
        row.pharmacy_id: (
            row.resolution,
            row.candidate_count,
            row.access_id,
        )
        for row in rows
    }

    expected = {
        "TEST001": ("UNIQUE_MATCH", 1, 1001),
        "TEST002": ("UNIQUE_MATCH", 1, 1003),
        "TEST003": ("MULTIPLE_MATCHES", 2, None),
        "TEST004": ("SPECIAL_NUMBERING", 1, None),
        "TEST005": ("NO_EXACT_MATCH", 0, None),
        "TEST006": ("MISSING_ADDRESS", 0, None),
        "TEST007": ("UNSUPPORTED_FORMAT", 0, None),
        "TEST009": ("UNIQUE_MATCH", 1, 1007),
        "TEST011": ("NO_EXACT_MATCH", 0, None),
    }

    if cutoff == "2026-12-01":
        expected.update(
            {
                "TEST008": ("NO_EXACT_MATCH", 0, None),
                "TEST010": ("UNIQUE_MATCH", 1, 1008),
            }
        )
    else:
        expected.update(
            {
                "TEST008": ("SOURCE_CONFLICT", 0, None),
                "TEST012": ("UNIQUE_MATCH", 1, 1012),
                "TEST013": ("UNIQUE_MATCH", 1, 1013),
                "TEST014": ("NO_EXACT_MATCH", 0, None),
            }
        )

    assert actual == expected
