"""Tests for independent full and sample configuration and fixture integrity."""

import csv
import hashlib
import io
import zipfile
from dataclasses import replace
from pathlib import Path

import pytest

from delivery_pipeline.config import load_config

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data" / "sample" / "raw"


def test_modes_are_isolated():
    full = load_config(ROOT, "2026-12-24", "full")
    sample = load_config(ROOT, "2026-12-24", "sample")

    for field in (
        "bronze_addresses",
        "bronze_pharmacies",
        "silver_addresses",
        "silver_pharmacies",
        "gold_delivery_sites",
    ):
        assert getattr(full, field) != getattr(sample, field)
        assert getattr(sample, field).split(".")[1].endswith("_sample")

    assert (
        str(sample.landing_path)
        .replace("\\", "/")
        .endswith("/italian_delivery/bronze_sample/landing/raw/sample")
    )
    assert (
        str(sample.staging_path)
        .replace("\\", "/")
        .endswith("/italian_delivery/bronze_sample/staging/sample")
    )
    assert full.pharmacies.expected_rows == 59472
    assert sample.pharmacies.expected_prepared_rows == 13


def test_unknown_mode_is_rejected():
    with pytest.raises(ValueError, match="Unsupported execution mode"):
        load_config(ROOT, mode="unknown")

    sample = load_config(ROOT, mode="sample")
    with pytest.raises(ValueError, match="Unsupported execution mode"):
        replace(sample, mode="unknown")


@pytest.mark.parametrize("cutoff", ["2026-12-01", "2026-12-24"])
def test_sample_fixture_integrity(cutoff):
    cfg = load_config(ROOT, cutoff, "sample")
    for source in (cfg.reference, cfg.pharmacies):
        raw = (DATA / source.filename).read_bytes()
        assert len(raw) == source.size_bytes
        assert hashlib.sha256(raw).hexdigest() == source.sha256
        if source.archive_member:
            with zipfile.ZipFile(io.BytesIO(raw)) as archive:
                raw = archive.read(source.archive_member)
            assert len(raw) == source.uncompressed_bytes
        rows = csv.DictReader(io.StringIO(raw.decode("utf-8")), delimiter=";")
        assert sum(1 for _ in rows) == source.expected_rows
