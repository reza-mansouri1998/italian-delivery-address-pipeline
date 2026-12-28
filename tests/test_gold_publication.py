"""Tests for the Gold publication guard and null-safe change classification."""

import pytest
from pyspark.sql import SparkSession

from delivery_pipeline.gold import (
    CUTOFF,
    PHARMACY_BATCH,
    REFERENCE_BATCH,
    STATE,
    change_counts,
    check_publication_guard,
    validate_target_keys,
)


def marker(cutoff="2026-12-24", status="PUBLISHED"):
    return {
        STATE: status,
        CUTOFF: cutoff,
        PHARMACY_BATCH: f"pharmacy:{cutoff}",
        REFERENCE_BATCH: "reference:2026-12-01",
    }


def check(properties, rows, cutoff="2026-12-24", pharmacy_batch=None):
    check_publication_guard(
        properties,
        rows,
        cutoff,
        pharmacy_batch or f"pharmacy:{cutoff}",
        "reference:2026-12-01",
    )


def test_initial_publication():
    check({STATE: "EMPTY"}, 0, "2026-12-01")


@pytest.mark.parametrize("properties,rows", [({}, 0), ({STATE: "EMPTY"}, 1)])
def test_unknown_or_invalid_target_refused(properties, rows):
    with pytest.raises(ValueError):
        check(properties, rows)


def test_older_snapshot_refused():
    with pytest.raises(ValueError, match="Older snapshot"):
        check(marker(), 20_783, "2026-12-01")


def test_newer_snapshot_allowed():
    check(marker("2026-12-01"), 20_781)


def test_identical_snapshot_retry():
    check(marker(), 20_783)
    check(marker(status="PENDING"), 20_781)


def test_different_batch_same_cutoff_refused():
    with pytest.raises(ValueError, match="Different source batches"):
        check(marker(), 20_783, pharmacy_batch="different")


def test_pending_requires_same_batch():
    with pytest.raises(ValueError, match="unfinished publication"):
        check(marker("2026-12-01", "PENDING"), 0)


@pytest.fixture(scope="module")
def local_gold_spark():
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("gold-publication-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        yield spark
    finally:
        spark.stop()


def make_gold(spark, rows):
    # SQL VALUES keeps these tiny tests in the JVM and avoids Python worker startup.
    return spark.sql(
        f"""
        SELECT pharmacy_id, municipality_code, source_address,
               CAST(candidate_count AS BIGINT) AS candidate_count,
               resolution, CAST(access_id AS BIGINT) AS access_id
        FROM VALUES {rows} AS sites(
            pharmacy_id, municipality_code, source_address, candidate_count,
            resolution, access_id
        )
        """
    )


def test_null_safe_snapshot_changes(local_gold_spark):
    old = make_gold(
        local_gold_spark,
        """('1','001','VIA A, 1',1,'UNIQUE_MATCH',101),
           ('2','001','VIA A, 2',1,'UNIQUE_MATCH',102),
           ('3',CAST(NULL AS STRING),CAST(NULL AS STRING),0,'SOURCE_CONFLICT',NULL)""",
    )
    new = make_gold(
        local_gold_spark,
        """('1','001','VIA A, 1',1,'UNIQUE_MATCH',101),
           ('3','001','VIA A, 3',1,'UNIQUE_MATCH',103),
           ('4','001','VIA A, 4',0,'NO_EXACT_MATCH',NULL)""",
    )
    assert validate_target_keys(old) == 3
    assert change_counts(old, new) == {
        "inserted": 1,
        "updated": 1,
        "deleted": 1,
        "unchanged": 1,
    }
    assert change_counts(old, old) == {
        "inserted": 0,
        "updated": 0,
        "deleted": 0,
        "unchanged": 3,
    }


def test_duplicate_target_keys_rejected(local_gold_spark):
    duplicated = make_gold(
        local_gold_spark,
        """('1','001','VIA A, 1',1,'UNIQUE_MATCH',101),
           ('1','001','VIA A, 1',1,'UNIQUE_MATCH',101)""",
    )
    with pytest.raises(ValueError, match="duplicate identifiers"):
        validate_target_keys(duplicated)
