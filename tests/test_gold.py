"""Exercise the actual SQL-backed Gold publication quality gate."""

from pathlib import Path

import pytest
from pyspark.sql import functions as F

from delivery_pipeline.gold import validate_gold_candidates

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def publication_candidates(spark):
    """Three valid business outcomes with an exact six-column Gold schema."""
    pharmacies = spark.sql(
        """
        SELECT * FROM VALUES
            ('A', 'READY_FOR_MATCH'),
            ('B', 'MISSING_ADDRESS'),
            ('C', 'SOURCE_CONFLICT')
        AS p(pharmacy_id, pre_match_status)
        """
    )
    candidates = spark.sql(
        """
        SELECT pharmacy_id, municipality_code, source_address,
               CAST(candidate_count AS BIGINT) AS candidate_count,
               resolution, CAST(access_id AS BIGINT) AS access_id
        FROM VALUES
            ('A', '001276', 'Via Roma, 13', 1, 'UNIQUE_MATCH', 101),
            ('B', '001276', NULL, 0, 'MISSING_ADDRESS', NULL),
            ('C', NULL, NULL, 0, 'SOURCE_CONFLICT', NULL)
        AS c(pharmacy_id, municipality_code, source_address,
             candidate_count, resolution, access_id)
        """
    )
    yield pharmacies, candidates
    spark.catalog.dropTempView("selected_pharmacies")
    spark.catalog.dropTempView("gold_candidates")


def test_valid_gold_candidates_pass(spark, publication_candidates):
    pharmacies, candidates = publication_candidates
    validate_gold_candidates(spark, pharmacies, candidates, ROOT)


@pytest.mark.parametrize(
    ("problem", "expected_check"),
    [
        ("missing", "missing_pharmacy_ids"),
        ("unexpected_equal_count", "unexpected_pharmacy_ids"),
        ("duplicate", "duplicate_candidate_ids"),
        ("null_id", "invalid_candidate_ids"),
        ("blank_id", "invalid_candidate_ids"),
        ("duplicate_selected", "duplicate_selected_ids"),
        ("invalid_resolution", "invalid_resolutions"),
        ("negative_count", "invalid_candidate_counts"),
        ("null_count", "invalid_candidate_counts"),
        ("wrong_unique_count", "inconsistent_candidate_counts"),
        ("missing_access_id", "invalid_access_ids"),
        ("review_access_id", "invalid_access_ids"),
        ("conflict_address", "inconsistent_conflict_records"),
        ("wrong_pre_match_status", "inconsistent_pre_match_statuses"),
    ],
)
def test_invalid_gold_candidates_fail(spark, publication_candidates, problem, expected_check):
    pharmacies, candidates = publication_candidates

    def change(column, pharmacy_id, value, dtype):
        return candidates.withColumn(
            column,
            F.when(F.col("pharmacy_id") == pharmacy_id, F.lit(value).cast(dtype)).otherwise(
                F.col(column)
            ),
        )

    if problem == "missing":
        candidates = candidates.filter(F.col("pharmacy_id") != "A")
    elif problem == "unexpected_equal_count":
        candidates = change("pharmacy_id", "A", "Z", "string")
    elif problem == "duplicate":
        candidates = candidates.unionByName(candidates.filter(F.col("pharmacy_id") == "A"))
    elif problem == "null_id":
        candidates = change("pharmacy_id", "A", None, "string")
    elif problem == "blank_id":
        candidates = change("pharmacy_id", "A", " ", "string")
    elif problem == "duplicate_selected":
        pharmacies = pharmacies.unionByName(pharmacies.filter(F.col("pharmacy_id") == "A"))
    elif problem == "invalid_resolution":
        candidates = change("resolution", "A", "UNKNOWN", "string")
    elif problem == "negative_count":
        candidates = change("candidate_count", "A", -1, "bigint")
    elif problem == "null_count":
        candidates = change("candidate_count", "A", None, "bigint")
    elif problem == "wrong_unique_count":
        candidates = change("candidate_count", "A", 2, "bigint")
    elif problem == "missing_access_id":
        candidates = change("access_id", "A", None, "bigint")
    elif problem == "review_access_id":
        candidates = change("access_id", "B", 102, "bigint")
    elif problem == "conflict_address":
        candidates = change("source_address", "C", "Via Roma, 99", "string")
    elif problem == "wrong_pre_match_status":
        candidates = change("resolution", "B", "NO_EXACT_MATCH", "string")
    else:
        raise AssertionError(f"Unknown test mutation: {problem}")

    with pytest.raises(ValueError, match=expected_check):
        validate_gold_candidates(spark, pharmacies, candidates, ROOT)
