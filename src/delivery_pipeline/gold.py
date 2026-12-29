"""Gold address reconciliation layer."""

from __future__ import annotations

import argparse
import logging
import re
import sys
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

if TYPE_CHECKING:
    from delivery_pipeline.config import PipelineConfig

LOGGER = logging.getLogger("delivery_pipeline.gold")

GOLD_SCHEMA = [
    ("pharmacy_id", "string"),
    ("municipality_code", "string"),
    ("source_address", "string"),
    ("candidate_count", "bigint"),
    ("resolution", "string"),
    ("access_id", "bigint"),
]

MATCH_KEYS = [
    "municipality_code",
    "street_name",
    "civic_number",
    "suffix",
]

REVIEW_STATUSES = [
    "SOURCE_CONFLICT",
    "MISSING_ADDRESS",
    "UNSUPPORTED_FORMAT",
]


def find_address_candidates(
    pharmacies: DataFrame,
    addresses: DataFrame,
) -> DataFrame:
    """Count eligible official reference rows for each pharmacy."""

    eligible = pharmacies.filter(F.col("pre_match_status") == "READY_FOR_MATCH").select(
        "pharmacy_id", *MATCH_KEYS
    )

    # Broadcast the smaller pharmacy key dataset.
    matches = addresses.join(
        F.broadcast(eligible),
        on=MATCH_KEYS,
        how="inner",
    )

    # Count reference rows, not distinct IDs.
    return matches.groupBy("pharmacy_id").agg(
        F.count("*").alias("candidate_count"),
        F.max("access_id").alias("candidate_access_id"),
        F.max(
            F.when(
                F.trim(F.col("specificita")) != "",
                1,
            ).otherwise(0)
        ).alias("has_special_numbering"),
    )


def classify_delivery_sites(
    pharmacies: DataFrame,
    candidates: DataFrame,
) -> DataFrame:
    """Return one reconciliation result per prepared pharmacy."""

    # Retain pharmacies that have no matching reference row.
    result = pharmacies.join(
        candidates,
        on="pharmacy_id",
        how="left",
    ).withColumn(
        "candidate_count",
        F.coalesce(F.col("candidate_count"), F.lit(0)).cast("bigint"),
    )

    result = result.withColumn(
        "resolution",
        F.when(
            F.col("pre_match_status").isin(*REVIEW_STATUSES),
            F.col("pre_match_status"),
        )
        .when(F.col("candidate_count") == 0, "NO_EXACT_MATCH")
        .when(F.col("candidate_count") > 1, "MULTIPLE_MATCHES")
        .when(F.col("has_special_numbering") == 1, "SPECIAL_NUMBERING")
        .otherwise("UNIQUE_MATCH"),
    )

    # Only unambiguous ordinary addresses receive an official access ID.
    result = result.withColumn(
        "access_id",
        F.when(
            F.col("resolution") == "UNIQUE_MATCH",
            F.col("candidate_access_id"),
        ).cast("bigint"),
    )

    return result.select(
        "pharmacy_id",
        "municipality_code",
        "source_address",
        "candidate_count",
        "resolution",
        "access_id",
    )


def validate_gold_candidates(
    spark: SparkSession,
    pharmacies: DataFrame,
    result: DataFrame,
    project_root: Path,
) -> None:
    """Stop publication when the output violates the data contract."""

    if result.dtypes != GOLD_SCHEMA:
        raise ValueError(f"Unexpected Gold schema: {result.dtypes}")

    pharmacies.select(
        "pharmacy_id",
        "pre_match_status",
    ).createOrReplaceTempView("selected_pharmacies")

    result.createOrReplaceTempView("gold_candidates")

    checks_path = project_root / "sql" / "quality_checks.sql"
    checks_sql = checks_path.read_text(encoding="utf-8")

    metrics = spark.sql(checks_sql).first()

    if metrics is None:
        raise ValueError("Gold quality checks returned no result.")

    values = metrics.asDict()
    selected_rows = values.pop("selected_rows")
    candidate_rows = values.pop("candidate_rows")

    LOGGER.info("--- MANDATORY GOLD QUALITY CHECKS ---")
    LOGGER.info("Selected pharmacy rows: %s", format(selected_rows, ","))
    LOGGER.info("Gold candidate rows: %s", format(candidate_rows, ","))

    row_count_ok = selected_rows > 0 and candidate_rows == selected_rows
    failures = []

    for check_name, violations in values.items():
        status = "PASS" if violations == 0 else "FAIL"
        LOGGER.log(
            logging.INFO if violations == 0 else logging.ERROR,
            "%s: %s = %s",
            status,
            check_name,
            violations,
        )

        if violations != 0:
            failures.append(check_name)

    if not row_count_ok:
        failures.append("nonempty_and_equal_row_counts")

    if failures:
        raise ValueError("Gold quality checks failed: " + ", ".join(failures))

    LOGGER.info("All mandatory Gold quality checks passed.")


# The six published business columns deliberately exclude ingestion metadata.
BUSINESS_COLUMNS = [name for name, _ in GOLD_SCHEMA]
SILVER_ADDRESS_SCHEMA = [
    ("municipality_code", "string"),
    ("street_name", "string"),
    ("civic_number", "string"),
    ("suffix", "string"),
    ("specificita", "string"),
    ("access_id", "bigint"),
    ("_batch_id", "string"),
    ("_reference_batch_id", "string"),
]
SILVER_PHARMACY_SCHEMA = [
    ("pharmacy_id", "string"),
    ("source_record_count", "bigint"),
    ("municipality_code", "string"),
    ("source_address", "string"),
    ("normalized_address", "string"),
    ("pre_match_status", "string"),
    ("street_name", "string"),
    ("civic_number", "string"),
    ("suffix", "string"),
    ("snapshot_cutoff", "date"),
    ("_batch_id", "string"),
    ("_reference_batch_id", "string"),
]
STATE = "pipeline.publication_status"
CUTOFF = "pipeline.snapshot_cutoff"
PHARMACY_BATCH = "pipeline.pharmacy_batch_id"
REFERENCE_BATCH = "pipeline.reference_batch_id"


def latest_history(spark: SparkSession, table_name: str):
    """Return the latest Delta transaction; fail if history is unavailable."""
    row = spark.sql(f"DESCRIBE HISTORY {table_name} LIMIT 1").first()
    if row is None:
        raise ValueError(f"Missing Delta history: {table_name}")
    return row


def read_pinned_delta(spark: SparkSession, table_name: str) -> DataFrame:
    """Pin a Delta version so validation and MERGE use the same source data."""
    version = int(latest_history(spark, table_name).version)
    LOGGER.info("Reading pinned Delta version: %s @ %s", table_name, version)
    return spark.sql(f"SELECT * FROM {table_name} VERSION AS OF {version}")


def validate_silver_inputs(
    pharmacies: DataFrame, addresses: DataFrame, config: PipelineConfig
) -> None:
    """Reject partial, mixed or stale Silver snapshots before any Gold write."""
    if pharmacies.dtypes != SILVER_PHARMACY_SCHEMA:
        raise ValueError(f"Unexpected Silver pharmacy schema: {pharmacies.dtypes}")
    if addresses.dtypes != SILVER_ADDRESS_SCHEMA:
        raise ValueError(f"Unexpected Silver address schema: {addresses.dtypes}")
    pharmacy_batch = config.pharmacies.batch_id
    reference_batch = config.reference.batch_id
    invalid_pharmacy = (
        ~F.col("_batch_id").eqNullSafe(F.lit(pharmacy_batch))
        | ~F.col("_reference_batch_id").eqNullSafe(F.lit(reference_batch))
        | ~F.col("snapshot_cutoff").eqNullSafe(F.lit(config.pharmacies.source_date))
        | F.col("source_record_count").isNull()
        | (F.col("source_record_count") < 1)
    )
    invalid_reference = (
        ~F.col("_batch_id").eqNullSafe(F.lit(reference_batch))
        | ~F.col("_reference_batch_id").eqNullSafe(F.lit(reference_batch))
        | F.col("access_id").isNull()
    )
    pharmacy_metrics = pharmacies.agg(
        F.count("*").alias("rows"),
        F.sum("source_record_count").alias("selected_rows"),
        F.count(F.when(invalid_pharmacy, 1)).alias("violations"),
    ).first()
    reference_metrics = addresses.agg(
        F.count("*").alias("rows"),
        F.count(F.when(invalid_reference, 1)).alias("violations"),
    ).first()
    if (
        pharmacy_metrics is None
        or pharmacy_metrics.rows != config.pharmacies.expected_prepared_rows
        or pharmacy_metrics.selected_rows != config.pharmacies.expected_selected_rows
        or pharmacy_metrics.violations != 0
    ):
        raise ValueError(f"Incomplete or incompatible Silver pharmacies: {pharmacy_metrics}")
    if (
        reference_metrics is None
        or reference_metrics.rows != config.reference.expected_prepared_rows
        or reference_metrics.violations != 0
    ):
        raise ValueError(f"Incomplete or incompatible Silver addresses: {reference_metrics}")
    LOGGER.info("--- SILVER SNAPSHOT COMPLETENESS ---")
    LOGGER.info("PASS: pharmacy batch %s", pharmacy_batch)
    LOGGER.info("PASS: reference batch %s", reference_batch)
    LOGGER.info("PASS: selected pharmacy records: %s", format(pharmacy_metrics.selected_rows, ","))
    LOGGER.info("PASS: distinct prepared pharmacy rows: %s", format(pharmacy_metrics.rows, ","))
    LOGGER.info("PASS: eligible reference records: %s", format(reference_metrics.rows, ","))


def assert_same_rows(left: DataFrame, right: DataFrame, label: str) -> None:
    """Compare complete row multisets with null-safe SQL set semantics."""
    if left.dtypes != right.dtypes:
        raise ValueError(f"Schema mismatch for {label}")
    if left.exceptAll(right).limit(1).count() or right.exceptAll(left).limit(1).count():
        raise ValueError(f"Data mismatch for {label}")
    LOGGER.info("PASS: %s", label)


def validate_target_keys(target: DataFrame) -> int:
    """Validate key uniqueness and the exact six-column Gold schema."""
    if target.dtypes != GOLD_SCHEMA:
        raise ValueError(f"Unexpected target schema: {target.dtypes}")
    metrics = target.agg(
        F.count("*").alias("rows"),
        F.countDistinct("pharmacy_id").alias("unique_ids"),
        F.count(F.when(F.trim(F.col("pharmacy_id")) == "", 1)).alias("blank_ids"),
    ).first()
    if metrics is None or metrics.rows != metrics.unique_ids or metrics.blank_ids:
        raise ValueError(f"Target contains invalid or duplicate identifiers: {metrics}")
    return int(metrics.rows)


def change_counts(target: DataFrame, source: DataFrame) -> dict[str, int]:
    """Count inserts, updates, deletes and unchanged rows by business values."""
    t = target.alias("t")
    s = source.alias("s")
    joined = t.join(s, F.col("t.pharmacy_id") == F.col("s.pharmacy_id"), "full_outer")
    changed = F.lit(False)
    for column in BUSINESS_COLUMNS[1:]:
        changed = changed | ~F.col(f"t.{column}").eqNullSafe(F.col(f"s.{column}"))
    classification = (
        F.when(F.col("t.pharmacy_id").isNull(), "inserted")
        .when(F.col("s.pharmacy_id").isNull(), "deleted")
        .when(changed, "updated")
        .otherwise("unchanged")
    )
    counts = dict.fromkeys(("inserted", "updated", "deleted", "unchanged"), 0)
    for row in joined.select(classification.alias("action")).groupBy("action").count().collect():
        counts[row.action] = int(row["count"])
    return counts


def check_publication_guard(
    properties: dict[str, str],
    target_rows: int,
    cutoff: str,
    pharmacy_batch: str,
    reference_batch: str,
) -> None:
    """For one serialized writer, fail closed for stale/unknown publication state."""
    status = properties.get(STATE)
    if status == "EMPTY":
        if target_rows != 0 or any(
            key in properties for key in (CUTOFF, PHARMACY_BATCH, REFERENCE_BATCH)
        ):
            raise ValueError("Invalid empty target publication state")
        return
    if status not in {"PENDING", "PUBLISHED"}:
        raise ValueError("Gold target lacks a recognized publication marker; refusing to write")
    saved_cutoff = properties.get(CUTOFF)
    saved_pharmacy = properties.get(PHARMACY_BATCH)
    saved_reference = properties.get(REFERENCE_BATCH)
    if not saved_cutoff or not saved_pharmacy or not saved_reference:
        raise ValueError("Gold target publication marker is incomplete")
    incoming_date = date.fromisoformat(cutoff)
    previous_date = date.fromisoformat(saved_cutoff)
    if incoming_date < previous_date:
        raise ValueError(f"Older snapshot {cutoff} cannot replace {saved_cutoff}")
    same_batch = (
        cutoff == saved_cutoff
        and pharmacy_batch == saved_pharmacy
        and reference_batch == saved_reference
    )
    if status == "PENDING" and not same_batch:
        raise ValueError(
            "An unfinished publication must be retried using the same snapshot and batches"
        )
    if incoming_date == previous_date and not same_batch:
        raise ValueError("Different source batches for the same cutoff require explicit review")
    if status == "PUBLISHED" and target_rows == 0:
        raise ValueError("Previously published Gold target is unexpectedly empty")


def get_properties(spark: SparkSession, table_name: str) -> dict[str, str]:
    return {row.key: row.value for row in spark.sql(f"SHOW TBLPROPERTIES {table_name}").collect()}


def set_publication_marker(
    spark: SparkSession,
    table_name: str,
    status: str,
    config: PipelineConfig,
) -> None:
    properties = {
        STATE: status,
        CUTOFF: config.pharmacies.source_date.isoformat(),
        PHARMACY_BATCH: config.pharmacies.batch_id,
        REFERENCE_BATCH: config.reference.batch_id,
    }
    # The values originate from the strict manifest parser, not arbitrary SQL input.
    if any(not re.fullmatch(r"[A-Za-z0-9:_-]+", value) for value in properties.values()):
        raise ValueError("Unexpected publication marker value")
    assignments = ", ".join(f"'{key}' = '{value}'" for key, value in properties.items())
    spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ({assignments})").collect()
    LOGGER.info("Publication marker: %s | %s", status, properties[CUTOFF])


def publish_delivery_sites(
    spark: SparkSession,
    result: DataFrame,
    config: PipelineConfig,
    project_root: Path,
) -> None:
    """Publish a fully validated candidate using one transactional Delta MERGE."""
    table_name = config.gold_delivery_sites
    merge_path = project_root / "sql" / "merge_delivery_sites.sql"
    merge_sql = merge_path.read_text(encoding="utf-8")
    cutoff = config.pharmacies.source_date.isoformat()
    if not re.fullmatch(r"[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*", table_name):
        raise ValueError("Invalid configured Gold table name")
    marker = "MERGE INTO gold_target"
    if merge_sql.count(marker) != 1:
        raise ValueError("MERGE SQL must contain exactly one target placeholder")
    merge_sql = merge_sql.replace(marker, f"MERGE INTO {table_name}", 1)
    if not spark.catalog.tableExists(table_name):
        columns = ", ".join(f"{name} {dtype.upper()}" for name, dtype in GOLD_SCHEMA)
        spark.sql(
            f"CREATE TABLE {table_name} ({columns}) USING DELTA TBLPROPERTIES ('{STATE}' = 'EMPTY')"
        ).collect()
        LOGGER.info("Created empty target: %s", table_name)

    target = spark.table(table_name)
    target_rows = validate_target_keys(target)
    properties = get_properties(spark, table_name)
    check_publication_guard(
        properties,
        target_rows,
        cutoff,
        config.pharmacies.batch_id,
        config.reference.batch_id,
    )
    counts = change_counts(target, result)
    if counts["updated"] + counts["deleted"] + counts["unchanged"] != target_rows:
        raise ValueError("Planned target counts do not reconcile")
    expected_rows = config.pharmacies.expected_prepared_rows
    if counts["inserted"] + counts["updated"] + counts["unchanged"] != expected_rows:
        raise ValueError("Planned source counts do not reconcile")
    LOGGER.info("--- GOLD MERGE CHANGE COUNTS ---")
    for action, count in counts.items():
        LOGGER.info("%s: %s", action.upper(), format(count, ","))

    # An independently validated candidate is already registered as gold_candidates.
    # The separate PENDING marker deliberately precedes business data changes.
    # Do not run overlapping writers or manually modify this target.
    needs_changes = counts["inserted"] + counts["updated"] + counts["deleted"] > 0
    already_published = properties.get(STATE) == "PUBLISHED" and properties.get(CUTOFF) == cutoff
    if needs_changes:
        set_publication_marker(spark, table_name, "PENDING", config)
        before_version = int(latest_history(spark, table_name).version)
        result.createOrReplaceTempView("gold_candidates")
        spark.sql(merge_sql).collect()
        merge_history = (
            spark.sql(f"DESCRIBE HISTORY {table_name}")
            .filter((F.col("version") > before_version) & (F.col("operation") == "MERGE"))
            .limit(2)
            .collect()
        )
        if len(merge_history) != 1:
            raise ValueError("Could not verify exactly one committed MERGE transaction")
        history = merge_history[0]
        metrics = history.operationMetrics or {}
        LOGGER.info("Committed Delta MERGE version: %s", history.version)
        LOGGER.info("Delta operation metrics: %s", metrics)
        for action, key in (
            ("inserted", "numTargetRowsInserted"),
            ("updated", "numTargetRowsUpdated"),
            ("deleted", "numTargetRowsDeleted"),
        ):
            if key not in metrics or int(metrics[key]) != counts[action]:
                raise ValueError(f"Delta MERGE {action} metric does not match the preflight count")
    else:
        LOGGER.info("No business changes; skipped MERGE to avoid an unnecessary write.")

    published = spark.table(table_name)
    if validate_target_keys(published) != expected_rows:
        raise ValueError("Published Gold row count is incorrect")
    assert_same_rows(published, result, "published Gold equals the complete candidate")
    if needs_changes or not already_published:
        set_publication_marker(spark, table_name, "PUBLISHED", config)
    LOGGER.info("Final Gold rows: %s", format(expected_rows, ","))
    LOGGER.info("Gold publication completed successfully.")


def main() -> None:
    """Validate the requested snapshot; publish only with an explicit switch."""
    parser = argparse.ArgumentParser(description="Reconcile a verified pharmacy snapshot.")
    parser.add_argument("--project-root", required=True, type=Path)
    parser.add_argument("--snapshot-cutoff")
    parser.add_argument("--mode", choices=["full", "sample"], default="full")
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args()

    sys.path.insert(0, str(args.project_root / "src"))

    from delivery_pipeline.utils.exceptions import DataQualityError
    from delivery_pipeline.utils.logger import configure_logging

    configure_logging()

    try:
        run_reconciliation(args)
    except (ValueError, FileNotFoundError) as exc:
        LOGGER.error("Gold reconciliation failed: %s", exc)
        raise DataQualityError(str(exc)) from exc
    except Exception as exc:
        LOGGER.error("Unexpected Gold reconciliation failure: %s", exc)
        raise


def run_reconciliation(args: argparse.Namespace) -> None:
    """Execute the verified Gold reconciliation and optional publication."""
    from delivery_pipeline.bronze import ADDRESS_COLUMNS, PHARMACY_COLUMNS, read_verified_batch
    from delivery_pipeline.config import DEFAULT_CUTOFF, load_config
    from delivery_pipeline.silver import prepare_pharmacies, select_valid_pharmacies

    config = load_config(args.project_root, args.snapshot_cutoff or DEFAULT_CUTOFF, args.mode)
    LOGGER.info("Execution mode: %s", config.mode)
    spark = SparkSession.builder.getOrCreate()
    LOGGER.info("Starting Gold reconciliation. Snapshot: %s", config.pharmacies.source_date)
    LOGGER.info("Publication enabled: %s", args.publish)

    # Verify both upstream raw batches before using their prepared Silver output.
    raw_pharmacies = read_verified_batch(
        spark, config.bronze_pharmacies, config.pharmacies, PHARMACY_COLUMNS
    )
    read_verified_batch(spark, config.bronze_addresses, config.reference, ADDRESS_COLUMNS)
    pharmacies = read_pinned_delta(spark, config.silver_pharmacies)
    addresses = read_pinned_delta(spark, config.silver_addresses)
    validate_silver_inputs(pharmacies, addresses, config)

    # Independently re-derive the small pharmacy selection from its trusted raw batch.
    selected = select_valid_pharmacies(raw_pharmacies, config.pharmacies.source_date)
    if selected.count() != config.pharmacies.expected_selected_rows:
        raise ValueError("Bronze pharmacy validity selection is incomplete")
    expected_pharmacies = prepare_pharmacies(selected)
    actual_pharmacies = pharmacies.select(*expected_pharmacies.columns)
    assert_same_rows(
        actual_pharmacies, expected_pharmacies, "Silver pharmacies equal Bronze-derived selection"
    )

    statuses = ["READY_FOR_MATCH", *REVIEW_STATUSES]
    unexpected = pharmacies.filter(
        F.col("pre_match_status").isNull() | ~F.col("pre_match_status").isin(*statuses)
    )
    if unexpected.limit(1).count():
        raise ValueError("Unexpected pharmacy pre-match status")
    candidates = find_address_candidates(pharmacies, addresses)
    LOGGER.info("--- MATCHING EXECUTION PLAN ---")
    candidates.explain(mode="formatted")
    result = classify_delivery_sites(pharmacies, candidates)
    validate_gold_candidates(spark, pharmacies, result, args.project_root)

    LOGGER.info("--- GOLD RESOLUTION COUNTS ---")
    result.groupBy("resolution").count().orderBy("resolution").show(truncate=False)
    LOGGER.info("--- RECONCILIATION EXAMPLES ---")
    result.filter(F.col("pharmacy_id").isin("336", "2676", "17744", "15335")).orderBy(
        "pharmacy_id"
    ).show(truncate=False)
    if args.publish:
        publish_delivery_sites(spark, result, config, args.project_root)
    else:
        LOGGER.info("Gold matching and completeness preview completed successfully.")
        LOGGER.info(
            "No Gold table has been published. Use --publish only for an approved snapshot."
        )


if __name__ == "__main__":
    main()
