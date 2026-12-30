# Engineering Journey

## The goal

I wanted to help a distributor identify Italian pharmacy addresses with one exact match in the official national address register, while keeping uncertain addresses for manual review instead of guessing.

## How I built the project

I developed the code locally, tested it with small artificial datasets and ran the full pipeline in Databricks Free Edition.

**1. Start with the original data.** I replaced pre-prepared Parquet inputs with the original public ZIP and CSV files. The pipeline checks that files are complete, unchanged and contain the required fields before converting them to Parquet for efficient processing.

**2. Prepare and match addresses.** Bronze preserves verified source data. Silver selects records valid on the requested date, standardizes addresses and identifies conflicts. Gold matches addresses against the official register and keeps one result per selected pharmacy. Uncertain matches never receive an arbitrary address ID.

**3. Protect published results.** Gold checks completeness before updating the directory. Between two complete versions of the directory, 3 records were inserted, 1 updated and 1 removed. Repeating the second version left all 20,783 records unchanged and skipped unnecessary updates.

**4. Test failure and recovery.** I deliberately tested missing and incomplete inputs and an unsupported date request using separate sample data. The pipeline rejected them, preserved the previous valid output and recovered after correction. The three job stages run in order; a failed stage blocks later stages.

**5. Investigate performance and quality.** I examined Spark's execution plan and confirmed that it shared the smaller pharmacy list across processing workers rather than redistributing both datasets. I kept essential duplicate and completeness checks despite optimization suggestions. One full-data preview took about 110 seconds, with the national reference already ingested and publication disabled. All 58 local tests passed. GitHub Actions also detected a deliberately failing test and passed after correction.

## What I achieved

The December 24, 2026 snapshot produced 20,783 pharmacy records using over 27 million reference addresses. Of these, 8,684 received a unique match (41.78% coverage) and 12,099 required review. All seven grouped data-quality checks in the dashboard passed with zero detected violations. Match coverage is not delivery accuracy: the project contains no actual delivery outcomes.

[Dashboard](dashboards/pipeline-dashboard.pdf) · [Reliability](reliability.md) · [Performance](performance.md) · [Continuous integration](ci-validation.md)
