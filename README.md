# Italian Delivery Address Reconciliation

[![Continuous Integration](https://github.com/reza-mansouri1998/italian-delivery-address-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/reza-mansouri1998/italian-delivery-address-pipeline/actions/workflows/ci.yml)

A batch data engineering project that reconciles Italian pharmacy delivery
addresses against the national civic address register (ANNCSU). It implements a
Medallion Lakehouse on Databricks Free Edition using PySpark, Spark SQL, Delta
Lake, Unity Catalog and Lakeflow Jobs.

## Business problem

A distributor needs a reliable directory of delivery sites before preparing
shipping labels. Pharmacy source addresses can be missing, inconsistently
formatted, ambiguous or in conflict with other source records. This pipeline
identifies unique exact matches to official civic addresses and retains
unresolved sites for manual review.

Rather than guessing missing address information or selecting an arbitrary
candidate, the pipeline produces exactly one resolution record per selected
pharmacy identifier. A unique match is evidence of an unambiguous exact
reference match, not a guarantee of successful delivery.

## Architecture

![Batch ELT and Medallion Lakehouse architecture](docs/architecture.png)

The three dependent Python script tasks process a complete requested pharmacy
snapshot against a fixed national address reference. Bronze keeps source batch
history; Silver builds the current working snapshot; Gold publishes a current
business-ready directory using incremental Delta MERGE.

### Technologies

| Category | Technologies |
| --- | --- |
| Distributed processing | Apache Spark, PySpark, Spark SQL, Photon |
| Lakehouse | Delta Lake, Parquet, Unity Catalog managed volumes |
| Orchestration | Databricks Lakeflow Jobs, serverless compute |
| Development | Python 3.12, VS Code, Git, GitHub, pyproject.toml |
| Testing and quality | Pytest, Ruff, SQLFluff, GitHub Actions |

No paid infrastructure, external orchestration service or continuous
deployment is required for the demonstrated implementation. Execution is
subject to Databricks Free Edition availability and quotas.

### Layer responsibilities

| Layer | Delta tables | Responsibilities |
| --- | --- | --- |
| Bronze | `addresses_raw`, `pharmacies_raw` | Verify source size, SHA-256, schema and completeness; convert raw files to staged Parquet; append verified batches with metadata and skip an existing identical batch. |
| Silver | `addresses`, `pharmacies` | Select valid pharmacy records, preserve original addresses, normalize matching keys, identify conflicts and prepare eligible reference addresses. |
| Gold | `delivery_sites` | Match, count candidates, classify outcomes, validate completeness and publish using a guarded, null-safe Delta MERGE. |

The full schemas are `italian_delivery.bronze`, `italian_delivery.silver` and
`italian_delivery.gold`. Sample execution uses the corresponding
`bronze_sample`, `silver_sample` and `gold_sample` schemas, with separate
managed landing and staging volumes.

The large national ZIP is streamed in bounded chunks into Gzip, read with
an explicit string schema in Spark and converted to Snappy Parquet before
the verified Bronze write. Pharmacy CSV inputs are also staged as Parquet.

### Exact address reconciliation

1. Select pharmacy records valid on the requested cutoff (inclusive end
   date, with `-` representing an open-ended validity period).
2. Group by pharmacy identifier; retain a single conflict record when
   multiple selected source rows share an identifier.
3. Preserve the source address. Normalize ordinary spaces and case for
   matching; preserve punctuation, accents and leading zeros.
4. Extract the street, civic number and optional single-letter suffix.
5. Filter the national reference to eligible numbered, non-metric addresses.
6. Broadcast eligible pharmacy keys and join on municipality code, normalized
   street, civic number and suffix.
7. Count reference rows, not distinct access IDs. Left join candidate
   counts back to the full prepared pharmacy directory.

### Gold data contract

The final table contains exactly six business columns.

| Column | Type | Meaning |
| --- | --- | --- |
| `pharmacy_id` | STRING | Selected pharmacy identifier, unique in Gold |
| `municipality_code` | STRING | Source municipality code; preserves leading zeros |
| `source_address` | STRING | Original pharmacy address |
| `candidate_count` | BIGINT | Number of eligible exact reference candidates |
| `resolution` | STRING | Reconciliation outcome |
| `access_id` | BIGINT | Official access identifier, only for a unique ordinary match |

Resolution precedence:

| Resolution | Meaning |
| --- | --- |
| `SOURCE_CONFLICT` | Multiple valid source records share the same pharmacy ID; address and municipality are not arbitrarily selected. |
| `MISSING_ADDRESS` | Null, blank or dash address. |
| `UNSUPPORTED_FORMAT` | Address does not match the approved parsing pattern. |
| `NO_EXACT_MATCH` | Zero eligible exact reference candidates. |
| `MULTIPLE_MATCHES` | More than one eligible candidate. |
| `SPECIAL_NUMBERING` | One candidate with a nonblank special numbering specification. |
| `UNIQUE_MATCH` | Exactly one ordinary candidate with an official access ID. |

## Datasets

| Source | Snapshot / cutoff | Raw records |
| --- | --- | ---: |
| ANNCSU national civic address register | 2026-12-01 | 27,427,853 |
| Ministry of Health pharmacy directory | 2026-12-01 | 59,330 |
| Ministry of Health pharmacy directory | 2026-12-24 | 59,472 |

The source filenames, expected row counts, file sizes and SHA-256 checksums
are recorded in trusted JSON manifests. The pharmacy cutoff is an explicit
business parameter, not inferred from the file's creation date.

Only the small, synthetic raw fixtures are committed. The full public
datasets and generated staging files are not included in this repository.
See [data sources and attribution](data/README.md) for precise file
identities, licences, download guidance and volume paths.

## Verified full-dataset results

The following counts were demonstrated in Databricks using the approved
full inputs. They describe processing and matching coverage, not measured
delivery accuracy.

| Metric | 2026-12-01 | 2026-12-24 |
| --- | ---: | ---: |
| Raw pharmacy records | 59,330 | 59,472 |
| Selected valid source rows | 20,781 | 20,784 |
| Distinct selected pharmacy IDs / Gold rows | 20,781 | 20,783 |
| Eligible reference addresses | 26,449,399 | 26,449,399 |
| Unique match | 8,682 | 8,684 |
| No exact match | 8,808 | 8,807 |
| Unsupported format | 2,937 | 2,937 |
| Missing address | 233 | 233 |
| Special numbering | 66 | 66 |
| Multiple matches | 55 | 55 |
| Source conflict | 0 | 1 |

**December 24 coverage:** 8,684 of 20,783 sites (41.78%) received a unique
match; 12,099 require review. Unresolved sites are retained, not discarded.

### Incremental publication and repeatability

| Full snapshot transition | Inserted | Updated | Deleted | Unchanged |
| --- | ---: | ---: | ---: | ---: |
| December 1 to December 24 | 3 | 1 | 1 | 20,779 |
| Identical December 24 rerun | 0 | 0 | 0 | 20,783 |

Gold validates the complete identifier set in both directions, candidate
counts, resolution values, access identifiers and row counts before
publication. A serialized writer checks the publication marker, rejects
stale or conflicting snapshots, executes MERGE only for business changes
and verifies the committed operation metrics and final contents.

The `PENDING` and `PUBLISHED` table properties record publication state and
upstream batch identities. A retry of an unfinished publication must use
the same input snapshot and batches. The marker updates and the MERGE are
separate Delta transactions, not one transaction across the entire job.

### Observed performance

One full December 1 preview of the pipeline on serverless compute completed
in approximately 1 minute 50 seconds (Bronze 49.1 s, Silver 34.2 s, Gold
26.0 s). The national address Bronze batch already existed and Gold
publication was disabled; this is not a cold-start or publication benchmark.

The matching execution plan demonstrated a Photon broadcast hash join,
column pruning, predicate filtering and adaptive execution. See the
[performance analysis](docs/performance.md) for measured query profiles
and the rationale for retaining correctness-critical aggregation.

## Reproduce the project

### 1. Local development and tests (Windows PowerShell)

Use Python 3.12 and Java 21 (with Java available on PATH). The local tests
use a small local Spark session; they do not require a Databricks account,
credentials or full datasets.

```powershell
git clone https://github.com/reza-mansouri1998/italian-delivery-address-pipeline.git
cd italian-delivery-address-pipeline
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade "pip>=25.1"
python -m pip install --group dev --group spark -e .
ruff check src/delivery_pipeline tests
ruff format --check src/delivery_pipeline tests
sqlfluff lint sql
python -m pytest tests -v
```

An existing Python 3.12 Conda environment can be used instead of creating
another virtual environment. Dependencies and tool configuration are
declared in `pyproject.toml`. Keep the committed synthetic files byte-for-byte
unchanged so their manifest integrity tests remain valid.

The test suite includes input contract checks, controlled schema evolution,
isolated sample reconciliation, Gold quality-gate rejection cases,
publication guards, change-count classification and exception reporting.
Local tests exercise Spark transformations and SQL but do not perform
managed Delta publication. That behavior was verified separately on
Databricks.

### 2. Prepare Databricks

Use a Databricks Free Edition workspace with permissions to create or use
the required Unity Catalog objects. The catalog name is centrally defined
in `src/delivery_pipeline/config.py`.

For a fresh workspace, create the catalog, schemas and volumes once using
a permitted SQL compute environment:

```sql
CREATE CATALOG IF NOT EXISTS italian_delivery;

CREATE SCHEMA IF NOT EXISTS italian_delivery.bronze;
CREATE SCHEMA IF NOT EXISTS italian_delivery.silver;
CREATE SCHEMA IF NOT EXISTS italian_delivery.gold;

CREATE SCHEMA IF NOT EXISTS italian_delivery.bronze_sample;
CREATE SCHEMA IF NOT EXISTS italian_delivery.silver_sample;
CREATE SCHEMA IF NOT EXISTS italian_delivery.gold_sample;

CREATE VOLUME IF NOT EXISTS italian_delivery.bronze.landing;
CREATE VOLUME IF NOT EXISTS italian_delivery.bronze.staging;
CREATE VOLUME IF NOT EXISTS italian_delivery.bronze_sample.landing;
CREATE VOLUME IF NOT EXISTS italian_delivery.bronze_sample.staging;
```

Create the `raw/sample` directory under the sample landing volume and upload
the three files from `data/sample/raw/` without opening or rewriting them.
For full execution, create `raw/full` under the full landing volume and
upload the exact original inputs listed in the [data guide](data/README.md).
The pipeline creates its Delta tables and batch-specific staging paths
when it runs.

### 3. Configure the Lakeflow job

Synchronize the GitHub project to a Databricks Git folder. Keep the
repository structure intact; the Python scripts locate imports, manifests
and SQL relative to the explicit project root.

Use [resources/pipeline_job.json](resources/pipeline_job.json) as a
sanitized reference for configuring one job with three Python script tasks:

| Task | Script | Dependency |
| --- | --- | --- |
| `bronze_ingestion` | `src/delivery_pipeline/bronze.py` | None |
| `silver_transformation` | `src/delivery_pipeline/silver.py` | Bronze succeeds |
| `gold_reconciliation` | `src/delivery_pipeline/gold.py` | Silver succeeds |

Replace the workspace path placeholder in the reference with your own
actual Git folder path (including the project root and script paths).
Configure the workspace's managed serverless Python environment; the
demonstrated job used environment version 6. Do not separately install
local PySpark into the managed Spark environment.

Set maximum concurrent runs to one, enable queuing and configure shared
job parameters:

| Parameter | Default |
| --- | --- |
| `mode` | `sample` |
| `snapshot_cutoff` | `2026-12-24` |

For each Python script, use the JSON array of task parameters shown in
the job reference, passing `--project-root`, `--snapshot-cutoff` and
`--mode`. The latter two receive the corresponding shared job parameter.
The job is manually triggered; CI does not deploy or launch it.

### 4. Run and validate

For a fresh isolated sample environment, first run `sample` with
`2026-12-01`, then with `2026-12-24`, and repeat the latter. The expected
published sample sizes are 11 and 13 rows respectively. An identical
rerun must not add Bronze records or change Gold business data.

**Publication is explicit:** Gold previews when `--publish` is absent.
The exported job includes `--publish` on its Gold task. Before a preview,
remove that flag from the Gold task parameters; enabling full mode alone
does not disable publication. Restore the flag only after approving the
snapshot for publication.

Full mode follows the same sequence with the full manifests and isolated
full tables, if the original files are available and verified. Do not
attempt to republish December 1 over an already published December 24
snapshot. For an existing environment, use the current approved cutoff
or preview the older snapshot without publishing it.

Inspect the result, status marker and transaction history after a published
sample run:

```sql
SELECT resolution, COUNT(*) AS records
FROM italian_delivery.gold_sample.delivery_sites
GROUP BY resolution
ORDER BY resolution;

SHOW TBLPROPERTIES italian_delivery.gold_sample.delivery_sites;

DESCRIBE HISTORY italian_delivery.gold_sample.delivery_sites;
```

For full output, replace `gold_sample` with `gold`. Use the publication
status and cutoff properties when interpreting the current table. Do not
treat an unfinished (`PENDING`) table as an approved current directory.

The job assumes one serialized writer per mode. Do not manually modify
its managed tables or launch overlapping jobs/script runs against them.

## Reliability and continuous integration

- Verified Bronze batches are not appended twice.
- Invalid or incomplete inputs fail before Gold publication.
- Silver and Gold reject incomplete or incompatible snapshots.
- Gold uses identifier and resolution checks and refuses stale publication.
- Failed upstream tasks block dependent tasks in the Lakeflow job.
- Identical Gold reruns avoid unnecessary MERGE operations.
- Ruff, SQLFluff and Pytest run on pushes and pull requests to main.

See [reliability validation](docs/reliability.md) and
[continuous integration](docs/ci-validation.md) for demonstrated failure
and recovery scenarios. The workflow history is available in
[GitHub Actions](https://github.com/reza-mansouri1998/italian-delivery-address-pipeline/actions).

## Repository structure

```text
.
├── .github/workflows/ci.yml
├── data/
│   ├── README.md
│   └── sample/                  # Small synthetic raw inputs
├── docs/                        # Architecture, reliability and performance
├── resources/
│   ├── pipeline_job.json
│   ├── raw-input-manifest.json
│   └── sample-input-manifest.json
├── sql/
│   ├── merge_delivery_sites.sql
│   └── quality_checks.sql
├── src/delivery_pipeline/
│   ├── bronze.py
│   ├── config.py
│   ├── silver.py
│   ├── gold.py
│   └── utils/
├── tests/
├── pyproject.toml
├── LICENSE
└── README.md
```

## Limitations and design decisions

- Exact matching only: no fuzzy matching, geocoding, address correction,
  abbreviation expansion or prediction.
- A unique match is not a validated delivery outcome; unresolved sites are
  not necessarily incorrect addresses.
- The two snapshots are complete replacement inputs, not change data
  capture. Incremental publication is limited to Gold business changes.
- The fixed reference and explicit manifests restrict supported input
  versions. Deliberate schema evolution is tested through an approved
  optional-column input adapter; automatic Delta schema migration is
  not enabled.
- Trusted size and SHA-256 checks protect the approved files. Explicit schema
  and counts are not a general-purpose guarantee of every possible CSV
  record-level anomaly; for example, Spark CSV parsing can pad or discard
  fields when the number of tokens differs from the schema.
- The pipeline assumes controlled table writers and storage. Counts and
  metadata checks are not complete content attestations of arbitrary
  manual modifications to managed tables.
- Delta writes are table-level transactions. The pipeline is not a
  cross-table atomic transaction, and the publication markers are
  separate transactions from MERGE.
- Full reproduction requires the exact historical source files; current
  publisher downloads may differ. The synthetic fixtures provide a
  reproducible local testing path without downloading full inputs.
- The observed execution time is one preview-run measurement, not a
  general throughput guarantee or a measured speedup.

## Licence and attribution

Project source code is provided under the [MIT Licence](LICENSE).
The original datasets retain their respective third-party licences; see
[data sources and attribution](data/README.md). Synthetic sample inputs
are artificial fixtures, not a redistribution of official records.
