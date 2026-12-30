# Italian Delivery Address Reconciliation

[![Continuous Integration](https://github.com/reza-mansouri1998/italian-delivery-address-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/reza-mansouri1998/italian-delivery-address-pipeline/actions/workflows/ci.yml)

I built this project to solve a problem that can come up in deliveries: finding the correct official address for a pharmacy in Italy.

Addresses from different sources are not always written in the same way. Some are missing, some have unusual house numbers, and some match more than one official address. Instead of guessing, I wanted to build a pipeline that finds exact matches and keeps uncertain cases for review.

The project was developed in VS Code and run on Databricks Free Edition. I used Python, PySpark, Spark SQL, Parquet, Delta Lake, Unity Catalog, Lakeflow Jobs and GitHub Actions.

## Datasets

I used two public Italian data sources:

- **[ANNCSU — national address register](https://www.anncsu.gov.it/it/consultazione-dellarchivio/open-data/index.html):** the official reference from Agenzia delle Entrate and ISTAT. It contains municipality codes, street names, civic numbers and official access IDs.
- **[Farmacie — Ministry of Health](https://www.dati.salute.gov.it/it/dataset/farmacie/):** a directory of Italian pharmacies, including pharmacy IDs, addresses, municipality codes and validity dates.

| Original input file | Reference date or pharmacy cutoff | Raw rows |
| --- | --- | ---: |
| `indirizzarioItalia.zip` | Dec 1, 2026 | 27,427,853 |
| `FRM_FARMA_5_20261202.csv` | Dec 1, 2026 | 59,330 |
| `FRM_FARMA_5_20261228.csv` | Dec 24, 2026 | 59,472 |

The same national address register is used for both pharmacy snapshots. The pharmacy cutoff tells the pipeline which records are valid on that date.

I kept the full datasets outside GitHub because of their size. The repository includes small, artificial datasets so that anyone can test the pipeline without downloading the full data. I also used these samples to simulate failures without touching the full results.

See the [data guide](data/README.md) for source links, exact files, licences and upload instructions, and the [sample data guide](data/sample/README.md) for the test inputs.

## Project workflow

```mermaid
flowchart TD
    A["VS Code: write code and test locally"] --> B["GitHub: push code"]
    B --> C["GitHub Actions: Ruff, SQLFluff and Pytest"]
    C --> D{"Checks passed?"}
    D -->|No| A
    D -->|Yes| E["Databricks: manually sync Git folder"]
    E --> F["Lakeflow Job: start manually"]
    F --> G["Bronze: ingest and check inputs"]
    I["Original ZIP and CSV files in volumes"] --> G
    G --> H["Silver: clean and prepare addresses"]
    H --> J["Gold: match, validate and publish"]
    J --> K["Dashboard: view results and quality"]
```

GitHub Actions checks the code automatically. It does not deploy to or start Databricks. I sync the code and start the job myself; Databricks then runs the three tasks in order.

![The three dependent tasks in the Databricks job](docs/databricks/job-tasks.png)

## How the pipeline works

```mermaid
flowchart LR
    A["ANNCSU ZIP + pharmacy CSVs"] --> B["Bronze<br/>Load and verify"]
    B --> C["Silver<br/>Clean and prepare"]
    C --> D["Gold<br/>Match and publish"]
    D --> E["Dashboard"]

    style B fill:#F5E3CF,stroke:#A66A34,color:#473019
    style C fill:#E3EDF4,stroke:#738C9F,color:#263F50
    style D fill:#FFF0C2,stroke:#A97C16,color:#503A0E
```

[View the detailed architecture](docs/architecture.png)

| Stage | What happens |
| --- | --- |
| **Bronze** | Checks the original files against their expected size, fingerprint (SHA-256), columns and row counts. Converts them to Parquet and stores the verified raw data. |
| **Silver** | Selects valid pharmacy records, cleans matching fields, keeps leading zeros, identifies conflicts and prepares the official address reference. |
| **Gold** | Matches municipality, street, civic number and suffix. Checks the results and updates the final Delta table, `delivery_sites`. |

Only a single eligible exact match with ordinary numbering receives an official access ID. Every selected pharmacy ID has one result in Gold, even when it needs review.

Full and sample runs use separate tables and storage in Unity Catalog so that sample testing cannot overwrite the full results.

## Results and dashboard

The December 24, 2026 snapshot produced these results:

| Metric | Result |
| --- | ---: |
| Official address rows eligible for matching | 26,449,399 |
| Pharmacy records in Gold | 20,783 |
| Unique exact matches | 8,684 |
| Records requiring review | 12,099 |
| Unique match coverage | 41.78% |

The coverage shows how many pharmacy records received a unique match. It is not delivery accuracy: the project does not use actual delivery outcomes.

I created a three-page dashboard in Databricks to make the results and engineering work easier to follow without reading the code.

**Reconciliation Overview** — how many pharmacy addresses were matched and why the others need review.

![Reconciliation Overview dashboard](docs/dashboards/Screenshot%202026-12-30%20200039.png)

**Pipeline & Data Quality** — how record counts change across layers, how many pharmacies are ready for matching, and the results of seven grouped quality checks.

![Pipeline and Data Quality dashboard](docs/dashboards/Screenshot%202026-12-30%20200057.png)

**Engineering & Reliability** — recorded job durations, updates between snapshots, repeated runs, failure recovery tests and GitHub Actions results.

![Engineering and Reliability dashboard](docs/dashboards/Screenshot%202026-12-30%20200109.png)

[View the complete dashboard (PDF)](docs/dashboards/pipeline-dashboard.pdf) | [Databricks dashboard file (JSON)](docs/dashboards/Italian_20Delivery_20Address_20-_20Pipeline_20Quality_20and_20Reconciliation.lvdash.json)

These screenshots show the results recorded in December 2026. The imported dashboard reads current Gold data and compares it with the selected December batches; its engineering test results are historical, not live job statistics.

## What I tested

My goal was not just to make the job run once, but to check how it behaves when something goes wrong.

- Missing or modified input files and unsupported dates were rejected in sample runs. I corrected the inputs and successfully ran the job again.
- The previous valid output was preserved during those failure tests. Sample runs did not change the full Gold table.
- Moving from December 1 to December 24 added 3 pharmacy records, updated 1 and removed 1.
- Repeating December 24 kept all 20,783 Gold records unchanged, without another business-data update.
- All 58 local tests passed, and [GitHub Actions](https://github.com/reza-mansouri1998/italian-delivery-address-pipeline/actions) passed the code checks and tests.
- I also examined the Spark execution plan. One full-data preview took about 110 seconds, with the national Bronze batch already loaded and Gold publication disabled.

![Databricks job run history, including successful and failed runs](docs/databricks/job-runs.png)

The details of what I learned are in [Engineering Journey](docs/engineering-journey.md). There are also separate notes on [reliability and recovery](docs/reliability.md), [performance](docs/performance.md) and [continuous integration](docs/ci-validation.md).

## Try the project

### Run the tests locally

You need Python 3.12 and Java 21 available on your PATH. Open a terminal in VS Code (Windows PowerShell):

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

The tests use the included synthetic data and local Spark. A Databricks account is not needed for this part. CI uses the same checks; actual Delta publication is tested separately in Databricks.

### Run in Databricks

<details>
<summary>Databricks setup and sample run</summary>

1. Sync the repository to a Databricks Git folder.
2. Create the Unity Catalog objects below, using SQL compute and the required permissions.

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

3. Upload the three files from `data/sample/raw/` to `/Volumes/italian_delivery/bronze_sample/landing/raw/sample/`. Use the original files without rewriting them.
4. Set up a serverless job using [pipeline_job.json](resources/pipeline_job.json) as a reference. Replace the workspace path placeholder with your own Git folder path. Use the three task dependencies, shared parameters and environment in the file. Keep maximum concurrent runs at one.
5. In a fresh sample environment, publish `mode=sample` with `snapshot_cutoff=2026-12-01`, then `2026-12-24`, then repeat December 24. The expected published outputs are 11 and 13 pharmacy records. The repeated run should leave all 13 unchanged.

The job reference includes the Gold task flag `--publish`. Remove it to preview without publishing Gold, and restore it only when ready to publish.

After publication, check the sample results:

```sql
SELECT resolution, COUNT(*) AS records
FROM italian_delivery.gold_sample.delivery_sites
GROUP BY resolution;

SHOW TBLPROPERTIES italian_delivery.gold_sample.delivery_sites;
DESCRIBE HISTORY italian_delivery.gold_sample.delivery_sites;
```

For full mode, follow the [data guide](data/README.md) and upload the approved original files to the full landing volume. Full mode uses the corresponding schemas without the `_sample` suffix. The exact historical files may no longer be available from the source websites.

Never publish an older snapshot over a newer one. Only use Gold as an approved current result when its publication status is `PUBLISHED`. Do not run overlapping writers.

</details>

## Project structure

<details open>
<summary>Folders and files</summary>

```text
italian-delivery-address-pipeline/
├── .github/                                  # Automatic code checks
│   └── workflows/                            # Workflow definitions
│       └── ci.yml                             # CI steps
├── data/                                     # Full data, samples and documentation
│   ├── README.md                             # Sources, licences and upload guide
│   ├── bronze/                               # Full official datasets (ignored by Git)
│   │   └── raw/                              # Original downloaded files
│   │       ├── FRM_FARMA_5_20261202.csv       # First pharmacy snapshot
│   │       ├── FRM_FARMA_5_20261228.csv       # Second pharmacy snapshot
│   │       └── indirizzarioItalia.zip         # National address register
│   └── sample/                               # Small artificial datasets
│       ├── README.md                         # Sample explanation
│       └── raw/                              # Original sample inputs
│           ├── synthetic_addresses.zip       # Sample address register
│           ├── synthetic_pharmacies_20261201.csv  # First pharmacy snapshot
│           └── synthetic_pharmacies_20261224.csv  # Second pharmacy snapshot
├── docs/                                     # Project notes and screenshots
│   ├── architecture.png                      # Data architecture
│   ├── ci-validation.md                      # GitHub Actions tests
│   ├── dashboards/                           # Databricks dashboard exports
│   │   ├── Italian_20Delivery_20Address_20-_20Pipeline_20Quality_20and_20Reconciliation.lvdash.json  # Import file
│   │   ├── pipeline-dashboard.pdf            # Full dashboard
│   │   ├── Screenshot 2026-12-30 200039.png    # Match results
│   │   ├── Screenshot 2026-12-30 200057.png    # Data quality
│   │   └── Screenshot 2026-12-30 200109.png    # Engineering and reliability
│   ├── databricks/                           # Job screenshots
│   │   ├── job-tasks.png                     # Task dependencies
│   │   └── job-runs.png                      # Job run history
│   ├── engineering-journey.md                # How the project evolved
│   ├── performance.md                        # Spark execution and timings
│   └── reliability.md                        # Failure and recovery checks
├── resources/                                # Configuration
│   ├── pipeline_job.json                     # Databricks job setup
│   ├── raw-input-manifest.json               # Expected full input files
│   └── sample-input-manifest.json            # Expected sample files
├── sql/                                      # SQL queries
│   ├── merge_delivery_sites.sql              # Update the Gold table
│   └── quality_checks.sql                    # Validate the results
├── src/                                      # Pipeline source code
│   └── delivery_pipeline/                    # Python package
│       ├── __init__.py                       # Python package
│       ├── bronze.py                         # Load and verify raw data
│       ├── config.py                         # Settings and batch selection
│       ├── silver.py                         # Prepare and clean data
│       ├── gold.py                           # Match, validate and publish
│       └── utils/                            # Shared helpers
│           ├── __init__.py                   # Python package
│           ├── exceptions.py                 # Pipeline error types
│           └── logger.py                     # Logging
├── tests/                                    # Automated tests
│   ├── conftest.py                           # Shared Spark test setup
│   ├── test_batch_bronze_inputs.py           # File and archive validation
│   ├── test_batch_config.py                  # Snapshot and batch settings
│   ├── test_bronze.py                        # Bronze input checks
│   ├── test_gold.py                          # Gold quality rules
│   ├── test_gold_publication.py              # Publication safeguards
│   ├── test_sample_mode.py                   # Sample/full separation
│   ├── test_sample_reconciliation.py         # Sample matching results
│   ├── test_schema_evolution.py              # Allowed schema changes
│   ├── test_silver.py                        # Address preparation rules
│   └── test_stage_observability.py           # Logging and error handling
├── .gitattributes                            # Git file handling
├── .gitignore                                # Files kept out of Git
├── LICENSE                                   # Project code licence
├── pyproject.toml                            # Python dependencies and tools
└── README.md                                 # Project overview
```

</details>

This is the local project layout, including the full official datasets and sample files. The full datasets under `data/bronze/raw/` are excluded from Git because of their size. Local caches, virtual environments and generated data are not shown.

## Limitations

This project uses exact matching, not fuzzy matching or address guessing. An unresolved address is not necessarily wrong. A unique match is also not a guarantee of a successful delivery.

I process complete source snapshots. Only the Gold publication adds, updates or deletes changed records. The pipeline is designed for one writer at a time, and only approved source versions are accepted.

The code uses the [MIT licence](LICENSE). The official datasets have their own licences, listed in the [data guide](data/README.md).
