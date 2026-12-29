# Data sources, input contracts and attribution

The repository includes only synthetic sample inputs. Full official data
files are uploaded manually to Databricks managed volumes and are excluded
from Git, along with generated staging files.

The pharmacy cutoff is a project-defined validity date. It is not necessarily
the source file creation date, especially for the December 24 snapshot.

## 1. National civic address reference

- Source: Archivio Nazionale dei Numeri Civici delle Strade Urbane (ANNCSU).
- Publisher / rights holder: Agenzia delle Entrate, in collaboration with ISTAT.
- Official download information:
  [ANNCSU Open Data](https://www.anncsu.gov.it/it/consultazione-dellarchivio/open-data/index.html).
- Official metadata:
  [Address register schema](https://www.anncsu.gov.it/.allegati/metadata_indirizzario.json).
- National data catalogue:
  [Stradari ed indirizzari regionali e nazionali da ANNCSU](https://www.dati.gov.it/node/view-dataset/dataset?id=c069fc68-1d79-4eb4-a01f-c78da6bd053f).
- Data licence: [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/),
  as indicated for the national address CSV distribution in the official data
  catalogue.
- Reference date: 2026-12-01.

The pipeline preserves original source values in Bronze, filters eligible
reference rows and normalizes matching components in Silver. The reference
contains 27,427,853 raw rows and 26,449,399 eligible prepared rows.

## 2. Ministry of Health pharmacy directory

- Source: Ministero della Salute, dataset Farmacie.
- Publisher: Ministero della Salute.
- Official source:
  [Farmacie open data](https://www.dati.salute.gov.it/it/dataset/farmacie/).
- Official data dictionary:
  [Dataset Farmacie v2.0](https://www.dati.salute.gov.it/dati/documenti/ID_5_Dataset_Farmacie_v2.0.pdf).
- Data licence: Italian Open Data Licence v2.0, as listed on the official
  dataset page. Consult the licence link on that page for the full terms.
- The publisher also attributes some geographic coordinates to
  © OpenStreetMap contributors. Coordinates are not used in matching.

The project uses two complete directory versions, applies validity-date
conditions and preserves the original selected address for reconciliation.
The Gold output is a derived data product, not an official Ministry of
Health publication.

## 3. Exact approved raw inputs

The authoritative identities are in
[`resources/raw-input-manifest.json`](../resources/raw-input-manifest.json).

| Filename | Source / cutoff | Size (bytes) | Expected raw rows |
| --- | --- | ---: | ---: |
| `indirizzarioItalia.zip` | Reference 2026-12-01 | 336,696,235 | 27,427,853 |
| `FRM_FARMA_5_20261202.csv` | Cutoff 2026-12-01 | 11,093,304 | 59,330 |
| `FRM_FARMA_5_20261228.csv` | Cutoff 2026-12-24 | 11,121,463 | 59,472 |

Expected SHA-256:

```text
indirizzarioItalia.zip
31fa1fb59e0942b99377b140c573f2c0424e4a47a80d50984656b624302d9f54

FRM_FARMA_5_20261202.csv
97408983598d1b9a3a538ac6caa982b49d52241aa4ee9be278a1390f7ac02951

FRM_FARMA_5_20261228.csv
6f81cd1c69b00b34350e675397bbfcfc3102d476b85be0d66dd6396ac0092913
```

The national ZIP must contain the single non-directory member
`INDIR_ITA_20261201.csv`, expected uncompressed size 2,208,112,426 bytes.
The original CSV files are semicolon-separated; do not resave them with a
spreadsheet editor, rename a different version to an approved filename,
or manually change the expected hashes to bypass validation.

### Obtaining the full inputs

Use the official sources above to obtain the exact historical versions, if
available, or obtain the retained original files through their authorized
source. The national and pharmacy download services may publish newer
versions. The historical files' current public availability is not
guaranteed. The pipeline deliberately rejects unapproved versions.

On Windows, verify a locally retained file before uploading:

```powershell
Get-Item .\indirizzarioItalia.zip | Select-Object Name, Length
Get-FileHash .\indirizzarioItalia.zip -Algorithm SHA256
```

Repeat for each input and compare against the manifest. Do not modify the
trusted manifest without deliberate review of the new source version,
schema and expected completeness.

## 4. Synthetic sample inputs

The repository's `data/sample/raw/` fixtures are synthetic and contain no
official historical pharmacy records. They exercise the same ingestion
and transformation functions as the full input mode.

| Filename | Raw rows | Prepared rows |
| --- | ---: | ---: |
| `synthetic_addresses.zip` | 13 | 10 |
| `synthetic_pharmacies_20261201.csv` | 13 | 11 |
| `synthetic_pharmacies_20261224.csv` | 17 | 13 |

In the second synthetic snapshot, 14 selected valid source rows collapse
to 13 distinct pharmacy identifiers because of a source conflict.
The [sample manifest](../resources/sample-input-manifest.json) records
all sample sizes, SHA-256 values and expected row counts.

The local validation and reconciliation tests require these exact small
fixtures. The synthetic fixtures are not a representative statistical
sample of the official datasets and their match proportions should not be
generalized.

## 5. Managed storage locations

| Mode | Landing volume directory | Staging volume directory |
| --- | --- | --- |
| Full | `/Volumes/italian_delivery/bronze/landing/raw/full` | `/Volumes/italian_delivery/bronze/staging/full` |
| Sample | `/Volumes/italian_delivery/bronze_sample/landing/raw/sample` | `/Volumes/italian_delivery/bronze_sample/staging/sample` |

Create the landing subdirectories and upload the three matching files
for each mode into its own landing directory. Do not mix full and
synthetic inputs.

The pipeline derives staging paths using source kind, source date and
SHA-256. It streams the national ZIP member into Gzip, converts the
source CSVs to staged Parquet using an explicit string schema and verifies
the staged schema and expected row counts before writing Bronze.

Bronze records include source filename, hash, date, batch identity and
ingestion timestamp. Silver records carry their upstream batch identities.
Gold stores the current publication state and batch information as table
properties.

## 6. Attribution boundaries

The official inputs are subject to their own data licences and source
attribution requirements. The project software's MIT licence does not
replace those terms. The transformed results are derived from independently
published datasets; they are not endorsed by the publishers and do not
establish actual delivery outcomes.
