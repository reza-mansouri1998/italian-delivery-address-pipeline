# Data sources

I used two public Italian datasets. The full files are kept locally in `data/bronze/raw/` and uploaded to Databricks. They are not included in GitHub because of their size.

## Official datasets

### National address register (ANNCSU)

Published by Agenzia delle Entrate in collaboration with ISTAT. It provides the official street names, civic numbers, municipality codes and access IDs used for matching.

- [Open data and downloads](https://www.anncsu.gov.it/it/consultazione-dellarchivio/open-data/index.html)
- [Data dictionary](https://www.anncsu.gov.it/.allegati/metadata_indirizzario.json)
- [National data catalogue](https://www.dati.gov.it/node/view-dataset/dataset?id=c069fc68-1d79-4eb4-a01f-c78da6bd053f)
- Licence: [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)

### Pharmacy directory (Farmacie)

Published by the Italian Ministry of Health. It provides pharmacy IDs, addresses, municipality codes and validity dates. I used two complete versions of this directory and the same ANNCSU reference for both.

- [Open data and downloads](https://www.dati.salute.gov.it/it/dataset/farmacie/)
- [Data dictionary](https://www.dati.salute.gov.it/dati/documenti/ID_5_Dataset_Farmacie_v2.0.pdf)
- Licence: Italian Open Data Licence v2.0, listed on the dataset page.

Some source coordinates are attributed to © OpenStreetMap contributors. Coordinates are not used in matching.

## Files used

| File | Reference date or pharmacy cutoff | Size (bytes) | Raw rows |
| --- | --- | ---: | ---: |
| `indirizzarioItalia.zip` | 2026-12-01 | 336,696,235 | 27,427,853 |
| `FRM_FARMA_5_20261202.csv` | 2026-12-01 | 11,093,304 | 59,330 |
| `FRM_FARMA_5_20261228.csv` | 2026-12-24 | 11,121,463 | 59,472 |

The cutoff is the date used to select valid pharmacy records, not the file creation date.

The exact filenames, row counts, sizes and file fingerprints (SHA-256) are in the [full input manifest](../resources/raw-input-manifest.json). The original ZIP contains `INDIR_ITA_20261201.csv`; the CSV files use semicolons as separators.

Download the exact historical versions if available. The source websites may now offer newer files. Do not edit the files, resave them in Excel, rename newer versions or change the manifest just to pass validation.

To check a file before uploading it (Windows PowerShell, from the project root):

```powershell
Get-Item .\data\bronze\raw\indirizzarioItalia.zip | Select-Object Name, Length
Get-FileHash .\data\bronze\raw\indirizzarioItalia.zip -Algorithm SHA256
```

Compare the results with the manifest and repeat for both CSV files.

## Where to upload the files

Create the following landing folders in Databricks. Upload all three files for the mode you want to run.

| Mode | Local input folder | Databricks landing folder |
| --- | --- | --- |
| Full | `data/bronze/raw/` | `/Volumes/italian_delivery/bronze/landing/raw/full/` |
| Sample | `data/sample/raw/` | `/Volumes/italian_delivery/bronze_sample/landing/raw/sample/` |

The pipeline creates its own staging files in the corresponding Bronze staging volume. Do not mix full and sample data.

The [sample folder](sample/README.md) contains small artificial datasets that anyone can use to test the pipeline without downloading the full files.

## Attribution

The project's MIT licence covers the code, not the original datasets. The matched output is produced by this project, not published or endorsed by the official data providers.
