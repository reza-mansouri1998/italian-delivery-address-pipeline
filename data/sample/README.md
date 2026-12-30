# Sample data

I made these small, artificial datasets to test the pipeline without downloading the full data. They are not real pharmacy records.

The files use the real 19-column address and 21-column pharmacy formats. The second pharmacy CSV has a different column order to test that ingestion reads the headers correctly.

## Expected results

The local reconciliation tests check these results:

| Metric | Dec 1 | Dec 24 |
| --- | ---: | ---: |
| Raw reference rows | 13 | 13 |
| Eligible reference rows | 10 | 10 |
| Raw pharmacy rows | 13 | 17 |
| Valid pharmacy source rows | 11 | 14 |
| Pharmacy IDs in Gold | 11 | 13 |
| Unique match | 4 | 5 |
| No exact match | 3 | 3 |
| Multiple matches | 1 | 1 |
| Special numbering | 1 | 1 |
| Missing address | 1 | 1 |
| Unsupported format | 1 | 1 |
| Source conflict | 0 | 1 |

In Databricks I confirmed 11 and 13 published Gold records. The second publication added 3, updated 1 and removed 1. Repeating it left all 13 unchanged.

The samples cover leading zeros, accents, suffixes, duplicate candidates, conflicting pharmacy IDs and validity dates.

## How to run

Upload the three unchanged files from `raw/` to:

```text
/Volumes/italian_delivery/bronze_sample/landing/raw/sample/
```

Set `mode=sample`. The [sample manifest](../../resources/sample-input-manifest.json) contains the expected file sizes, fingerprints and row counts.

See [reliability and recovery](../../docs/reliability.md) for the actual Databricks tests.
