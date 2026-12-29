# Synthetic sample inputs

These are deliberately invented test fixtures, not official source data or historical snapshots.
They use the real 19-column ANNCSU and 21-column pharmacy file schemas to exercise the existing
ZIP/CSV ingestion pipeline. Batch identifiers and expected row counts are recorded in
`resources/sample-input-manifest.json`. Upload only the three files under `raw/` to
`/Volumes/italian_delivery/bronze_sample/landing/raw/sample/`.

The second pharmacy file intentionally reverses the order of its columns. This tests that
Bronze reads by the actual header and projects back to the canonical column order.

Expected results (not yet measured in Databricks):

| Metric | First sample | Second sample |
|---|---:|---:|
| Raw reference records | 13 | 13 |
| Eligible reference records | 10 | 10 |
| Raw pharmacy records | 13 | 17 |
| Valid pharmacy source records | 11 | 14 |
| Distinct selected pharmacy IDs | 11 | 13 |
| UNIQUE_MATCH | 4 | 5 |
| NO_EXACT_MATCH | 3 | 3 |
| MULTIPLE_MATCHES | 1 | 1 |
| SPECIAL_NUMBERING | 1 | 1 |
| MISSING_ADDRESS | 1 | 1 |
| UNSUPPORTED_FORMAT | 1 | 1 |
| SOURCE_CONFLICT | 0 | 1 |

Expected first publication: 11 inserts. Expected second publication: 3 inserts, 1 update,
1 deletion, 9 unchanged. Repeating the second sample should produce zero business changes.

The fixtures include leading-zero codes and civic numbers, accented text, a suffix,
duplicate reference candidates, a special numbering marker, excluded reference records,
missing/unsupported addresses, inclusive dates, a conflicting source ID, and expired/future rows.
They must stay in the sample schemas. Do not mix them with full official input files.
