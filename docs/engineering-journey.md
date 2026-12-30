# Engineering journey

I started this project to match pharmacy addresses to official records. I wanted to build a pipeline that could be trusted, not just one that ran successfully once.

## What changed as I built it

1. **Start with the raw files.** I moved from pre-prepared Parquet files to the original ZIP and CSV files. I added checks for file size, fingerprints, columns and row counts before saving them in Parquet.
2. **Handle uncertain addresses.** I found that addresses are not always complete or consistent. I kept one result per valid pharmacy ID and made sure that an access ID is only assigned for a unique exact match.
3. **Make reruns safe.** I tested two full snapshots. The second run inserted 3 records, updated 1 and deleted 1. Running that same snapshot again left all 20,783 records unchanged.
4. **Test what happens when something fails.** I used separate sample data to test missing files, modified files, an unsupported date and an older snapshot. I checked that valid results were preserved and that the job could recover.
5. **Look at performance and tests.** I examined Spark's execution plan and kept duplicate and completeness checks even when Databricks suggested removing grouping operations. I also ran local tests and set up GitHub Actions to catch code and test failures.

## What I learned

A successful run does not mean the data is correct. I need checks for the inputs, the matching rules and the final published table.

The Dec 24 snapshot contains 20,783 pharmacies, with 8,684 unique matches (41.78% coverage). The other 12,099 records remain available for review. Match coverage is not delivery accuracy.

[Dashboard](dashboards/pipeline-dashboard.pdf) · [Reliability](reliability.md) · [Performance](performance.md) · [CI checks](ci-validation.md)
