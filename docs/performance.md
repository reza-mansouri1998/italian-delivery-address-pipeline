# Spark performance

I wanted to understand how Spark handled the national address file, and whether any checks could be made faster without weakening data quality.

## Full-data preview

On Dec 29, 2026, I ran the Dec 1 snapshot on Databricks Free Edition using serverless compute and Photon.

The national Bronze batch was already loaded, and Gold publication was disabled. This was one preview run, not a cold-start or full publication benchmark.

| Dataset | Rows |
| --- | ---: |
| Raw national addresses | 27,427,853 |
| Eligible reference addresses | 26,449,399 |
| Prepared pharmacies | 20,781 |
| Pharmacies ready for matching | 17,611 |

| Task | Duration |
| --- | ---: |
| Bronze | 49.1 s |
| Silver | 34.2 s |
| Gold | 26.0 s |
| Total | About 110 s |

All three tasks completed successfully.

## What I found

The matching plan used a Photon broadcast hash join. Spark sent the smaller pharmacy dataset to the processing workers, instead of redistributing both inputs for the join. It also used adaptive execution, filtering and column pruning.

I reviewed two validation queries:

| Check | Duration | Rows read | My decision |
| --- | ---: | ---: | --- |
| Silver grouping | 681 ms | 20,781 | Keep grouping to detect duplicate and conflicting pharmacy IDs. |
| Gold completeness | 1,003 ms | 41,562 | Keep the two-way `exceptAll` comparison to check that the results contain the same rows, including duplicates. |

Databricks suggested removing grouping operations or adding key constraints. I kept the checks because their measured cost was small and they protect correctness.

The existing pipeline already skips verified Bronze batches and avoids a Gold MERGE when there are no business changes. Silver is rebuilt for the selected snapshot.

I did not make further optimization changes or measure a before-and-after speedup. Run times may vary.

[Dashboard](dashboards/pipeline-dashboard.pdf) · [Reliability](reliability.md)
