# Reliability and recovery

I tested whether the pipeline could handle new snapshots, repeated runs and bad inputs without silently damaging the results. Failure tests used the separate synthetic sample data.

## New snapshots and repeated runs

These were the observed Gold publication changes from Dec 1 to Dec 24, 2026.

| Mode | First Gold rows | Second Gold rows | Inserted | Updated | Deleted | Unchanged |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Full | 20,781 | 20,783 | 3 | 1 | 1 | 20,779 |
| Sample | 11 | 13 | 3 | 1 | 1 | 9 |

I checked the Delta MERGE operation metrics and the final table contents.

Repeating Dec 24 left all 20,783 full records and all 13 sample records unchanged. Bronze reused the verified batches, Silver was rebuilt, and Gold skipped the unnecessary MERGE.

## Failure and recovery tests

| Test on sample data | What happened |
| --- | --- |
| Missing input file | Bronze failed. The previous Gold result stayed unchanged. |
| Modified or incomplete CSV | The file-size check rejected it. The previous Gold result stayed unchanged. |
| Unsupported cutoff (Dec 25) | Bronze rejected the date. Silver and Gold did not run. |
| Repair with the approved cutoff | All three tasks succeeded. |
| Older snapshot publication | Gold failed, and the newer published result was preserved. |
| Sample/full separation | The full Gold Delta history stayed unchanged during sample testing. |

I restored the original files after the input failure tests. For the older snapshot test, the failed Gold task and unchanged target were observed, but the exact error message was not saved.

Other input and schema problems are covered by local tests.

## How Gold protects the results

Before publication, Python checks that the prepared data comes from the approved inputs. It also runs [quality_checks.sql](../sql/quality_checks.sql) to check IDs, match results and candidate counts.

If the output changes, Gold runs [merge_delivery_sites.sql](../sql/merge_delivery_sites.sql) to update the Delta table. It compares the planned changes with the actual MERGE results, then checks the final contents.

- `PENDING` means publication has started but is not yet verified.
- `PUBLISHED` means the final table has passed the publication checks.

An unfinished publication must be retried with the same cutoff and input batches. Gold refuses to publish older snapshots or different batches for the same cutoff. Do not manually edit the published table or its status.

The job is limited to one concurrent run. The MERGE and status changes are separate Delta transactions; the entire pipeline is not one transaction.

Use preview mode (without `--publish`) to examine a snapshot without publishing Gold. Bronze and Silver still run.

[Dashboard](dashboards/pipeline-dashboard.pdf) · [GitHub Actions checks](ci-validation.md)
