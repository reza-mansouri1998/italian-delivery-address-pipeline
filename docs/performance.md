# Spark Performance Analysis

## Objective

Evaluate the execution behavior of the pipeline using
the full datasets on Databricks Free Edition while
preserving data correctness and reproducibility.

## Benchmark Environment

- Databricks Serverless Compute
- Performance optimized execution
- PySpark and Delta Lake
- Photon execution engine
- Snapshot cutoff: 2026-12-01
- Execution mode: full
- Gold publication: disabled
- Job run ID: 482934666001214
- Execution date: 2026-12-29

## Dataset Scale

| Dataset | Records |
|---|---:|
| Bronze national addresses | 27,427,853 |
| Bronze pharmacies | 59,330 |
| Silver eligible addresses | 26,449,399 |
| Silver prepared pharmacies | 20,781 |
| Pharmacies ready for matching | 17,611 |
| Gold reconciliation candidates | 20,781 |

## Observed Execution Performance

| Pipeline stage | Duration |
|---|---:|
| Bronze ingestion | 49.1 seconds |
| Silver transformation | 34.2 seconds |
| Gold reconciliation | 26.0 seconds |
| Total job duration | Approximately 110 seconds |

All three tasks completed successfully.

Additional job metrics:

- Queries executed: 46
- Cumulative rows read: 265,617,414
- Cumulative rows written: 26,588,840

These are cumulative execution metrics, not counts
of distinct source or final business records.

## Spark Execution Plan

The Gold matching execution plan demonstrated:

- Adaptive Query Execution
- PhotonBroadcastHashJoin
- Broadcasting of the smaller eligible pharmacy dataset
- Column pruning and predicate filtering
- Partial and final candidate aggregation
- Shuffle partitioning by pharmacy ID

The matching query was fully supported by Photon.

Broadcasting the smaller pharmacy dataset avoids
repartitioning both inputs for the exact matching join.

## Query Profile Analysis

### Silver validation

- Query duration: 681 ms
- Rows read: 20,781
- Bytes read: 467.58 KB
- Grouping aggregate operator: 2 ms

Databricks recommended removing the grouping aggregate
on the pharmacy identifier or applying key constraints.

Decision: retain the grouping operation because raw
pharmacy records may contain duplicates and conflicting
source records.

### Gold completeness validation

- Observed query duration: 1,003 ms
- Rows read: 41,562
- Bytes read: 1.56 MB
- Files read: 2
- Bytes written: 0

Databricks recommended removing grouping aggregates
or applying key constraints.

Decision: retain bidirectional exceptAll validation
to verify row-level equivalence, including duplicate
multiplicities.

The observed validation costs did not justify
weakening the data quality guarantees.

## Existing Efficiency Measures

- Verified Bronze batches are not ingested again.
- Only eligible pharmacies participate in matching.
- The smaller matching dataset is broadcast.
- Identical Gold reruns avoid unnecessary MERGE operations.
- Silver working tables are rebuilt intentionally.

## Optimization Decisions

No additional performance-related code changes were
introduced during this review.

Missing optimizer statistics were identified in the
execution plan. Further statistics collection and
performance tuning may be evaluated if future
measurements demonstrate a bottleneck.

Automatic optimization recommendations are assessed
against the pipeline's business and data quality
requirements before implementation.

## Benchmark Limitations

This benchmark represents one observed full-dataset
preview run.

The national address Bronze batch already existed,
and Gold publication was disabled.

The measured duration is therefore not a cold-start
ingestion benchmark or a full publication benchmark.

Execution time may vary with compute availability,
caching, input size and platform conditions.

No comparative speedup is claimed because no
controlled before-and-after benchmark was performed.

## Conclusion

The full-dataset execution successfully reconciled
20,781 pharmacy records against more than 26 million
eligible national address records.

The observed execution plan demonstrated an appropriate
broadcast join strategy and acceptable observed
validation costs while maintaining mandatory data
quality checks.