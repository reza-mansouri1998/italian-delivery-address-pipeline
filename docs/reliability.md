# Pipeline Reliability and Recovery

## Scope

Validation uses isolated synthetic sample schemas to test failure and
recovery without changing the last valid full output. Full snapshot
publication and an identical rerun were also exercised using the approved
official inputs.

## Demonstrated replacement snapshots

| Mode | First published rows | Second published rows | Inserted | Updated | Deleted | Unchanged |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Full | 20,781 | 20,783 | 3 | 1 | 1 | 20,779 |
| Sample | 11 | 13 | 3 | 1 | 1 | 9 |

The transition is from cutoff 2026-12-01 to 2026-12-24. Business changes
were verified with Delta MERGE operation metrics and final output checks.

Repeating the second full snapshot kept 20,783 rows unchanged; repeating
the second sample snapshot kept 13 rows unchanged. In these repetitions,
the existing verified Bronze batches were skipped and Gold logged that
no business changes required MERGE. Silver working tables were rebuilt.

## Controlled failure and recovery

The following outcomes were observed during implementation on Databricks.

| Scenario | Observed behavior |
| --- | --- |
| Missing sample pharmacy input | Bronze rejected the missing file. The previously published sample Gold table remained unchanged. Restoring the original input allowed a successful rerun. |
| Incomplete sample replacement input | File size validation detected a modified CSV before Bronze publication. The previous sample Gold version was preserved. Restoring the original bytes allowed recovery. |
| Invalid requested cutoff (`sample`, 2026-12-25) | Bronze rejected the missing trusted manifest with a `DataIngestionError`. The retry also failed; Silver and Gold were marked upstream failed and did not execute. |
| Corrected job repair | The same failed job run was repaired with the approved 2026-12-24 cutoff. All three tasks succeeded, and the existing valid Gold output remained unchanged. |
| Older snapshot publication | An older sample publication attempt failed at Gold after Bronze and Silver completed. The newer Gold publication was preserved, and reprocessing December 24 restored the intended working snapshot. |
| Sample isolation | Sample test executions did not alter the full published Gold table; its Delta history remained unchanged during those tests. |

The stale-snapshot guard is also tested in the local test suite. The specific
older-job exception text was not retained in the supplied cloud evidence;
the observed failed Gold task and unchanged target support the outcome
without requiring a stronger claim.

Malformed inputs, unexpected headers, incompatible types and approved
optional-column evolution are also exercised by local tests. Do not infer
a separate Databricks failure simulation for every local test case.

## Publication safeguards

Gold reads pinned Silver Delta versions; verifies upstream Bronze batches,
Silver metadata and expected counts; and re-derives the small pharmacy
selection from Bronze for comparison. The actual SQL quality gate checks
the identifier set in both directions as well as schema, consistency and
resolution contracts.

For an approved publication:

1. Validate the existing target schema, keys and publication state.
2. Reject a stale cutoff or an incompatible batch for an existing cutoff.
3. Count business inserts, updates, deletes and unchanged rows.
4. If changes are required, set `PENDING`, execute one business MERGE,
   and verify its Delta operation metrics.
5. Verify published contents against the complete candidate result.
6. Set `PUBLISHED` after verification, if required.

Identical, already-published reruns skip MERGE and do not rewrite the
publication marker. If an unfinished publication remains `PENDING`, the
same verified snapshot and batches must be retried; a different snapshot
is refused until recovery has been completed.

These safeguards assume a single serialized writer and no out-of-band
table edits. Publication markers and the business MERGE are separate
Delta transactions. The pipeline does not implement a distributed
cross-table transaction or an independent immutable audit database.
Consumers should interpret publication status before using the table.

## Operational guidance

- Use sample mode for destructive fault-injection exercises.
- Preserve the original input files and trusted manifests.
- Review exceptions in the failed Lakeflow task's output.
- Correct the actual cause before a retry or repair.
- Verify Gold row counts, publication properties and Delta history after
  recovery. Do not manually alter markers or drop managed tables as a
  routine recovery action.
- Keep the job limited to one concurrent run and do not bypass the
  serialized workflow with overlapping ad hoc writers.

Previewing a snapshot without `--publish` still processes Bronze and
Silver through their normal paths but does not publish Gold. Older
snapshots may be previewed; publishing them over a newer Gold result is
not permitted by the guard.

See [performance analysis](performance.md) and
[CI validation](ci-validation.md) for additional execution evidence.
