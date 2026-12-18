# Run history and costs

## Observation and history

Input inspection and usage details require result access.

A manual start can set a nonempty `resourceId` (up to 256 bytes) in `workflow_run` or `workflow_create.start`. A fork inherits this label. The label is visible metadata. Keep it free of private material. It grants no access.

- `workflow_list` lists definitions by default. Pass `workflowId` for that definition's runs or `view=runs` for runs across accessible workflows. Filter by `status`, exact `resourceId`, inclusive `fromDate` and `toDate` in Unix milliseconds. Results are newest first. Pass `pageSize` from 1 to 100 (default 50) and copy `nextCursor` to `cursor`. Optional `fields` selects top-level response keys, preserving IDs.
- `workflow_list` with `view=stats` applies the same run filters and returns `total` and `byStatus`. Omit pagination and fields. Missing status buckets have zero matches.
- `workflow_run_get` with `view=diagnostics` reports step availability and `durationMs` when both timestamps exist. For an input read `workflow_run_result` with `includeInput=true`. Omit `stepPath` for the run input or set it for the latest recorded step argument. Older and reused steps can report `input_unavailable`.
## Read usage

Pass `includeUsage=true` to `workflow_run_get`, `workflow_run_wait` or `workflow_run_result`. Read `usage` for the run and match `usage.byStep` entries by `runId` and `stepPath`. Even with a result `stepPath`, the top level covers the run. A local script may have no provider entry.

- Read `byPurpose` on the run or step to explain the total. It includes provider calls such as `main`, `memory_extraction` and `decision`. These are breakdowns of the same amounts. Never add them to the total. Keep currencies and price bases separate. Label `catalog_estimate` as an estimate.
- For CLI counters, match `usage.externalUsage.samples` by `runId` and `stepPath`. Show `runtime`, `scope`, `baseline` and available input, output and total tokens separately. A session counter may include prior work. Never sum samples or use them to fill a missing charge or token total. A sample's `costUsd` has its own `costScope` and `costBasis`. Mention `omitted` when positive.
- `readAtMs` is the start of the read in Unix milliseconds. When `mayChange` is true, background work can add usage after success. `coverage` describes observed charges only. Even with `coverage=complete` and zero `unfinishedAttempts`, later operations can appear. If an updated figure is requested, read the same run again without launching another one.

## Delete run history

- For explicitly requested cleanup use `workflow_update` with `workflowId`, `expectedRevision`, a fresh `requestId` and exactly one of `deleteRunId` or `pruneBefore` (exclusive creation time in Unix milliseconds). Replay the same request ID only for an identical retry. A sweep removes up to 12 eligible runs. If `hasMore` is true issue the next batch with a new ID. Active runs, pending cards and sources of existing forks are protected. This deletes snapshots and journal entries. Definition revisions, command receipts, schedule history, task records, accounting and messages remain.
