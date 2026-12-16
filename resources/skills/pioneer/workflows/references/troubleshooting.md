# Workflow troubleshooting

## A request failed

- For validation errors, use `issues[].code`, `path` and any `stepId`, `reference`, `expected` and `actual` fields. Match the validation to the submitted draft. A position such as `graph.2` can change after an edit. Fix the document, then validate again.
- For `revision_conflict`, fetch the new head and reconcile the intended edit with the intervening changes. Never advance `expectedRevision` blindly. Use a new request ID for the revised command.
- For `request_conflict`, the ID already identifies different arguments. Recover the original receipt by repeating the original call unchanged. Check existing runs before deciding whether a separate launch is appropriate.
- An unavailable launch selection may leave a definition readable. Choose an available replacement only when the change is authorized. Preserve read-only documents and unknown nodes.

## A run stopped or a result is missing

Read `workflow_run_get` with `view=steps`. Use the run's pinned revision to inspect the executed graph. Check `stepPath`, `attemptNo`, `errorStepPath`, `stopReason` and each step's status. The progress count covers agent actions. The details include mappings too.

- A failed branch stops new dispatches. Accepted Tasks can still finish. Read individual results by `stepPath`. The next step requires every branch to succeed. Never relaunch a branch to fill in a missing result.
- For a pending pause or cancellation, observe the same run until its status changes. A paused run can resume from its checkpoint. A cancelled or failed run requires a separate launch to run again.
- For `outcome_unknown` or `cancellation_unconfirmed`, an underlying Task may still be executing. Recheck that run before considering any further action. Never repeat a side effect to discover whether it happened.
- For `output_schema_failed`, a Task may have succeeded while its structured result failed validation. Inspect permitted field diagnostics and the pinned output schema. Fix the contract or instructions before a new run.
- For `bindingRestricted` or `access_denied`, respect current access. A visible workflow does not guarantee access to its linked Task or result. Report only the progress and cause that are available.
- Use `view=events` for history or `afterSequence` for later changes. If `historyTruncated` is true, reload the step snapshot and continue from its `sequence`. Do not infer missing outcomes from the retained events alone.
