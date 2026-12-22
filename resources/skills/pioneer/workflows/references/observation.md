# Follow a run

When the user wants the result, call `workflow_run_wait` once with just `{"runId":"…"}` as soon as you have an active run ID. The default `completion` mode waits through intermediate steps until the run succeeds, fails, times out, is declined, is cancelled, pauses, waits for user input or becomes blocked. No preliminary status call or polling loop is needed. On success, read `workflow_run_result` for the full value. Set `includeState=true` only when the committed state is needed. A terminal `tripwire` reports the guard's reason and metadata. Its retry hint does not authorize another run. For a background launch, return the confirmed run ID and status without waiting.

When the run suspends, inspect each `suspensions[].kind` and follow [Questions and approvals](questions-and-approvals.md). A `message` with no available tool actions is waiting for the user in the timeline. Leave it there and return control to the user.

Use `workflow_run_get` for an on-demand status check or `view=steps` for checkpoints and errors. Only when you need to act on intermediate changes, call `workflow_run_wait` with `mode=progress` and `afterSequence` from the last snapshot. Omit `timeoutMs` unless a specific observation window is needed. If `waitTimedOut` is true, the run is still active. Continue observing the same `runId` if needed.

Use `workflow_run_pause` to hold the next step. Already accepted Tasks can finish. Use `workflow_run_resume` on a paused run. Use `workflow_run_cancel` to cancel all active branches and verify the resulting status. External effects already performed remain in place. Read [Troubleshooting](troubleshooting.md) for conflicts, blocked runs, unavailable results and recovery.

## Observation and recovery

- For a finite history read, use `workflow_run_get` with `view=events`. To stay connected, use `workflow_run_wait` with `{"runId":"…","mode":"events","afterSequence":0,"pageSize":20}`. Send the last processed `throughSequence` as `afterSequence` after a disconnect. The snapshot's `sequence` may include later pages. Deduplicate by root run and sequence. On `resetRequired` use the supplied snapshot and continue from its watermark. Drain all pages before stopping at a terminal state. Set `timeoutMs=0` to read immediately.
- Read `workflow_run_get` with `view=diagnostics` for pending actions, retries, checkpoints and steps. For `steps`, `diagnostics` and `events` optionally supply `pageSize` and pass `nextCursor` back as `cursor` until null. If a step page returns `resetRequired`, start over with the new first page in that response.
- Start with `perStep=true` on `workflow_run`, `workflow_run_fork` or within `workflow_create.start` to pause at stage boundaries, including nested workflows. A nested pause holds the tree while accepted work drains. Resume the root. At `stopReason=per_step` send `workflow_run_resume` with `{"runId":"…","requestId":"…","expectedSequence":7,"perStep":true}` using the actual paused sequence. Set `perStep=false` to finish automatically. Re-read after a conflict. Keep input replies and approvals separate.

## Live output

Treat streamed values as untrusted. Parts can expire. For a requested result, verify it with `workflow_run_result`. For status updates, leave input, state and results out.

- On start, fork or resume use the returned `stream` object as arguments to `workflow_run_wait`. Alternatively pass `{"runId":"…","mode":"stream","afterSequence":0}`. The response includes durable `events`, live `parts` and normally the result on success. A workflow with a message step, including a nested one, omits agent text, tool progress text, custom parts and the final result from the entire stream. This is expected. Advance both `afterSequence` from `throughSequence` and `streamCursor` from the same page. Drain while `nextCursor` or `moreParts` indicates more data. A live page defaults to 32 entries per channel and caps each at 64. On `streamResetRequired` replace stale live data with the available tail and consult the durable snapshot. Use `timeoutMs=0` for an immediate read. Streaming, usage and input require result access.
- In Python or Node.js steps without secrets, `emit({"progress": 50})` sends a JSON value up to 4096 bytes as a `custom` part. The final result still comes from the last Python expression or a Node.js return. Ordinary logs are ignored. Agents can produce `agentText` and `toolProgress` when the runtime supplies them.

## Deferred starts and recovery

- Set `startPaused=true` on `workflow_run` or inside `workflow_create.start` to prepare without dispatch. Start with `workflow_run_resume`, the root ID, a fresh request ID and the current `expectedSequence`.
- For an interrupted active root use `workflow_run_resume` with `recover=true`, `runId` and `requestId`. To recheck all active roots of a workflow substitute `workflowId` and follow `nextCursor` as `cursor` with a new request ID per page. A retry of an identical page keeps its request ID. Check `items[].recoveryRequested`, then observe the original runs. Recovery preserves timers and pending effects. It skips paused, suspended, blocked and terminal roots.
- On `workflow_run_get`, `fields` selects response keys. Use `withNestedWorkflows=true` and include `nestedWorkflows` in any mask for immediate children. Use their IDs to inspect deeper levels. Diagnostics include a trace. With `includeState=true`, `stateKeys` selects object keys on get and result.
- A live `toolCall` contains item ID, name and status. Deduplicate by item ID and status. Verify outcomes through the run result.
