# Headless workflows

An agent can save a review procedure once, run it on several changes and retrieve each report after the planning turn ends. The planner can use the same commands in native and CLI turns. A thread shows one definition card and one progress card per run.

## First run

1. Call `workflow_catalog` with `{"kind":"example"}`. Its `example` field contains a complete `workflow_create` request built from [review.json](examples/review.json). Replace the sample request ID with a fresh one and supply the change in `start.inputData.brief`.
2. For preflight, send `formatVersion`, `definition` and optionally `inputData` to `workflow_validate`. A failed validation points to the offending path. `workflow_catalog` with `{"kind":"schema"}` returns the [definition schema](definition.schema.json).
3. Pass the complete request to `workflow_create`. Save `workflowId`, `revision`, `runId` and `sequence`. Omit `start` to save without running. An immutable `definitionRef` containing `artifactId` and `versionId` can replace `definition`. Each mutation needs its own `requestId`. Retry the same request with that ID if the reply was lost.
4. Call `workflow_run_wait` once with `{"runId":"…"}`. After success use `workflow_run_result` for the final object or pass `stepPath` for a completed step. Follow `nextCursor` on paged responses.
5. Use `workflow_list` to find the workflow later, or pass `workflowId` for its runs. Read the document via `workflow_get` with `view` set to `definition`. Start another `workflow_run` with `workflowId`, `revision`, `inputData` and `requestId`. Publish a full replacement via `workflow_update` with `expectedRevision` and `formatVersion`, or set `archived`. Active runs retain their original revisions.

## Waiting for a run

- `completion` is the default. One call waits across steps and returns on success, failure, cancellation, run timeout, pause or blockage. The run card continues to update independently.
- `progress` requires `afterSequence` and returns once the run advances past that sequence or stops being active. Use `workflow_run_get` with `view=steps` or `view=events` for details.
- Neither mode sets a workflow wait deadline by default. An explicit `timeoutMs` bounds just that observation. Zero reads the current state immediately. A response with `waitTimedOut=true` means the run is still active. Dropping the wait leaves the run intact.

The Gateway uses the existing `DurableWait` policy. Committed changes to this run and confirmed heartbeats from the bound Task execution can renew the tool attempt. Provider transport limits and Task execution policies still apply. After a disconnect, use the original `runId` to resume observation.

## Execution

The compiler implements the sequential `agent` and `mapping` subset of Mastra dynamic JSON. A workflow contains up to 16 nodes, including one to four agents. A mapping selects fields and builds the next prompt. The review example passes only the risk to the second agent. Templates do a single substitution pass. Every boundary has a closed flat object schema. Steps default to `{"text":"…"}` when no agent output schema is specified. Workflow definitions are limited to 256 KiB and values to 64 KiB.

The Gateway adapter resolves the current identity, model, capabilities and permissions during admission. Each step uses the ordinary Task service with a one-shot `scheduled_at` trigger due immediately. This gives the occurrence an independent execution lifetime. Launch requires Task creation and scheduling privileges. Each step can select its own model. Normal Task security, approvals, tools and review behavior apply. A successful Task with an invalid structured result still fails the workflow.

### Choose a step model

`agentId` selects the role. An optional `launch` on each agent node uses the [Task launch contract](../../schemas/agent_tool_launch_selection.json). Get an identity from `workflow_start_options`, then use `workflow_identity_models_list` with that identity to find a provider and model. Both aliases share the existing Threads and Tasks catalogs. See the [step example](../../resources/skills/pioneer/workflows/references/tool-schemas.md#step-launch).

Omitting `launch` inherits the settings of the turn that starts the run. A saved revision preserves each choice. Validation checks its structure. Every new run resolves the choices against current access and model availability before any Task starts. An unavailable choice fails admission and identifies the affected step. An accepted run keeps its resolved profiles across pauses and restarts.

`workflow_run_pause` holds the next dispatch. An accepted Task can finish. `workflow_run_resume` continues from the checkpoint. `workflow_run_cancel` requests cancellation of the current Task and stops future steps. External changes already made by a Task remain in place.

## Ownership and recovery

`pioneer-workflows` owns compilation, commands and execution. `pioneer-crud-workflows` stores workspace, root thread and principal scoped rows through `CrudStore`. A transaction publishes command receipts, revisions, run state and associated grants. Before Task creation the worker commits a dispatch claim. After a restart it looks up the Task by its creator, turn and unique marker and pins a specific occurrence. An ambiguous launch becomes `blocked` with `outcome_unknown` until matching evidence arrives. The worker never retries that side effect blindly.

Task lifecycle and workflow changes wake the worker. Card publication is acknowledged by version so a stale acknowledgment cannot clear a newer update. Prompts, results and launch grants stay out of card payloads. The last 128 run events are retained alongside the step checkpoints.

## Reading and editing across clients

Trusted adapters construct `WorkflowService` with their own authenticated `Host`, origin and allowed operations. The service reauthorizes commands, including receipt replays and page reads. The agent adapter requires a live turn. A future authenticated user adapter may omit the turn. A request cannot set the principal or turn.

- Read `workflow_get` for the selected `revision`. Use `headRevision` to detect concurrent edits. A run always points to its own `workflowId` and `revision`. Revision metadata includes `formatVersion`, compiler, author, creation time in Unix seconds and a hash of the normalized definition.
- Keep the complete `definition`, including optional fields and stable step IDs. Stringified `mapConfig` values normalize to objects. Preserve IDs when moving or editing steps and allocate new IDs for copies. Revalidate the full document before saving. A repeated save of identical content retains its revision. On `revision_conflict`, keep the draft, read the current head and reconcile the changes before resubmitting with a fresh request ID.
- Use `graph` for order and `connections` for field bindings. Each connection has a target, a transformation kind and ordered sources. A source records the resolved step or workflow input, field path and original reference form in `via`. Moving a node can change where `inputData` points. Named `stepResults` references retain their target. Literal values and original template text live in the definition. In the example, `report.risk` reads `analyze.risk` even if `handoff` switches to `analyze.area`.
- `workflow_validate` returns `draftHash` over the submitted arguments with sorted object keys, including any input or immutable artifact reference. Match the response to the submitted draft before applying an issue's `path`. Diagnostics carry a stable `code`, safe message and, where applicable, `stepId`, `reference`, expected and actual fields and types. The same compiler checks publication and launch.
- Refresh `availableActions` and `workflow_catalog` on access changes. An unavailable role leaves the saved graph readable and produces a resource issue. An unsupported compiler, format or graph opens with `readOnly` and cannot be overwritten or executed by this compiler.

## Reconstructing a run

Read `workflow_run_get` with `view=steps`. Match the snapshot to `runId` and `sequence`, then open its pinned definition. The progress counter counts agents. The detailed list includes mappings. Each entry carries a `stepPath` (the node ID for a top-level step), status, attempt number, checkpoint and any step error. `startedAt` and `finishedAt` are Unix milliseconds observed by the workflow worker. Missing observations in older snapshots remain null. A terminal run clears `stepId` and retains `stopReason` and any `errorStepPath`. While work is pending, `pauseRequested` and `cancelRequested` distinguish requests from completed transitions.

Task links and outcomes require current Task access. An authorized client can distinguish a successful `taskStatus` from a step rejected for `output_schema_failed`. With revoked access, `bindingRestricted` replaces the link and protected details. Result reads, including subsequent pages, check access again.

Use `view=events` with `afterSequence` or the returned `nextCursor`. If `historyTruncated` is true, reload the step snapshot before following changes from its sequence. `oldestSequence` identifies the earliest retained event. The bounded event list contains no prompts, results or launch tickets. Step outcomes are stored separately in the existing run snapshot and survive event eviction.
