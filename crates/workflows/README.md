# Headless workflows

An agent can save a review procedure once, run it on several changes and retrieve each report after the planning turn ends. The planner can use the same commands in native and CLI turns. Manual runs have individual progress cards. Automatic starts update the definition card with the latest occurrence per trigger.

## Timers and triggers

An interval or cron may set `trigger.endAt` in Unix seconds. The last eligible slot is inclusive. Recovery uses the original catch-up policy within that window. After the last eligible time, `nextFireAt` is null. The binding becomes `finished` once any pending slot has been dispatched. Optional schedule `metadata` is a descriptive JSON object on the binding.

Set `overlapPolicy` alongside `trigger` in `workflow_schedule_set`. New interval and cron timers default to `skip`. Older bindings preserve `allow` until changed. While an earlier calendar run of the same schedule is unfinished, `skip` drops ticks, `queue_latest` keeps only the last eligible timestamp, and `allow` admits each tick. Waiting for input, a pause and a blocked step all keep the slot occupied. Recovery applies `catchUpPolicy` before checking overlap. The trigger stores the admitted run IDs and pending time with the calendar cursor. A terminal run commit wakes the worker to release the pending slot, even after the timer's inclusive end. See [policy selection and history](../../resources/skills/pioneer/workflows/references/triggers.md#when-the-previous-run-is-still-open).

Manual starts, webhooks and event deliveries are independent of calendar overlap. Use `workflow_schedule_set` with `action=run_now`, `workflowId`, `scheduleId` and a fresh `requestId` for an extra invocation of an active calendar trigger. The receipt, occurrence and run commit together. The run records `trigger.kind=manual` and the schedule ID. The public generation and next calendar deadline stay unchanged.

[Timers](examples/timers.json) pass the input through an elapsed absolute date and a relative delay. A running step persists its absolute deadline in milliseconds. The worker wakes at the earliest deadline or a database change. It can still dispatch other branches and release its process between passes. Pausing a run preserves the deadline.

See [automatic starts](../../resources/skills/pioneer/workflows/references/triggers.md#automatic-starts) for the command contract. The [shared scheduler](../triggers/src/lib.rs) computes deadlines and handles missed occurrences for both engines. The [HTTP adapter](../gateway/src/transport/http/webhooks.rs) authenticates incoming POSTs for both endpoint families before reading the body. The existing Tasks route and keystore namespace are stable. Workflow credentials have independent references. Only the reference is stored in the trigger.

The trigger, its launch template and cursors are scoped to the owning workspace, root thread and principal. Each admission rechecks authority. The trigger version fences concurrent dispatch. A separate generation detects operator edits. One transaction advances the cursor, records each decision and adds the run and initial event. Independent requests, even with identical payloads, receive distinct run IDs. Task subscriptions use the existing event log. A scoped per-workflow outcome sequence orders committed transitions independently of the run start order. A subscription that would reconsume its own event chain records a skipped occurrence.

## First run

1. Call `workflow_catalog` with `{"kind":"example"}`. Its `example` field contains a complete `workflow_create` request built from [product.json](examples/product.json). Replace the sample request ID with a fresh one and supply the idea in `start.inputData.idea`.
2. For preflight, send `formatVersion`, `definition` and optionally `inputData` to `workflow_validate`. A failed validation points to the offending path. `workflow_catalog` with `{"kind":"schema"}` returns the [definition schema](definition.schema.json).
3. Pass the complete request to `workflow_create`. Save `workflowId`, `revision`, `runId` and `sequence`. Omit `start` to save without running. An immutable `definitionRef` containing `artifactId` and `versionId` can replace `definition`. Each mutation needs its own `requestId`. Retry the same request with that ID if the reply was lost.
4. Call `workflow_run_wait` once with `{"runId":"…"}`. After success use `workflow_run_result` for the final value or pass `stepPath` for a completed step.
5. Use `workflow_list` to find the workflow later, or pass `workflowId` for its runs. Read the document via `workflow_get` with `view` set to `definition`. Start another `workflow_run` with `workflowId`, `revision`, `inputData` and `requestId`. Publish a full replacement via `workflow_update` with `expectedRevision` and `formatVersion`, or set `archived`. Active runs retain their original revisions.

## Creating independent copies

Each `workflow_create` with a fresh `requestId` assigns a new `workflowId` and starts at revision 1. Copies can share the entire definition, including `definition.id` and the title. Each has its own revisions and run history. Repeating the identical request with the original `requestId` returns the saved receipt. Use `workflow_run` to add another run to a specific copy.

To copy a pinned graph, call `workflow_create` with `formatVersion: 1`, a new `requestId` and `cloneFrom: {"workflowId":"…","revision":1}`. The package compiler assigns new workflow IDs and rewrites shared dependencies once per pinned version. For transfer, read `workflow_get` with `view=export` and the revision. Pass its `formatVersion` and `bundle` to `workflow_validate` in the destination. Resolve schema, dependency and resource issues before submitting those fields to `workflow_create` with a fresh request ID. The package contains authored definitions, including literals and code. Runs, credentials from launch tickets, grants and schedules stay in the source workspace.

Use `workflow_get` with `view=compare`, `revision` and `otherRevision` to inspect changed JSON Pointer paths and dependency pins within one workflow.

## Continue from a checkpoint

`workflow_run_fork` starts a linked run on the same workflow and a chosen immutable revision. Read `beforeCheckpointId` and `stepPath` from `workflow_run_get` with `view=steps`. Send them as `checkpointId` and `targetPath` together with `sourceRunId`, `revision` and `preview=true`. The preview reports reusable results, possible executions, known skips, effects and approvals without publishing anything. To proceed omit `preview` and include `requestId` and the returned `previewHash`. The command rechecks compatibility and access before atomic publication. See the [agent contract](../../resources/skills/pioneer/workflows/references/checkpoints.md#continuing-from-a-checkpoint) for overrides.

A checkpoint counts completed top-level steps. A branch target can also retain compatible successful siblings, including partial results from a failed block. A block target repeats the whole block. Dependencies before the boundary must agree on initial input, schemas, executable graph and resolved executors. Referenced artifact versions and Task results must still be accessible. New code steps record the image digest from the same runtime catalog used to start the VM. A changed image invalidates reuse. A preview lists older results without a recorded image in `unverifiedRuntimeSteps`. Each stored reference points directly to its producing run and includes a content digest. The worker resolves those references when restoring the run. Inherited steps have `attemptNo=0` and `inheritedFrom`. The source event history and results remain unchanged by the fork. New dispatches use fresh claims, suspensions and approvals. External effects of the source remain in place.

For a target inside a child, keep the original root `sourceRunId` and root `revision`. Supply `childRunId` from the addressed suspension or call item, then use the child's local `stepPath` and `beforeCheckpointId`. Review the root preview and each entry in `nested` before confirming. The service reconstructs the call chain, retains compatible completed siblings and checks access to inherited results. An incompatible sibling with work already dispatched can prevent isolated replay. `overrides.resumeData` can answer an input in the new run. The original question remains with the source run.

## Asking the user

The [input example](examples/input.json) collects three answers in parallel. Each `input` step returns the answer as its JSON output. Use `control: "input"` for one line, `"textarea"` for multiple lines and `"select"` for choices from `resumeSchema.enum`. The schema defaults to a string. The optional `expiresAt` is an absolute Unix timestamp in milliseconds. The `choose-variant` example tool derives its choices from the workflow output enum or its single enumerated property.

### Reviewing a report in the timeline

Use [the message example](examples/message.json) when someone needs to read a Markdown report before deciding what to do. You can also request it with `workflow_catalog` using `kind=example` and `query=message`.

Set `control` to `message` on an `input` step. Give it a short `question` and an optional Markdown `description`. For a report generated by the previous step, set `messagePath` to a JSON pointer such as `/text`. An empty pointer selects the whole input string. A missing or empty report fails the step. Supply up to 12 optional buttons with unique IDs and labels. Omit `resumeSchema`.

| User action | Output |
| --- | --- |
| Click a button | `{"kind":"action","action":"fix","text":"Fix all","attachments":[]}` |
| Answer in the composer | `{"kind":"reply","action":"","text":"Fix 1 and 3. Investigate 2.","attachments":[]}` |

A reply may contain files alone. Each attachment carries `artifactId`, `versionId` and `displayName`. Use the exact version when reading it. Branch on `kind` and the stable action ID. To request another review, send the revised report to another message step or a new iteration in the same run. Each review requires a fresh response from the initiating user. A protected tool still requires its own approval for the exact arguments.

Answer sends the reply only to the waiting workflow. Quote copies the selected message text into an ordinary agent draft. The timeline retains the original request and the accepted reply, including the label of a clicked button. The underlying records are outside turn input, items, events and model context. For workflows containing message steps, stream mode returns lifecycle updates and omits text deltas, custom output and the final result. Explicit authorized reads of workflow inputs, state and results can still expose that data. Keep sensitive content out of titles, metadata and public summaries.

### Updating an open report

[The live review example](examples/live-review.json) uses `updatePolicy: "replace"` and a stable `messageKey`. On an ordered root message step, later producers on the same revision update the owner's pending report and exit with `{"kind":"message_updated"}`. Use `append` for deltas. Reports are locked by default. For scheduled checks that should keep running, set `overlapPolicy` to `allow`. A preceding `readMessage` with the same key returns the last Markdown and pins the write to that snapshot. See [the workflow guide](../../resources/skills/pioneer/workflows/references/questions-and-approvals.md#keep-one-report-current) for examples.

Each revision is private and retained with its run. An explicit `workflow_run_get` with `view=message`, `runId`, `suspensionId` and `messageVersion` requires result access. An agent uses `workflow_message_update` with the expected version and a request ID. Human responses also carry the displayed version. Edits and replies compete on the same run record. The decision includes the exact `reviewedMessage`. The timeline keeps its original position and the request closes permanently when answered. Use `notifyPath` for urgent updates or `notifyOnUpdate` for a fixed choice. Silent updates still synchronize the view.

### Forms and approvals

Each outstanding form question has its own `suspensionId`, `stepPath`, kind, answer schema, optional deadline and available actions in `suspensions`. A run can have pending questions while other branches still execute. Once only questions remain, the run is `suspended`. The run snapshot is the durable source. The Gateway projects one pending questionnaire per open group in a run, including in eligible ancestor threads. New siblings append to that card. The clients keep local drafts by suspension ID while the form is open. Reopening a chat restores unanswered questions. Unsent text stays local.

A client can submit one data answer with `workflow_run_resume`, `runId`, `requestId`, `suspensionId` and `resumeData`. An input can declare a nonempty `resumeLabel`. A caller can replace `suspensionId` with that label when exactly one pending input matches across the entire tree. If several items share the label, use the exact ID. A label cannot answer a protected approval. A human can answer or decline in the questionnaire. Each accepted reply is committed against the current run version. Only its addressed branch continues. A declined or expired branch cannot perform its action. Other open decisions remain independent.

When the user declines a question or an approval, the step records `declined` as its status and resolution. The run ends with `status` and `stopReason` set to `declined`. Both `error` and `errorStepPath` stay null. A parallel block waits for outstanding decisions and work already in flight. If another branch fails, the run reports that failure and keeps the declined step's own status. Completed branch results remain available by `stepPath`.

A paused run records replies and waits for an operator resume before dispatch. Resuming without a reply never answers a question.

A `tool` step may include `approval` with a required `question` and optional `description` and `expiresAt`. Pioneer shows the exact action, then binds the human decision to the run, revision, step, tool version and arguments. `apply_patch` always requires this decision. The Gateway supplies missing file version guards before showing the patch, checks the action again and uses the native permission checks, file locks and patch history. A changed base stops the write. Recovery checks the original call ID in the patch history. An unconfirmed outcome is reported as `outcome_unknown` without retrying the write.

## Waiting for a run

- `completion` is the default. One call waits across steps and returns on success, refusal, failure, cancellation, run timeout, suspension, pause or blockage. The run card continues to update independently.
- `progress` requires `afterSequence` and returns once the run advances past that sequence or stops being active. Use `workflow_run_get` with `view=steps` or `view=events` for details.
- `events` reads ordered changes on the root run after `afterSequence`, starting at zero for the entire journal. When caught up it waits for a new event or a terminal status, including across operator pauses and questions. Use a positive `pageSize` to bound each response. After processing a page, persist `throughSequence` and send it as `afterSequence` on reconnect. The snapshot's `sequence` can be ahead of that page. Drain remaining pages even after the run ends. Deduplicate by root run ID and event sequence.
- When `resetRequired` is true, replace local state with the returned snapshot and resume at `throughSequence`. A child event view filters the root sequence and can advance over an empty page.
- No mode sets a workflow wait deadline by default. An explicit `timeoutMs` bounds just that observation. Zero reads the current state immediately. A response with `waitTimedOut=true` means the run is still active. Dropping the wait leaves the run intact.

The Gateway uses the existing `DurableWait` policy. Committed changes to this run and confirmed heartbeats from any active Task execution can renew the tool attempt. Provider transport limits and Task execution policies still apply. After a disconnect, use the original `runId` to resume observation.

## Inspect and advance one stage

Read `workflow_run_get` with `view=diagnostics` for checkpoints, pending work, retry timing and step details. For `steps`, `diagnostics` or `events` choose a positive `pageSize` and pass `nextCursor` back as `cursor`. A step cursor belongs to a snapshot. If the snapshot changes, discard the previous pages and use the returned first page when `resetRequired` is true.

Set `perStep=true` on `workflow_run`, `workflow_run_fork` or inside `workflow_create.start`. The worker pauses at the next stage boundary with `stopReason=per_step`. A nested pause holds the tree while accepted work drains. Ordinary parallel branches join as a single stage. The last stage finishes normally. Send `workflow_run_resume` with `runId`, a fresh `requestId`, the paused `sequence` as `expectedSequence` and `perStep=true` to advance one more stage. Use `perStep=false` to continue automatically. On `sequence_conflict` inspect the current snapshot before deciding whether to advance. Answering an input is a separate operation.

A top-level `{"type":"bail","id":"cached","predicate":{"op":"truthy","value":{"path":"inputData.cached"}}}` ends the current workflow successfully when its predicate matches and the selected result satisfies the final output schema. Optional `output` is a mapping source evaluated only on a match. It defaults to the input. A matching `type=tripwire` returns terminal status `tripwire` and a structured cause with `stepId`, `reason`, `processorId`, `metadata` and a `retry` hint. The hint never schedules another attempt. The cause follows the selected child through a join and is available in run views and the event journal. A false predicate passes the input through. Neither guard undoes earlier effects.

## Collections and nested calls

The [batch example](examples/batch.json) publishes a two-step child and a parent in one request. Get a complete create request from `workflow_catalog` with `{"kind":"example","query":"batch"}`. Both validation and publication accept `bundle: {root, workflows}`. Local keys resolve within that package. A saved `workflowId` can also be used directly with an optional revision from `kind=workflows`. Each revision stores its exact call targets. Edits to a child leave earlier parent revisions unchanged. Pass the parent’s `workflowId` and `expectedRevision` together to validate an edit. Saving an unchanged call preserves the prior pin. Set an explicit revision or update the local child in the bundle to retarget it. Compilation resolves the dependency graph iteratively and rejects cycles. Scoped head comparisons, all new revisions, the command receipt, grants and an optional first run share one transaction.

A `foreach` accepts a JSON array. Its `step` can directly invoke an agent, tool, code, question or nested workflow. `opts.concurrency` defaults to 1. Each open item occupies one slot, including while waiting for input. Results join in input order and an empty array returns immediately. Child frames have independent checkpoints, dispatch nonces, attempts, deadlines and suspension IDs. Their flat table shares the parent's snapshot and sequence. A single version check covers each transition, so a racing pause or cancellation fences new dispatches. The same worker resumes the tree after restart.

Inspect `calls` for progress and `workflow_run_get` with `view=steps` for `call.items`. Use an item's `childRunId` to read its steps, events or results. The root owns control commands and the combined questionnaire. A fork with the foreach step as `targetPath` and a zero-based `itemIndex` retains compatible successful siblings. The preview lists their producer IDs and the indexes to run again.

## Loops and retries

A `loop` executes its `step` at least once. The body can be an agent, code, a tool, a question or a workflow. After output validation the worker evaluates `predicate` using the body's output as `inputData`, the original input as `initData` and earlier results plus the current body in `stepResults`. A `dountil` exits on true and a `dowhile` exits on false. Otherwise the output becomes the next input. A following step reads the final value by the outer loop ID. Loops can also run in independent branches.

The [recheck example](examples/recheck.json) simulates a check with `count=0`. Set `passAt=1` or `2` for a passing result. With `passAt=4` the author's third-check condition ends the loop with `ready=false`. The workflow completed and the check still fails. The count belongs to this example. Each author supplies their own condition.

Automatic retries default to zero. Workflow `retryConfig` accepts `attempts` (extra attempts), `delay` (milliseconds, default zero) and `backoff` (`fixed` by default or `exponential` to double each interval). A step's `retries` takes precedence over the loop's `retries` and the workflow default. Zero explicitly opts out. A new iteration resets the attempt to one. A retry preserves the same input and iteration and starts a fresh invocation. A terminal Task timeout, a temporary tool failure, a sandbox start failure or guest exit code 75 can use the policy. Quota exhaustion, cancellation, denial, unknown outcomes, invalid output and ordinary script exceptions stop that action. Each protected invocation needs a fresh approval.

Run summaries expose `repetitions` and step views and events carry `repetition`. A loop address is `[loopId, iteration, bodyId]`. `attemptNo` identifies the technical attempt. The last decision includes `predicateResult`, zero-based `matchedConditions` for immediate compound terms and `exitReason`. `retryAt` is an absolute Unix timestamp in milliseconds. The worker commits the decision with the next input or retry deadline before claiming a new invocation. A restart resumes from that decision. Each cycle keeps one graph position and the final result advances the checkpoint. A manual fork targeting the loop starts its first iteration again.

## Execution

Definitions and graph steps accept an optional `metadata` object. It survives revision reads and bundle export. Keep it free of secrets. Validation reports independent errors with paths and repair suggestions. Successful plans expose `stepMetadata` and `stepOutputs` keyed by ID and `finalOutput` for the final stage.

A mapping source such as `{"step":["fast","backup"],"path":"value"}` uses the first completed non-null output in the listed order, then reads the path. A missing path in that output or no selected branch produces a mapping error. Zero, false, empty strings and empty objects are valid selections. A template interpolates null as empty text. Double-brace placeholders are invalid.

Pass `includeState=true` to `workflow_run_result` or `workflow_run_get` for the selected run's current committed state. This requires full result access even when requesting an early step. It excludes pending branch updates. Ordinary reads omit state.

The graph accepts ordered `input`, `agent`, `mapping`, `classifier`, `state`, `tool`, `code` and `workflow` steps, with `parallel`, `conditional`, `foreach` and `loop` blocks. A graph can consist entirely of mappings. The [two-block example](examples/product.json) compares three options, chooses one and runs two independent checks. The [backlog example](examples/branches.json) gives one branch the first issue and its sibling the original input. The [design example](examples/theme.json) reads both results by branch ID.

Use JSON Schema for the workflow input and output. Agents can declare `inputSchema` and `outputSchema`. The default agent output is `{"text":"…"}`. The Task adapter accepts a plain prompt object or serializes the complete input. New Tasks wrap the result in `data.value` to keep Task metadata separate. The adapter includes a complete example response in the Task instructions when it can generate a sample that passes the step's schema. Otherwise it supplies the wrapper instructions and schema alone. The worker unwraps and validates the actual value. Existing launch tickets keep their original result contract.

Use `mapConfig` for named fields and `source` for a whole JSON value. Paths accept dotted keys, JSON Pointer or arrays of exact keys and indexes. Templates expand once. IDs are unique across the graph. A parallel block shares one input, runs the optional `inputMapping` separately for each branch, and exposes the keyed outputs only after every Task succeeds. Each result has a durable checkpoint. The first observed error closes admission. Other accepted Tasks finish and keep their results. The primary error follows definition order.

The Gateway adapter resolves the current identity, model, capabilities and permissions during admission. Each agent step uses the ordinary Task service with a one-shot `scheduled_at` trigger due immediately. This gives the occurrence an independent execution lifetime. Launch requires Task creation and scheduling privileges. Each step can select its own model. Normal Task security, approvals, tools and review behavior apply. A successful Task with an invalid structured result still fails the workflow.

Agent steps use the Task `empty` context policy. The worker supplies the step input as the Task goal. The parent conversation, summary and attachments stay out of the step's context, including progress updates from parallel branches. Include the relevant user requirements and data in the graph. Pending steps in older runs also use this policy when the worker creates their Tasks. Existing Tasks retain their original settings.

### Run Python and Node.js in MicroSandbox

Use `workflow_catalog` with `kind=code` to check availability on the Gateway. Macs require Apple silicon and macOS 26 or newer. An unsupported Gateway reports `code-unavailable` when validating, publishing or starting a graph with a code step. Existing revisions remain readable.

Each executed step gets a fresh MicroSandbox VM with one vCPU and 512 MiB of memory. Apps and Workflows share the private runtime installation and the same digest-pinned Python and Node.js images. No host directories are mounted. A step receives JSON through stdin and writes a JSON result inside the VM. Standard output and standard error stay out of the run record. Scripts can use the interpreter and libraries supplied by the selected image. The Node.js image is distroless. Check the image before relying on external packages, shells or package managers.

- Set `language` to `python` for CPython. Read `input_data` and put a JSON-compatible expression last. A script without a final expression returns null.
- Set `language` to `node` for Node.js. Write an async function body using `input_data`, `require` or dynamic imports. Use `return` explicitly.
- Each step declares `inputSchema` and `outputSchema`. The Gateway checks both. Tree-sitter checks syntax and identifies literal references without running user code. The guest interpreter performs final compilation and module resolution.
- Call `workflow_catalog` with `kind=tools` for permitted schemas. Use `artifact_read`, pass its JSON to a code step and return arguments for `artifact_create`. Handle `base64`, `truncated` and `nextOffset` before treating the input as a complete file. Only the authorized artifact steps access the workspace.
- The worker waits for teardown on success, failure and cancellation. If deletion fails, the Gateway retries cleanup while keeping the step pending. A pause preserves completed JSON checkpoints. On restart the Gateway removes abandoned workflow VMs in its own runtime home before admitting new VMs. A lost execution result remains unknown to avoid repeating external effects.

The [manifest example](examples/manifest.json) checks required keys with Node.js and formats errors with Python. The [grouping example](examples/group-issues.json) runs entirely in Python. The [GitHub example](examples/github.json) uses Python's HTTP client for pagination and starts a Task for each nonempty group. Replace the repository and the credential name before using it.

Use `secrets_list` to find metadata and `secrets_request` to collect missing credentials in the private form before starting a run. The [Secrets guide](../../resources/skills/pioneer/secrets/SKILL.md) describes the scope. A code step receives a temporary URL per referenced name in `secret_urls`. Append the approved path and query. The Gateway checks the destination, method, path and header and supplies the credential over HTTPS. It disables upstream redirects and closes the routes before completing the step. Ordinary outbound networking follows the turn's network policy and current authorization. Never return a temporary URL in a result.

### Choose a step model

`agentId` selects the role. An optional `launch` on each agent node uses the [Task launch contract](../../schemas/agent_tool_launch_selection.json). Get an identity from `workflow_start_options`, then use `workflow_identity_models_list` with that identity to find a provider and model. Both aliases share the existing Threads and Tasks catalogs. See the [step example](../../resources/skills/pioneer/workflows/references/launch.md#step-launch).

Omitting `launch` inherits the settings of the turn that starts the run. A saved revision preserves each choice. Validation checks its structure. Every new run resolves the choices against current access and model availability before any Task starts. An unavailable choice fails admission and identifies the affected step. An accepted run keeps its resolved profiles across pauses and restarts.

`workflow_run_pause` holds the next dispatch. An accepted Task can finish. `workflow_run_resume` continues from the checkpoint. `workflow_run_cancel` requests cancellation of all unfinished Tasks in this run and stops future steps. External changes already made by a Task remain in place.

## Ownership and recovery

See the [R13 capability review](R13.md) for coverage and remaining differences.

To allocate a run before dispatch, pass `startPaused=true` on `workflow_run` or in `workflow_create.start`. Resume the same ID with `workflow_run_resume` and the observed `expectedSequence`. Use `recover=true` with a root `runId` to request another worker pass without disturbing the checkpoint. For a workflow use `workflowId` instead, following `nextCursor` with a fresh request ID per page. Each eligible root keeps its complete child tree. A `recoveryRequested` journal entry records the request. Confirm execution separately. Paused, suspended, blocked and terminal roots remain untouched.

For status reads, `workflow_run_get.fields` projects the response and retains identity, sequence and pagination controls. `withNestedWorkflows=true` lists direct child summaries in `nestedWorkflows`. Read a child by ID to descend further. A diagnostic trace links the root and frame to the failing path. `includeState=true` accepts optional `stateKeys` for top-level object keys on get and result. Full result permission still applies.

Step `requestContextSchema` and `stateSchema` constrain the context visible at entry. Put loop constraints on the body. The workflow state schema also checks committed changes. Input steps may carry public `suspendData` checked against an independent `suspendSchema` before publication. Score questions from explicit classifiers appear under `scorers` with input sources. Native agent tool calls can emit `toolCall` parts with item ID, name and status. Delivery may repeat.

Timer duration, absolute date and foreach width accept a mapping reference such as `{"requestContextPath":"width"}`. The worker freezes the deadline or width when opening the operation. Calendar expressions support three-letter month and weekday names and calendar aliases such as `@weekly`. Use `scheduleKey` on create for deterministic identity scoped to the workflow. A different request cannot overwrite an existing binding with the same key.

`pioneer-workflows` owns compilation, commands and execution. `pioneer-crud-workflows` stores workspace, root thread and principal scoped rows through `CrudStore`. A transaction publishes command receipts, revisions, run state and associated grants. Before Task creation the worker commits a dispatch claim. After a restart it looks up the Task by its creator, turn and unique marker and pins a specific occurrence. An ambiguous launch becomes `blocked` with `outcome_unknown` until matching evidence arrives. The worker never retries that side effect blindly.

Task lifecycle and workflow changes wake the worker. Card publication is acknowledged by version once the Turn stream accepts the event. If an earlier event is still being projected, the existing Turn projector applies the card in order. LIVE delivery waits for that projection. A stale acknowledgment cannot clear a newer update. Prompts, results and launch grants stay out of card payloads. Each transition commits an immutable event alongside the run version. Only explicit history requests load the journal.

## Reading and editing across clients

Trusted adapters construct `WorkflowService` with their own authenticated `Host`, origin and allowed operations. The service reauthorizes commands, including receipt replays and page reads. The agent adapter requires a live turn. A future authenticated user adapter may omit the turn. A request cannot set the principal or turn.

- Read `workflow_get` for the selected `revision`. Use `headRevision` to detect concurrent edits. A run always points to its own `workflowId` and `revision`. Revision metadata includes `formatVersion`, compiler, author, creation time in Unix seconds and a hash of the normalized definition.
- Keep the complete `definition`, including optional fields and stable step IDs. Stringified `mapConfig` values normalize to objects. Preserve IDs when moving or editing steps and allocate new IDs for copies. Revalidate the full document before saving. A repeated save of identical content retains its revision. On `revision_conflict`, keep the draft, read the current head and reconcile the changes before resubmitting with a fresh request ID.
- Use `graph` for order and `connections` for field bindings. Each connection has a target, a transformation kind and ordered sources. A source records the resolved step or workflow input, field path and original reference form in `via`. Moving a node can change where `inputData` points. Named `stepResults` references retain their target. Literal values and original template text live in the definition. In the [review example](examples/review.json), `report.risk` reads `analyze.risk` even if `handoff` switches to `analyze.area`.
- `workflow_validate` returns `draftHash` over the submitted arguments with sorted object keys, including any input or immutable artifact reference. Match the response to the submitted draft before applying an issue's `path`. Diagnostics carry a stable `code`, safe message and, where applicable, `stepId`, `reference`, expected and actual fields and types. The same compiler checks publication and launch.
- Refresh `availableActions` and `workflow_catalog` on access changes. An unavailable role leaves the saved graph readable and produces a resource issue. An unsupported compiler, format or graph opens with `readOnly` and cannot be overwritten or executed by this compiler.

## Reconstructing a run

Read `workflow_run_get` with `view=steps`. Match the snapshot to `runId` and `sequence`, then open its pinned definition. Progress includes agent, input, classifier, tool and code steps, including skipped branches. Graphs containing only mappings count those mappings. The `parallel` summary includes the current block counts and `activeStepIds` lists active branches. The detailed list includes mappings. Each entry carries a `stepPath` (its unique ID), optional `blockId`, status, attempt number, checkpoint and any step error. `startedAt` and `finishedAt` are Unix milliseconds observed by the workflow worker. Missing observations in older snapshots remain null. A terminal run clears `stepId` and retains `stopReason` and any `errorStepPath`. While work is pending, `pauseRequested` and `cancelRequested` distinguish requests from completed transitions.

Task links and outcomes require current Task access. An authorized client can distinguish a successful `taskStatus` from a step rejected for `output_schema_failed`. With revoked access, `bindingRestricted` replaces the link and protected details. Result reads, including subsequent pages, check access again.

Use `view=events` for all available events or pass `afterSequence` for changes. Legacy cursors still work. A previously truncated history reports `historyTruncated` and `oldestSequence`. Read the step snapshot to recover known outcomes. Revisions and results are returned in full by default. Follow the continuation cursor for lists. Transport projections can still use Pioneer's full tool output mechanism.

## Live output, usage and history

See the [command reference](../../resources/skills/pioneer/workflows/references/history.md#observation-and-history) for filters, statistics, input inspection, cost coverage and explicit retention sweeps. See [live output](../../resources/skills/pioneer/workflows/references/observation.md#live-output) for streaming.

Each Gateway holds a bounded live tail of 128 parts per root for up to 64 roots. The observer subscribes under the buffer lock and also watches durable commits. Live cursors carry a generation so reconnecting after eviction or restart signals a reset. Agent parts require a server dispatch marker and the matching authorized Task occurrence. Guest events use framed JSON on stdout. Only result readers can observe these parts. The durable sequence remains independent of provider token rate. Steps refer to immutable inputs and checkpoints where possible and save transient arguments separately.

Usage reads match Decision coordinates and bound Task turns against execution observations, including technical retries. Forks exclude inherited work. Each read uses the latest revision per operation at the selected frontier with the existing live usage overlay. `usage.readAtMs` marks the start of that read. `mayChange` flags a live report even for completed runs. `unfinishedAttempts` counts observed provider operations still marked started or running. Background processing can register additional calls later, so financial `coverage` only applies to the observations already available.

`usage.byPurpose` and `usage.byStep[].byPurpose` group provider attempts by their recorded purpose. Each group shares the Gateway decimal arithmetic, cost selection and token meters used for the totals. For example, a step can include both `main` and `memory_extraction`. These are two calls within one step.

`usage.externalUsage` returns the latest 32 external observations across the requested tree in chronological order. Each sample carries its run, step, runtime, scope and available counters. `omitted` counts older samples. `additive=false` applies to all samples, including their optional cost readings. They contribute only to `externalSnapshots`, never to provider token or cost sums. When external counters are present `totalTokens` stays null and financial coverage is partial. Provider subtotals remain available by purpose.

History cleanup requires update, cancellation and result access. The capsule transaction fences fork admission against deletion and checks the version, activity and publication flags. Automatic expiration is disabled. Cleanup never rewrites the workflow revision.

## Decision Models, context and state

Use `workflow_catalog` with `kind=example` and `query=classify` for a [complete triage graph](examples/classify.json). Its sample start includes `inputData.message`, `requestContext.project` and an empty `initialState.reviews` array. It selects the message and project, asks three questions and appends the accepted response to the array.

A `classifier` step uses Decision Models. Authors can define questions inside a workflow revision or reference a reusable, versioned classifier. Each question can omit `instructions`. Choice descriptions and score levels may be null. Boolean criteria can describe `true` and `false` independently. Usage is null when unavailable. A single call evaluates all named questions against the selected input and returns `{answers, usage}`. A subsequent `conditional` decides how to act.

| Question | Answer |
|---|---|
| `choice` | A key from the author's categories, optionally with a distribution |
| `score` | A possibly fractional position on the author's zero-based scale, optionally with a distribution |
| `boolean` | The estimated probability that the statement is true |

An individual answer can be `{ "type": "refusal" }`. Preserve the remaining answers. Invalid output and provider errors fail the step. Thresholds belong to the workflow.

For a score distribution Pioneer computes the probability-weighted mean of the zero-based levels before saving any answer. Equal weights on levels 3 and 4 yield 3.5. The model can omit the scalar when supplying a distribution. A redundant scalar must be in range, and the computed mean takes precedence. Without a distribution the supplied score is required. A distribution must cover every key and sum to one within 0.000001. A selected category must have maximum probability, including ties.

### Provider integration

The [provider interface](../provider/src/traits.rs) and [registry](../provider/src/registry.rs) expose `ProviderCapabilities.decision`, `list_decision_models()`, `decision_usage_profile()` and `decide(DecisionRequest) -> DecisionResponse`. The [model picker](../provider/src/selection.rs) uses `ModelPurpose::Decision` through `provider/decision_models/list`. Use `workflow_catalog` with `kind=decisions` and `provider` to inspect the supported question types and distribution support per model. A model may support both Chat and Decision.

To share a question set, save a workflow with a single inline `classifier`. Find it with `workflow_catalog` using `kind=classifiers`. Use its workflow ID as `classifierId` and select a `revision` in the consuming graph. Publication pins the questions, model and options. The consumer defines its own input mapping and may override the model and options. Editing the source leaves published references unchanged.

An explicit `model` contains `provider` and `model`. If omitted, the workspace Decision default applies. With no default, the initiating agent's compatible model is used. An unavailable selection produces a validation issue. The [gateway](../gateway/src/message/decision.rs) pins the provider, model, connection and protocol for each run. Resuming a run or retrying a step uses the saved binding. There is no second Chat request after a failed native call.

Gateway checks workspace connection availability before listing Decision models, pinning a selection and sending a request. A public inventory alone cannot enable an unconfigured provider. This check uses the same registry rules as Task launches, including proxy and local connections.

The [Decision catalog](../provider/src/decision.rs) combines native models and compatible tool-calling LLMs for the selected connection. In `workflow_catalog` with `kind=decisions`, check `native` and `nativeProtocol` on each model. Native models can be used without Chat or tool support. A shared ID appears once, with the native method preferred. The author supplies only `{"provider":"…","model":"…"}` in the step. Structured adapters forward `options.temperature` and `options.maxTokens` to Chat. Native and CLI calls use provider or runtime defaults. A classifier creates no agent Task. The structured Chat path asks for one `submit_decision` call with all question names and disables parallel calls when the API and model allow it. Multiple tool calls fail the step without an implicit retry.

| Providers | Native discovery and execution |
|---|---|
| [OpenAI](https://developers.openai.com/api/docs/guides/decisions), [Azure OpenAI](https://learn.microsoft.com/en-us/azure/foundry/openai/how-to/decisions), [Vercel AI Gateway](https://vercel.com/changelog/openai-decisions-api-now-available-on-ai-gateway) | The provider inventory identifies supported models, including evaluation models on Vercel. The `open_ai` protocol sends named question arrays to `/decisions`. Azure uses the configured deployment. |
| [OpenRouter](https://openrouter.ai/blog/announcements/decisions-api-v1/), [Venice](https://docs.venice.ai/api-reference/endpoint/decisions/create) | Request a separate inventory with `output_modalities=decisions` or `type=decision`. Both accept `state` and named questions at `/decisions`. |
| [Gemini](https://ai.google.dev/gemini-api/docs/decisions) | Discover Decision models through the paginated model list. The `gemini` protocol sends `input` and named questions to `/decisions`. |
| Perplexity, DeepInfra | Use provider-specific `/decisions` paths with System One questions. |
| Telnyx, NVIDIA, Fireworks, Baseten, [FriendliAI](https://friendli.ai/blog/nvidia-nemotron-3.5-decision), AIHubMix, OVHcloud, Doubao Ark, SiliconFlow | Use the provider's `/systemone` route. FriendliAI uses the dedicated inventory and endpoint ID. Account permissions and deployment availability apply. |
| Ollama, LM Studio, llama.cpp, vLLM, SGLang, LiteLLM | Discover installed or exposed models using capabilities, declared operations and local metadata. LiteLLM can select `/decisions` for OpenAI and Azure aliases and `/systemone` for System One models. |

The [catalog generator](../provider/src/catalog/decision_sources.rs) records operation evidence separately from Chat, including OpenRouter's `output_modalities=decisions` inventory. Build packaging and periodic refresh use the same generator. A failed source retains its last valid entries. A successful replacement removes obsolete entries. Public facts qualify exact IDs listed by the matching connection. Private endpoints rely on their own metadata. Model names alone never establish support. The [native codec](../provider/src/decision/native.rs) converts predicate and `noul` responses to boolean probabilities, matches answers by name and checks distributions against the supplied criteria. The `system_one_text` variant serializes structured input as text. The `system_one` variant can preserve JSON objects and arrays.

The [usage journal](../gateway/src/usage_journal.rs) records each actual call once under `decision` with run, step path and attempt. The [usage profile](../provider/src/usage.rs) identifies the actual API. The journal preserves observed usage on refusals and failures. Provider-reported cost takes precedence. Estimates require a matching [operation tariff](../provider/src/catalog/decision_sources.rs) or provider pricing snapshot. A missing price stays unknown, even if a Chat rate exists for the same ID. Reusing a saved answer incurs no new charge.

For `invalid_decision`, inspect `provider_usage_observation.usage_json` at `_pioneer_observation.decision_rejection`. This field contains a validation code such as `multiple_tool_calls`, `answer_count` or `invalid_sum`. The code does not contain model output or question text.

### Run data

Keep `inputData`, user-supplied `requestContext`, read-only `systemContext`, mutable `state` and `stepResults` separate. The author can supply a `requestContextSchema` for arbitrary JSON. User keys never override runtime facts or grant permissions. Mappings, conditions, loop predicates and step inputs can read both sources. For example, a report can combine a user preference with facts about the current attempt.

```json
{
  "language": {"requestContextPath": "language"},
  "reportDate": {"systemContextPath": "time.date"},
  "triggerType": {"systemContextPath": "trigger.kind"}
}
```

Pass only the selected fields to agents, classifiers, tools, code and nested workflows. Keep the [agent step's empty parent context](src/task.rs) and the executor's own instructions. Permissions, credentials, tool lists and Task delegation settings stay with the executor. Definitions and exports retain path references without substituting values from a run.

### System context

Pioneer supplies eight sections. Record `workspace`, `conversation`, the pinned `workflow`, `run` and the original `trigger` at admission. Capture the [trigger](src/triggers.rs) kind (`manual`, `scheduled_at`, `interval`, `cron`, `webhook`, `task_event` or `workflow_event`) and applicable occurrence metadata before dispatch. The immediate Task used for an agent step preserves that origin. Webhook and event payloads stay in `inputData`. A nested workflow keeps the root run ID and original trigger, records its parent and uses its own run ID and pinned revision.

Scope `step`, `execution` and `time` to the attempt. Record the step path, one-based attempt, optional one-based iteration and zero-based item index. Expose the actual executor details when known. Derive the local date and UTC offset from one `time.now` per attempt. Recovery preserves that observation. A retry or a later step takes a fresh observation while `run.startedAt` stays fixed. Compare consumed context values when evaluating checkpoint reuse. A fork has its own ID and identifies the source via `run.sourceRunId`.

### Run state

Supply `requestContext` and `initialState` alongside `inputData` on a start or trigger. Each defaults to `{}`. The optional `stateSchema` checks the initial value and merged state. A `state` step uses its mapped input to `set` a value, `merge` object fields, `increment` a number or `append` one array element at `path`. It passes that input on. Read the updated value through `statePath`.

Branches start from the same snapshot. The join applies accepted changes once in declaration order or `foreach` item order. Inline items inherit the request and state. A named `workflow` step takes explicit mapping sources for `requestContext` and `initialState`. It returns its changes at the join. The persisted run retains the original inputs, accepted changes, model bindings and attempt observations across suspension and recovery.
