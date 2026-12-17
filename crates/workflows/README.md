# Headless workflows

An agent can save a review procedure once, run it on several changes and retrieve each report after the planning turn ends. The planner can use the same commands in native and CLI turns. Manual runs have individual progress cards. Automatic starts update the definition card with the latest occurrence per trigger.

## Timers and triggers

[Timers](examples/timers.json) pass the input through an elapsed absolute date and a relative delay. A running step persists its absolute deadline in milliseconds. The worker wakes at the earliest deadline or a database change. It can still dispatch other branches and release its process between passes. Pausing a run preserves the deadline.

See [automatic starts](../../resources/skills/pioneer/workflows/references/tool-schemas.md#automatic-starts) for the command contract. The [shared scheduler](../triggers/src/lib.rs) computes deadlines and handles missed occurrences for both engines. The [HTTP adapter](../gateway/src/transport/http/webhooks.rs) authenticates incoming POSTs for both endpoint families before reading the body. The existing Tasks route and keystore namespace are stable. Workflow credentials have independent references. Only the reference is stored in the trigger.

The trigger, its launch template and cursors are scoped to the owning workspace, root thread and principal. Each admission rechecks authority. The trigger version fences concurrent dispatch. A separate generation detects operator edits. One transaction advances the cursor, records each decision and adds the run and initial event. Independent requests, even with identical payloads, receive distinct run IDs. Task subscriptions use the existing event log. A scoped per-workflow outcome sequence orders committed transitions independently of the run start order. A subscription that would reconsume its own event chain records a skipped occurrence.

## First run

1. Call `workflow_catalog` with `{"kind":"example"}`. Its `example` field contains a complete `workflow_create` request built from [product.json](examples/product.json). Replace the sample request ID with a fresh one and supply the idea in `start.inputData.idea`.
2. For preflight, send `formatVersion`, `definition` and optionally `inputData` to `workflow_validate`. A failed validation points to the offending path. `workflow_catalog` with `{"kind":"schema"}` returns the [definition schema](definition.schema.json).
3. Pass the complete request to `workflow_create`. Save `workflowId`, `revision`, `runId` and `sequence`. Omit `start` to save without running. An immutable `definitionRef` containing `artifactId` and `versionId` can replace `definition`. Each mutation needs its own `requestId`. Retry the same request with that ID if the reply was lost.
4. Call `workflow_run_wait` once with `{"runId":"…"}`. After success use `workflow_run_result` for the final value or pass `stepPath` for a completed step.
5. Use `workflow_list` to find the workflow later, or pass `workflowId` for its runs. Read the document via `workflow_get` with `view` set to `definition`. Start another `workflow_run` with `workflowId`, `revision`, `inputData` and `requestId`. Publish a full replacement via `workflow_update` with `expectedRevision` and `formatVersion`, or set `archived`. Active runs retain their original revisions.

## Creating independent copies

Each `workflow_create` with a fresh `requestId` assigns a new `workflowId` and starts at revision 1. Copies can share the entire definition, including `definition.id` and the title. Each has its own revisions and run history. Repeating the identical request with the original `requestId` returns the saved receipt. Use `workflow_run` to add another run to a specific copy.

## Continue from a checkpoint

`workflow_run_fork` starts a linked run on the same workflow and a chosen immutable revision. Read `beforeCheckpointId` and `stepPath` from `workflow_run_get` with `view=steps`. Send them as `checkpointId` and `targetPath` together with `sourceRunId`, `revision` and `preview=true`. The preview reports reusable results, possible executions, known skips, effects and approvals without publishing anything. To proceed omit `preview` and include `requestId` and the returned `previewHash`. The command rechecks compatibility and access before atomic publication. See the [agent contract](../../resources/skills/pioneer/workflows/references/tool-schemas.md#continuing-from-a-checkpoint) for overrides.

A checkpoint counts completed top-level steps. A branch target can also retain compatible successful siblings, including partial results from a failed block. A block target repeats the whole block. Dependencies before the boundary must agree on initial input, schemas, executable graph and resolved executors. Referenced artifact versions and Task results must still be accessible. New code steps record the image digest from the same runtime catalog used to start the VM. A changed image invalidates reuse. A preview lists older results without a recorded image in `unverifiedRuntimeSteps`. Each stored reference points directly to its producing run and includes a content digest. The worker resolves those references when restoring the run. Inherited steps have `attemptNo=0` and `inheritedFrom`. The source event history and results remain unchanged by the fork. New dispatches use fresh claims, suspensions and approvals. External effects of the source remain in place.

## Asking the user

The [input example](examples/input.json) collects three answers in parallel. Each `input` step returns the answer as its JSON output. Use `control: "input"` for one line, `"textarea"` for multiple lines and `"select"` for choices from `resumeSchema.enum`. The schema defaults to a string. The optional `expiresAt` is an absolute Unix timestamp in milliseconds. The `choose-variant` example tool derives its choices from the workflow output enum or its single enumerated property.

Each outstanding question has its own `suspensionId`, `stepPath`, kind, answer schema, optional deadline and available actions in `suspensions`. A run can have pending questions while other branches still execute. Once only questions remain, the run is `suspended`. The run snapshot is the durable source. The Gateway projects one pending questionnaire per open group in a run, including in eligible ancestor threads. New siblings append to that card. The clients keep local drafts by suspension ID while the form is open. Reopening a chat restores unanswered questions. Unsent text stays local.

A client can submit one data answer with `workflow_run_resume`, `runId`, `requestId`, `suspensionId` and `resumeData`. A human can answer or decline in the questionnaire. Each accepted reply is committed against the current run version. Only its addressed branch continues. A declined or expired branch cannot perform its action. Other open decisions remain independent.

When the user declines a question or an approval, the step records `declined` as its status and resolution. The run ends with `status` and `stopReason` set to `declined`. Both `error` and `errorStepPath` stay null. A parallel block waits for outstanding decisions and work already in flight. If another branch fails, the run reports that failure and keeps the declined step's own status. Completed branch results remain available by `stepPath`.

A paused run records replies and waits for an operator resume before dispatch. Resuming without a reply never answers a question.

A `tool` step may include `approval` with a required `question` and optional `description` and `expiresAt`. Pioneer shows the exact action, then binds the human decision to the run, revision, step, tool version and arguments. `apply_patch` always requires this decision. The Gateway supplies missing file version guards before showing the patch, checks the action again and uses the native permission checks, file locks and patch history. A changed base stops the write. Recovery checks the original call ID in the patch history. An unconfirmed outcome is reported as `outcome_unknown` without retrying the write.

## Waiting for a run

- `completion` is the default. One call waits across steps and returns on success, refusal, failure, cancellation, run timeout, suspension, pause or blockage. The run card continues to update independently.
- `progress` requires `afterSequence` and returns once the run advances past that sequence or stops being active. Use `workflow_run_get` with `view=steps` or `view=events` for details.
- Neither mode sets a workflow wait deadline by default. An explicit `timeoutMs` bounds just that observation. Zero reads the current state immediately. A response with `waitTimedOut=true` means the run is still active. Dropping the wait leaves the run intact.

The Gateway uses the existing `DurableWait` policy. Committed changes to this run and confirmed heartbeats from any active Task execution can renew the tool attempt. Provider transport limits and Task execution policies still apply. After a disconnect, use the original `runId` to resume observation.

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

The graph accepts ordered `input`, `agent`, `mapping`, `tool`, `code` and `workflow` steps, with `parallel`, `conditional`, `foreach` and `loop` blocks. A graph can consist entirely of mappings. The [two-block example](examples/product.json) compares three options, chooses one and runs two independent checks. The [backlog example](examples/branches.json) gives one branch the first issue and its sibling the original input. The [design example](examples/theme.json) reads both results by branch ID.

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

`agentId` selects the role. An optional `launch` on each agent node uses the [Task launch contract](../../schemas/agent_tool_launch_selection.json). Get an identity from `workflow_start_options`, then use `workflow_identity_models_list` with that identity to find a provider and model. Both aliases share the existing Threads and Tasks catalogs. See the [step example](../../resources/skills/pioneer/workflows/references/tool-schemas.md#step-launch).

Omitting `launch` inherits the settings of the turn that starts the run. A saved revision preserves each choice. Validation checks its structure. Every new run resolves the choices against current access and model availability before any Task starts. An unavailable choice fails admission and identifies the affected step. An accepted run keeps its resolved profiles across pauses and restarts.

`workflow_run_pause` holds the next dispatch. An accepted Task can finish. `workflow_run_resume` continues from the checkpoint. `workflow_run_cancel` requests cancellation of all unfinished Tasks in this run and stops future steps. External changes already made by a Task remain in place.

## Ownership and recovery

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

Read `workflow_run_get` with `view=steps`. Match the snapshot to `runId` and `sequence`, then open its pinned definition. Progress counts agent, tool and code steps, including skipped branches. Graphs containing only mappings count those mappings. The `parallel` summary includes the current block counts and `activeStepIds` lists active branches. The detailed list includes mappings. Each entry carries a `stepPath` (its unique ID), optional `blockId`, status, attempt number, checkpoint and any step error. `startedAt` and `finishedAt` are Unix milliseconds observed by the workflow worker. Missing observations in older snapshots remain null. A terminal run clears `stepId` and retains `stopReason` and any `errorStepPath`. While work is pending, `pauseRequested` and `cancelRequested` distinguish requests from completed transitions.

Task links and outcomes require current Task access. An authorized client can distinguish a successful `taskStatus` from a step rejected for `output_schema_failed`. With revoked access, `bindingRestricted` replaces the link and protected details. Result reads, including subsequent pages, check access again.

Use `view=events` for all available events or pass `afterSequence` for changes. Legacy cursors still work. A previously truncated history reports `historyTruncated` and `oldestSequence`. Read the step snapshot to recover known outcomes. Lists, revisions and results are returned in full by default. Transport projections can still use Pioneer's full tool output mechanism.
