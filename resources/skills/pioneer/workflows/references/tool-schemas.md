# Workflow tool contracts

Use the live tool schemas and `workflow_catalog` in the current turn. The catalog's `example` is a complete create request. Replace its sample request ID and adapt its instructions and inputs. Remove `start` when saving for later.

## Authoring

Pass `formatVersion` and exactly one of `definition` (an object) or `definitionRef` (an immutable `artifactId` and `versionId` pair). A local path cannot replace the artifact reference. Validation accepts `inputData`, `requestContext` and `initialState` at the top level. For creation put them in `start` with `inputData`. Omit `start` to save without running.

Definitions and individual steps accept optional JSON object `metadata`. Keep it descriptive and free of secrets. Inspect `plan.stepOutputs` and `plan.finalOutput` on successful validation. For invalid drafts use the paths and suggestions in `issues`.

The definition has a stable `id`, optional `description`, `inputSchema`, `outputSchema` and ordered `graph`. Use a distinct `id` on every node. Use JSON Schema for objects, arrays, scalars or null. Declare required fields and extra property rules as needed. A graph needs at least one step and may contain only mappings. Mappings can read the workflow input, earlier results, context and state.

- An `agent` accepts structured JSON or `{"prompt":"…"}`. Set `inputSchema` when the input must have a specific shape. Use any specialization in `agentId`. Catalog entries are examples. Its default output is `{"text":"…"}`. Declare `outputSchema` when later steps need named fields. Task permissions, tools and approvals apply inside the agent.
- A `mapping` builds an object without a model call. Use `mapConfig` to select fields, preserve JSON types or interpolate a string once. Use `source` instead of `mapConfig` to return a whole value. The graph's final value must match the workflow output schema.
- Use a direct reference such as `{"initData":true,"path":"brief"}` or `{"step":"analyze","path":"risk"}` for a typed field. Use `{"value":false}` for a constant. In templates, `${inputData.field}` follows the previous step, `${initData.field}` reads the workflow input and `${stepResults.id.field}` names a prior step.

For example, after `analyze` returns `risk` and `area`, this mapping sends just the risk to the next agent.

```json
{
  "id": "handoff",
  "type": "mapping",
  "mapConfig": {
    "prompt": { "template": "Propose a regression test for ${stepResults.analyze.risk}" }
  }
}
```

The next agent receives the mapped prompt. An ordinary tool call made by that agent stays inside its Task. A mapping cannot execute a script. Use only step types advertised by the catalog.

## Questions and run data

Use `workflow_catalog` with `kind=example` and `query=classify` for a complete create request. Name the questions in `questions`. Give each a `type` and optional `instructions` string. A criterion description may be null.

| Type | Criteria | Answer under `answers.<name>` |
|---|---|---|
| `choice` | Object of category keys and descriptions | `choice` holds one key |
| `score` | Array of labels starting at level zero | `score` may be fractional |
| `boolean` | Optional object with `true` and/or `false` descriptions | `probability` ranges from 0 to 1 |

An answer may have `type=refusal`. Check the type before reading a value. Other answers remain usable. Choice and score may include `probabilities`. When requesting a score distribution, ask for probabilities over all zero-based levels summing to one. Pioneer calculates the weighted score. Keep related questions together in one classifier. Set thresholds in the graph. The result contains `usage`, which is null when unavailable.

Use `workflow_catalog` with `{"kind":"decisions","provider":"openrouter"}` or another configured provider. Inspect `models[].native`, `nativeProtocol` and `capabilities.questionTypes`. Copy the returned `id` into `model.model`. The gateway selects and pins the protocol. Native models do not need Chat tool support. If the call fails, report the failure without silently switching models.

Select a model with `model: {"provider":"…","model":"…"}` or omit it to use the workspace Decision default, then the compatible initiating model. To reuse questions, save a workflow containing one inline classifier. Retrieve `classifierId` and `revision` through `workflow_catalog` with `kind=classifiers`. Supply those fields in place of `questions` and map the new input locally.

Use `includeState=true` with `workflow_run_get` or `workflow_run_result` to read current committed `state` with full result permission. A step selection still returns the current state of that run. Default views omit state.

`requestContextSchema` and `stateSchema` are optional definition fields. On a run or a trigger, pass `requestContext` and `initialState` alongside `inputData`. Both default to `{}`. Use sources like `{"requestContextPath":"project"}`, `{"systemContextPath":"trigger.kind"}` and `{"statePath":"reviews"}`. The read-only system sections are `workspace`, `conversation`, `workflow`, `run`, `trigger`, `step`, `execution` and `time`. A named nested workflow takes explicit `requestContext` and `initialState` sources.

```json
{"type":"state","id":"record","action":"append","path":"reviews"}
```

A state step applies its input to the target and passes that input on. Use `set` to replace, `merge` for object fields, `append` for one item and `increment` for numbers. Select a value with `inputMapping` when needed. At the join, updates apply in branch declaration order or item index order.

## Automatic starts

Use `workflow_schedule_set` to attach a trigger to a saved revision. An example request for a weekday schedule follows.

```json
{
  "action": "create",
  "workflowId": "WORKFLOW_ID",
  "revision": 1,
  "requestId": "unique-request-id",
  "trigger": { "kind": "cron", "cronExpr": "0 9 * * 1-5", "timezone": "Europe/Moscow" },
  "inputData": { "region": "eu" }
}
```

| Trigger | Fields |
| --- | --- |
| `scheduled_at` | `scheduledAt` is an absolute Unix timestamp in seconds. Optional `timezone` names the display zone. |
| `interval` | `intervalSeconds`, optionally anchored by Unix seconds in `intervalAnchorAt`. The shared Tasks scheduler accepts intervals from 10 seconds. |
| `cron` | Five fields in `cronExpr` and an IANA `timezone`. |
| `external` | `source` is `webhook`. POST text, JSON, binary data or an empty body. |
| `dependency` | `policy` has `mode` set to `task_events`, `dependsOnTaskIds` and `events` selected from `review_required`, `run_succeeded`, `run_failed`, `run_blocked`, `run_cancelled`. |
| `workflow_events` | `workflowIds` and `events` selected from `succeeded`, `failed`, `blocked`, `cancelled`, `declined`, `timed_out`, `tripwire`. |

For interval and cron, `trigger.endAt` is an inclusive Unix timestamp in seconds. After the final eligible slot, expect `state=finished` and `nextFireAt=null`. Optional `metadata` belongs beside `trigger` on create or update.

For an extra run of an active calendar binding send `workflow_schedule_set` with `action=run_now`, `workflowId`, `scheduleId` and a new `requestId`. Repeating the same command returns the same `runId`. The run has `trigger.kind=manual`. The next deadline and generation stay unchanged.

Calendar triggers accept `catchUpPolicy` with a `mode` of `skip_missed`, `run_once_for_latest_missed` (default) or `run_all_missed` with optional positive `maxCount` per recovery batch. Use `policy.schedule` for Tasks or `schedule` for workflow subscriptions to add an interval or cron. Subscriptions start at activation. Resuming skips events that occurred during the pause. Repeated delivery through the same subscription in a causal cycle is recorded as skipped.

Scheduled runs use the configured input unchanged. POST and event starts add a `webhook` or `event` field, replacing that field if present. Non-object defaults are wrapped under `inputData`. The webhook contains `encoding` (`utf8` or `base64`), original `body`, optional `contentType` and optional parsed `json`. Empty bodies produce an empty string. Task events carry task, run, event and optional candidate IDs. Workflow events carry workflow ID, revision, run ID, sequence and status. Use schemas that accept each chosen input shape.

Use `workflow_schedule_list` with an optional `workflowId` and `cursor`. Pass `scheduleId` for detail, including the current URL for an authorized active webhook, or add `view=history` for occurrences. Follow `nextCursor` until null. Compare `outcome` with `runStatus` and inspect the run's `trigger` field. An HTTP 202 confirms durable admission.

To edit, send `workflowId`, `scheduleId`, a new `requestId` and `action` of `update`, `pause`, `resume`, `finish` or `delete`. Include `expectedGeneration` to detect a concurrent edit. Only `update` accepts replacement `trigger`, `inputData` or `revision`. A paused trigger stays paused on update. Finishing retires a trigger. Deletion hides it from the list. Previously admitted runs continue independently.

## Parallel steps

Each entry in `steps` can be an agent, tool or code step with its own input mapping. Only agents accept `launch`. This block gives the first agent a single issue and the second agent the complete input.

```json
{
  "type": "parallel", "id": "reviews",
  "steps": [
    {
      "type": "agent", "id": "risk", "agentId": "Assess the selected issue",
      "inputMapping": {
        "type": "mapping", "id": "first",
        "source": {"inputData": true, "path": ["issues", 0]}
      }
    },
    {"type": "agent", "id": "triage", "agentId": "Group all issues by priority"}
  ]
}
```

After both succeed, the next step receives `{"risk":{"text":"…"},"triage":{"text":"…"}}`. Use `{"step":"risk","path":"text"}` or `${stepResults.triage.text}` in a subsequent mapping. Use `path:""` for a whole value, a JSON Pointer such as `/issues/0` for nested data, or an array such as `["key.with.dots","имя поля"]` for exact keys. A missing key fails the mapping. An explicit null passes through unchanged. Keep IDs unique across the entire graph, including local mappings.

## Collections and nested workflows

A single operation can process an array directly. For example, each input is an object with a prompt for the reviewer.

```json
{
  "type": "foreach", "id": "reviews", "opts": { "concurrency": 3 },
  "step": { "type": "agent", "id": "review", "agentId": "reviewer" }
}
```

For several operations per item, request `workflow_catalog` with `{"kind":"example","query":"batch"}`. Use the returned `formatVersion` and `bundle` in `workflow_validate`, with optional `inputData`. A bundle contains a root definition and an array of child definitions in `workflows`. Each definition has its own step IDs. The root in this example calls the local key `label-request` once per number. The result for `[3,1]` is `[{"label":"Request #3"},{"label":"Request #1"}]`.

Supply the same bundle to `workflow_create` with a fresh `requestId` and optional `start`. The receipt lists saved IDs and revisions. For `workflow_update`, provide the root ID and expected revision. A child entry can be a fresh definition or `{"workflowId":"wf_…","expectedRevision":1,"definition":{…}}` to replace an existing child. Each definition, reference and revision must be valid for the entire package to commit. Cycles fail validation. Call an existing workflow with `{"type":"workflow","id":"route","workflowId":"wf_…","revision":2}`. A new call without a revision resolves at publication. When validating an edit include the root `workflowId` and `expectedRevision`. An unchanged call keeps its pin unless you update that child in the bundle or choose another revision. Use the same step form in a branch or as a loop body. Each call consumes its input and returns the child's final result.

The run summary includes `calls` with progress and concurrency. Step views include `call.items` in input order, the zero-based index, child run ID, status and pinned address. Use the child run ID for inspecting the child's steps, journal or result. To rerun a failed item, add `itemIndex` to both the fork preview and the continuation at the outer step ID. A changed body or child version requires a new calculation. An unstarted or unsuccessful sibling also needs execution. Use the original root run ID and the individual suspension ID to answer a question.

## Loops and retries

Request `workflow_catalog` with `{"kind":"example","query":"recheck"}` for a complete simulated check. This fragment uses the author's condition to finish after a successful check or three completed checks.

```json
{
  "type": "loop", "id": "repeat", "loopType": "dountil",
  "step": {
    "type": "code", "id": "probe", "language": "node",
    "inputSchema": {"type": "object"}, "outputSchema": {"type": "object"},
    "source": "const count = input_data.count + 1; return { ...input_data, count, ready: count >= input_data.passAt };"
  },
  "predicate": {"op": "or", "args": [
    {"op": "truthy", "value": {"path": "inputData.ready"}},
    {"op": "gte", "left": {"path": "inputData.count"}, "right": {"literal": 3}}
  ]}
}
```

Start with `{"count":0,"passAt":2}`. The same body receives its own last result until the condition ends the loop. Inside the predicate, `inputData` and `stepResults.probe` refer to that result. Subsequent steps use `stepResults.repeat`. With `passAt=4`, report that the check still fails after three iterations even though execution succeeded. A `dowhile` loop exits on a false predicate.

For temporary failures, set workflow `"retryConfig":{"attempts":2,"delay":1000,"backoff":"exponential"}` for up to two additional attempts after one and two seconds. The default delay is zero and backoff is fixed. `retries` on the body overrides the loop setting, which overrides the workflow count. Set `retries: 0` on a step to disable retries. Only retry actions that can safely be repeated. For transient script errors, Python can use `sys.exit(75)` and Node.js can use `process.exit(75)`. The VM exposes one-based `PIONEER_WORKFLOW_ITERATION` and `PIONEER_WORKFLOW_ATTEMPT` environment variables.

Inspect `repetition.address`, `attemptNo`, `predicateResult`, `matchedConditions`, `retryAt` and `exitReason` in step history. A loop contributes one completed step after exit. A manual fork at its outer ID starts the loop again. Reusing a completed loop preserves the original result and its access checks.

## Step launch

Use `workflow_start_options({})` to read the permitted identities and profiles. For direct model selection, pass an `identities[].id` to `workflow_identity_models_list` as `{"identityId":"IDENTITY_ID"}`. Both catalogs paginate. Follow `nextCursor` as `cursor` with the same limit and identity until `eof`. Replace the placeholders below with IDs from the same executor. For a CLI, `providerId` identifies the configured runtime instance. Use `high` only if the chosen model lists it in `reasoning.effort_options`.

```json
{
  "type": "agent",
  "id": "check",
  "agentId": "reviewer",
  "launch": {
    "identity": { "kind": "exact", "id": "IDENTITY_ID" },
    "profile": { "kind": "model", "providerId": "PROVIDER_ID", "modelId": "MODEL_ID" },
    "reasoning": { "effort": "high" }
  }
}
```

A compatible returned profile can also be selected with `launch.profile={"kind":"exact","id":"PROFILE_ID"}`. To use the chosen model's own default, set `launch.useDefaultReasoning=true` and omit `launch.reasoning`. Omitting both follows Task inheritance rules. Use only admitted values for optional `skillIds`, `mcpServerIds` and `permissionProfile`. A mapping has no launch settings.

The definition stores the request. Pioneer resolves all steps against current permissions at the start of each run. If a selection fails, check the reported step, refresh both catalogs and correct the definition before starting a new run.

## Questions and approvals

Request `workflow_catalog` with `{"kind":"example","query":"input"}` for the complete graph. The output of each question is its typed answer. A parallel block returns the answers by step ID.

```json
{"type":"input","id":"notes","question":"What should I check?","description":"Include any special cases.","control":"textarea","resumeSchema":{"type":"string","minLength":1}}
```

Use `resumeSchema.enum` for a list of choices. Omit the schema for a string. For an explicit deadline, supply `expiresAt` in Unix milliseconds. A data reply uses `{"runId":"…","requestId":"…","suspensionId":"…","resumeData":"…"}`. An input step may set `resumeLabel`. You can replace `suspensionId` with a unique pending `resumeLabel` when answering data questions. If several branches or items match, use the exact suspension ID. A plain operator resume takes `runId` and `requestId`. Include `expectedSequence` for a per-step pause. Replies received during an operator pause are recorded until the pause ends.

Pass `{"patch":"…"}` as the input to a tool step such as the one below. Check the current tool contract first. Pioneer always requires a human decision for `apply_patch`. Other tools can request approval by including the same `approval` object. Only the displayed version is approved. A declined or expired decision ends that branch. A changed patch or base requires fresh review. If the outcome is unknown, inspect patch history before deciding what to do next.

```json
{"type":"tool","id":"apply","toolId":"apply_patch","approval":{"question":"Apply the reviewed theme change?","description":"Check the exact edits below."}}
```

## Revisions and results

- Use `workflow_get` with `view=definition` and optionally `revision`. Inspect `headRevision`, `readOnly`, `issues` and `connections`. After moving steps, validate relative and named references again. Use `view=history` to list revisions.
- To publish an edit, pass `workflowId`, `expectedRevision`, `formatVersion`, the replacement definition or reference, and `requestId`. Base edits on the revision you actually read. Send `archived` separately for archive or restore. Archiving does not cancel a run.
- To run again, pass `workflowId`, `revision`, `inputData` and `requestId` to `workflow_run`. Use the returned `runId` for every control or observation of that run.
- Use `workflow_run_result` with `runId` for the final result or add `stepPath` for a completed step. Read a completed branch by its step ID, including during a partial failure. A successful null result has a present `result` field. A missing field means the result is unavailable. Use Pioneer’s full tool output if the conversation preview is shortened. Keep prompts and private results out of progress messages.

## Continuing from a checkpoint

Use `workflow_run_fork` for a new continuation. Use `workflow_run_resume` to answer an outstanding question or unpause an existing run in place.

1. Read `workflow_run_get` with `view: "steps"`. Each `beforeCheckpointId` counts completed top-level nodes required before that step, including mappings. A branch and its local mapping share the block's starting checkpoint. Zero is the initial input. The run's `checkpointId` reports the completed prefix.
2. Select a revision of the source workflow. For example, the following preview keeps the first two steps and starts again at the third, named `handoff`.

```json
{
  "sourceRunId": "run_example",
  "checkpointId": 2,
  "targetPath": "handoff",
  "revision": 2,
  "preview": true
}
```

3. Optional `overrides.initData` replaces the initial workflow input. Start at zero when it changes. `overrides.inputData` replaces the target argument, including explicit JSON null. For a mapping it changes `inputData` references and preserves explicit `initData` and `stepResults` references. For a block it changes the shared input. For one branch it changes that branch's argument after local mapping. `overrides.resumeData` supplies a schema-checked answer to a selected `input` step. An approval always needs a new human decision.
4. A preview creates no run. Check `valid` and `issues`, then review `reusedSteps`, `repeatedSteps`, `skippedSteps`, `effects` and `approvals`. The repeated list includes potential work in `conditionalSteps` whose predicates depend on future outputs. No skipped branch performs an action. If `unverifiedRuntimeSteps` lists older code results, the original run predates image tracking. Tell the user when this matters for reproducibility.
5. To execute, omit `preview`, keep all selection and override values identical and supply `requestId` plus the returned `previewHash`. The service revalidates the checkpoint and permissions. Retry an uncertain submission with the identical request ID. A different request ID creates an independent alternative. Use `fork.sourceRunId` and `inheritedFrom` on step views and results to trace prior work. For a chain of continuations, `inheritedFrom.producerRunId` points directly to the run that produced the value.

## Tools, Python, Node.js and routing

Use `workflow_catalog` with `{"kind":"example","query":"manifest"}` for the complete graph below. Other example names are `batch`, `recheck`, `input`, `product`, `group-issues` and `github`. The GitHub sample requires the intended repository and a confirmed credential name.

A tool receives the incoming JSON object as its arguments. Read `workflow_catalog` with `kind=tools` for the current contracts. Map data to the required shape first. A script receives `input_data`. The following graph reads an authorized text artifact and creates a new one. Supply the artifact ID and version in the workflow input. For binary content decode base64 inside the VM. If a read is truncated, request the remaining offsets before processing the complete document.

```json
[
  {"type":"tool","id":"read","toolId":"artifact_read"},
  {
    "type":"code","id":"normalize","language":"node",
    "inputSchema":{"type":"object","required":["content","base64","truncated"]},
    "outputSchema":{"type":"object","properties":{"displayName":{"type":"string"},"content":{"type":"string"}},"required":["displayName","content"]},
    "source":"if (input_data.base64 || input_data.truncated) throw Error(); return {displayName: 'report.txt', content: input_data.content.trim()};"
  },
  {"type":"tool","id":"write","toolId":"artifact_create"}
]
```

Use `language: "python"` for a Python script with a final expression such as `{"displayName": "report.txt", "content": input_data["content"].strip()}`. For Node.js use `language: "node"` and return a JSON value from the async function body. Both images use the same secret URL contract. Validation parses source without running it or importing packages.

Use `{"step":["preferred","other"],"path":"value"}` to choose the first non-null output in the given order. A false, zero or empty output still wins. The path applies after selection. Missing fields or no eligible results cause a mapping error. Templates use `${inputData.field}`. A null value becomes empty text.

For a `conditional` block, pair each entry in `steps` with the predicate at the same index in `predicates`. For example, `{"op":"gt","left":{"path":"inputData.paths.length"},"right":{"literal":0}}` selects a branch when the current object has a nonempty paths array. On a bare array use `inputData.length`. Each selected branch may have its own `inputMapping`. Check for a branch ID before reading its output in a later script.

- Use `left` and `right` for `eq`, `ne`, `gt`, `gte`, `lt` and `lte`. An operand is a `path` or a scalar `literal`.
- Use a `path` for `exists` and `notExists`. Paths start with `initData`, `inputData` or `stepResults.<id>`.
- Use a `value` operand for `truthy` and `falsy`. For `in` or `notIn`, add a `set` of scalar values.
- Combine predicates with `and` or `or` and an `args` array. Supply one `arg` for `not`.

## Observation and recovery

- For a finite history read, use `workflow_run_get` with `view=events`. To stay connected, use `workflow_run_wait` with `{"runId":"…","mode":"events","afterSequence":0,"pageSize":20}`. Send the last processed `throughSequence` as `afterSequence` after a disconnect. The snapshot's `sequence` may include later pages. Deduplicate by root run and sequence. On `resetRequired` use the supplied snapshot and continue from its watermark. Drain all pages before stopping at a terminal state. Set `timeoutMs=0` to read immediately.
- Read `workflow_run_get` with `view=diagnostics` for pending actions, retries, checkpoints and steps. For `steps`, `diagnostics` and `events` optionally supply `pageSize` and pass `nextCursor` back as `cursor` until null. If a step page returns `resetRequired`, start over with the new first page in that response.
- Start with `perStep=true` on `workflow_run`, `workflow_run_fork` or within `workflow_create.start` to pause after each completed root stage. Parallel branches join first. At `stopReason=per_step` send `workflow_run_resume` with `{"runId":"…","requestId":"…","expectedSequence":7,"perStep":true}` using the actual paused sequence. Set `perStep=false` to finish automatically. Re-read after a conflict. Keep input replies and approvals separate.
- For early success insert `{"type":"bail","id":"enough","predicate":{"op":"truthy","value":{"path":"inputData.ready"}}}` in the graph. Its input must satisfy the workflow output schema on exit. Use `tripwire` with a predicate describing the unsafe case to stop with terminal status `tripwire`. Optional fields are `reason`, `processorId`, `retry` (a boolean hint) and `metadata`. Report the returned `tripwire.reason` and inspect the cause before considering another run. Both pass the input through on a false predicate.
- For nested `workflow_run_fork` use the root `sourceRunId` and its pinned `revision`, plus `childRunId` from the suspension or call. Obtain `targetPath` and `checkpointId` from that child's steps. Inspect `nested` and the root preview. Use the combined `previewHash` to confirm. A supplied `overrides.resumeData` answers only the selected input in the new run. Check unresolved sibling effects before retrying an incompatible preview.
- To compare versions use `workflow_get` with `view=compare`, `workflowId`, `revision` and `otherRevision`. Inspect `comparison.changedPaths` and `comparison.changedDependencies`. To clone, send `workflow_create` with `formatVersion=1`, a fresh `requestId` and `cloneFrom` containing `workflowId` and `revision`. For transfer use `workflow_get` with `view=export`. Review authored literals and code before sharing. Validate the returned `formatVersion` and `bundle` with `workflow_validate` at the destination and resolve issues before `workflow_create`. Reconfigure schedules separately.
