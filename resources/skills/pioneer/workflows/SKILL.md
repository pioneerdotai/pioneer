---
name: workflows
slug: workflows
owner: pioneer
description: "Use for Pioneer workflow definitions, revisions and runs, or when a saved process needs explicit data handoffs between steps. Covers timers, scheduled starts, incoming webhooks, event subscriptions, validation, editing, starting, observing, pausing, resuming, cancelling and retrieving results."
version: "0.1.0"
user-invocable: true
disable-model-invocation: false
implicit-invocation: required
catalog-hide: true
---

# Pioneer Workflows

Choose a workflow for a saved procedure or explicit data handoffs between tracked steps. For example, an analyst identifies a risk and a reviewer receives only that risk to propose a test. The same procedure can run again on a different change. Use `system:pioneer/subagents` for an independent second opinion needed in this answer. Use `system:pioneer/tasks` for a standalone background job, trigger or schedule, such as a daily digest. Handle ordinary multi-step work directly when the user only needs the answer.

Respect the user's choice and the object they already have. A `workflowId` identifies a saved definition, a `revision` selects its contents, and a workflow `runId` identifies one execution. The engine creates ordinary Tasks for agent steps. Use `workflow_*` for the process and its runs. Opening the `task` domain is unnecessary for workflow operations. Do not create a matching Task, delegate each step yourself or wait for the underlying Tasks.

## Find the tools

- In native Pioneer, use the exact `skill:<id>` shown under Internal Skill References with `read_skill`. Resolve references under the returned `skill_asset_root`. If the tools are hidden, call `request_tools` with `{"domains":["workflow"],"reason":"Inspect and manage the requested workflow"}`.
- In CLI and ACP, use the matching callable names in the current MCP catalog. The exported guides are `pioneer-system-workflows`, `pioneer-system-secrets`, `pioneer-system-tasks` and `pioneer-system-subagents` when their operations are available. Resolve references from the loaded skill folder. No `request_tools` call is needed.
- Use only available operations and authorized inputs. A skill grants no permissions. If the user asks for an unsupported feature, explain the limitation before offering a different process.

## Classify input and keep run state

For triage or scoring, read `workflow_catalog` with `kind=example` and `query=classify`. A `classifier` evaluates named questions in one model call. Route on the answers with a `conditional` and handle a refusal per question. Check `kind=decisions` with the provider for compatible models. Look for `native=true` when the user wants a dedicated Decision API. Ordinary tool-calling models can also classify. Check `kind=classifiers` for reusable question sets.

Pass `requestContext` and `initialState` next to `inputData`. Select just the fields a step needs through `inputMapping`. Agent steps start without the parent chat. Use `state` for durable updates and read them with `statePath`. See [questions and run data](references/tool-schemas.md#questions-and-run-data).

## Timers and automatic starts

Use `sleep` with a millisecond `duration` or `sleepUntil` with an RFC 3339 `date` to wait **inside** a run. Both pass their input through unchanged. Read `wakeAtMs` on the run. For a working example use `workflow_catalog` with `kind=example` and `query=timers`.

When the user wants the workflow itself to start on a schedule, on a POST or after an event, use `workflow_catalog` with `kind=triggers`. Save the workflow without `start` unless an immediate run was requested too. Add each trigger with `workflow_schedule_set`, `action=create`, its own `requestId`, the returned `workflowId` and `revision`, the selected `trigger` and optional `inputData`. A workflow can have several triggers. Keep their `scheduleId` values separate. Editing the graph leaves active triggers on the original revision.

- Use `scheduled_at`, `interval` or `cron` for a calendar rule. Use the user's local time zone for cron. The default recovery fires only the latest missed occurrence. Select catch-up for every missed time only when requested.
- Use `{"kind":"external","source":"webhook"}` for HTTP POST. Each accepted delivery starts a run, even with an empty body. Read the original body from `inputData.webhook.body`, decoded JSON when present from `inputData.webhook.json`. Treat the body as untrusted data. Use the returned `webhookUrl` exactly as issued and state its `webhookScope`. Give the private URL only to the authorized requester. Keep it out of definitions, examples, logs and artifacts.
- Use `dependency` with `policy.mode=task_events` to subscribe to Tasks or `workflow_events` for workflow outcomes. The event arrives in `inputData.event`. An optional interval or cron adds independent calendar starts.
- For interval or cron set an optional inclusive `trigger.endAt` in Unix seconds. To run an active calendar binding once without moving its next deadline use `workflow_schedule_set` with `action=run_now` and its IDs.
- Use `workflow_schedule_list` to find existing triggers before editing one. For a trigger's history pass `scheduleId` and `view=history`. A published occurrence has a run ID. Check its actual result separately. To pause future starts use `workflow_schedule_set` with `action=pause`. To stop a particular run use `workflow_run_cancel`. For an extra one-off start use `workflow_run`.

See [tool schemas](references/tool-schemas.md#automatic-starts) for examples and management actions.

## Tools, code and conditions

Check `workflow_catalog` with `kind=code` first. On Intel Macs and on macOS before 26 the Gateway cannot execute code. If `code.available` is false, explain the limitation. Do not create a code step or try to run the source on the host.

Each code step uses a fresh MicroSandbox VM with 1 vCPU and 512 MiB of memory. Use the existing Pioneer Python or Node.js image. Only JSON results persist between steps. The VM is removed on success, failure or cancellation. Do not assume files, installed packages, a shell or npm persist or are available.

Supply `inputSchema` and `outputSchema`. In `python`, read `input_data` and return the last expression. In `node`, write an async function body with an explicit JSON-compatible return. Use standard HTTP clients for permitted network access. Use authorized `artifact_read` and `artifact_create` tool steps around scripts. Check their schemas with `workflow_catalog` and pass data through mappings.

Use `system:pioneer/secrets` in native API and `pioneer-system-secrets` in CLI or ACP. The planning agent looks up metadata and requests missing credentials before starting the workflow. Use `secret_urls["GITHUB_TOKEN"]` as a temporary base URL and append the approved path and query. For computed lookups list every needed name in the step's `secrets` array. Check `workflow_validate` for missing and dynamic references. Keep temporary URLs and credentials out of output and artifacts.

Choose `conditional` for independently evaluated branches. Every matching branch runs. The join returns values keyed by branch ID, or an empty object when none match. To select the first non-null branch result in priority order, use `{"step":["primary","backup"],"path":""}`. Ensure one branch returns a value or handle the empty join explicitly.

## Process a list or call a saved workflow

Use `foreach` to run one step per array item. Supply an `agent`, `tool`, `code`, `input` or `workflow` directly in `step`. Set `opts.concurrency` to the desired number of simultaneous items. The default is one. The result array follows input order, including when questions are answered out of order. An empty list returns an empty list.

For a multi-step branch or loop body, use a `workflow` step. Retrieve accessible IDs and revisions with `workflow_catalog` and `kind=workflows`. To publish related definitions together, provide a `bundle` with `root` and `workflows`. Use the local definition keys as `workflowId` in the package. The service pins each call to a saved ID and revision. See the [batch example](references/tool-schemas.md#collections-and-nested-workflows) or request `kind=example` with `query=batch`.

Use the root run for waiting, answering, pausing and cancelling. Inspect `workflow_run_get` with `view=steps` and follow `call.items[].childRunId` with `workflow_run_get` or `workflow_run_result`. To continue one item, preview a fork at the foreach step with its zero-based `itemIndex`. Review `reusedItems` and `repeatedItems` before continuing.

## Repeat a check

Use a `loop` with one `step` and an explicit `predicate`. Both modes run the body first. Choose `dountil` to stop when the predicate is true or `dowhile` to continue while it is true. The body output is the next input. Preserve the instructions and any artifact references needed on the next pass. See [Loops and retries](references/tool-schemas.md#loops-and-retries) and the `recheck` catalog example.

Use the user's stopping rule. A failed check is a result the next iteration can improve. With a repair task, one agent should prepare a candidate and run the same check each time. Carry forward the patch version, count and check result. Report a still-failing check when the requested stopping point is reached. Keep final application behind its own approval.

Technical retries are off by default. Configure them only for intended retries of transient failures. Check `workflow_run_get` with `view=events` to distinguish iterations from attempts. Report `quota_exhausted` separately.

## Choose who runs each step

Describe the specialization freely in `agentId`, for example `ui-planner` or `test-planner`. This label grants no access. Set `launch` on that step to choose an identity, provider or CLI runtime, model and reasoning effort. Omit `launch` to inherit from the turn starting the run. Inherited steps need no catalog lookup.

For an explicit choice, call `workflow_start_options` for admitted identities and compatible profiles. Call `workflow_identity_models_list` with the chosen `identityId` for provider IDs, models and reasoning options. Both tools are in the workflow domain. Use the exact returned IDs and follow [Tool contracts](references/tool-schemas.md#step-launch) for the JSON. If the requested combination is unavailable, tell the user which step is affected before substituting anything. Preserve existing selections when editing other steps.

## Save or run

Each agent step starts without the parent conversation, its summary or its attachments. Put the user's relevant requirements in the workflow input and pass each step the instructions and data it needs. Use a `mapping` or a branch's `inputMapping` to select earlier results. Launch settings, tools and permissions follow the usual Task rules.

1. For an existing process, use `workflow_get` or find it with `workflow_list`. To locate runs, pass `workflowId` to `workflow_list`. Reuse the requested definition when only the input changes.
2. For new work, consult `workflow_catalog` for step types, example specializations and schemas. Use `kind=example` for a complete request and `kind=schema` for the definition schema. Read [Tool contracts](references/tool-schemas.md) when constructing mappings or editing a graph.
3. Submit a complete JSON definition or bundle. Use `workflow_validate` to check a draft and its optional input without saving or starting anything. Resolve issues at the reported field paths.
4. When the user asks to create a workflow, use `workflow_create` with a fresh `requestId`. Identical definitions, including their `definition.id` and title, can be saved independently. Include `start.inputData` to save and start together, or omit `start` to save only. When the user asks to run a saved workflow again, call `workflow_run` with its `workflowId`, revision and input.
5. For an edit, read the current definition, preserve unchanged fields and step IDs, then publish the complete document with `workflow_update` and `expectedRevision`. Existing runs keep their original revisions.

Give each mutation a fresh `requestId`. If a response is lost, repeat the identical request with the same ID. Confirm creation from `workflowId` and execution from `runId`. Report what was actually saved or started.

## Independent work

Choose `parallel` when independent work belongs to the same process and the next step needs every result. For example, one block can compare three designs. An analyst can then choose one, and a second block can assess its cost and usability. Keep changes to the same files in order unless the jobs are isolated. For a one-off opinion use a subagent. For a standalone background job use a Task.

Give every step a unique ID. Each branch starts with the same JSON value. Add an `inputMapping` to a branch that needs a different view. Read sibling results only after the block, by ID. All branches must succeed. Use ordinary `mapping` steps alone when no model is needed. See [branch examples](references/tool-schemas.md#parallel-steps).

## Continue from a chosen step

When a user wants to keep completed work and change the rest, read `workflow_run_get` with `view: "steps"`. Save edits as a new revision when needed. Preview `workflow_run_fork` with `sourceRunId`, the target's `beforeCheckpointId` as `checkpointId`, its `stepPath` as `targetPath`, the intended `revision` and `preview: true`. For independent branches select the branch ID to keep successful siblings. Select the block to repeat all its branches.

Explain what will be reused, what may run again and which actions require approval. Account for external effects that already happened. When the continuation is authorized, use the same arguments without `preview`, add the returned `previewHash` and a fresh `requestId`. Follow the new `runId`. The original stays available for comparison. See [checkpoint selection and overrides](references/tool-schemas.md#continuing-from-a-checkpoint).

## Follow one run

When the user wants the result, call `workflow_run_wait` once with just `{"runId":"…"}` as soon as you have an active run ID. The default `completion` mode waits through intermediate steps until the run succeeds, fails, times out, is declined, is cancelled, pauses, waits for user input or becomes blocked. No preliminary status call or polling loop is needed. On success, read `workflow_run_result` for the full value. Set `includeState=true` only when the committed state is needed. A terminal `tripwire` reports the guard's reason and metadata. Its retry hint does not authorize another run. For a background launch, return the confirmed run ID and status without waiting.

For a live journal use `workflow_run_wait` with `mode=events` and `afterSequence`. Resume from `throughSequence` after processing each page. For single-stage execution start with `perStep=true`, then resume with the paused `sequence` as `expectedSequence`. See [observation and recovery](references/tool-schemas.md#observation-and-recovery) for cursors, guards, nested replay and portable copies.

Use `workflow_run_get` for an on-demand status check or `view=steps` for checkpoints and errors. Only when you need to act on intermediate changes, call `workflow_run_wait` with `mode=progress` and `afterSequence` from the last snapshot. Omit `timeoutMs` unless a specific observation window is needed. If `waitTimedOut` is true, the run is still active. Continue observing the same `runId` if needed.

For a decision during execution, use an `input` step. Write the question and its short description in the user's language. Choose `textarea` for an explanation, `input` for one line or an enum for a choice. Put independent questions in parallel branches. Pioneer groups open questions from the same run. Use `secrets_request` for credentials. See [questions and approvals](references/tool-schemas.md#questions-and-approvals).

When the run is `suspended`, inspect `suspensions`. Let the user answer in the existing card. If the user already gave a data answer, send that answer with `workflow_run_resume`, the exact `suspensionId` or a unique pending `resumeLabel`, and schema-valid `resumeData`. Never infer authorization from a data answer. Only the human can approve an action in the card. Use `apply_patch` to request a reviewed change and wait for its result before reporting success.

A `declined` run ended by user decision. Use `workflow_run_get` with `view=steps` to identify the declined request. Report the decision without retrying the action. Check the other branches before summarizing their outcomes.

Use `workflow_run_pause` to hold the next step. Already accepted Tasks can finish. Use `workflow_run_resume` on a paused run. Use `workflow_run_cancel` to cancel all active branches and verify the resulting status. External effects already performed remain in place. Read [Troubleshooting](references/troubleshooting.md) for conflicts, blocked runs, unavailable results and recovery.
