---
name: workflows
slug: workflows
owner: pioneer
description: "Use for Pioneer workflow definitions, revisions and runs, or when a saved process needs explicit data handoffs between steps. Covers validation, editing, starting, observing, pausing, resuming, cancelling and retrieving results."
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
- In CLI and ACP, use the matching callable names in the current MCP catalog. The exported guides are `pioneer-system-workflows`, `pioneer-system-tasks` and `pioneer-system-subagents`. Resolve references from the loaded skill folder. No `request_tools` call is needed.
- Use only available operations and authorized inputs. A skill grants no permissions. If the user asks for an unsupported feature, explain the limitation before offering a different process.

## Choose who runs each step

Describe the specialization freely in `agentId`, for example `ui-planner` or `test-planner`. This label grants no access. Set `launch` on that step to choose an identity, provider or CLI runtime, model and reasoning effort. Omit `launch` to inherit from the turn starting the run. Inherited steps need no catalog lookup.

For an explicit choice, call `workflow_start_options` for admitted identities and compatible profiles. Call `workflow_identity_models_list` with the chosen `identityId` for provider IDs, models and reasoning options. Both tools are in the workflow domain. Use the exact returned IDs and follow [Tool contracts](references/tool-schemas.md#step-launch) for the JSON. If the requested combination is unavailable, tell the user which step is affected before substituting anything. Preserve existing selections when editing other steps.

## Save or run

Each agent step starts without the parent conversation, its summary or its attachments. Put the user's relevant requirements in the workflow input and pass each step the instructions and data it needs. Use a `mapping` or a branch's `inputMapping` to select earlier results. Launch settings, tools and permissions follow the usual Task rules.

1. For an existing process, use `workflow_get` or find it with `workflow_list`. To locate runs, pass `workflowId` to `workflow_list`. Reuse the requested definition when only the input changes.
2. For new work, consult `workflow_catalog` for step types, example specializations and schemas. Use `kind=example` for a complete request and `kind=schema` for the definition schema. Read [Tool contracts](references/tool-schemas.md) when constructing mappings or editing a graph.
3. Submit one complete JSON definition. Use `workflow_validate` to check a draft and its optional input without saving or starting anything. Resolve issues at the reported field paths.
4. Use `workflow_create` without `start` to save only. Include `start.inputData` to save and run together when execution is requested. This already starts a run. For a saved definition, call `workflow_run` with the chosen revision and new input.
5. For an edit, read the current definition, preserve unchanged fields and step IDs, then publish the complete document with `workflow_update` and `expectedRevision`. Existing runs keep their original revisions.

Give each mutation a fresh `requestId`. If a response is lost, repeat the identical request with the same ID. Confirm creation from `workflowId` and execution from `runId`. Report what was actually saved or started.

## Independent work

Choose `parallel` when independent work belongs to the same process and the next step needs every result. For example, one block can compare three designs. An analyst can then choose one, and a second block can assess its cost and usability. Keep changes to the same files in order unless the jobs are isolated. For a one-off opinion use a subagent. For a standalone background job use a Task.

Give every step a unique ID. Each branch starts with the same JSON value. Add an `inputMapping` to a branch that needs a different view. Read sibling results only after the block, by ID. All branches must succeed. Use ordinary `mapping` steps alone when no model is needed. See [branch examples](references/tool-schemas.md#parallel-steps).

## Follow one run

When the user wants the result, call `workflow_run_wait` once with just `{"runId":"…"}` as soon as you have an active run ID. The default `completion` mode waits through intermediate steps until the run succeeds, fails, times out, is cancelled, pauses or becomes blocked. No preliminary status call or polling loop is needed. On success, read `workflow_run_result` for the full value. For a background launch, return the confirmed run ID and status without waiting.

Use `workflow_run_get` for an on-demand status check or `view=steps` for checkpoints and errors. Only when you need to act on intermediate changes, call `workflow_run_wait` with `mode=progress` and `afterSequence` from the last snapshot. Omit `timeoutMs` unless a specific observation window is needed. If `waitTimedOut` is true, the run is still active. Continue observing the same `runId` if needed.

Use `workflow_run_pause` to hold the next step. Already accepted Tasks can finish. Use `workflow_run_resume` on a paused run. Use `workflow_run_cancel` to cancel all active branches and verify the resulting status. External effects already performed remain in place. Read [Troubleshooting](references/troubleshooting.md) for conflicts, blocked runs, unavailable results and recovery.
