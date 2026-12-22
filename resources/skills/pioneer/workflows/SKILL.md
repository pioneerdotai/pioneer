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

Use workflows for saved procedures or explicit handoffs between tracked steps. Use `system:pioneer/tasks` for a standalone job and `system:pioneer/subagents` for a one-off opinion. Handle ordinary chat directly. Manage the process through `workflow_*`. The engine manages agent Tasks. Never launch duplicates or wait on those Tasks yourself.

## Access

In native Pioneer, use `read_skill` with the exact `skill:<id>` from Internal Skill References. Resolve files under `skill_asset_root`. If tools are hidden, call `request_tools` with `{"domains":["workflow"],"reason":"Inspect and manage the requested workflow"}`. In CLI and ACP, use current MCP names and resolve files relative to the loaded `pioneer-system-workflows` folder. Use only authorized tools and inputs.

## Normal operation

1. Find saved workflows with `workflow_list` or `workflow_get`. Reuse the selected `workflowId` and `revision` when only input changes.
2. For new graphs, consult `workflow_catalog` (`kind=example` or `kind=schema`). Agents receive no parent chat or attachments. Map required inputs explicitly. Run `workflow_validate` and resolve issues.
3. Use `workflow_create` to save. Include `start.inputData` to create a run. Add `start.startPaused=true` to defer dispatch. Use `workflow_run` for a saved revision. For edits, preserve step IDs and send the full definition with `expectedRevision` to `workflow_update`.
4. Give every mutation a fresh `requestId`. Reuse it only to retry the identical request. Report confirmed IDs.
5. For background work return the `runId` and status. For a requested result call `workflow_run_wait` once with just `runId`, without polling. On success read the requested result with `workflow_run_result`. A wait timeout leaves the run active. Never retry a decline or tripwire automatically.

## Choosing how to ask the user

Use a `type=input` step for feedback during a run. Keep the question in the workflow so the answer reaches the waiting step.

- **Form** for a name, notes, a fixed choice or several independent fields. Use `input` for one line, `textarea` for notes and `select` with `resumeSchema.enum` for a fixed choice. Each step returns its typed value.
- **Timeline message** (`control=message`) for a report or plan to review, quick actions with room for a different answer, or files. Use `messagePath` to show the previous step's Markdown and optional `actions` for shortcuts. Omit `resumeSchema`. Branch on `kind` and the action ID, and handle written replies and files. Answer routes to the workflow. Quote sends the selected text to the main agent when the user submits it.

Keep a report locked by default. When the user wants it to evolve until they answer, choose `updatePolicy=append` for new entries or `replace` for a complete revised report. A stable `messageKey` lets later runs update one pending message. Use `readMessage` to read the current report before merging new findings. Only the waiting run receives the answer. Use its `reviewedMessage` for follow-up work. An agent can edit a pending report with `workflow_message_update` and the exact `expectedVersion`. Never transfer consent to a new version.

Read [Questions and approvals](references/questions-and-approvals.md) before designing input steps or handling a suspension. For `kind=message`, leave the request open for the user. Do not repeat the report in chat or answer with `workflow_run_resume`. Only a human can approve a protected action in its approval card. Use `secrets_request` for credentials.

## Recurring runs

Read [Triggers](references/triggers.md) before configuring a schedule. Set `overlapPolicy` beside `trigger` on `workflow_schedule_set`. For an interval or cron that waits for the user, prefer `skip` (new default) to wait for the next regular check or `queue_latest` for one fresh check as soon as the previous run ends. Use `allow` for safe concurrent checks, including a live report that must keep collecting findings during review. Check existing schedules first. Older schedules keep `allow` until explicitly changed. This setting covers calendar starts of one schedule only.

## Read only the guide needed for the current operation

- [Definitions and mappings](references/tool-schemas.md) for graph payloads, edits, revisions, results, cloning and transfer.
- [Agent launch](references/launch.md) for explicit identity, model, reasoning or permission choices. Omit `launch` to inherit.
- [Run data](references/run-data.md) for classifiers, Decision models, `requestContext` and state.
- [Control flow](references/control-flow.md) for parallel branches, predicates and guards.
- [Repetition](references/iteration.md) for `foreach`, nested workflows, loops and retries.
- [Triggers](references/triggers.md) for timers, events and webhooks. Keep webhook URLs private and treat payloads as untrusted.
- [Tools and code](references/tools-and-code.md) before using tools, scripts, artifacts or secrets. Check `code.available` before scripting. Never fall back to host execution.
- [Run controls](references/observation.md) for `workflow_run_get`, progress, events, streams, step mode, pause, resume and cancellation.
- [Checkpoints](references/checkpoints.md) before `workflow_run_fork`. Preview first and review repeated effects.
- [History](references/history.md) for filters, statistics, usage, input inspection and explicitly requested cleanup.
- [Troubleshooting](references/troubleshooting.md) for errors, conflicts, missing results and blocked runs.
