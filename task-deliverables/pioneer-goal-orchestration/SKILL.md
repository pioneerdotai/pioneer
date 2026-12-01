---
name: pioneer-goal-orchestration
slug: pioneer-goal-orchestration
owner: pioneer
description: "Manage a user goal through delegated workers, one recurring monitor, independent audits, corrections by the same workers, and acceptance of the integrated outcome. Use when the user asks Pioneer to orchestrate delegated work through completion."
version: "0.4.0"
user-invocable: true
disable-model-invocation: false
implicit-invocation: user-controlled
catalog-hide: false
---

# Pioneer Goal Orchestration

Carry the user's goal through execution, review, corrections, and acceptance. Keep the user-facing conversation as the coordination point and one compact work register as continuity across executions. Use the user's scope, constraints, and stopping point; this skill supplies a reusable method, not a project or additional publication authority.

## Runtime requirement and operating mode

**Mandatory background acceptance requires the capsule-review runtime and current live schema support for `requireReview`. The currently running old runtime must not be assumed to support this feature. Installing this skill does not enable it.** Verify support against current system skills and the live tool catalog before selecting that mode.

For new workers whose completion must wait for coordinator acceptance, use the simple `requireReview: true` option. Immediate background workers also use `background:true`. For this reviewed combination, omitted deliveryPolicy selects `mode:none`; an explicit permitted policy takes precedence. Results, terminal errors, blocked outcomes and exhaustion follow that same policy. None leaves the result in the Task lifecycle and does not suppress Task history/status. Immediate background with requireReview:false and scheduled monitors retain their existing delivery defaults and reporting behavior. No advanced policy, reviewer IDs, or model-authored lineage configuration is needed. The built-in option works when review is enabled even if arbitrary advanced policies are disabled; globally disabled review rejects it. All task types default to requireReview:false, including attached/background, scheduled, interval, cron and webhook. True explicitly enables review for each run result without timeout acceptance. This skill creates workers with requireReview:true and its recurring monitor with requireReview:false. Old tasks, including old explicit-acceptance records, are never retroactively upgraded to mandatory-review lifecycle. Capsule authorization applies equally to old and new tasks.

On an older runtime, use its supported Tasks/Subagents flow for ordinary delegation and audit. Existing visible worker conversations remain valid history and working context; follow their actual execution references and handoffs. Do not claim those tasks gained durable mandatory review. If mandatory background acceptance is required but unavailable, report that concrete prerequisite and leave that launch blocked; never silently substitute unreviewed workers. Do not restart existing work to imitate the new contract.

## Follow current system procedures

Read `pioneer-system-tasks` for durable/background work, scheduling, delivery, and control; read `pioneer-system-subagents` for candidate result, review, and revision procedures and for any current-turn attached delegation. Read `pioneer-system-threads` for permitted history and conversation operations. Native names are `system:pioneer/tasks`, `system:pioneer/subagents`, and `system:pioneer/threads`.

Use their current references for payloads, pagination, authority, and failure recovery. This skill does not define alternative schemas or grant permissions. Tasks return results through their execution/result lifecycle and configured delivery. Do not use thread messaging or thread starts as inter-agent progress, correction, or result handoffs. A visible conversation or launch acknowledgement is not proof of completed work.

## Initial distribution and one monitor

The original agent studies the goal and skill, defines completion, dependencies,
and write ownership, then creates detached workers with `background:true` and
`requireReview:true`. Save the confirmed task/run IDs and compact work register
before the originating turn ends. Create one monitor with `requireReview:false` and
`concurrencyPolicy:{"maxParallelRuns":1,"onConflict":"queue"}`; its later runs read and review those workers through the
shared capsule. It need not create or adopt them. Creator and execution graphs
remain audit history, not exclusive review authority. Current permissions still
apply, and a worker cannot accept itself.

When the live `task_create` and `task_update` schemas support
`trigger.kind=dependency` with `policy.mode=task_events`, subscribe the monitor
to the exact worker task IDs. Select `review_required`, `run_failed`,
`run_blocked`, and `run_cancelled` for reviewed workers. Add
`policy.schedule` for the user's requested periodic checks (interval or cron).
Use a plain interval or cron for explicitly schedule-only monitoring.
Update the subscription as the worker set changes. Use the durable trigger
cause as the first item to reconcile and keep the work register authoritative.
On runtimes with mandatory review and without task event subscriptions, retain
the supported periodic monitor, using the requested schedule or a 20-minute
interval when none was specified, and disclose that fallback.

Give each worker a self-contained [assignment](references/templates.md). Keep
one writer per artifact. The monitor audits independently and returns changes
to the same workers through candidate revision. Record original bases, artifact
versions, candidate IDs, audits, corrections, dependencies, next actions, subscriptions, any schedule,
and delivery destination in one compact register. Use confirmed IDs only.

The monitor needs self-contained instructions, the register and exact worker IDs,
and access to required Skills/MCP. Do not promise creation-time capability
inheritance for scheduled work. Verify available capabilities under current
system procedures; missing required access is a concrete blocker.

Plan acceptance stages around file ownership. With overlapping write locks,
`waiting_review` retains the worker's lock. Audit and finally accept a completed
prerequisite before starting dependent work in that same area. Acceptance is
irreversible; preserve fingerprints and review integration in its own authorized
stage. Accept each independently verified assignment when it is ready, even while other
workers continue. Integration is a separate check, not a universal acceptance
prerequisite. Never bypass locks or promise later revision of accepted work.

## Advance each occurrence

1. Read the register, current user amendments, and actual worker state. Let active workers finish; elapsed time, quiet history, or an existing file does not establish completion or justify replacement. Reconcile uncertain operations before retrying.
2. For reviewed background work, inspect the exact current candidate exposed to the authorized coordinator. Read its complete reviewer-safe content, including all pages, through the current system result procedure. A summary, thread history, or filesystem handoff alone does not replace the task candidate.
3. Audit each ready candidate's complete assigned scope as described below. Decide accept, revise, or continue observing that task; accept sound work without waiting for the other workers or the overall goal. Record its exact task/run/candidate IDs, fingerprints, findings and decision, including accepted stages. Reuse an audit only while its candidate and relevant artifacts remain unchanged.
4. Return confirmed implementation defects to the original responsible worker through the existing candidate revision flow. Preserve its assignment, work ownership, context, and restrictions. Confirm the revision was admitted; an audit report alone does not start correction. Re-audit the complete replacement candidate and accumulated artifacts.
5. Launch ready dependent assignments, or perform integrated review when all required parts are ready. Save the register before ending an unfinished check; deliver progress through configured task delivery.

Use the live revision policy. Explicit `maxRevisionRounds: null` selects
unlimited legitimate revisions when requested. Respect the observed available
actions, effective budget, and blocked reason. If required corrections cannot be submitted, record the concrete blocker and preserve the unresolved result for the coordinator/user. Do not accept defective work, reopen accepted work, spawn replacement workers, or create new runs merely to evade finality or revision limits. Ordinary tasks retain their own current lifecycle limits.

## Serialized independent audit

Use the existing `concurrencyPolicy:{"maxParallelRuns":1,"onConflict":"queue"}` for one monitor. No mandatory pause/resume
cycle is needed for each audit. Honor a user's pause and verify any requested
schedule change. At the agreed final stopping point, pause or finish the monitor
as requested and verify the result.

Perform a read-only independent audit using the full
[audit prompt](references/audit-prompt.md), populated with the exact assignment,
candidate and artifacts. Inspect all accumulated changes from the original base,
including dirty and new files. If the user requires a separate reviewer, use the
supported task lifecycle. Save findings and version evidence; a prior candidate's
audit cannot approve changed content. Return defects through existing revision,
confirm admission, then inspect the complete replacement on the next run.

## Individual acceptance and the overall goal

After independent review of the full assigned scope and exact current candidate, decide and verify acceptance for that task. Other active workers and the overall goal do not impose an acceptance barrier. Check integration and the complete user goal separately, using interfaces, dependencies, remaining candidates and evidence for accepted assignments. Send integration defects to the same workers while their candidates remain revisable. For accepted prerequisite stages, report any concrete finality blocker; do not promise reopening. Confirm that each final decision targets the exact current content inspected. Acceptance is final and offers no generic reopening.

Preserve execution restrictions at every stage. Distinguish test writing, test execution, compilation, formatting, application runs, and measurements. For implementations under an execution prohibition, lifting it requires full independent external acceptance of the entire candidate and the execution authority already granted by the user. Individual task acceptance does not lift that gate. Never equate static acceptance with successful execution or measured performance; perform only checks authorized at that stage. Do not turn neighboring issues or hypotheses into mandatory work.

Retain confirmed candidate IDs for accepted assignments: authorized task_result(candidateId) remains the way to re-read their full content; taskId alone does not promise full accepted content. When the complete outcome satisfies the requested endpoint, deliver the integrated report with evidence and material limits; this final report is separate from each task acceptance. If the endpoint is the user's final audit, present the full package and keep the monitor paused. Task acceptance and audit readiness do not authorize commit, push, PR, merge, deployment, or other publication; follow the user's separate authority for those actions.
