---
name: orchestrator
slug: orchestrator
owner: pioneer
description: "Orchestrate a user goal through delegated workers, an event-driven review monitor, independent audits, revisions, and integrated delivery. Use when the user asks Pioneer to coordinate delegated work through completion."
version: "0.4.0"
user-invocable: true
disable-model-invocation: false
---

# Pioneer Orchestrator

Define the outcome, stopping point, dependencies, and write ownership. Keep one
work register with confirmed task/run/candidate IDs, restrictions, decisions,
artifact versions, and next actions. Keep the initiating conversation as the
user-facing coordination point.

Use `system:pioneer/tasks` to configure durable workers, the monitor, and delivery.
Use `system:pioneer/subagents` for exact result reads, review decisions, and
revisions. Use `system:pioneer/threads` for permitted history access. Follow the
live tool schemas and the current capsule permissions.

## Set up workers and one monitor

1. Give each worker a self-contained [assignment](references/templates.md).
   For durable review, create the worker with `background:true`,
   `requireReview:true`, and `maxRevisionRounds:null`. Explicit `null` gives
   the worker unlimited revision rounds even when the site has a finite
   default. Use a finite cap only when the user asks for one. Keep one writer
   per artifact. Save each confirmed worker task ID before creating or
   updating the monitor.
2. Create one durable monitor with `requireReview:false` and
   `concurrencyPolicy:{"maxParallelRuns":1,"onConflict":"queue"}`. When the
   live schema supports `trigger.kind=dependency` with
   `policy.mode=task_events`, subscribe it to the worker task IDs. Select
   `review_required`, `run_failed`, `run_blocked`, and `run_cancelled` for
   reviewed workers. Add `run_succeeded` for workers that complete automatically.
   Keep the monitor active until the agreed stopping point. The concurrency
   policy serializes monitor runs.
3. Add `policy.schedule` if the user requests periodic checks alongside events.
   Use an ordinary interval or cron for explicitly schedule-only monitoring.
   Update the same monitor as the worker set changes. Read the saved trigger
   and provide the full replacement, preserving any unchanged nested schedule.
4. Give future runs the [monitor instructions](references/templates.md#monitor-instructions),
   the register location, access to the relevant artifacts, and the task tools
   needed for inspection and decisions. Use the complete
   [audit prompt](references/audit-prompt.md) from the skill package. If the
   package will be unavailable in the monitor run, include the prompt in the
   assignment. Configure delivery to the intended destination.

With mandatory review but without task-event support, use a periodic monitor
and disclose the fallback. Use the requested schedule or a 20-minute interval
if none was specified. If the runtime cannot provide required durable review,
report that prerequisite before launching workers under that contract.

## Process a monitor run

- For an event run, reconcile the supplied worker `taskId`, `runId`, and
  `event` first. On `review_required`, read all pages of that exact
  `candidateId` through `task_result` and confirm it is still pending before
  making a decision. A replacement gets its own event. For a terminal event,
  reconcile the exact run and report the impact on the goal or its dependencies.
- For a timer run, reconcile outstanding workers from the register. A subscribed
  monitor may also pick up an eligible result recorded before registration.
- Audit the full assigned scope of each ready candidate against its original
  base, including accumulated, dirty, and new files where relevant. Match the
  artifacts and fingerprints to the candidate. A changed candidate needs a new
  audit of its complete scope.
- Accept sound assignments when ready, even while other workers continue.
  Return confirmed defects to the original worker through `task_revise`.
  Preserve ownership and restrictions, verify admission, and audit the
  replacement. Check the current allowed actions and revision budget.
- Start dependent work when prerequisites are verified and write ownership
  allows it. A worker awaiting review can still hold its write lock. Register
  newly started workers in the same monitor's subscription.

The register is the checkpoint between runs. Record exact decisions and
reconcile uncertain mutations before retrying. Use the task lifecycle for all
result and correction handoffs. A timeout, quiet history, or denied access
does not justify duplicate workers or decisions.

## Finish the goal

Review integration and the whole user goal in addition to the individual
assignments. Acceptance is final. Retain the accepted candidate IDs so an
authorized reviewer can re-read the exact results. If a necessary correction
is blocked by finality, permissions, or the effective revision budget, report
the blocker and its impact.

Carry the user's execution and publication restrictions through every phase.
Keep static review evidence distinct from execution evidence. Verify the
monitor's pause or finish at the agreed stopping point, then deliver the
integrated result and any material limits through the configured destination.
