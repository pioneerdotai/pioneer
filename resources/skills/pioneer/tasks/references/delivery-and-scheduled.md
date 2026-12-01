# Delivery And Scheduled Tasks

Use this reference when creating future work, recurring tasks, interval tasks, cron tasks, or changing where task results appear.

## Contents

- Product Meaning
- Delivery Modes
- Choosing Summary Vs Full Result
- Schedule Changes And Extra Runs
- Pausing And Resuming Schedules
- Scheduled Task Instructions
- No-Op Runs
- Permanently Stopping Scheduled Work
- Updating Delivery
- Existing Results Are Not Retroactive
- Confirmation Message

## Product Meaning

Task result production and task result delivery are separate.

The task run can finish successfully, create a result candidate, and store a result snapshot. That does not mean the main thread gets an assistant message. Delivery decides the user-facing surface.

Use this mental model:

- **Task state** is the durable source of truth for what ran and what result was produced.
- **Thread delivery** turns the result into a chat message.
- **Notification delivery** alerts the user but may not create durable chat history.
- **Webhook delivery** sends the result outside Pioneer.

## Delivery Modes

### thread + origin_thread

Use when the user says:

```text
Send the answer back here.
Post the report in this conversation.
Every morning, check this and tell me here.
```

`origin_thread` targets the visible thread where the work originated. It is the default for scheduled tasks and inbound webhook tasks created from a thread. A webhook trigger waits without an active agent between requests; each completed request run uses the ordinary delivery policy.

```json
{
  "deliveryPolicy": {
    "mode": "thread",
    "threadTarget": "origin_thread",
    "includeResult": true,
    "format": "full_result"
  }
}
```

### thread

Use `exact_thread` when you know the exact target thread id or are updating an existing task to point to a specific thread.

```json
{
  "deliveryPolicy": {
    "mode": "thread",
    "threadTarget": "exact_thread",
    "threadId": "THREAD_ID",
    "includeResult": true,
    "format": "full_result"
  }
}
```

This is explicit and good for "change this task so answers come to this thread."

### user_notification

Use for lightweight alerts where the user does not need a durable chat message.

Examples:

```text
Notify me if the build breaks.
Ping me when the export is done.
Alert me if there is a new incident.
```

Avoid `user_notification` when the user asks for a report, answer, summary, or "send it here." A notification may be transient or displayed in a different UI surface.

### webhook

Use when the result belongs in an external system.

### none

Use for background state, task chains, or internal bookkeeping where no user-facing delivery is needed. This is the default for `background:true` plus `requireReview:true` when deliveryPolicy is omitted; an explicit permitted policy overrides it. Results and terminal errors follow the selected policy. Task status/history and result reading remain available. Background without review (requireReview:false by default) and scheduled tasks keep their existing delivery defaults.

## Choosing Summary Vs Full Result

Use `includeResult:true` when the user expects text in the delivery.

Use `format:"full_result"` when markdown structure, sections, citations, or artifacts matter.

Use `format:"summary"` for compact notifications, dashboards, or routine status where a short preview is enough.

If `includeResult:false`, the delivered thread message may only say that the task completed. Do not use it for "send me the answer."

## Schedule Changes And Extra Runs

`task_run_now` requests an additional run using the saved task configuration,
without changing recurrence or the next planned fire. Current work continues;
normal concurrency and admission limits apply. It cannot resume paused or blocked
work, reopen terminal tasks, or override a finish request.

`task_reschedule` replaces the trigger. For a monitor that uses worker
events and a schedule, read its current trigger with `task_get` and submit
the full dependency trigger with the same source IDs and events and the new
`policy.schedule`. Submitting a plain cron or interval replaces the subscription.
Use `task_update` to change the trigger together with other task fields.
Replacing an interval/cron trigger with `immediate` or `scheduled_at`
removes recurrence. For an early first check followed by
recurring checks, save an interval/cron trigger and request the extra run with
`task_run_now`. Future-run instructions alone cannot establish recurrence.
When copying an existing monitor, inspect its configuration and explicitly
preserve the settings the user wants to retain.

See [tool-schemas.md](tool-schemas.md#task_run_now) for arguments, admission
confirmation and retry identity.

## Pausing And Resuming Schedules

Pause stops future schedule firings and leaves current runs running. It does not
cancel queued work or prohibit later rescheduling. An exhausted one-shot already
has no future firings; it need not acquire the literal trigger status `paused`.
See [the pause response](tool-schemas.md#task_pause-and-task_resume) to interpret
`scheduleOutcome`.

Pause applies to both the event and timer paths of a subscribed monitor and
leaves already started runs running. Resume preserves the subscription and any
nested schedule. Eligible pending events can dispatch after resume. After either
operation, confirm the trigger status and source filters in the response or
`task_get`. Check the next fire time only when a time trigger is configured.

## Scheduled Task Instructions

Scheduled tasks run in the future. They may not have the creation-time chat context, exact tool list, skills, MCP servers, or current web state.

Good scheduled instructions:

- say what to do step by step;
- include the target URLs, repos, paths, ids, dates, and timezones;
- say how to choose tools by capability;
- define no-op behavior;
- define failure behavior;
- define output language and format;
- avoid relying on hidden parent reasoning.

Bad scheduled instructions:

```text
Do the same as above every day.
Use the tool I just used.
Keep track of it and continue.
Send it to me.
```

For ordinary remembered facts, use the normal read/write flow in
`system:pioneer/memory`. Merely using a name, preference or project decision in
a scheduled run does not require baseline setup or move the fact into task scope.

If later runs resume from and advance a saved baseline, read
`system:pioneer/memory` and its `references/workflows-and-examples.md`, section
**Continuing Work From A Saved Baseline**, through the available skill-reading tools. It
contains the shared workflow and a concrete repeated-review instruction example.
Do not invent a separate memory contract for scheduled tasks.

Put the chosen address (`scope + namespace + key`), the meaning of its value,
first-use policy, update milestone, and read/write failure behavior into the
task's self-contained instructions. Check the future execution's authority, not
only the creator's. A static creation-time default must not overwrite a saved
value or silently replace an unavailable record.

When configuring or changing this workflow, verify continuity at the next normal
execution or an authorized read-only check, following the memory guide. Do not
force another run with side effects just to validate the instructions. Keep
memory persistence, result production and delivery as separate claims: a run
returning a report cannot yet confirm delivery of that report.

## No-Op Runs

Decide whether no-op runs should be visible.

For monitors, users often want:

- no chat message when nothing changed;
- a chat message only when something important happened;
- optional task state showing that the check ran.

If the system cannot suppress no-op delivery, instruct the task to return a very compact no-op result and choose delivery accordingly. For high-noise recurring checks, prefer notification/dashboard surfaces over thread delivery unless the user explicitly wants every run in the thread.

## Permanently Stopping Scheduled Work

Use `task_pause` when future runs should stop temporarily with the option to resume. Use `task_cancel` when the user wants cancellation under its existing interruption rules. Use `task_finish` when the user asks to stop permanently and let current work finish, or when a stop condition explicitly set by the user has been reached.

A successful recurring check or ordinary run result does not imply finish. Include a permanent stop condition in future-run instructions only if the user requested one.

Finish durably disables future schedule firings and stops queued work that has not started. It allows all already admitted runs, their review and necessary revisions to finish, preserving results and the existing delivery policy. Disabled schedules may be `cancelled` while a normally finished task is `completed`. With no active work, finish does not start an agent or fabricate a result to deliver.

The finish response acknowledges the stop decision; it does not confirm delivery. Check task, run and delivery state independently. Delivery errors stay delivery errors, do not restart the task, and do not keep computation running. Repeating finish does not republish results. The agent should return its normal result and let the configured delivery mechanism publish it rather than posting independently to the destination thread.

After an accepted finish, resume, update and reschedule cannot revive the task or change its delivery policy. Explicit cancel remains available under its existing restrictions if the user needs to interrupt remaining work.

## Updating Delivery

When the user says a result did not appear in the main thread:

1. Inspect the task with `task_get`.
2. Check `deliveryPolicy.mode`.
3. If it is `user_notification`, `webhook`, or `none`, explain that it did not write a chat message.
4. Update future delivery to `thread` with the appropriate `threadTarget`.
5. Verify the updated policy.
6. Tell the user the change applies to future runs.

Example update:

```json
{
  "taskId": "TASK_ID",
  "deliveryPolicy": {
    "mode": "thread",
    "threadTarget": "exact_thread",
    "threadId": "CURRENT_THREAD_ID",
    "includeResult": true,
    "format": "full_result"
  }
}
```

## Existing Results Are Not Retroactive

Changing delivery does not automatically insert old results into the parent thread.

If the user wants a prior run result posted, inspect the run/result snapshot and either:

- summarize it in the current parent answer; or
- create a new explicit delivery/posting action if the tools support it.

Do not imply that `task_update` will rewrite prior turns.

## Confirmation Message

After creating or updating scheduled work, tell the user:

- task title and id;
- schedule and timezone;
- next fire time when available;
- delivery destination;
- whether no-op runs will be visible.

Good confirmation:

```text
Done. The Hermes Agent release monitor now runs daily at 05:00 Europe/Moscow. Future results will be posted to this thread as full Markdown, not just as a user notification. The change applies to the next run; today's earlier run was not retroactively posted.
```
