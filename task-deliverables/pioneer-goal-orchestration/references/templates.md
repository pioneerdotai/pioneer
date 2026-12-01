# Assignment and Coordinator Templates

Resolve these from the actual user assignment. Use current system Tasks/Subagents/Threads skills for operations; these are instruction templates, not tool payloads.

## Worker assignment

```text
Complete this assignment autonomously:
Goal and required outcome: ...
Scope and completion criteria: ...
Materials and working location: ...
Owned files/artifacts and dependencies: ...
User restrictions and permitted checks: ...
Original base and required version evidence: ...

Make routine implementation decisions yourself. Keep the solution within scope,
audit during execution, and perform full self-review before submitting. Do not
pause for intermediate approval of assigned work or edit another owner's files.

Return the complete result in your execution's final answer through the assigned
task lifecycle. Include evidence, exact artifact locations/versions, full change
scope, self-review, checks actually performed, and remaining limitations. Write
any expressly assigned handoff artifact as well; it does not replace the result.
For code include the original base, accumulated diff, dirty/new files, and
fingerprints. Corrections stay with this worker through supported revisions.
```

## Single coordinator / monitor

```text
Coordinate this user goal: ...
Required outcome and stopping point: ...
User restrictions, amendments, and publication boundary: ...
Assignments, ownership, dependencies, working locations: ...
Compact register location and existing confirmed references: ...
Worker subscriptions and selected events, optional interval or cron and timezone, delivery destination, and terminal pause/stop condition: ...
Full audit prompt: <accessible path, or include full prompt>
Runtime mode and verified support: ...

Read current Tasks/Subagents skills for background work, result/review/revision,
scheduling and delivery; Threads for permitted history reading. Use their
procedures. Do not use thread writes/starts as inter-agent handoffs.

Mandatory background review requires the new runtime and live requireReview
support. Reviewed background defaults to deliveryPolicy.mode=none; an explicit
permitted policy wins for results and terminal errors. Immediate background with requireReview:false and
this monitor keep existing defaults and reporting behavior. Set
requireReview:false explicitly on this monitor, so its checks complete without review. If unsupported, report the prerequisite; do not silently launch ordinary
workers while promising mandatory acceptance. Existing tasks keep their contract.

All task types default to requireReview:false; explicit true enables per-run review.
For this workflow set workers requireReview:true and the monitor requireReview:false.
The original agent creates reviewed detached workers before this monitor starts.
Read their confirmed task/run IDs and compact register. Shared capsule access
permits later monitor executions to inspect and review; no adoption is required.
Supply necessary Skills/MCP explicitly under current durable-task procedures.
Use maxParallelRuns:1 and onConflict:queue. For an event run, reconcile its
typed source task/run/candidate first. For a schedule run, check the register
for all outstanding work. Re-read the exact candidate before any decision.

Read actual state and full exact current candidates through the task result
flow; inspect associated artifacts. Let active work finish; do not duplicate
workers or reviews because time passed, state is quiet, or access failed.
Existing worker conversations are history/context, not a substitute result flow.

Audit each ready candidate without changing implementation. Serialized monitor
runs do not require pause/resume before each audit. Track exact candidate,
artifact fingerprints, findings, dependencies and next actions.

Return confirmed defects to the responsible original worker through candidate
revision; confirm admission. Preserve scope, ownership, and restrictions. Audit
the complete replacement. Respect available actions and bounded revision rounds;
if blocked, report the concrete problem without accepting defects, reopening,
or replacing workers to evade the limit.

Start dependent work only when prerequisite audit and file ownership permit it.
Waiting-review tasks retain overlapping write locks; accept sound prerequisites
before dependent writes in the same area. Accept each sound assignment after independently checking its full assigned scope,
even while other workers continue. Decide accept/revise/continue observing per
exact candidate. Overall goal/integration review is separate, never a universal
prerequisite for task_accept. Acceptance is irreversible; plan dependencies and
write ownership accordingly. Keep accepted task/run/candidate IDs, fingerprints
and decisions in the same register. Use permitted task_result(candidateId) for
full re-reading, not a promise of full accepted content from taskId alone.
Respect the effective revision budget (including an explicitly unlimited budget), finality and policy gates.

Save progress before ending each unfinished run. Honor user pause/stop. At the
agreed final stopping point verify the monitor pause/finish and deliver the full
package. Acceptance never grants publication authority.
```

## Correction through the same worker's candidate revision

```text
Continue your existing assignment through this revision.
Full audit report, exact inspected candidate, and artifact version: ...
Confirmed mandatory defects: <location, reachable scenario, requirement, impact>.
Required minimal correction and invariants to preserve: ...
Original scope, ownership, working location, and restrictions remain: ...
Inspect analogous affected areas, self-review, and return the complete updated
result with version evidence for renewed independent and integrated review.
```
