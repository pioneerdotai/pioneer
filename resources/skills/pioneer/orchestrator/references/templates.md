# Assignment and Coordinator Templates

Resolve these from the actual user assignment. Use current system Tasks/Subagents/Threads skills for operations; these are instruction templates, not tool payloads.

## Worker assignment

At creation, set `maxRevisionRounds:null` on each reviewed worker unless the
user requested a finite cap. This is a task option, outside the assignment
text.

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

## Monitor instructions

```text
Coordinate this user goal: ...
Required outcome and stopping point: ...
User restrictions and publication boundary: ...
Assignments, ownership, dependencies, and working locations: ...
Work register location and confirmed worker task IDs: ...
Saved worker events, optional schedule and timezone, and delivery destination: ...
Full audit prompt: <available skill reference or full prompt>
Tools and capabilities needed in future runs: ...

Use the live Tasks/Subagents tools and current capsule permissions. Continue
monitoring until the agreed stopping point. Read the
work register and current user amendments. For a task event run, reconcile the
exact worker task and run in the event first. For review_required, read all
pages of task_result for the event's candidateId. Confirm that it is still
pending before accepting or requesting revision. For terminal events, record
the outcome and its impact on the goal or dependent work. On timer runs,
inspect outstanding workers in the register. Use configured task delivery
for reports.

Audit the complete candidate and accumulated artifacts using the audit prompt.
Accept a sound assignment when ready. Return confirmed defects to the original
worker through task_revise and confirm admission. Audit each replacement
candidate independently. Follow current allowed actions and user restrictions. Reconcile uncertain decisions before retrying.

Start dependent work only when its prerequisites and write ownership allow it.
Save new confirmed task IDs and update the same monitor's source list, keeping
its event filter and any unchanged nested schedule. Record candidate IDs,
artifact versions, decisions and pending work before ending each run.

Review integration and the whole goal when the required assignments are ready.
At the agreed stopping point, verify the monitor pause or finish and deliver
the integrated outcome with evidence and material limits.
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
