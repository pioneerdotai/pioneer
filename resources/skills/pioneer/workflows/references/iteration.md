# Repeating steps

## Collections and nested workflows

Use `foreach` to run one step per array item. Supply an `agent`, `tool`, `code`, `input` or `workflow` directly in `step`. Set `opts.concurrency` to the desired number of simultaneous items. The default is one. The result array follows input order, including when questions are answered out of order. An empty list returns an empty list.

For multi-step bodies, call a saved workflow. Find accessible revisions with `workflow_catalog` and `kind=workflows`. Request the `batch` example for a bundle.

Use the root run for waiting, relaying form answers, pausing and cancelling. Inspect `workflow_run_get` with `view=steps` and follow `call.items[].childRunId` with `workflow_run_get` or `workflow_run_result`. To continue one item, preview a fork at the foreach step with its zero-based `itemIndex`. Review `reusedItems` and `repeatedItems` before continuing.

A single operation can process an array directly. For example, each input is an object with a prompt for the reviewer.

```json
{
  "type": "foreach", "id": "reviews", "opts": { "concurrency": 3 },
  "step": { "type": "agent", "id": "review", "agentId": "reviewer" }
}
```

For several operations per item, request `workflow_catalog` with `{"kind":"example","query":"batch"}`. Use the returned `formatVersion` and `bundle` in `workflow_validate`, with optional `inputData`. A bundle contains a root definition and an array of child definitions in `workflows`. Each definition has its own step IDs. The root in this example calls the local key `label-request` once per number. The result for `[3,1]` is `[{"label":"Request #3"},{"label":"Request #1"}]`.

Supply the same bundle to `workflow_create` with a fresh `requestId` and optional `start`. The receipt lists saved IDs and revisions. For `workflow_update`, provide the root ID and expected revision. A child entry can be a fresh definition or `{"workflowId":"wf_…","expectedRevision":1,"definition":{…}}` to replace an existing child. Each definition, reference and revision must be valid for the entire package to commit. Cycles fail validation. Call an existing workflow with `{"type":"workflow","id":"route","workflowId":"wf_…","revision":2}`. A new call without a revision resolves at publication. When validating an edit include the root `workflowId` and `expectedRevision`. An unchanged call keeps its pin unless you update that child in the bundle or choose another revision. Use the same step form in a branch or as a loop body. Each call consumes its input and returns the child's final result.

The run summary includes `calls` with progress and concurrency. Step views include `call.items` in input order, the zero-based index, child run ID, status and pinned address. Use the child run ID for inspecting the child's steps, journal or result. To rerun a failed item, add `itemIndex` to both the fork preview and the continuation at the outer step ID. A changed body or child version requires a new calculation. An unstarted or unsuccessful sibling also needs execution. Use the original root run ID and the individual suspension ID to relay a form answer. Each timeline message waits for its own human reply.

## Loops and retries

Use a `loop` with one `step` and an explicit `predicate`. Both modes run the body first. Choose `dountil` to stop when the predicate is true or `dowhile` to continue while it is true. The body output is the next input. Preserve the instructions and any artifact references needed on the next pass.

Use the user's stopping rule. A failed check is a result the next iteration can improve. With a repair task, one agent should prepare a candidate and run the same check each time. Carry forward the patch version, count and check result. Report a still-failing check when the requested stopping point is reached. Keep final application behind its own approval.

Technical retries are off by default. Configure them only for intended retries of transient failures. Check `workflow_run_get` with `view=events` to distinguish iterations from attempts. Report `quota_exhausted` separately.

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

A positive integer from a mapping path such as `{"opts":{"concurrency":{"requestContextPath":"width"}}}` can set the batch width. It stays fixed for the open batch.
