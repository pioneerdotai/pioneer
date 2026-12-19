# Branches and predicates

## Parallel steps

Use `parallel` for independent work that must all succeed. Serialize writes to the same files unless isolated. Map inputs per branch and read sibling outputs only after the join.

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

## Conditions and early exits

Choose `conditional` for independently evaluated branches. Every matching branch runs. The join returns values keyed by branch ID, or an empty object when none match. To select the first non-null branch result in priority order, use `{"step":["primary","backup"],"path":""}`. Ensure one branch returns a value or handle the empty join explicitly.

Use `{"step":["preferred","other"],"path":"value"}` to choose the first non-null output in the given order. A false, zero or empty output still wins. The path applies after selection. Missing fields or no eligible results cause a mapping error. Templates use `${inputData.field}`. A null value becomes empty text.

For a `conditional` block, pair each entry in `steps` with the predicate at the same index in `predicates`. For example, `{"op":"gt","left":{"path":"inputData.paths.length"},"right":{"literal":0}}` selects a branch when the current object has a nonempty paths array. On a bare array use `inputData.length`. Each selected branch may have its own `inputMapping`. Check for a branch ID before reading its output in a later script.

- Use `left` and `right` for `eq`, `ne`, `gt`, `gte`, `lt` and `lte`. An operand is a `path` or a scalar `literal`.
- Use a `path` for `exists` and `notExists`. Paths start with `initData`, `inputData` or `stepResults.<id>`.
- Use a `value` operand for `truthy` and `falsy`. For `in` or `notIn`, add a `set` of scalar values.
- Combine predicates with `and` or `or` and an `args` array. Supply one `arg` for `not`.

For early success insert `{"type":"bail","id":"enough","predicate":{"op":"truthy","value":{"path":"inputData.ready"}}}` in the graph. An optional `output` source such as `{"statePath":"cached"}` selects the result on a match. Otherwise the default exit value is the input. The exit value must satisfy the workflow output schema. Use `tripwire` with a predicate describing the unsafe case to stop with terminal status `tripwire`. Optional fields are `reason`, `processorId`, `retry` (a boolean hint) and `metadata`. Report the returned `tripwire.reason` and inspect the cause before considering another run. Both pass the input through on a false predicate.

For `sleep.duration` (milliseconds) or `sleepUntil.date` (RFC 3339) use a literal or a mapping reference such as `{"requestContextPath":"delayMs"}`. Recovery preserves the resolved deadline.
