# Classifiers, context and state

## Classification

Group named questions in one model call. For a dedicated Decision API require `native=true`. Compatible tool-calling models can also classify. Use a `conditional` to route on each answer or refusal.

Use `workflow_catalog` with `kind=example` and `query=classify` for a complete create request. Name the questions in `questions`. Give each a `type` and optional `instructions` string. A criterion description may be null.

| Type | Criteria | Answer under `answers.<name>` |
|---|---|---|
| `choice` | Object of category keys and descriptions | `choice` holds one key |
| `score` | Array of labels starting at level zero | `score` may be fractional |
| `boolean` | Optional object with `true` and/or `false` descriptions | `probability` ranges from 0 to 1 |

An answer may have `type=refusal`. Check the type before reading a value. Other answers remain usable. Choice and score may include `probabilities`. When requesting a score distribution, ask for probabilities over all zero-based levels summing to one. Pioneer calculates the weighted score. Keep related questions together in one classifier. Set thresholds in the graph. The result contains `usage`, which is null when unavailable.

Use `workflow_catalog` with `{"kind":"decisions","provider":"openrouter"}` or another configured provider. Inspect `models[].native`, `nativeProtocol` and `capabilities.questionTypes`. Copy the returned `id` into `model.model`. The gateway selects and pins the protocol. Native models do not need Chat tool support. If the call fails, report the failure without silently switching models.

Select a model with `model: {"provider":"…","model":"…"}` or omit it to use the workspace Decision default, then the compatible initiating model. To reuse questions, save a workflow containing one inline classifier. Retrieve `classifierId` and `revision` through `workflow_catalog` with `kind=classifiers`. Supply those fields in place of `questions` and map the new input locally.

## Context and state

Select just the fields a step needs through `inputMapping`. Agent steps start without the parent chat.

Use `includeState=true` with `workflow_run_get` or `workflow_run_result` to read current committed `state` with full result permission. A step selection still returns the current state of that run. Default views omit state.

`requestContextSchema` and `stateSchema` are optional definition fields. On a run or a trigger, pass `requestContext` and `initialState` alongside `inputData`. Both default to `{}`. Use sources like `{"requestContextPath":"project"}`, `{"systemContextPath":"trigger.kind"}` and `{"statePath":"reviews"}`. The read-only system sections are `workspace`, `conversation`, `workflow`, `run`, `trigger`, `step`, `execution` and `time`. A named nested workflow takes explicit `requestContext` and `initialState` sources.

```json
{"type":"state","id":"record","action":"append","path":"reviews"}
```

A state step applies its input to the target and passes that input on. Use `set` to replace, `merge` for object fields, `append` for one item and `increment` for numbers. Select a value with `inputMapping` when needed. At the join, updates apply in branch declaration order or item index order.

Individual steps can declare `stateSchema` and `requestContextSchema` to check context at entry. For a loop put them on its body. To score an earlier output explicitly map it into a classifier with a score question. The graph summary lists `scorers` with their sources.
