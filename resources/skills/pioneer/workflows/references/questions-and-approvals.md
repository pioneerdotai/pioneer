# Human input

## Questions and approvals

For a decision during execution, use an `input` step. Write the question and its short description in the user's language. Choose `textarea` for an explanation, `input` for one line or an enum for a choice. Put independent questions in parallel branches. Pioneer groups open questions from the same run. Use `secrets_request` for credentials.

Request `workflow_catalog` with `{"kind":"example","query":"input"}` for the complete graph. The output of each question is its typed answer. A parallel block returns the answers by step ID.

```json
{"type":"input","id":"notes","question":"What should I check?","description":"Include any special cases.","control":"textarea","resumeSchema":{"type":"string","minLength":1}}
```

Use `resumeSchema.enum` for a list of choices. Omit the schema for a string. For an explicit deadline, supply `expiresAt` in Unix milliseconds. A data reply uses `{"runId":"…","requestId":"…","suspensionId":"…","resumeData":"…"}`. An input step may set `resumeLabel`. You can replace `suspensionId` with a unique pending `resumeLabel` when answering data questions. If several branches or items match, use the exact suspension ID. A plain operator resume takes `runId` and `requestId`. Include `expectedSequence` for a per-step pause. Replies received during an operator pause are recorded until the pause ends.

## Approval cards

When the run is `suspended`, inspect `suspensions`. Let the user answer in the existing card. If the user already gave a data answer, send that answer with `workflow_run_resume`, the exact `suspensionId` or a unique pending `resumeLabel`, and schema-valid `resumeData`. Never infer authorization from a data answer. Only the human can approve an action in the card. Use `apply_patch` to request a reviewed change and wait for its result before reporting success.

A `declined` run ended by user decision. Use `workflow_run_get` with `view=steps` to identify the declined request. Report the decision without retrying the action. Check the other branches before summarizing their outcomes.

Pass `{"patch":"…"}` as the input to a tool step such as the one below. Check the current tool contract first. Pioneer always requires a human decision for `apply_patch`. Other tools can request approval by including the same `approval` object. Only the displayed version is approved. A declined or expired decision ends that branch. A changed patch or base requires fresh review. If the outcome is unknown, inspect patch history before deciding what to do next.

```json
{"type":"tool","id":"apply","toolId":"apply_patch","approval":{"question":"Apply the reviewed theme change?","description":"Check the exact edits below."}}
```

Input steps may include public `suspendData` and an optional `suspendSchema` checked on save. The payload appears in the suspension. Keep secrets out. Only `resumeSchema` governs the answer.
