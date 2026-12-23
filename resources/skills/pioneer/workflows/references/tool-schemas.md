# Definitions and revisions

Use the live tool schemas and `workflow_catalog` in the current turn. The catalog's `example` is a complete create request. Replace its sample request ID and adapt its instructions and inputs. Remove `start` when saving for later.

## Authoring

Each agent step starts without the parent conversation, its summary or its attachments. Put the user's relevant requirements in the workflow input and pass each step the instructions and data it needs. Use a `mapping` or a branch's `inputMapping` to select earlier results. Launch settings, tools and permissions follow the usual Task rules.

Pass `formatVersion` and exactly one of `definition` (an object) or `definitionRef` (an immutable `artifactId` and `versionId` pair). A local path cannot replace the artifact reference. Validation accepts `inputData`, `requestContext` and `initialState` at the top level. For creation put them in `start` with `inputData`. Omit `start` to save without running.

Definitions and individual steps accept optional JSON object `metadata`. Keep it descriptive and free of secrets. Inspect `plan.stepOutputs` and `plan.finalOutput` on successful validation. For invalid drafts use the paths and suggestions in `issues`.

The definition has a stable `id`, optional `description`, `inputSchema`, `outputSchema` and ordered `graph`. Use a distinct `id` on every node. Use JSON Schema for objects, arrays, scalars or null. Declare required fields and extra property rules as needed. A graph needs at least one step and may contain only mappings. Mappings can read the workflow input, earlier results, context and state.

- An `input` step can collect a typed form field or show a Markdown report with `control=message`. See [Questions and approvals](questions-and-approvals.md) for examples and the two output shapes.
- An `agent` accepts structured JSON or `{"prompt":"…"}`. Set `inputSchema` when the input must have a specific shape. Use any specialization in `agentId`. Catalog entries are examples. Its default output is `{"text":"…"}`. Declare `outputSchema` when later steps need named fields. Task permissions, tools and approvals apply inside the agent.
- A `mapping` builds an object without a model call. Use `mapConfig` to select fields, preserve JSON types or interpolate a string once. Use `source` instead of `mapConfig` to return a whole value. The graph's final value must match the workflow output schema.
- Use a direct reference such as `{"initData":true,"path":"brief"}` or `{"step":"analyze","path":"risk"}` for a typed field. Use `{"value":false}` for a constant. In templates, `${inputData.field}` follows the previous step, `${initData.field}` reads the workflow input and `${stepResults.id.field}` names a prior step.

For example, after `analyze` returns `risk` and `area`, this mapping sends just the risk to the next agent.

```json
{
  "id": "handoff",
  "type": "mapping",
  "mapConfig": {
    "prompt": { "template": "Propose a regression test for ${stepResults.analyze.risk}" }
  }
}
```

The next agent receives the mapped prompt. An ordinary tool call made by that agent stays inside its Task. A mapping cannot execute a script. Use only step types advertised by the catalog.

Each `workflow_create` saves an independent definition, even if its title and `definition.id` match an existing one. Reuse a saved workflow when only the input changes.

## Revisions and results

- Use `workflow_get` with `view=definition` and optionally `revision`. Inspect `headRevision`, `readOnly`, `issues` and `connections`. After moving steps, validate relative and named references again. Use `view=history` to list revisions.
- To publish an edit, pass `workflowId`, `expectedRevision`, `formatVersion`, the replacement definition or reference, and `requestId`. Base edits on the revision you actually read. Send `archived` separately for archive or restore. Archiving does not cancel a run.
- To run again, pass `workflowId`, `revision`, `inputData` and `requestId` to `workflow_run`. Use the returned `runId` for every control or observation of that run.
- Use `workflow_run_result` with `runId` for the final result or add `stepPath` for a completed step. Read a completed branch by its step ID, including during a partial failure. A successful null result has a present `result` field. A missing field means the result is unavailable. Use Pioneer’s full tool output if the conversation preview is shortened. Keep prompts and private results out of progress messages.

## Compare, clone and transfer

To compare versions use `workflow_get` with `view=compare`, `workflowId`, `revision` and `otherRevision`. Inspect `comparison.changedPaths` and `comparison.changedDependencies`. To clone, send `workflow_create` with `formatVersion=1`, a fresh `requestId` and `cloneFrom` containing `workflowId` and `revision`. For transfer use `workflow_get` with `view=export`. Review authored literals and code before sharing. Validate the returned `formatVersion` and `bundle` with `workflow_validate` at the destination and resolve issues before `workflow_create`. Reconfigure schedules separately.
