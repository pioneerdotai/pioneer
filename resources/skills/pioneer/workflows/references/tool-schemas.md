# Workflow tool contracts

Use the live tool schemas and `workflow_catalog` in the current turn. The catalog's `example` is a complete create request. Replace its sample request ID and adapt its instructions and inputs. Remove `start` when saving for later.

## Authoring

Pass `formatVersion` and exactly one of `definition` (an object) or `definitionRef` (an immutable `artifactId` and `versionId` pair). A local path cannot replace the artifact reference. Validation takes optional top-level `inputData`. Creation takes optional `start` containing `inputData`.

The definition has a stable `id`, optional `description`, `inputSchema`, `outputSchema` and ordered `graph`. Use a distinct `id` on every node. Define closed objects with required scalar properties and `additionalProperties: false`. Check the catalog for supported bounds. A step can access only earlier results or the workflow input.

- An `agent` takes exactly `{"prompt":"…"}`. Select `agentId` from the catalog. Its default output is `{"text":"…"}`. Declare `outputSchema` when later steps need named fields. Task permissions, tools and approvals apply inside the agent.
- A `mapping` builds an object without a model call. Use `mapConfig` to select fields, preserve scalar types or interpolate a string once. The graph's final object must match the workflow output schema.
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

## Revisions and results

- Use `workflow_get` with `view=definition` and optionally `revision`. Inspect `headRevision`, `readOnly`, `issues` and `connections`. After moving steps, validate relative and named references again. Use `view=history` to list revisions.
- To publish an edit, pass `workflowId`, `expectedRevision`, `formatVersion`, the replacement definition or reference, and `requestId`. Base edits on the revision you actually read. Send `archived` separately for archive or restore. Archiving does not cancel a run.
- To run again, pass `workflowId`, `revision`, `inputData` and `requestId` to `workflow_run`. Use the returned `runId` for every control or observation of that run.
- Use `workflow_run_result` with `runId` for the final result or add `stepPath` for a completed step. For paged results, keep the run and step fixed, pass `nextCursor` back as `cursor` and join `jsonChunk` values in order before decoding. Keep prompts and private results out of progress messages.
