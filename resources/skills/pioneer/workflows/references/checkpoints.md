# Fork a run

## Continuing from a checkpoint

Explain what will be reused, what may run again and which actions require approval. Account for external effects that already happened. Follow the new `runId` after confirmation. The source run remains available.

Use `workflow_run_fork` for a new continuation. Use `workflow_run_resume` to relay a user's answer to an open form field or unpause the existing run. A timeline message waits for the user in the thread.

1. Read `workflow_run_get` with `view: "steps"`. Each `beforeCheckpointId` counts completed top-level nodes required before that step, including mappings. A branch and its local mapping share the block's starting checkpoint. Zero is the initial input. The run's `checkpointId` reports the completed prefix.
2. Select a revision of the source workflow. For example, the following preview keeps the first two steps and starts again at the third, named `handoff`.

```json
{
  "sourceRunId": "run_example",
  "checkpointId": 2,
  "targetPath": "handoff",
  "revision": 2,
  "preview": true
}
```

3. Optional `overrides.initData` replaces the initial workflow input. Start at zero when it changes. `overrides.inputData` replaces the target argument, including explicit JSON null. For a mapping it changes `inputData` references and preserves explicit `initData` and `stepResults` references. For a block it changes the shared input. For one branch it changes that branch's argument after local mapping. `overrides.resumeData` can supply the user's schema-checked answer to a selected form field only. Repeating a message or approval step requires a fresh human response.
4. A preview creates no run. Check `valid` and `issues`, then review `reusedSteps`, `repeatedSteps`, `skippedSteps`, `effects` and `approvals`. The repeated list includes potential work in `conditionalSteps` whose predicates depend on future outputs. No skipped branch performs an action. If `unverifiedRuntimeSteps` lists older code results, the original run predates image tracking. Tell the user when this matters for reproducibility.
5. To execute, omit `preview`, keep all selection and override values identical and supply `requestId` plus the returned `previewHash`. The service revalidates the checkpoint and permissions. Retry an uncertain submission with the identical request ID. A different request ID creates an independent alternative. Use `fork.sourceRunId` and `inheritedFrom` on step views and results to trace prior work. For a chain of continuations, `inheritedFrom.producerRunId` points directly to the run that produced the value.

## Nested runs

For nested `workflow_run_fork` use the root `sourceRunId` and its pinned `revision`, plus `childRunId` from the suspension or call. Obtain `targetPath` and `checkpointId` from that child's steps. Inspect `nested` and the root preview. Use the combined `previewHash` to confirm. A supplied `overrides.resumeData` applies only to the selected form field in the new run. Check unresolved sibling effects before retrying an incompatible preview.
