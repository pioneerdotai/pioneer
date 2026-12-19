# Agent selection

## Step launch

Describe the specialization freely in `agentId`, for example `ui-planner` or `test-planner`. This label grants no access. Set `launch` on that step to choose an identity, provider or CLI runtime, model and reasoning effort. Omit `launch` to inherit from the turn starting the run. Inherited steps need no catalog lookup.

Preserve existing selections when editing other steps. If a requested combination is unavailable, tell the user which step is affected before substituting anything.

Use `workflow_start_options({})` to read the permitted identities and profiles. For direct model selection, pass an `identities[].id` to `workflow_identity_models_list` as `{"identityId":"IDENTITY_ID"}`. Both catalogs paginate. Follow `nextCursor` as `cursor` with the same limit and identity until `eof`. Replace the placeholders below with IDs from the same executor. For a CLI, `providerId` identifies the configured runtime instance. Use `high` only if the chosen model lists it in `reasoning.effort_options`.

```json
{
  "type": "agent",
  "id": "check",
  "agentId": "reviewer",
  "launch": {
    "identity": { "kind": "exact", "id": "IDENTITY_ID" },
    "profile": { "kind": "model", "providerId": "PROVIDER_ID", "modelId": "MODEL_ID" },
    "reasoning": { "effort": "high" }
  }
}
```

A compatible returned profile can also be selected with `launch.profile={"kind":"exact","id":"PROFILE_ID"}`. To use the chosen model's own default, set `launch.useDefaultReasoning=true` and omit `launch.reasoning`. Omitting both follows Task inheritance rules. Use only admitted values for optional `skillIds`, `mcpServerIds` and `permissionProfile`. A mapping has no launch settings.

The definition stores the request. Pioneer resolves all steps against current permissions at the start of each run. If a selection fails, check the reported step, refresh both catalogs and correct the definition before starting a new run.
