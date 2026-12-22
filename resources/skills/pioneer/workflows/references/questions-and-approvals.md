# Human input

Both forms and timeline messages use `type=input`. Write the question, description and button labels in the user's language. Use `expiresAt` in Unix milliseconds for an explicit deadline. Request credentials through `secrets_request`.

## Choose the interaction

- **Form** when the next step needs specific fields. Ask for a release name with `input`, notes with `textarea`, or a single environment from a fixed list with `select`. A long answer alone can fit a textarea.
- **Message** when the user needs to read a report, discuss a plan, send files or choose a shortcut while keeping the option to write their own answer. A long report belongs here even if the likely reply is one word.
- **Approval card** when a tool needs authorization for its exact arguments. A button labeled “Approve” in a message cannot grant it.

## Form

Use `workflow_catalog` with `{"kind":"example","query":"input"}`. Each question returns a value matching `resumeSchema` (a string by default). For `select`, supply a nonempty `enum`. Put independent fields in parallel branches so Pioneer can group them on one card. The parallel result is keyed by step ID.

```json
{"type":"input","id":"target","question":"Which environment should I check?","control":"select","resumeSchema":{"type":"string","enum":["staging","production"]}}
```

## Timeline message

Use `workflow_catalog` with `{"kind":"example","query":"message"}`. Put a short question in `question`. For fixed Markdown use `description`. For a generated report, have the preceding step return Markdown in a string field and point `messagePath` at it. This example follows an agent returning `{"text":"…"}`.

```json
{
  "type": "input",
  "id": "review",
  "control": "message",
  "question": "Which issues should I work on?",
  "messagePath": "/text",
  "actions": [
    {"id": "fix", "label": "Fix all"},
    {"id": "issues", "label": "Create issues"},
    {"id": "skip", "label": "Skip"}
  ]
}
```

- `messagePath` is a JSON Pointer into this step's input. An empty pointer selects the whole input string. It must resolve to nonblank text, which follows any description. Keep the report out of the question and public metadata.
- Omit `resumeSchema`. The output shape is fixed. Give each optional action a stable unique ID and a distinct short label. Offer up to 12. Pioneer adds **Answer** automatically. Omit `actions` for a composer-only reply.
- A click returns `{"kind":"action","action":"fix","text":"Fix all","attachments":[]}`. Branch on `kind` and the action ID. Define what each action does, including skipping. A button only returns a choice.
- **Answer** returns e.g. `{"kind":"reply","action":"","text":"Fix 1 and 3. Investigate 2.","attachments":[]}`. Handle this path even when buttons exist. Text can be empty if files are attached. Each file has `artifactId`, `versionId` and `displayName`. Read the exact version with `artifact_read` when needed.
- Map the original report and reply into the next step explicitly. For revisions, send the revised plan through a fresh message step or loop iteration in the same run. Each review needs a new response.

## Keep one report current

Choose the policy on the individual `input` step when creating or editing a definition. Omitting `updatePolicy` means `locked`. This is the right choice for fixed proposals. Forms and protected approvals cannot be updated. Edits change only the Markdown body. The question, button IDs, labels, recipient and deadline stay fixed.

- Use `append` for a log. Send just the new paragraphs. Include a static introduction in the initial body only.
- Use `replace` for a complete report, such as a list of unresolved errors ordered by severity. Include all still relevant findings. A repeated identical scan leaves the displayed version and timestamp alone.

For a runnable example request `workflow_catalog` with `{"kind":"example","query":"live-review"}`. Start that workflow twice on the same revision with different `inputData.report` strings. Leave the first review open. The second run refreshes it and ends with `{"kind":"message_updated"}`, skipping the remaining graph. The original run continues only when the user replies. After a response, cancellation or expiry a later scan can start a fresh review.

For Errors, use [an overlapping timer](triggers.md#when-the-previous-run-is-still-open). Start the ordered root graph with the following step if the scanner needs the accumulated report.

```json
{"type":"readMessage","id":"previous","messageKey":"sentry-review"}
```

The output contains `open`, `suspensionId`, `version` and `markdown`. A first scan gets false, an empty ID, zero and empty text. Map the previous Markdown and fresh source data into the analysis. Deduplicate by issue ID. End early before the review if there is nothing to report. Return a full `report` string and an `urgent` boolean, then use this step.

```json
{
  "type":"input", "id":"review", "control":"message",
  "question":"Which issues should I fix?",
  "messageKey":"sentry-review", "updatePolicy":"replace",
  "messagePath":"/report", "notifyPath":"/urgent",
  "actions":[{"id":"fix","label":"Fix all"},{"id":"skip","label":"Skip"}]
}
```

Use one key per review in a workflow. It is scoped to the workspace, owner, root thread and workflow. Only the same pinned revision can update an open review. Use ordered top-level steps. Read each key at most once before its matching message. If another writer or the user changes that review during analysis, the producer fails with `message_version_conflict`. Recompute from the current source. Never replay a stale replacement blindly. Set `notifyOnUpdate` to a constant boolean or use `notifyPath` for selective alerts. The default is silent. The workflow output schema must accept the producer result as well as the normal final output.

For a direct edit, read `workflow_run_get` with `view=steps` for the pending message's root run, suspension ID, policy and current version. Use the issued IDs and a unique request ID with `workflow_message_update`. For example, on an append-only report at version 2 send the following.

```json
{
  "runId":"RUN_ID","suspensionId":"SUSPENSION_ID","expectedVersion":2,
  "markdown":"## New issue\nThe export service is unavailable.",
  "notify":true,"requestId":"append-export-outage"
}
```

Reuse the same request ID and payload for a delivery retry. A closed message stays closed. If the task explicitly needs the contents of a specific revision, use `workflow_run_get` with exactly `runId`, `view=message`, `suspensionId` and `messageVersion`. This is a private result read. Keep these contents out of main chat, summaries and public run metadata.

Both buttons and **Answer** are bound to the displayed version. When the report changes during composition, review it and choose **Answer** again to keep the draft and files. The waiting step's output includes `reviewedMessage` with `version`, `question`, `markdown` and `actions`. Base downstream work on that exact snapshot. Even a “Fix all” click covers only those issues. Edits after a reply require a new review.

## When a run waits for input

Inspect each entry in `suspensions` by `kind`. A run can have forms and separate messages open at the same time. Leave pending requests visible and avoid asking again in chat or polling for an answer.

- `input` — let the user fill the form. If they already supplied the exact answer, relay it with `workflow_run_resume`, the root `runId`, a fresh `requestId`, the current `suspensionId` and schema-valid `resumeData`. A unique pending `resumeLabel` can replace the ID.
- `message` — the status intentionally contains only metadata. The user clicks a button or chooses **Answer** in the timeline. Never submit the reply with `workflow_run_resume`, a label or a fork override. If the user answers in ordinary chat, direct them to **Answer** on that message.
- `approval` — only the user can approve or decline in the card. Never infer approval from a form, quick reply, free text or quote.

**Answer** goes to the waiting step without starting a main-agent turn. **Quote** sends the selected text to the main agent when submitted and leaves the workflow waiting. The exchange stays in the timeline and out of automatic main-agent history and compaction. Do not copy it into chat or summaries. Explicit input, state and result reads can expose it. Fetch only what the user's request needs.

A plain operator resume takes `runId` and `requestId`. Include `expectedSequence` for a per-step pause. Replies received during an operator pause are recorded until the pause ends. For forms, optional public `suspendData` may have a `suspendSchema` checked on save. Keep secrets out.

## Approval cards

A `declined` run ended by user decision. Use `workflow_run_get` with `view=steps` to identify the declined request. Report the decision without retrying the action. Check the other branches before summarizing their outcomes.

Pass `{"patch":"…"}` as the input to a tool step such as the one below. Check the current tool contract first. Pioneer always requires a human decision for `apply_patch`. Other tools can request approval by including the same `approval` object. Only the displayed version is approved. A declined or expired decision ends that branch. A changed patch or base requires fresh review. If the outcome is unknown, inspect patch history before deciding what to do next.

```json
{"type":"tool","id":"apply","toolId":"apply_patch","approval":{"question":"Apply the reviewed theme change?","description":"Check the exact edits below."}}
```
