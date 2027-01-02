# Agent tools and skills

Use an App-owned MCP server when an agent needs to read the App's state or perform an action. Use a skill for instructions, examples, and a workflow that tells the agent when to call the tool. Select the App in the composer to make its enabled components available to the turn.

<span id="use-the-bundled-tool" />
<span id="add-a-skill" />

## Wire Todo into Pioneer

From the project root, create `.mcp.json`. The reserved hostname selects the App's own runtime. The path matches the route you added to your backend.

```json .mcp.json
{
  "mcpServers": {
    "todo": {
      "type": "pioneer",
      "url": "http://pioneer-app-runtime.internal/api/mcp"
    }
  }
}
```

Append these fields inside the outer object in `app.json`. Put a comma after the existing `ui` object.

```json app.json
  "mcp": { "config": ".mcp.json" },
  "skills": "skills"
```

From the project root, run `mkdir -p skills/todo`. Create `skills/todo/SKILL.md` with the following instructions.

```markdown skills/todo/SKILL.md
---
name: todo
description: Manage personal Todo tasks, including requests to add one for tomorrow.
---

Use create_todo for a request to add a task. Pass its title and dueDate.
Resolve relative dates using the user's local calendar. If the date is
ambiguous and you cannot establish the user's timezone, ask the user.
Send the date as YYYY-MM-DD. Confirm the title and date the tool returned.

Use list_todos to see the user's existing tasks, including completed tasks.
If asked what's left, report only open tasks that match the requested date.

Use complete_todo with a task ID when asked to mark a task complete.
Look up the ID first if necessary. Clarify if more than one task matches.
```

Restart the backend after adding the MCP route. Use `pioneer dev app list` to check the connection state and any diagnostic. In Desktop, select Todo in **Apps** and inspect the skill and MCP server in its details panel. Confirm tool discovery and invocation in the chat turn below.

## Create a task from chat

In Desktop, select Todo in **Apps** and click **Open App** in its details panel. Open a thread in the same workspace as the same signed-in user.

1. Open the **+** menu in the message composer, choose **Add apps**, select your Todo App, and click **Add**. Check that Todo appears among the selections in the composer before sending.
2. Send “Add a todo for tomorrow: send the proposal.” Check that the turn calls `create_todo`. On December 2, 2026 in Europe/Moscow, the expected date is `2026-12-03`. Note the task ID, title and date from the tool result.
3. Open or refresh the Todo view. Find that ID, title and date. Click **Complete**, close the view, and reopen it. The same row should show **Completed**.
4. Open **+ → Add apps** again, select Todo, and click **Add**. Check the selection before sending the second message. Each successful send clears the selections.
5. Send “List my tasks for tomorrow, including completed ones.” Check the tool result for this turn. Confirm that `list_todos` returned the same ID and due date with `completed: true`.

## Which identity a tool receives

| Request | What to verify |
| --- | --- |
| MCP initialization and catalog discovery | The execution credential through `authenticateServiceRequest`. Discovery can arrive without a user or an agent. |
| Runtime MCP tool call | The execution credential and initiating user through `authenticateRequest`. Gateway attaches `pioneer-app-user-id` and `pioneer-app-agent-id` from the admitted turn. Read the latter after authentication. |
| Browser API | The execution credential and browser viewer through `authenticateRequest`. Your browser route checks the viewer's record permissions. |

For a tool that changes a document, validate its input with a schema and authorize the initiating user for that document. Record the agent as the actor when the App needs an audit trail. Use revision checks and bounded results. Describe the data the tool returns and the changes it can make.

## Other MCP transports

An App can use supported native MCP configuration such as stdio or a remote HTTP service. Use the same `mcpServers` structure as the [MCP configuration reference](https://docs.getpioneer.dev/mcp/connecting). For stdio, put packaged helper paths in `mcp.include`. Gateway expands `${APP_ROOT}` and `${APP_DATA}` in supported command, argument, and environment fields and sets those variables for the child process. The stdio executable runs on the Gateway host, where the interpreter and any host dependencies must exist.

```json
{
  "mcp": {
    "config": ".mcp.json",
    "include": ["tools/todo-helper.mjs"]
  }
}
```

In that example, a stdio entry can use `"command": "node"` and `"args": ["${APP_ROOT}/tools/todo-helper.mjs"]`, with the helper providing the MCP stdio protocol. It receives the host data directory. Native components can require approval or their own service credentials. See [App capability architecture](https://docs.getpioneer.dev/architecture/apps/capabilities) and [App storage](https://docs.getpioneer.dev/develop-apps/storage#know-which-filesystem-the-process-sees).

Continue to [Package a release](https://docs.getpioneer.dev/develop-apps/packaging). For the underlying libraries, see the [Pioneer App SDK](https://docs.getpioneer.dev/develop-apps/sdk) and [MCP TypeScript SDK](https://github.com/modelcontextprotocol/typescript-sdk).
