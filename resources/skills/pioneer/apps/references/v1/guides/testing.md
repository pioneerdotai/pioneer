# Test an App and its archive

Run three checks before publishing. A direct backend check covers your process. An installed workspace check covers Gateway and the clients. A digest check ties those results to the file you deliver.

<span id="check-the-backend-in-isolation" />

## Check the backend on its own

Use a disposable data directory and synthetic credentials. Build the App from source, then repeat against the extracted release. Point `PIONEER_BOOTSTRAP` at the absolute fixture path and `APP_DATA` at an absolute test directory. Include a 21-character execution ID and a synthetic 64-character lowercase hex proxy credential in the fixture. For Todo set `NODE_ENV=development` to bind the test process to loopback port 3699. Stop any previous example process first.

Use distinct values for `ui_proxy.credential` and `host_api.credential`. A pure backend fixture can omit Host transport by setting `host_api` to `null` with an explicit bootstrap path. Use a fixture Host server if you want to check the wire contract. Never paste the live registration output into a request script.

| Scenario | Expected result |
| --- | --- |
| Readiness without a credential, or with a duplicate credential | 401 |
| Readiness with the fixture proxy credential | 204 |
| Read Todos with only the service credential | 401 |
| Create with a valid synthetic user ID | The new record with an assigned UUID and due date |
| Reopen the view or select Refresh after a tool call | Current task list |
| Restart with the same test data directory | The same task ID, due date and completion state are present |
| MCP initialization and listing with service authority | Discovery succeeds without a viewer |
| MCP `create_todo` without a user or agent | An error result |
| MCP `list_todos` with both IDs | The same list the UI sees, including completion changes |
| Second user lists or completes a task owned by the first | No disclosure; completion returns an error |
| Fixture Host rejects a PDF request | The summary route returns an error and Todo operations still work |

<span id="check-integration-in-desktop" />

## Check the browser under a grant

Select the app in Desktop’s **Apps** list, then click **Open App** in its details panel. Inspect the network panel for a managed view under a prefix ending with `/`. The HTML, chunks, CSS, API paths and WebSocket URL should resolve within that root. In the Dev App, static files and refresh behavior use the loopback origin. User routes go through Gateway. Test a new view after a restart or release update, since leases belong to the previous execution.

<span id="check-the-installed-archive" />

## Verify the installed archive

Use [the release checklist](https://docs.getpioneer.dev/develop-apps/packaging#verify-the-installed-release) with each supported Gateway host and client. A local backend or browser fixture cannot exercise sandbox startup, capability selection, view admission, or Mobile's native bridge. Record which platforms and architectures you tested and which operations you ran on each.

Save the archive and SHA-256 after verification. [Publish it with PAS](https://docs.getpioneer.dev/develop-apps/publishing) or hand those exact bytes to [CI](https://docs.getpioneer.dev/develop-apps/publishing-ci).
