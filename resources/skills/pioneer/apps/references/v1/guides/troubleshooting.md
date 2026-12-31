# Troubleshoot an App

| What you see | First place to check |
| --- | --- |
| The local project is missing or unavailable | `pioneer dev app list`, selected Gateway and workspace, and your server output. |
| The archive won't preview or install | App preview diagnostics and paths selected by the manifest. |
| The installed App won't open | App details and runtime state. Read the readiness and startup diagnostics. |
| The view opens but data won't load | The App's document base, scoped URL, and backend request status. |
| An agent can't find or call a tool | App selection, native component status, and MCP discovery or call authentication. |
| PAS fails or the listing can't be found | Registry, developer, visibility, archive digest and version. |

## The Dev App does not open

1. Confirm the local Gateway and workspace. Desktop must reach Gateway and the registered project on the same machine. A remote connection or relay cannot open a direct Dev App.
2. Run `pioneer dev app list` and check for `server_unavailable` or `change_not_applied`. If you changed the port, remove and add the connection with the new origin.
3. Start the server from the project root. With the SDK fallback, use `NODE_ENV=development` and the current `credential.json`. Check for `sdk.dev_credentials_missing` or `sdk.invalid_bootstrap`.
4. Select the app in **Apps** and click **Open App** in the details panel. Request the bare dev origin to check HTML and assets if the view stays blank. Keep data requests scoped to the view opened from Desktop. A direct GET to the readiness path without a credential should receive `401` or `403` in the tutorial App.

[Local development](https://docs.getpioneer.dev/develop-apps/local-development) lists the available diagnostics and which edits Gateway observes.

## The archive fails validation

List it with `tar -tzf`. Confirm one top-level directory with `app.json` inside it. Check the spelling and case of declared files. Look for extra root files, symlinks, metadata files, and missing architecture directories. The expected artifact digest includes file modes and the artifact directory itself. Recompute it after staging if a build changes anything under that path.

If the Registry accepts the upload and Gateway rejects the preview, inspect the Gateway diagnostic. Gateway validates the complete manifest, selects the target Linux architecture, and admits native components. Registry has its own distribution validation. See [Package installation](https://docs.getpioneer.dev/architecture/apps/installation) and [Archive rules](https://docs.getpioneer.dev/develop-apps/packaging#archive-rules-and-limits).

## The installed App stays in starting

1. Check that the Gateway host supports managed Apps and that the archive includes an artifact for the target Linux architecture when shipping artifacts.
2. Check the runtime command and working directory. Every needed file or module must already be in the archive. For a payload executable, check its ABI and executable mode.
3. Confirm that the listening address inside the sandbox reaches Gateway's port forwarding. Bind to `0.0.0.0` and use the exact manifest port. Gateway does not set a `PORT` environment variable from the manifest.
4. Check the configured readiness path. It must return `2xx` with the execution credential and `401` or `403` without it. Apply database migrations before signaling readiness.
5. Look at the runtime diagnostic. `apps.startup_timeout` points to the failed startup or readiness window. `apps.waiting_for_memory_capacity` and `apps.waiting_for_disk_capacity` point to Gateway resource admission. `apps.virtualization_unavailable` points to host support.

A superuser can inspect runtime logs in the Gateway projection. Redact bootstrap values, grants, user data, and credentials from any logs you share.

## The view opens and requests fail

- Confirm the compiled assets are present. For a nested installed document, use the relative base header after authenticating the request. The root-only examples use `./`. Next.js chunks must stay under that same root. The browser asks for the App path through its grant.
- Use `app.url('/api/...')` and `app.webSocketUrl('/api/...')` from the browser SDK. Compare paths without copying the grant token into logs or tickets.
- The Todo lessons return `401` when viewer authentication fails. Check the bootstrap and header adapter. In Dev Apps, give Desktop and Gateway the exact registered origin.
- A view lease can end when the App restarts, updates, or loses authorization. Reopen from Pioneer to obtain a new grant. For an App-specific WebSocket, rebuild your subscription after reconnecting.
- When the UI appears but theme or locale is missing, initialize the browser SDK at module load and check support in the host client. Desktop and Mobile differ in their native bridge features.

## Tools are missing or denied

Verify the App is enabled and selected in the same workspace. Open the App details and check the MCP or skill component's status. It may be disabled, waiting for sign-in, or unable to start. For hosted MCP, ensure the config uses `type: "pioneer"` with the correct reserved-host URL and that the backend serves that path. Service authentication must work during discovery even when no user is attached. Tool calls can then authorize the supplied user and agent.

After an update, refresh the App and use the current component state. An existing view is independent of whether agent components are ready. See [Agent tools and skills](https://docs.getpioneer.dev/develop-apps/agent-tools).

## Publication errors

Read the PAS diagnostic and compare the Registry address, developer, version, and digest. A successful public or unlisted publication is available by slug even if the PAS connection closed before printing confirmation. A private entry is visible in **Manage my apps**. Use the [publication error table](https://docs.getpioneer.dev/develop-apps/publishing#handle-publication-errors) for ownership, limits, and version conflicts.
