# Local development

A Dev App opens your project in Desktop while you run its backend. The Gateway watches the manifest and selected component files. Your own build or watcher handles changes to the backend and browser assets. A later managed installation runs the packaged files in a Linux sandbox.

## Register a project

Use the local Gateway and select the intended workspace in Desktop. Run the following in the directory containing `app.json`. This Bash or Zsh example needs Python 3 for the final atomic rename.

```bash
(
  set -e
  umask 077
  temp=$(mktemp .credential.XXXXXXXX)
  trap 'rm -f -- "$temp"' EXIT
  pioneer dev app add . --url http://127.0.0.1:3699 > "$temp"
  test -s "$temp"
  python3 -c 'import os, sys; os.replace(sys.argv[1], "credential.json")' "$temp"
)
pioneer dev app list
```

The bootstrap contains two secrets. `ui_proxy.credential` authenticates Gateway requests to your backend. `host_api.credential` authenticates backend requests to Gateway. Keep the file and temporary files out of Git, logs, served directories, and release archives. A failed registration leaves a previous file in place. If you rerun registration successfully, restart the backend to load the result.

To choose a workspace and local Gateway explicitly, replace the registration line inside the subshell with the first line below. Run the list command after the subshell exits.

```bash
pioneer dev app add . --url http://127.0.0.1:3699 --workspace "$WORKSPACE_ID" --gateway "$GATEWAY_ID" > "$temp"
pioneer dev app list --workspace "$WORKSPACE_ID" --gateway "$GATEWAY_ID"
```

The origin must be plain HTTP on loopback, such as `http://127.0.0.1:3699`. Bind your server to that address. The project path and origin both refer to the Gateway computer. Registration uses the local Gateway's authority. See [Dev Apps protocol](https://docs.getpioneer.dev/protocol/apps/dev) for the bootstrap shape and admission conditions.

## Make a change

In Desktop, select the Dev App in **Apps** and click **Open App** in the details panel. The view starts at the registered origin root. That process serves HTML and assets. Desktop provides a separate Gateway view root for data and sockets. Use the Client SDK's URL helper or resolve the Todo module's fixed routes against the raw view grant. Opening the loopback origin directly in a browser checks only the assets.

| Change | What to do |
| --- | --- |
| Browser code or CSS | Rebuild and reload. The Next.js lesson serves a static export. Rebuild it before reloading. |
| Backend code or dependencies | Restart your process. Keep the registration if the path and origin are the same. |
| Manifest, icon, skills, or MCP config | Check the connection state and any diagnostic in `pioneer dev app list`. Inspect component status in the App’s details panel and verify tool use in a chat turn. |
| Port or server origin | Remove the old registration, register the new origin, and restart with the new bootstrap. |
| A dependency shipped only with a managed runtime | Build and test a release archive. The Dev App runs your host process. |

## Read the connection status

| Status or error | Action |
| --- | --- |
| `server_unavailable` | Start the process on the registered port. Check that the manifest readiness route authenticates and returns success. |
| `component_error` | Read the component diagnostic in App details. Check the MCP route or declared files. |
| `change_not_applied` | Inspect the changed manifest or component. A previous valid revision may still be active. |
| `apps.dev_already_added_with_other_url_remove_first` | Remove the matching registration before adding the project with another origin. |
| `apps.dev_requires_local_http_origin` or `apps.dev_remote_server_unsupported` | Check the scheme, address and port. Use a loopback origin without a path, query or fragment. |

## Remove a connection

Pass the exact connection ID shown by the list. Reuse any explicit workspace and Gateway flags from registration.

```bash
pioneer dev app remove "$DEV_APP_ID"
```

Gateway revokes the registration and removes its managed Dev App data. Stop your local server separately and remove the bootstrap from the project. The example's `.pioneer-data` directory is local to your project. Keep it if you want to keep your Todo lists across registrations.
