# Execution Host API

An App's backend can call the Gateway Host API with a scoped execution credential. Browser views use their own [App view grant](https://docs.getpioneer.dev/protocol/apps/views). There is also a separate execution credential that Gateway sends **to** the App when it probes readiness or forwards authorized App traffic.

## Execution bootstrap

The managed App reads the path in `PIONEER_BOOTSTRAP`. Dev Apps use the [local CLI bootstrap](https://docs.getpioneer.dev/protocol/apps/dev#cli-execution-bootstrap). Initialize a backend context once per execution using the managed bootstrap fields below.

| Field | Behavior |
| --- | --- |
| `execution_id` | Execution identity used for scoped runtime authority. |
| `ui_base_path` | Currently `/`. |
| `ui_proxy.credential` | The backend compares this secret with `pioneer-app-execution-credential` on readiness, views, and hosted MCP traffic. |
| `host_api` | Object with `endpoint`, `credential`, and `capabilities`. App SDK also accepts null in an explicit managed configuration without host access. |

Verify service credentials in constant time and reject missing or duplicate authority headers. `pioneer-app-user-id` identifies the viewer or initiating user on an authenticated request. On an admitted hosted MCP call, Gateway can also supply `pioneer-app-agent-id`. Initialization and discovery can be service-only. Gateway owns these headers. See [Server SDK](https://docs.getpioneer.dev/develop-apps/server-sdk) and [Agent tool identity](https://docs.getpioneer.dev/develop-apps/agent-tools#which-identity-a-tool-receives).

For Host API calls, send `Authorization: Bearer <host_api.credential>` to the backend-only route and omit `Origin`. Gateway admits only live executions. Revocation cancels the connection and closes execution-owned resources. Keep both execution credentials in the backend.

## Managed service credentials

For installations with declared database services, `PIONEER_RESOURCES` points to a separate read-only JSON file. Its lifetime matches this execution. The installation ID stays stable across launches. Never use a workspace, username or prefix received from a view to select a database. The sandbox receives access to the ports for the requested services. See [Managed databases](https://docs.getpioneer.dev/develop-apps/storage#managed-databases) for the version 1 contract, client settings and queue behavior.

## Host PTY

Use JSON-RPC 2.0 over the `host_api.endpoint` WebSocket, normally `/apps/host`. RPC request IDs use the Gateway's 21-character rule. Gateway bounds message and frame sizes to 128 KiB and admits up to two Host API WebSockets per execution. Errors use their `host.*` strings in the JSON-RPC error message. The `host.pty` capability may be available only in the supported host environment.

| Method | Params | Result |
| --- | --- | --- |
| `host.pty.create` | `key`, `dimensions`, optional `command` argv and `cwd` | `session_id`, `input_sequence`, `retention_seconds` |
| `host.pty.input` | `session_id`, `sequence`, `bytes` as an array of integers | `accepted_sequence` |
| `host.pty.resize` | `session_id`, `dimensions` | Resize acknowledgement |
| `host.pty.keepalive` | `session_id` | `alive` |
| `host.pty.close` | `session_id` | `closed` |
| `host.pty.read` | `session_id`, `after` absolute byte cursor | Snapshot with `bytes`, `next`, `end`, `exit_status`, `failed`, and `input_sequence` |
| `host.pty.subscribe` | `session_id`, `stream_id`, `after` | `subscribed`, `window` in bytes |
| `host.pty.ack` | `session_id`, `stream_id`, `after` | `acknowledged` |

Dimensions require `rows` and `cols` from 1 to 1000, with optional `pixel_width` and `pixel_height` as unsigned 16-bit integers. Create keys deduplicate identical create requests in an execution. Retry a create with the same key and parameters. Gateway allows eight active PTYs per execution and session retention is five minutes. Activity and keepalive refresh that lease.

Each input frame carries 1 to 16,384 bytes. Send frames in sequence. A replay can confirm the original write only while Gateway retains the same sequence and bytes, up to 64 frames and 128 KiB of input history. Acceptance means the data entered the write path. When acceptance is ambiguous, avoid blindly resubmitting input under a new sequence.

### Output notifications

`host.pty.output` delivers `session_id`, `stream_id`, `after`, `bytes`, `next`, `end`, `exit_status`, `failed`, and `input_sequence`. An error frame identifies the stream and reports an error code. Consume bytes through `next` before acknowledging that offset in `host.pty.ack`. Confirm a complete exit after both the exit status and the final cursor are known. `failed` reports a supervision failure.

Frames carry at most 16 KiB, with up to 64 KiB and 64 data frames unacknowledged. The replay ring contains at most 256 KiB. A cursor before its retained start fails explicitly. New stream IDs fence old frames and ACKs. A client reconnects from its last consumed offset and handles overlapping replay.

Legacy connections receive `host.pty.changed` head hints and can call `host.pty.read`. Subscribing suppresses those hints on that connection. A snapshot read does not acknowledge stream bytes. See [Host PTY](https://docs.getpioneer.dev/develop-apps/host-pty) for SDK lifecycle and cleanup examples.

## Render requests

Use the HTTP form of the Host API origin and `POST /apps/host/render` with the same bearer credential when `host.render` is advertised.

```json
{
  "operation": "screenshot",
  "path": "/todo-render",
  "input": { "open": 4, "completed": 1 }
}
```

The path must be App-relative, 256 bytes or fewer, with simple alphanumeric, dash, underscore, and dot path segments. Render routes exclude `/api`, `/api/` paths, and `/assets/` paths. Gateway resolves the initial route inside the current execution. The PNG response uses `Content-Type: image/png` and a `pioneer-render-metadata` header containing base64url-encoded JSON, up to 4 KiB before encoding. The capture area is limited to 20 million pixels, at most 8,192 wide and 16,000 high within the renderer bounds.

For PDF, send `{ "operation": "pdf", "html": "…" }`. The response is `application/pdf`. The request body limit is 64 MiB, PDF HTML is bounded at 40,000,000 bytes, and outputs are bounded at 32 MiB. A busy renderer returns `429`. Revoked or invalid executions fail admission. [Screenshots and PDF](https://docs.getpioneer.dev/develop-apps/rendering) documents the browser hooks and SDK examples.

The [Host API implementation notes](https://github.com/pioneerdotai/pioneer/blob/main/crates/gateway/src/host_api/README.md) describe state, stream credits, and cleanup.
