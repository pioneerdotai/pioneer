# SDKs, storage, Host API and agent integrations v1

Reference APIs correspond to TypeScript `@pioneercompany/app-sdk` 0.8.0 and Python `pioneer-app-sdk` 0.2.0. Check the project's lockfile and available package versions before using an API. Any compatible implementation can speak the [wire protocol](https://docs.getpioneer.dev/protocol/apps/host).

## Client and server

In a browser, `connectApp()` from the TypeScript `/client` entry establishes the view base. Resolve HTTP and WebSocket paths with `app.url` and `app.webSocketUrl`. Keep assets and routing under the scoped view root. Theme and locale arrive separately. Never persist view grants or expose backend bootstrap material in client responses.

In the backend, open one execution context with `createAppServerContext()` from `/server` or `create_app_server_context()` from `pioneer_app_sdk`. The managed bootstrap is identified by `PIONEER_BOOTSTRAP`. Authenticate readiness as a service request. Authenticate user requests and socket upgrades before processing them, preserving duplicate headers for validation. Authorize each operation against the verified caller and the App's own access rules. Close resources when the execution ends.

## Storage and Host API

Managed persistent files belong under `APP_DATA`. A runtime may request `resources.postgres` with an optional `extensions` list, or `resources.kividb` with an optional `lua` boolean. Check resource `state` and the intersection of manifest support with server availability in `postgres.extensions`. See [capability fields](guides/agent-development.md). Configuration does not imply a running tenant. Resolve credentials from the execution context, for example via `await app.resources()` in TypeScript. Keep them private to the backend. Do not assume the same managed services exist in local development.

Consult execution capabilities before using `host.render` for screenshot or PDF output, or `host.pty` for a host terminal. The latter runs with the Gateway account's privileges. Check caller access before allocating a terminal. Stop using execution-bound handles on revocation. The [Host API guide](https://docs.getpioneer.dev/develop-apps/host-api) describes operation-specific limits, errors and lifetimes.

## MCP and skills

`skills` points to the packaged skills tree. `mcp.config` points to the server configuration and `mcp.include` can select supporting files. Hosted endpoints use type `pioneer` and the reserved origin `http://pioneer-app-runtime.internal` with the endpoint's own path. Authenticate MCP callers and enforce the same data permissions across entry points. Package selection, component policy and developer discovery are separate. A visible installation does not grant its component capabilities.
