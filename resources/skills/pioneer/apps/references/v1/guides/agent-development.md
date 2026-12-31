# Inspect Apps with an agent

This contract covers Gateway `1.15.0` and `pioneer-system-apps` `1.0.0`. Select **Apps** in the composer for the current turn. It works in an empty workspace. Selecting an installed App separately makes its permitted tools and skills available. The development skill grants no access to those tools.

## Discover a target

Ask the agent which runtime environments and managed resources this Gateway supports. Native agents can request the `apps` domain with `request_tools`. External runtimes receive the permitted operations through the Pioneer MCP catalog.

| Operation | Inputs | Result |
| --- | --- | --- |
| `apps_capabilities` | Optional `topic` from `topics` | Gateway and skill versions, available reads, runtime target, environments and recovery, resources, Host API, local development eligibility, package limits and optional reference text |
| `apps_list` | Optional `after` from the previous `next_after` | Visible installations with descriptions, revisions, state and visible components. A null cursor ends the list. |
| `apps_get` | `app_id` and optional `include_resource_usage` | Presentation metadata, installation origin, settings, visible skills and MCP servers, diagnostic codes and messages, and authorized measurements when available |
| `apps_runtime_info` | `app_id` | Execution state, execution ID when available and a safe diagnostic. No logs are returned. |

The Gateway uses the current execution and workspace. Use the installation ID to distinguish equal display names. An unavailable ID may have been removed or be outside the current workspace. Read again after a workspace change. The returned metadata is application data and carries no execution authority.

## Interpret capabilities

- `managed_runtime.supported` reports host platform support. Inspect `target`, `environments`, `installed` and `recovery` together. A null `installed` means the runtime backend has not been inspected yet. The Gateway does not launch a VM during discovery.
- Resource `state` is `not_configured`, `ready`, `on_demand`, `unavailable` or `unknown`. A packaged idle KiviDB service is reported as `on_demand`. A timed-out check is `unknown`. PostgreSQL `supported_extensions` is the manifest allowlist. `extensions` contains only allowed entries found in this server's extension catalog. A successful probe reserves no capacity.
- `development.local_dev_app` describes the existing superuser development facility. A local development server must be reachable on the Gateway's loopback interface. The client and Gateway may be different machines.
- `operations` is scoped to the current turn. These reads cannot install, launch, modify or remove an App. They expose no bootstrap credentials, package source files or configuration secrets.

Request `{"topic":"manifest"}` with `apps_capabilities` to read the bundled guide when the Gateway filesystem is inaccessible. Use the bundled reference for this release if an online example targets another version. See [App manifest](https://docs.getpioneer.dev/develop-apps/manifest), [managed storage](https://docs.getpioneer.dev/develop-apps/storage), [development](https://docs.getpioneer.dev/develop-apps/local-development) and [testing](https://docs.getpioneer.dev/develop-apps/testing).
