# Apps developer reference v1

This snapshot accompanies Gateway 1.15.0 and the Apps 1.8.0 skill. The reference version labels these files. Do not put it in app.json. Compare the current Gateway version and host constraints from `apps_capabilities` with the project's pinned dependencies. Online guides and examples can track a different release.

| Question | Bundled contract | Developer guide |
| --- | --- | --- |
| Which files, targets and limits apply? | [Manifest, runtime and release](package.md) | [Manifest](https://docs.getpioneer.dev/develop-apps/manifest) · [Other runtimes](https://docs.getpioneer.dev/develop-apps/other-runtimes) · [Packaging](https://docs.getpioneer.dev/develop-apps/packaging) |
| How do views, callers and services connect? | [Integration](integration.md) | [Client SDK](https://docs.getpioneer.dev/develop-apps/client-sdk) · [Server SDK](https://docs.getpioneer.dev/develop-apps/server-sdk) · [Wire contract](https://docs.getpioneer.dev/protocol/apps/host) |
| How do I expose tools and use persistent data? | [Integration](integration.md) | [Storage](https://docs.getpioneer.dev/develop-apps/storage) · [Host API](https://docs.getpioneer.dev/develop-apps/host-api) · [MCP and skills](https://docs.getpioneer.dev/develop-apps/agent-tools) |
| How do I verify a change or diagnose a release? | [Lifecycle](lifecycle.md) | [Development](https://docs.getpioneer.dev/develop-apps/local-development) · [Testing](https://docs.getpioneer.dev/develop-apps/testing) · [Troubleshooting](https://docs.getpioneer.dev/develop-apps/troubleshooting) |

[Examples](https://docs.getpioneer.dev/develop-apps/examples) illustrate different choices. Use the [Python](https://docs.getpioneer.dev/develop-apps/first-app-python) and [TypeScript](https://docs.getpioneer.dev/develop-apps/first-app-typescript) examples for raw protocol usage or the [SDK example](https://docs.getpioneer.dev/develop-apps/first-app) for a packaged integration. Verify APIs against the exact SDK in the project.

## Bundled developer guides

The examples illustrate individual APIs. They impose no project structure, language or SDK requirement. Read a topic by filename stem through `apps_capabilities` or open the corresponding file.

- [Develop and inspect Apps with an agent](guides/agent-development.md)
- [Run commands, save work and package a release inside Linux](guides/agent-development.md#managed-linux-environments)
- [App manifest](guides/manifest.md)
- [Native and WebAssembly backends](guides/other-runtimes.md)
- [Pioneer App SDK](guides/sdk.md)
- [Client SDK](guides/client-sdk.md)
- [Server SDK](guides/server-sdk.md)
- [HTTP and WebSockets](guides/http-and-websocket.md)
- [App storage](guides/storage.md)
- [Host API methods](guides/host-api.md)
- [Host PTY](guides/host-pty.md)
- [Screenshots and PDF](guides/rendering.md)
- [Agent tools and skills](guides/agent-tools.md)
- [Local development](guides/local-development.md)
- [Package a release](guides/packaging.md)
- [Test an App and its archive](guides/testing.md)
- [Troubleshoot an App](guides/troubleshooting.md)
- [Execution Host API](guides/host.md)
