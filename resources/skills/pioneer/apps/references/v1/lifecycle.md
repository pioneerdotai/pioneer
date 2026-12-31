# Development, testing and lifecycle v1

A local Dev App uses a project directory on the Gateway and a loopback HTTP origin. The existing `pioneer dev app add` command returns a sensitive bootstrap for the developer's server. Follow the [local development guide](https://docs.getpioneer.dev/develop-apps/local-development) for private storage and cleanup. With Apps explicitly selected, an authorized agent can also [register and run a Dev App](guides/agent-development.md#run-a-dev-app). Gateway supplies the bootstrap directly to the managed child. Never print, commit or package it.

Choose tests appropriate to the change. Useful boundaries include authenticated readiness, scoped asset paths and socket upgrades, cross-user isolation, component discovery, restart persistence, upgrade from the previous schema and recovery after interrupted migration. Exercise the exact archive on its intended target when release testing is authorized. Distinguish checks performed on source, a local Dev App and a managed installation.

For an installed release, removal can preserve or purge persistent data. Confirm the intended data disposition separately. Recovery can require continuing a pending operation or providing a fresh package. Never assume an interrupted update switched the active release. Inspect the revision, component state and diagnostics again after recovery. The existing Apps management interface owns these actions.

An installation ID is stable across ordinary updates. Record the ID, revision and version before reasoning about a change. Re-read after concurrent activity. An App can be installed and disabled, stopped or suspended. A pending update may be waiting for active work. Preserve data compatibility across restarts and handle incomplete migrations before reporting readiness.

- An unsupported target leaves inventory reads available. Do not infer a target from the agent machine.
- For startup timeouts, check the declared command, port, credentials and readiness path. For resource failures compare the manifest with host configuration.
- If access changes, refresh the permitted operations and installation inventory. An unavailable ID may be outside the current workspace or disclosure policy.
- Runtime reads omit logs. If the diagnostic code is insufficient, use authorized developer diagnostics with sensitive data removed. Never request a user's bootstrap, grant URL or raw credentials.
