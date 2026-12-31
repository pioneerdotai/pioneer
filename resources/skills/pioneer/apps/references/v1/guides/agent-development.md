# Develop and inspect Apps with an agent

This contract covers Gateway `1.15.0` and `pioneer-system-apps` `1.1.0`. Select **Apps** in the composer for the current turn. It works in an empty workspace. Selecting an installed App separately makes its permitted tools and skills available. The development skill grants no access to those tools.

## Discover a target

Ask the agent which runtime environments and managed resources this Gateway supports. Native agents can request the `apps` domain with `request_tools`. External runtimes receive the permitted operations through the Pioneer MCP catalog.

| Operation | Inputs | Result |
| --- | --- | --- |
| `apps_capabilities` | Optional `topic` from `topics` | Gateway and skill versions, available operations and project access, runtime target, environments and recovery, resources, Host API, local development eligibility, package limits and optional reference text |
| `apps_list` | Optional `after` from the previous `next_after` | Visible installations with descriptions, revisions, state and visible components. A null cursor ends the list. |
| `apps_get` | `app_id` and optional `include_resource_usage` | Presentation metadata, installation origin, settings, visible skills and MCP servers, diagnostic codes and messages, and authorized measurements when available |
| `apps_runtime_info` | `app_id` | Execution state, execution ID when available and a safe diagnostic. No logs are returned. |

The Gateway uses the current execution and workspace. Use the installation ID to distinguish equal display names. An unavailable ID may have been removed or be outside the current workspace. Read again after a workspace change. The returned metadata is application data and carries no execution authority.

## Interpret capabilities

- `managed_runtime.supported` reports host platform support. Inspect `target`, `environments`, `installed` and `recovery` together. A null `installed` means the runtime backend has not been inspected yet. The Gateway does not launch a VM during discovery.
- Resource `state` is `not_configured`, `ready`, `on_demand`, `unavailable` or `unknown`. A packaged idle KiviDB service is reported as `on_demand`. A timed-out check is `unknown`. PostgreSQL `supported_extensions` is the manifest allowlist. `extensions` contains only allowed entries found in this server's extension catalog. A successful probe reserves no capacity.
- `development.local_dev_app` describes the existing superuser development facility. A local development server must be reachable on the Gateway's loopback interface. The client and Gateway may be different machines.
- `operations` is scoped to the current turn. The inventory tools cannot install, launch, modify or remove an App. They expose no bootstrap credentials, package source files or configuration secrets.

Request `{"topic":"manifest"}` with `apps_capabilities` to read the bundled guide when the Gateway filesystem is inaccessible. Use the bundled reference for this release if an online example targets another version. See [App manifest](https://docs.getpioneer.dev/develop-apps/manifest), [managed storage](https://docs.getpioneer.dev/develop-apps/storage), [development](https://docs.getpioneer.dev/develop-apps/local-development) and [testing](https://docs.getpioneer.dev/develop-apps/testing).

## Continue a project in another thread

Select **Apps** again in the new turn. Ask the agent to find the project and describe what changed since the last saved version. The same user can switch threads, agents and models within a workspace. A project can exist before it has a manifest or an installation.

The project belongs to the initiating user in this workspace. The Gateway checks that identity, the selected skill, current permissions and the allowed tool names on each call. Project reads require file read access. Changes require file write access. A profile that requires approval for file writes exposes read operations until write access is available. Access to an installed App or its MCP tools grants no access to another user's source.

### Start and save

1. Use `apps_projects_list` and follow `next_after` with `after`. Names can repeat. Check `apps_project_get` with the exact `project_id` before continuing someone’s work.
2. For a new project, call `apps_project_create` with a name and a unique `request_id`. You can add a description. Leave out `directory` to let Pioneer store the sources.
3. Call `apps_project_open` with the project ID and a new request ID. Each fresh open creates an isolated working copy from the current head or the supplied `revision_id`. The response includes `copy_id`, `generation` and `base_revision_id`.
4. Use the files in that copy. Choose the language, tools, commands and checks that fit the project. Save with `apps_project_save` using the project ID, copy ID, current generation, a new request ID and a short `message`. A saved revision is immutable.
5. Refresh `apps_project_get` after a save to see the new generation. Pass a copy ID to compare the draft with its base. A draft without a saved base counts as unfinished. Use `apps_project_history` to see parent revisions, Git commits and tree IDs, newest first. Its cursor is the last revision ID. Timestamps are Unix microseconds.

For example, an agent can start a project with `{"name":"Contacts","request_id":"contacts-start-01"}`. A week later, another agent can use the project ID to open a fresh copy and read the same files. No prior transcript is required.

### Where revisions live

When `projects.storage` is `git`, the Gateway keeps a private Git repository on disk for each project. Each saved revision has a `commit_oid` and a `tree_oid`. The optional `git_commit` identifies the original external commit. Two saves can share the same tree, and unchanged files reuse the same objects. A portable draft points to its own tree until you save it.

The Gateway uses the embedded `gix` library. Project operations work without a Git installation. Each distinct file version is stored as a compressed Git object. Changing one line in a large file can add the full compressed size of that file. The Gateway does not run automatic delta packing or garbage collection. Discarding a draft removes its reference, so unreferenced objects can remain on disk.

PostgreSQL holds project metadata, history links and object IDs. Back up the Gateway’s project directory under `app-projects` together with that metadata. Every Gateway serving the same projects needs access to the same persistent directory with working file locks.

### Choose how to access the files

Check `projects.operations`, `projects.sources` and `projects.access_modes` on `apps_capabilities`. The Gateway reports the available modes for this turn.

**Portable copies** work across different filesystems. Use `apps_project_read` with the project ID and either a copy ID or a saved revision ID. Omit `path` to list files. Supply it to read a file. Pass `next_offset` as `offset` to continue. Each response carries text or base64 for that chunk. Use `apps_project_edit` with the project ID, copy ID, generation, request ID and relative path. Supply one of `text`, `base64` or `delete: true`. Set `executable` when needed. Each successful edit advances the generation. Saving includes the portable tree unless you give a complete selection in `files`.

**Local copies** let an agent use its own editor, terminal and build tools. Request `local: true` only when the agent can access the Gateway filesystem. Directory access requires an unrestricted full-access turn by the Gateway superuser on a supported Unix host. Confirm the returned `gateway_directory` is reachable before working there. Otherwise open a portable copy. Saving a local copy always requires an explicit list of relative source files in `files`. The local copy's `tree_oid` identifies its last imported or saved tree. Ask for a comparison to check the files on disk.

### Connect existing sources

Pass an absolute Gateway `directory` to `apps_project_create`. For a local Git checkout, supply its root and full current `git_commit`, plus an optional relative `subdirectory`. The agent can use its existing Git tools to prepare the checkout. Pioneer stores a local reference and never requests repository credentials.

Open with `import_files` to copy selected files into an isolated draft. The original stays in place. `apps_project_get` reports changes in the checkout, a moved head or missing access. Save records a Git association only when the selected bytes and executable bits match the pinned commit. Pioneer commits modified sources to the project's own Git repository. A previously saved revision can still be opened when the directory is unavailable. `apps_project_detach` removes the external reference and keeps revisions, working copies and original files.

### Resolve conflicts and preserve drafts

Give each agent a separate copy. A stale generation produces `apps.copy_changed`. If another copy saved first, the save returns `saved: false` and `apps.head_conflict` with the current head. Inspect the new revision, integrate its changes and supply the observed `expected_head` on a new save. Opening a previous revision leaves existing drafts alone.

Retry a lost response with the same request ID and arguments. Use a fresh key for each new operation. To keep a draft, call `apps_project_close` with the project ID, copy ID, generation and `discard: false`. Resume by passing the copy ID with a new request ID to `apps_project_open`. Use `discard: true` only to delete the entire working copy, including unsaved local files. An interrupted local open can resume from `preparing`. Repeat a pending discard to finish cleanup.

The Gateway reports limits for individual files, file count and open copies. Kept drafts count toward the copy limit. Review the entire selection before saving. Leave out credentials, databases, caches and secrets embedded in source. Pioneer rejects links, unsafe paths and common private files. The checks cannot detect every secret in arbitrary code.

Saving a revision leaves installations, running processes and application data untouched.
