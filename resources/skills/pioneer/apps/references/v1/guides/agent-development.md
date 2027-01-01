# Develop and inspect Apps with an agent

This contract covers Gateway `1.15.0` and `pioneer-system-apps` `1.8.0`. Select **Apps** in the composer for the current turn. It works in an empty workspace. Selecting an installed App separately makes its permitted tools and skills available. The development skill grants no access to those tools.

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

## Managed Linux environments

Select Apps in the current turn. In `apps_capabilities`, check `environments.available`, the operations list and the runtime state. The Gateway needs a supported hypervisor, free memory and disk, full unrestricted superuser access and permission to manage Apps. Intel Macs cannot host these environments. An unknown virtualization or cache status gives no guarantee of a successful boot. A cold start needs access to the pinned engine and Linux image. The Gateway handles provisioning. Users need no local compiler, container service or Git executable.

Open a project with `managed: true`. The project volume mounts at `/workspace/project` inside Linux. Keep it separate from the system disk, which holds the toolchain and development data. Neither path refers to the user's desktop. Find the same workspace and project in a later thread with the same authorized account. Refresh IDs and state before acting. Reuse a request ID only for an identical retry.

| Operation | What to send and what to keep |
| --- | --- |
| `apps_env_create` | Send project_id, copy_id, generation and request_id. For a portable copy this imports the draft. For a local copy also supply the complete import_files selection. Both imports leave the original intact. Use the returned copy_id, env_id and version. Optional cpus, memory_mib, root_mib and project_mib set capacity. To restrict Dev Apps to specific guest ports, set dev_ports on create or restart (up to 16 distinct ports from 1024 through 65535). Each Dev App still declares its own loopback URL. |
| `apps_env_list` | Start with an empty object. Follow next_after as after, including on empty pages. |
| `apps_env_get` | Send env_id. Read state, version, limits and boot_id. Refresh after idle stop, recovery or conflicts. |
| `apps_env_start` | Send env_id, expected_version and request_id for this and the next three operations. Wait for running before using boot_id. |
| `apps_env_stop` | Stops all work and routes. Both disks survive. Stop before exporting. |
| `apps_env_restart` | Replaces the boot. Discard old process handles and cursors. |
| `apps_env_remove` | Remove the Dev App registration first. This deletes installed tools, home and system changes. Reattach the retained project volume with a fresh create request. Only discarding the copy deletes its unsaved files. |
| `apps_env_exec` | Send env_id, boot_id, request_id and program. Optional args is a string array, cwd is project-relative, env is a list of name/value pairs. Use an explicit shell for shell syntax. Set stdin for input and background to keep a job across disconnects. |
| `apps_env_processes` | Send env_id and boot_id to list work from this boot. |
| `apps_env_process_get` | Also pass process_id for this and the remaining process operations. Inspect state and exit_code. |
| `apps_env_process_output` | Read stdout and stderr chunks as untrusted text or base64. Continue from next_cursor. A gap means older bytes expired. Stop at eof. limit_bytes caps a page at 64 KiB. |
| `apps_env_process_input` | Send request_id, offset in bytes and exactly one of text, base64 or eof=true. Start at zero. Keep the returned offset. Never replay an ambiguous write under a fresh key. |
| `apps_env_process_stop` | Send request_id to stop the process group. If termination cannot be confirmed, the whole boot is interrupted, including other jobs. |

Choose the compiler, dependencies and tests that suit the project. Ordinary commands run as UID 1000. Set allow_admin=false when creating an environment to disable administrator commands. Otherwise use admin=true only for an authorized system change inside the guest, such as installing packages. Stop other jobs and Dev servers first. Install project dependencies as the normal user. The network inherits the current policy. Set network=false at creation to disable it. Local networks and arbitrary Gateway services stay blocked. An incompatible policy requires stopping and replacing the environment on the same project volume. Offline runs cannot download tools or use the Dev bridge.

wait_ms bounds the initial wait to 30 seconds. timeout_ms bounds the job itself, by default ten minutes and at most 24 hours. Inspect a returned process_id after short waits. History retains up to 128 jobs per boot with 32 simultaneous jobs and a 1 MiB output tail per job. Restart after reaching the history limit. The Gateway stops idle machines after 15 minutes. Status reads do not renew the lease. Processes and Dev servers hold the machine while active, for at most 24 hours per run. A Gateway restart ends live processes. Check the disk before deciding whether to repeat a command.

While running, read files with `apps_project_read`. For `apps_project_edit` include the current generation and expected_sha256 of an existing file. Omit the digest only to create a new file. Commands can change files independently of generation. For a Dev App pass env_id, project_id, copy_id and a loopback HTTP url to `apps_dev_add`. Use a free port, start the server with `apps_dev_start` and bind the declared guest port. Use the App View origin for HTTP and WebSockets. Respect the forwarded host and scheme for HMR. A remote Desktop needs a dedicated HTTPS or Relay origin. Use HTTP MCP and selected skills. Guest stdio servers and host PTYs are unavailable.

Stop the VM, then call `apps_project_save` with files or file_manifest. The latter names a reviewed JSON array of relative file names on the volume. Keep generated output separate. Check the saved revision and refreshed generation. For `apps_package_prepare` pass env_id, project_id, revision_id, generation, request_id and a project-relative source_path to a release directory or ready tar.gz. The Gateway checks the saved files again. Preview the resulting package and check its fingerprint. Reuse the same package_id for test and working installations. Pass tested_id and tested_revision when promoting a tested build. A new package needs a fresh review.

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

## Run a Dev App

Select **Apps** in the thread where you want to work. Check `apps_capabilities.operations` and `development`. Dev operations require a superuser with App management rights, full local execution permissions and unrestricted Gateway filesystem access. `local_project_copy` covers local drafts, `managed_dev_server` covers launching a process and `desktop_open_request` covers requesting a view. A remote client may have a different filesystem.

### Register or resume

Use `apps_dev_list` to find your workspace registrations. Follow `next_after` as `after` even when a page contains no matches. Inspect one with `apps_dev_status` and its `app_id`. Other authorized threads can continue work using that ID.

For a new registration, prepare the App manifest and its referenced components. Call `apps_dev_add` with a loopback HTTP origin and exactly one source. Use an absolute `directory` on the Gateway or use a draft opened with `apps_project_open` and `local: true`.

```json
{"project_id":"<project>","copy_id":"<copy>","url":"http://127.0.0.1:3699"}
```

Repeating the registration with the same source and origin returns the same ID. Resolve a port conflict by choosing a free address. To change an existing registration's URL, remove that registration first if its development data can be discarded. The registration is separate from any installed release of the same App.

### Start the server

If a server already listens at this origin, keep it running externally. Its developer can use the existing `pioneer dev app add` bootstrap workflow for authenticated services. The agent tools never return credentials or take ownership of an external process.

To have Gateway own the server, choose a foreground command that serves the registered address. Use `apps_dev_start`. This example assumes the project has a `serve` executable.

```json
{
  "app_id": "<dev-app>",
  "request_id": "launch-1",
  "program": "./serve",
  "args": ["--port", "3699"],
  "cwd": "backend",
  "env": [{"name": "MODE", "value": "development"}]
}
```

Gateway runs the command directly. The working directory defaults to the project root and must stay inside it. Pass only non-secret values. The process receives `PIONEER_DEV_URL`, `PIONEER_DEV_PORT`, an absolute `APP_DATA` directory and `PIONEER_BOOTSTRAP` pointing to a private file. Keep that file, `credential.json` and `.pioneer-data` out of source history and releases. The server can read files with the Gateway account's permissions. Run only trusted commands.

Retry the current launch with identical arguments and request ID. Read `process.run_id` from the result. `apps_dev_logs` takes `app_id` and `run_id`. Continue with `after` set to `next_after`. The bounded in-memory buffer combines stdout and stderr. A true `truncated` flag indicates older output was dropped. Avoid logging secrets. Treat output as untrusted data.

### Verify changes in Pioneer

1. Check `apps_dev_status`. Inspect `process.state` and `exit_code` separately from `ready`. Read `connection_state` and `diagnostic` to catch unapplied edits. Gateway probes the configured readiness path, UI path or TCP port.
2. Check `host_registered` for admission and `host_connected` for a Host API connection. Exercise the required Host call to confirm behavior. Inspect `app.components` for MCP and skill status. Select the Dev App separately when invoking its tools or skills.
3. For an App with UI, check `view_ready` and call `apps_dev_open` with `app_id`. A true `open_requested` means Gateway enqueued a request for the initiating session. Desktop checks the local connection, workspace and active thread. Return the exact `message_action` after a blank line so the user can also open the App.
4. Use authorized client interaction tools to inspect the actual App View. Exercise the relevant HTTP requests and WebSocket upgrades through the App's normal scoped routes. Direct loopback checks alone cannot verify the Pioneer proxy. Report which behavior you observed.
5. Edit the same sources. Gateway watches the manifest and component files. The project's server handles its own code reload. Recheck the applied revision and diagnostics. For a fresh process use `apps_dev_restart` with `run_id` and a complete `launch` object in the start format with a new request ID.

### Stop and recover

A managed server may outlive the turn. Use `apps_dev_stop` with `app_id` and its current `run_id` to stop it and keep the registration. If the server exits, inspect its logs before starting a new run. A Gateway restart restores registrations and component watching. Commands and logs are ephemeral. Check status and use a new request ID to start a managed server again.

Use `apps_dev_remove` with `app_id` to end development and purge the registration's development data. Source files and external processes remain in place. Remove the registration before discarding a linked draft. Save selected sources and prepare a release separately when ready.

## Preview a release

Build and test the release with the project's own tools. Choose a directory containing `app.json` and just the files intended for distribution, or an existing wrapped `.tar.gz`. Read `package_limits` and `package_ttl_seconds` from `apps_capabilities`. Source history and release storage have different limits.

When `local_package_prepare` is true and the agent shares the Gateway filesystem, call `apps_package_prepare` with `{"source_path":"/absolute/path/to/release","request_id":"release-1"}`. The Gateway copies an archive or packages a directory. It does not execute build scripts. Use regular files and directories without links, credentials or repository metadata.

Both local preparation and remote upload start accept an optional pair of `project_id` and `revision_id`. The Gateway checks access to that revision. This records the sender's source reference. Reproducing the build is a separate check.

### Send from another machine

The selected Apps skill includes an optional Python 3 sender in `scripts/send_package.py`. It uses the standard library. Any client implementing the same protocol works.

1. Run `python3 send_package.py prepare /path/to/release` on the sender. The input may also be a tar.gz. Keep the returned `state` path local. The sender keeps a frozen archive and a random proof there.
2. Call `apps_package_upload_start` with a unique `request_id` and the returned `compressed_size_bytes`, `sha256` and `proof_sha256`. Keep the private proof and archive bytes out of the conversation. If the status is already `finalized`, skip to preview.
3. Run `python3 send_package.py send STATE ORIGIN PACKAGE_ID RECEIVED_BYTES CHUNK_BYTES` with the returned `package_id`, `received_bytes` and `transfer.chunk_bytes`. Use the trusted HTTPS origin of the same Gateway. On the Gateway machine, HTTP on 127.0.0.1 at `transfer.loopback_port` also works. The sender must be able to reach this endpoint.
4. Call `apps_package_upload_finish` with `package_id`. The Gateway verifies the size and SHA-256 before freezing the upload. Once finished, use `python3 send_package.py clean STATE` to remove the local copy and secret.

To implement a sender, generate 32 random bytes and encode them as 64 lowercase hexadecimal characters. Hash that ASCII string with SHA-256 to obtain `proof_sha256`. Encode both hashes in lowercase hex. Send successive binary PUT requests to `transfer.path` with `Authorization: Bearer SECRET` and `Upload-Offset: N`. Use at most `transfer.chunk_bytes` per request. Each 200 response gives the next `received_bytes`. Never follow redirects or use browser cookies.

For a lost response or HTTP 409, read `apps_package_get` and continue from the acknowledged offset. After a Gateway restart or turn change, select Apps again, run `python3 send_package.py resume STATE` and repeat start with the original request ID, source references and archive metadata, plus the fresh proof hash. This replaces the previous transfer grant. The same user in the same workspace can resume before expiry. A new build needs a new request ID.

### Read the preview

Call `apps_preview` with `{"package_id":"…"}` for a new installation. For an update include both `app_id` and `expected_revision` from `apps_get`. If the revision changed, refresh the installation and review the new comparison.

Check `ok` first. On failure inspect `code`, `message` and any manifest `diagnostic` with its field and code. Correct the release and prepare a new package. On success read `package.name`, `version`, `description`, `components`, `diagnostics` and `fingerprint`. The fingerprint identifies the verified tree. The archive SHA-256 identifies the exact transferred bytes. An update also reports `added`, `updated`, `removed`, `identity_resets`, `authorization_changes` and `supporting_files_changed`.

`finalized` means the transfer is complete. Preview validates the App and leaves the workspace unchanged. Keep the package ID and fingerprint with the review. `apps_package_discard` takes the package ID and cancels an upload or removes a candidate. The Gateway cleans up expired payloads on disk. PostgreSQL stores upload metadata and the accepted offset.

## Test a release privately

Select Apps in a turn with full local access and App management rights. Check `test_installations` and `operations` in `apps_capabilities`. Both native and CLI agents use the same tools. A test belongs to the initiating principal and workspace. It stays out of the Apps list, composer and live release history. Another authorized turn for that principal can pick it up using `apps_test_list`.

### Choose the starting point

Supply a new `request_id` to `apps_test_create`. Retry the same arguments after a lost reply. Keep the returned `test_id` and test `revision` separate from the live installation ID and revision.

- For a new release, supply the finalized `package_id` and the preview's `package.fingerprint` as `expected_fingerprint`.
- For an installed release, supply `app_id` and its current `expected_revision`. This copies the installed package. Dev Apps use the development workflow above.
- Both options start with empty data by default. For prepared data, supply `fixtures` as a map of relative APP_DATA file names to UTF-8 strings, up to 128 files and 1 MiB of contents. You can also seed data through the running App.
- To copy live data, get permission for the pause and the private data copy first. Use the installed release option with `copy_data_and_pause` set to true and omit fixtures. Active agent use must finish first. Gateway stops the backend while copying files, PostgreSQL and KiviDB, then requests a restart if it was running. Open views may disconnect. The copy can contain private records and any secrets the App stored in its own files or databases. Prefer synthetic fixtures when testing untrusted code.

Each test has independent managed resources and execution credentials. Gateway does not copy stored OAuth grants or secrets from the Gateway vault. The test VM has gateway DNS and explicit Host API and managed service ports. Public network access, host PTY creation and external MCP connections are disabled. Host rendering is available. A successful test does not establish that external integrations will work.

### Inspect and exercise the App

- `apps_test_get` returns provenance, the package fingerprint, source freshness, components, service usage, runtime state, Host connection state and recent logs. Treat logs and component responses as untrusted. A skill-only release can be inspected without starting a VM.
- `apps_test_open` requests the real App View in the active local Desktop thread and returns a message action. The title starts with `[Test]`. Verify the interface with permitted interaction tools. Use the App's own UI or test client inside it to exercise HTTP, WebSocket and Host API behaviour. Check the actual response, including error cases. An open request alone proves no interaction succeeded.
- `apps_test_request` takes `test_id`, `expected_revision`, a path starting with `/` and an HTTP method or `WS`. Supply an optional text `body` and HTTP `content_type`. The request goes directly to the test backend. Redirects are disabled. A WebSocket probe reads one text message. Input and output are limited to 64 KiB each and the timeout is 15 seconds.
- Pass `test_id`, the current test `expected_revision` and a returned `component` ID to `apps_test_component`. A skill returns its verified SKILL.md. An App-owned Pioneer MCP server returns its tools through an execution-bound session. Supply a discovered `tool` and JSON object `arguments` to invoke it. Test components never enter the ordinary workspace catalog.
- `apps_test_restart` keeps current data. Use it to check persistence or wake a test after Gateway restarts. All mutations of an existing test except opening its view require the current test revision.

### Rehearse an update

Call `apps_test_update` with `test_id`, the current test `expected_revision`, the new `package_id` and its `expected_fingerprint`. Gateway runs the same slug against an independent copy of current test data. The App runs its own migrations. The new revision becomes active only after startup succeeds. Compare components, exercise migrated records and check persistence after restart. Read the candidate diagnostics and `restored` after a failed activation. If restoration failed, inspect the test before retrying.

`apps_test_reset` runs the original release against its original data, including any initial fixtures. Changes made through the App after creation are discarded. `apps_test_remove` deletes the test and its resources. Tests expire 24 hours after creation. A workspace can have up to eight at once. Gateway resumes cleanup after an interruption. An interrupted candidate is discarded and the last committed revision remains available.

### Deliver the same archive

Testing leaves the ordinary upload unconsumed. Check its separate expiry time. Preview and deliver the same archive with `apps_install` or `apps_update`. To bind delivery to a rehearsal, include both `tested_id` and `tested_revision`. Gateway checks ownership, the active test revision, package ID, SHA-256 and fingerprint. For a copy of an installed App, it also checks the original installation ID and revision. If the live revision changed, prepare a new rehearsal. An accepted deferred update keeps the normal durable package and revision checks.

Only the package is delivered. Live activation runs migrations again against current live data. Test files, records and credentials stay private. Testing is optional.

## Install and open an App

After a successful install preview, pass the same package ID and the value of `package.fingerprint` to `apps_install`.

```json
{
  "package_id": "<package ID>",
  "expected_fingerprint": "<fingerprint from the install preview>"
}
```

The Gateway checks the upload owner, workspace, expiry, archive digest and package contents again. It installs the reviewed files even if the source directory has since changed. Local and remote uploads use the same operation. Existing Apps permissions and the turn's approval policy apply. Check `apps_capabilities.operations` on each turn. Selecting the skill alone grants no installation rights.

The response includes `app_id`, `installed`, `app` and `runtime`. If a reply is lost, retry with the same two arguments. The Gateway looks up the installation even after the temporary upload has been removed. A replay reports the current state. Inspect an interrupted installation in Apps before attempting another build.

- Read `apps_runtime_info` with `app_id` while the runtime prepares or starts. A value of `ready` means the runtime is available. A startup failure can leave the App installed. Check the diagnostic, resolve any configuration or host problem, then use `apps_start` with that ID to retry. An App with only native components may have no managed process.
- If `app.configuration_required` is true, inspect the visible components for an authorization request. Open the existing configuration surface in Pioneer. Keep credentials out of messages.
- For an App with a UI, call `apps_open` with `app_id`. Put the returned `message_action` on its own final line outside code blocks. Desktop and Mobile render a button below the message. Each click asks the Gateway for a new view using the reader's current session. The message contains only the workspace and installation IDs. If the App was removed or access changed, the reader cannot use an old message to bypass that change.
- For `apps.no_ui`, explain which skills or tools the App provides. Installations do not automatically select their components for the conversation.

### Find the source of an installed release

Select **Apps** in the new thread and call `apps_get` with the installation ID. Its `release` identifies the installed package, version, fingerprint, archive SHA-256 and time. The installing user can also see the source project and revision when supplied and permitted. The link survives upload cleanup. The project stays private to its owner.

To look up installations from a project, call `apps_project_get` with `project_id`. Read `installations` and pass `next_after_release` as `after_release` for the next page. A saved source revision, a published release and the installation's technical revision have different lifetimes. Saving more source changes leaves the installed release untouched. Update previews remain read-only.

## Update an installed App

Select **Apps** in an ordinary thread. Check `apps_capabilities.operations` for the tools available to this turn. The `updates`, `deferred_updates` and `release_history` flags reflect access. `activation_recovery` describes the Gateway's recovery support. A registry installation keeps its original update channel. Use the Dev Apps workflow for a development installation.

If the user refers to an App selected in this turn, `apps_capabilities.selected_apps` gives its `app_id` and selected `revision`. Several Apps can be selected at once. Ask which one the user means if the target is ambiguous. The same installation can be used in many threads. Selecting it for use grants no permission to update it.

1. Find the installation with `apps_list`. Read `apps_get` and keep its `id` and numeric `revision`. The installation revision changes when someone modifies the installation. It is separate from the version string in the manifest.
2. Use `release.project_id` and `release.revision_id` to open the released sources with `apps_project_open`. The project head may contain unrelated work. If the release has no accessible source reference, locate an authorized checkout or ask the user where to find the source. A package fingerprint alone cannot identify a source revision.
3. Work in a separate copy. If the head has advanced, pass `"preserve_head": true` to `apps_project_save` to save a revision based on the copy's original revision and leave the project head untouched. Use the returned revision ID for this build. The project history includes these revisions.
4. Build and check the candidate using the project's own tools. Prepare a package with its project and revision IDs. Call `apps_preview` with the package ID, installation ID and observed installation revision.
5. Review component changes and `changes.previous_resources`, `changes.requested_resources` and `changes.runtime_changed`. Check for sign-in changes, removals and identity resets. When `confirm_changes_required` is true, review the effects with the user before setting `confirm_changes`. The turn's approval policy still applies.

For example, if the installation revision was 7, the agent can call `apps_update` with these arguments after a successful preview.

```json
{
  "app_id": "<installation id>",
  "expected_revision": 7,
  "package_id": "<staged package id>",
  "expected_fingerprint": "<package.fingerprint from preview>",
  "confirm_changes": false,
  "apply_when_idle": true
}
```

If the App is free, the Gateway applies the update immediately. With `apply_when_idle` omitted or false, a busy App returns `apps.in_use` and nothing is scheduled. A stale revision always requires a fresh comparison.

### Hand off a busy App

Set `apply_when_idle` to true when the user wants the reviewed update installed as soon as the App is free. If the response has `pending: true`, report the `update_id` and finish the turn. The requesting agent can itself be keeping the App busy. The Gateway waits for active work, including attached tasks and child executions. The client can disconnect. The prepared archive stays on the Gateway while the request is pending.

The Gateway processes requests in order for each installation. It checks the initiating user's current rights, the selected skill, the archive digest, the preview fingerprint and the installation revision. If one update wins, another request based on the old revision ends in `conflict`. Start with the current release and prepare a new package. Unpublished source copies remain available.

| Operation | Arguments and result |
| --- | --- |
| `apps_updates_list` | List your pending requests in this workspace. Filter by `app_id` and pass `next_after` as `after` for another page. |
| `apps_update_get` | Pass `update_id` for state, history, diagnostics, delivery status and permitted release details. |
| `apps_update_cancel` | Pass `update_id` to cancel a queued request. Once activation starts, inspect its outcome before making further changes. |
| `apps_update_resume` | For `authorization_required`, select Apps in an authorized turn. Review the original preview and pass `update_id`, `app_id`, `expected_revision`, `expected_fingerprint` and the same `confirm_changes` value. |

A request may wait for another update (`blocked`) or active work (`waiting_for_idle`). `applying` and `recovering` mean the installation is changing. The Gateway posts the final result in the original thread if it still exists and access allows delivery. A successful update with a UI includes an Open button. An old Open button still targets the same installation. If delivery is unavailable, look up the request from another authorized turn.

After a lost reply, repeat the original arguments. The Gateway uses the package ID to find the saved outcome or resume the exact pending update. If `unchanged` is true, the verified package already matches the installation. The original source reference stays in place. If `updated` is true, the release passed activation. Check `release.current` before describing a replay as the active release. Check `runtime` and `app.configuration_required` separately. Call `apps_open` with the same installation ID for an App with a UI.

### Inspect releases and recover from a failed update

Call `apps_releases_list` with `app_id`. Pass a non-null `next_before_revision` as `before_revision` to read older entries. Use `apps_release_get` with `app_id` and `release_id` for one entry. The history covers recorded agent deliveries, including failed activations. Each entry includes the outcome and the previous release ID when known. Only the project owner with source access can see its project and source revision IDs. Repeating a version label or building identical files does not establish which source revision was installed.

The Gateway checkpoints managed files and resources before the candidate can modify them. If activation fails, it attempts to restore the previous package, components and managed data. External services need their own recovery strategy.

- `apps.activation_rolled_back` means the previous state was restored. Inspect the release diagnostic before preparing a corrected build.
- `apps.update_pending` means the outcome is unsettled. Inspect `apps_get.update` or `apps_runtime_info.update` and retry the original request.
- `apps.recovery_failed` means restoration still needs attention. Keep the installation and its checkpoint. Inspect the diagnostic and resolve the cause before retrying.

To bring back an earlier feature after a successful update, open the older revision and check it against today's data. Adapt the code or supply a compatible migration as needed. If you already have a compatible archive, stage it with a fresh package ID. Preview and apply it as a new release. Restoring yesterday's database could erase records created since then.
