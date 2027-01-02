# Apps agent integration · Stages 1–6

Target release: Gateway `1.16.0`, system skill `pioneer-system-apps` `1.8.0`.
This is a source review and an acceptance plan. The tests, documentation comparison, builds, real providers and deployed Gateways have not been run for this change. No row represents a passing runtime check.

Paths below are relative to the Pioneer repository. The companion documentation lives in the separate `pioneer-docs` repository.

## Stage 1 acceptance matrix

| # | Agreed condition | Implementation and evidence to inspect | Verification remaining |
| --- | --- | --- | --- |
| 1 | Apps system domain | `crates/tools/src/domain.rs` defines the four inventory operations, project operations and package delivery. `lib.rs` removes the domain from ordinary request schemas. `permissions/mod.rs` and `crates/gateway/src/authorization/catalog.rs` classify the reads. `message/apps/tools.rs` handles errors and records the operation and outcome without arguments. | Domain, authorization and request_tools tests |
| 2 | Empty workspace | `message/artifact_tools.rs` and `message/turn_handlers.rs` register by skill and execution policy independently of package inventory. `selected_apps_reads_share_inventory_scope_and_revocation` reads capabilities and an empty list before seeding any App. | Run the empty inventory scenario |
| 3 | Explicit system skill | `resources/skills/bundled-system-skills.toml` and `pioneer/apps/SKILL.md`. Workspace loading forces explicit selection, policy writes cannot enable implicit use, and invocation checks the system ID, owner, slug, version, explicit reason and current projection. `system_skills.rs` exercises resolution and export. | Verify composer selection, following unselected turn and stale binding |
| 4 | Release documentation | `references/v1/contract.json` pins versions and 17 guide digests. `apps_reference_matches_this_gateway_and_the_reviewed_docs_snapshot` checks the embedded bundle. `scripts/sync-apps-reference.py` compares approved source pages. `pioneer-docs/develop-apps/agent-development.mdx` documents the tools. | Run comparison and bundle test |
| 5 | Four installation discovery reads | `message/apps/tools.rs` exposes capabilities, keyset-paginated list, details and runtime info. Strict inputs reject workspace overrides, log requests and arbitrary paths. `message/packages.rs` and `message/apps/ui.rs` share service reads with the RPCs. | Schema, pagination, inventory and runtime tests |
| 6 | Native and external agents | `crates/agent/src/chat/mod.rs` passes active skills. `turn_mcp/native_tools.rs`, `cli_runtime/context.rs`, `cli_runtime/acp_mcp.rs` and `mcp_service.rs` connect CLI discovery and execution. `message/tests/apps_tools.rs` covers Codex, Claude, OpenCode and ACP via recording sessions and real Gateway handlers. | Run fixtures and actual supported clients |
| 7 | Real target capabilities | `crates/protocol/src/apps.rs` defines the response. Gateway reads its own host, runtime installation marker, recovery state, image catalog, developer constraints, Host API and package limits. `apps/resources.rs` bounds read-only probes. PostgreSQL checks the private server catalog, KiviDB checks a live process or an idle companion. No tenant or VM is created. | Compare a supported and unsupported host, idle, missing and running services, timeouts and the extension allowlist |
| 8 | Current user and execution | `apps_access` checks the agent envelope, execution lease, initiating user, workspace discovery policy and per-tool permissions. `cli_apps_tools` intersects frozen bindings. `revalidated_turn_skill_bindings` checks the persisted projection before every call. | Exercise denial, collaboration and resume |
| 9 | Disclosure boundary | Package inventory applies existing skill and MCP disclosure rules. `summary`, `details` and `notice` expose selected fields and fixed diagnostic text. No raw logs, registry records, upload IDs, commands, environment, credentials or developer paths. `plugin_c2_tests.rs` adds checks around disabled MCP and native secret overrides. | Execute member, admin and secret regression scenarios |
| 10 | Revocation and workspace change | CLI matrix switches the connection to a second workspace, rejects retargeting, returns to the original workspace, disables Apps and retries previously obtained native and CLI handlers. | Scenario written, execution pending |
| 11 | Local and remote Gateway | Direct Gateway handler and WebSocket fixtures plus remote guide retrieval by topic. The WebSocket test uses loopback with a fixture principal. It does not exercise a deployed remote endpoint, relay or interactive authentication. | Real local and remote sessions pending |
| 12 | Existing installed Apps | Existing Apps RPCs, package selection, MCP usage and developer workflows remain separate from discovery. `plugin_c2_tests.rs` covers package selection, dev refresh, registry changes, secret overrides and damaged installations. | Regression execution pending |
| 13 | Automated tests added | Unit tests in the tool, authorization, skill, resource and package paths. Gateway matrix in `crates/gateway/src/message/tests/apps_tools.rs`. | Test sources added. Compilation and execution pending |
| 14 | Ordinary user thread end to end | `selected_apps_in_a_user_thread_over_websocket` checks the foreground answer. `selected_apps_in_a_collaborative_thread_over_websocket` follows the detached Task delivery back to the original request. Both require the live answer, the same answer on the timeline, all four discovery operations and an unchanged installation. | Scripted test and real user-thread acceptance pending |

## Developer reference maintenance

The public guide and the skill index identify the release. The bundled articles cover the manifest, runtime, both SDKs, HTTP and WebSocket, storage, Host API, agent tools, skills, development, packaging, testing and troubleshooting. Lifecycle notes cover update, recovery and removal. Examples document platform contracts without prescribing a stack.

For a release change, review the Gateway and SDK contracts, update the public pages, skill metadata, `SKILL_VERSION`, overview and version pair in `contract.json` together. Maintain the list of source pages there and the links in `index.md`. Run `python3 scripts/sync-apps-reference.py /path/to/pioneer-docs --write` to refresh reviewed snapshots. Omit `--write` for a read-only drift check. The comparison reads a local checkout and requires Python 3.11 or newer. The Gateway bundle test needs no docs checkout. An updated digest attests to content parity only. Review semantic compatibility separately.

## Live acceptance procedure

Repeat with local and remote Gateways that have distinguishable resource configurations. Use an ordinary collaborative thread, a supported provider and a workspace without installed Apps. Record Gateway version, target, client and runtime kind, without private data.

1. Open a turn without Apps. Verify no Apps reads are callable. Select Apps in the composer for the next turn. Ask for target capabilities and inventory. Compare `topics` and `manifest` with the release bundle. Confirm an empty list and no provisioning.
2. In a workspace with existing installations compare IDs, descriptions, revisions and visible components with the Apps UI. Include an App without MCP, a disabled component, a Dev App and a registry release. Check enabled state, execution and diagnostics separately. Verify optional measurements under both disclosure policies.
3. Repeat from an external runtime. Inspect the exported skill and its reference files. Check the returned target against the Gateway host. Confirm no files from the client machine are needed for guide retrieval.
4. Disable access during an active turn. Retry from the old binding. Change workspace and start a new turn. Confirm the old scope cannot observe the new inventory, no unauthorized metadata is returned, and a fresh unselected turn cannot call Apps.
5. Use a previously installed App through its own selection. Verify its existing tools still respect their independent grants. Compare installation revisions, data and runtime state before and after discovery.

The four inventory operations remain read-only. Project operations affect source history and working copies. They leave installed Apps, packages, Dev Apps and the registry alone.

## Stage 2 acceptance matrix

This matrix maps each requirement to its implementation. Verification by execution remains pending. Gateway references below use `crates/gateway/src/message/apps/tools/`. The store is `crates/crud-packages/src/app_projects.rs`.

| # | Requirement | Implementation and review point |
| --- | --- | --- |
| 1 | Empty workspace | `projects.rs` creates the project using workspace and initiating user. |
| 2 | No installation | The project foreign key targets workspace. The Gateway fixture verifies that the installation list stays empty. |
| 3 | No manifest | `crates/apps/src/project.rs` accepts an empty initial tree and arbitrary source paths. |
| 4 | Stable ID | Creation keys are scoped to workspace and owner. Display names can repeat. |
| 5 | Editable copy | `prepare`, `open`, `edit` and `sources.rs` support portable trees and local directories. |
| 6 | Initial and later saves | `save` inserts a revision, publishes the head and advances the draft generation in one transaction. |
| 7 | Immutable versions | Revision rows reference immutable Git commits. Edit and discard operate on a locked draft identity. |
| 8 | History | `history` pages by project clock. Each save advances it under the parent lock. |
| 9 | Thread lifetime | The source tables have no dependency on a thread or turn. The CLI matrix discovers the project from another thread. |
| 10 | Gateway lifetime | PostgreSQL metadata and per-project bare Git repositories under the persistent runtime home. The store fixture reconnects through another pool. |
| 11 | Agent or model change | The initiating user owns the project. No provider or model ID participates in lookup. |
| 12 | Historical copy | `prepare` accepts an exact revision. Read-only users can use `read` directly with its ID. |
| 13 | Unfinished changes | `get` with a copy ID compares the portable tree ID or local files against the saved base. |
| 14 | Preserve existing edits | Checkout uses a separate path. Reopening the same draft retains its bytes. |
| 15 | Independent concurrent copies | New opens use project, thread and request ID. Explicit resume uses the stored copy ID. |
| 16 | Concurrent saves | The store rechecks generation and head after obtaining the project lock. A conflict exposes the current head and retains both drafts. |
| 17 | Existing directory | `source_root` and `capture` import selected files from an authorized Gateway directory. |
| 18 | Pinned Git source | `check_git` validates the local checkout and subdirectory. `matches_commit` compares selected contents and executable bits. |
| 19 | Uncommitted changes | Checkout status and saved source association are separate. Changed files get a managed Git commit. |
| 20 | Inaccessible source | `get` distinguishes changed or unavailable sources from inaccessible Gateway paths. Saved history remains readable. |
| 21 | Detach safely | Store detach clears the reference. Filesystem cleanup targets only the generated draft path. |
| 22 | Workspace isolation | Owner and workspace filter every parent query. All child lookups filter by the authorized parent. |
| 23 | Separate read and edit authority | `crates/tools/src/permissions/mod.rs` checks file policy and per-operation tool grants. Host paths require additional authority. |
| 24 | Installation access independent | Only the explicitly selected system skill admits Apps operations. No project lookup by installation ID. |
| 25 | Revocation | `AppsHandler::authorize` reloads the current execution and skill bindings. Project calls recheck before publication and delivery. |
| 26 | Avoid implicit secrets and data | Explicit file selections, isolated portable edits, regular-file checks and private-file guards in the source tree. Arbitrary content still needs review. |
| 27 | Interrupted save | Git objects are pinned before SQL publication. The next writer reconciles pending refs against committed metadata. Local checkout uses a temporary directory and recoverable preparation state. |
| 28 | Lost responses | Stable creation, copy and revision keys, request fingerprints and generation checks prevent duplicate effects. |
| 29 | Limits and cleanup | File size, count and draft limits, streamed import, Git blob reuse, temporary directory guard and repeatable discard. |
| 30 | Native agent | Existing explicit skill materialization feeds the same Apps handler used by the project fixtures. |
| 31 | CLI | The existing Apps family projects schemas and intersects with frozen bindings. `exercise_projects` alternates native and CLI calls. |
| 32 | Capability discovery | `projects::capabilities` includes authorized operations, source types, access modes and limits. |
| 33 | Explicit selection | The system ID and host selection policy remain unchanged. The exported skill version is 1.5.0. |
| 34 | Authorization, audit and diagnostics | The authorization catalog distinguishes mutations. Logs record operation and outcome. Known failures have bounded explanations. |
| 35 | Developer guidance | `resources/skills/pioneer/apps` and the companion `develop-apps/agent-development.mdx` cover this contract. |
| 36 | Regression coverage | Source tree, filesystem, Git, migrated schema, repository concurrency and cancellation, permission matrix, Native and CLI fixtures. |
| 37 | Installation compatibility | Source operations never call package activation, Dev registration, process launch or registry publication. Repeat the stage 1 matrix after upgrade. |

### Cross-thread acceptance

Start in an empty workspace. Create two equally named projects, edit a portable copy and save it. Keep an unfinished edit, close the thread and restart the Gateway. Select Apps in a new thread with another model. Find the project by ID, compare the kept copy with its base and read the previous revision. Open two copies, save from one and attempt to save the other. Confirm the conflict preserves work. Merge the intended edits and save against the observed head.

Inspect the project's private bare repository under the Gateway runtime home's `app-projects` directory. Save the same selection twice, then change one small file. Check that the first two commits share their tree, the third shares every untouched blob and all three are reachable from the branch. Confirm PostgreSQL stores only metadata and object IDs. Interrupt publication before and after the SQL commit. On retry, check that the pending ref is gone, the head matches the database and every retained draft has a ref. Repeat with no Git executable on the Gateway, then with a recording stub named `git` first on its PATH. Expect identical project behavior and no invocations of the stub, including after saves and discards.

Repeat using a shared local filesystem, then a separate CLI filesystem. Attach a Git checkout with a subdirectory. Change one tracked file, select it and compare the saved association with the clean case. Disconnect the checkout, inspect diagnostics, read a saved version and detach. Verify the original files remain untouched. Revoke access during an edit, retry with the old binding and inspect the result from a fresh authorized turn.

## Stage 3 acceptance matrix

Source review covers the twenty agreed cases below. Runtime verification is pending for every row. Paths under `message` and `transport` refer to `crates/gateway/src`.

| # | Condition | Implementation and verification |
| --- | --- | --- |
| 1 | Ready archive | `message/apps/tools/delivery/archive.rs` copies a bounded file and hashes the staged bytes. The staging test compares both archives. |
| 2 | Release directory | The same module streams a wrapped tar.gz. The staging fixture checks executable bits, link rejection and cancellation. |
| 3 | Separate filesystems | `scripts/send_package.py` in the Apps skill prepares either input on the sender. The Gateway accepts PUT at `/storage/app-packages/{id}`. Verify against a remote HTTPS origin. |
| 4 | Large transfers | `app_packages.rs` accepts metadata only. The HTTP handler bounds each body and the sender streams chunks. Verify maximum sizes and interrupted network traffic. |
| 5 | Disk storage | Migration 34 adds ownership and provenance to the existing upload row. `payload.tar.gz` lives under the delivery root. Check disk usage and the row after transfer. |
| 6 | Immutable candidate | Only receiving sessions accept bytes. Finish checks size and SHA-256. Preview repeats those checks. The fixtures change the original file and corrupt a staged file separately. |
| 7 | Valid release | `preview_agent_package` uses the shared extraction, architecture selection and package plan. `exercise_delivery` previews a wrapped release in an empty workspace. |
| 8 | Invalid release | Check `ok`, code and remediation for a broken archive and digest mismatch. A manifest error includes the validator's field and code. |
| 9 | Corrected build | Change the release, choose a fresh request ID and preview again. Reusing a key with different upload metadata returns a conflict. A local retry returns the original staged bytes. |
| 10 | New installation preview | Inspect the package identity, description, components, fingerprint, diagnostics and expiry. Check the empty inventory afterward. |
| 11 | Update preview | `packages/lifecycle.rs` shares comparison and disclosure. `app_update_preserves_native_mcp_secret_override` compares all six change fields and the preview package before applying the client update. |
| 12 | Target revision | Target fields must be paired. The parent lock checks the current revision. The same update fixture submits a stale revision and checks the stored revision. |
| 13 | Isolation | `owned` checks initiating principal, workspace, App purpose and owner variant. The ownership fixture changes each independently. Project references use the scoped revision lookup. |
| 14 | Revocation | `AppsHandler::authorize` checks selection and execution authority. `exercise_cli` revokes a live skill and retries a pending transfer and metadata read. |
| 15 | Interruptions and restart | `exercise_delivery` drops the in-memory proof, resumes from the persisted offset and repeats finish. Also restart a Gateway with the same storage and database, then resume from a new selected turn. |
| 16 | Temporary storage | Test discard, repeat discard and run the control worker past expiry. Check cleanup of cancelled staging and extraction. Repeat on a volume with insufficient space. |
| 17 | Native and CLI | The same fixture starts natively, resumes through frozen MCP bindings and compares both previews. |
| 18 | Skill and docs | Apps 1.2.0 includes the sender and the release guide. Check the guide against the public page and review the explicit selection rule. |
| 19 | Client compatibility | The schema fixture preserves connection uploads on upgrade and downgrade. Client admission requires the original transfer owner and connection. Existing installation and update fixtures still use client uploads. |
| 20 | No application changes | The agent path stops at the plan or comparison. It does not consume a client upload, create an installation, launch code or apply a migration to App data. Compare installation revision, data, enabled state and execution before and after both previews. |

### Stage 1 review after delivery changes

- Items 1–3. Stage 3 exposed twenty operations. Stage 4 adds three. Registration still requires the selected system skill, including with no installations. The workspace policy prevents implicit activation.
- Items 4–7. The release metadata and guide changed together. The four discovery reads, common Native and CLI handlers and live Gateway limits remain in place. Capabilities now also report local preparation access and upload lifetime.
- Items 8–10. Inventory visibility and turn authorization still apply. Delivery adds owner checks, an execution-bound sender proof and authorization before returning a preview. App update previews use the caller's component disclosure policy.
- Items 11–12. Remote reference access and client installation paths remain available. An agent upload has no connection ID and cannot satisfy client reservation checks.
- Items 13–14. The existing scripted WebSocket user-thread scenario remains in the suite. Delivery coverage extends the Native and CLI fixtures. Compilation, execution and live acceptance remain pending.

## Stage 4 acceptance matrix

This is a source review. The last column names the evidence in this change and the scenarios to exercise on a running system. No runtime pass is implied. Paths starting with `message/` are relative to `crates/gateway/src/`.

| # | Agreed condition | Implementation and verification |
| --- | --- | --- |
| 1 | First installation in an empty workspace | `message/tests/apps_tools.rs::exercise_install` installs the first App before inventory fixtures are inserted. |
| 2 | Separate filesystems | The test uses HTTP upload chunks. Both upload modes finish in `message/apps/tools/delivery.rs` using only a package ID and fingerprint. |
| 3 | Exact fingerprint | `install_agent_package` compares the loaded tree with the preview fingerprint before reserving anything. The mismatch case checks for no receipt. |
| 4 | Damaged, altered or expired candidate | `Session::execute` checks owner, active status, bytes, size, SHA-256 and finalization. The installer rematerializes the archive and checks platform support. The reservation checks expiry again. Exercise tampering and expiry during preparation. |
| 5 | Initiating owner and workspace | `owned`, scoped receipt lookup and `reserve_owned_package` bind the workspace, owner, application purpose and package identity. Repeat with a different user and workspace. |
| 6 | User and agent authority | `apps_access`, `admit_app_management` and `agent_can_install` intersect the current user, workspace capability decisions, execution authority and the agent's persisted and live grants. `role_registry.rs` covers narrow roles. |
| 7 | Approvals | `crates/tools/src/permissions/mod.rs` binds the request payload. Installation respects write, execution and MCP policy. Start respects execution policy. The permission matrix covers full, automatic-edit and supervised profiles. |
| 8 | Revocation | `AppsHandler::authorize` checks the current skill and execution on each request. Admission runs again before reservation, recovery and start. The client requests a new view on click. Exercise revocation during preparation and after sharing a message. |
| 9 | Shared installer | Client, registry, development and agent callers converge on `install_package_for` and `complete_fresh_install`. Only authenticated client calls use a connection ID. |
| 10 | Ordinary Apps inventory | The installation uses the package parent, standard publication and Apps change notification. The test checks inventory before and after replay. |
| 11 | Declared components | Skill and MCP installers retain the reserved child IDs, native ownership and component error handling. The fixture checks the skill. Exercise an MCP requiring sign-in as well. |
| 12 | Existing user data | The shared installer creates the ordinary data directory and calls `prepare_fresh_app_storage` for native storage, databases and OAuth. Check that user records survive a restart. |
| 13 | First release | Migration 35 adds `app_release`. The immutable package ID identifies this first release. Reservation, completion and interruption update the receipt in the same transactions as the parent. |
| 14 | Known source revision | The project and revision come from the verified upload owner record. This is provenance supplied by the sender. Reproducibility is outside this contract. |
| 15 | Upload cleanup | The only release foreign key points to the installation. The schema fixture covers this constraint and reversal. `exercise_install` reads the release after the payload is removed. |
| 16 | A different agent in another thread | `apps_get.release` and paginated `apps_project_get.installations` support navigation in both directions. The CLI fixture reads the release in a separate turn and thread. |
| 17 | Independent project access | `app_details` requires the owner and both source operations before disclosing IDs. Project lookup remains scoped to the initiating user. Check with another workspace member. |
| 18 | Explicit start | `apps_start` takes the parent lock, verifies workspace, state and enabled flag, and calls `admit_app_use_locked`. It can retry a failed launch. |
| 19 | Live runtime status | Both lifecycle results and `apps_runtime_info` read `app_runtime_info_for`. Check waiting, preparing, starting, ready, failed and stopped states without returning logs. |
| 20 | Installation and execution failures | The response separates installation state, component status, configuration needs and runtime diagnostics. Verify a failed runtime leaves an installed App and startup retry preserves its ID. |
| 21 | Open from a thread | `apps_open` supplies a stable reference. Desktop and Mobile share each platform's workflow action footer. Verify normal and floating Desktop conversations, Mobile, restart, expired access and removal. The client acquires and closes its own view. |
| 22 | Apps without UI | `open_action` returns `apps.no_ui`. The fixture checks a skill-only App. A managed process is optional. |
| 23 | Retry without duplicates | The per-upload lock, unique receipt, parent and atomic consumption serialize publication. Another thread retries the same request and checks the single installation. |
| 24 | Interrupted operations | `interrupt_unfinished` and `recover_unpublished_apps` reconcile startup. `resume_agent_install` fences the initial revision, validates disk contents and existing child identities, then rejoins the installer. Interrupt before and after reservation, a native commit, reload and activation. |
| 25 | Native and CLI | `apps_bundle`, CLI definitions, frozen bindings and the permission broker use the shared schema and handler. The fixture crosses the Native and CLI boundary. |
| 26 | Skill and docs | Explicit Apps 1.5.0 includes the release procedure, verified guide digest and matching public guide in `pioneer-docs`. |
| 27 | Existing client and developer installations | Connection-owned reservations, registry metadata, development setup, OAuth and notifications remain on the original paths. Repeat the client installation, removal and development fixtures. |

### Cumulative source review

The four matrices cover 98 conditions. The following notes record which earlier boundaries the installation changes touch.

- Stage 1, 1–7 and 8–14. Stage 4 introduced the installation, start and open operations. Discovery remains available independently of install rights. Selection, disclosure, turn binding, revocation, Native and CLI paths stay in the same domain. Existing user thread and read fixtures are retained.
- Stage 2, 1–16, 17–29 and 30–37. Project creation, draft concurrency, history, Git storage, local attachment, detachment and cleanup do not depend on installation. Project reads add a bounded owner-scoped release lookup. No source bytes enter the new table.
- Stage 3, 1–9, 10–16 and 17–20. Preparation and transfer still support separate filesystems. Finalization and preview do not install. The agent install consumes only a finalized upload and rechecks the reviewed content. Client upload ownership remains distinct.
- Stage 4, 1–27. The operations added here stop at first installation, runtime admission, discovery and a user-initiated view. Agent updates, rollback, development servers, test environments and in-app chat remain separate work.

## Stage 5 acceptance matrix

The implementation extends the Apps tools and the package lifecycle. The checks below identify source paths, automated fixtures and live scenarios for review. They do not report test execution. The cross-thread fixture starts in `message/tests/apps_tools.rs` and continues through `exercise_install` and `exercise_update`.

| # | Requirement | Implementation and verification |
| --- | --- | --- |
| 1 | Discover an installation in another thread | The second CLI thread calls `apps_list` and `apps_get` using the installation ID. The first thread supplies no transcript. |
| 2 | Identify the active release | `apps/tools/releases.rs::current` requires committed execution, installation, workspace, release ID, state and fingerprint. The fixture revisits the first fingerprint under a different release ID. |
| 3 | Open the exact released source | The release carries the project and revision IDs from its staged upload. The fixture opens that revision after another save moves the project head. |
| 4 | Preserve unpublished work | `preserve_head` pins a gix revision and checks the copy generation and base under the project lock. The fixture reads both the new release source and the other draft's saved content. |
| 5 | Check source access separately | Release projection checks the owner and both project operations. Opening a project also checks the current user's scope. Repeat with a member who can see only the installation. |
| 6 | Handle unavailable sources | A manual installation without provenance has no inferred source. The fixture expects empty history. For missing source objects, follow the guide's authorized checkout procedure. |
| 7 | Prepare another release | `apps_package_prepare` and the upload path accept the chosen project and revision. The delivery session checks the pair against the user's project. |
| 8 | Support separate filesystems | The fixture streams the archive through the proof-bound chunk endpoint and finalizes it before preview. The second thread applies it by ID. |
| 9 | Compare the two packages | `apps_preview` calls `compare_package_update` against the observed installation revision. An identical verified tree returns unchanged without a new activation. |
| 10 | Show component and permission changes | Preview exposes additions, changes, removals, identity resets, authorization changes, old and requested resources and runtime changes. Check `confirm_changes_required` with a new MCP member and a resource change. |
| 11 | Verify the package fingerprint | The update decodes and verifies the staged tree again. The fixture submits a different fingerprint and checks that the upload remains available. |
| 12 | Fence concurrent updates | The caller supplies `expected_revision`. Parent admission and the transactional mutation check it again. The stale fixture checks rejection before reservation. |
| 13 | Enforce user and agent authority | `apps_access`, `agent_can_install` and `admit_update` check the initiating user, workspace management rights, agent grant and current turn binding. |
| 14 | Honor approval policy | The permission evaluator combines file write, shell and MCP policy. The lifecycle independently recomputes sensitive changes and requires confirmation. The permissions fixture includes all three new tools. |
| 15 | Revalidate revoked access | Admission repeats before reservation, after checkpointing and before activation. The revoked-skill fixture covers Native and CLI. Internal restoration can finish after revocation. |
| 16 | Share the standard updater | `update_agent_app` enters `run_plugin_mutation` with an agent upload or an exact journal continuation. Client calls use the same lifecycle with their own connection. |
| 17 | Keep the installation ID | The parent changes in place. The fixture checks the same ID during upgrade and return to earlier functionality. |
| 18 | Keep current data and applicable settings | The managed data directory remains attached to the parent. The fixture reads records after each switch. Verify enabled state, resource settings and user overrides with the client. |
| 19 | Keep compatible components and authorizations | `apply_plugin_components` uses the reserved child IDs and override masks. The fixture checks the skill ID. The existing native MCP secret override fixture covers compatible credentials. |
| 20 | Publish only after activation | Runtime preparation, applicable probes, MCP verification and the skill lock commit precede active publication. `prepare_reload` alone cannot make a pending update current. |
| 21 | Record new provenance | `begin_owned_package_update` stores the verified upload's project, revision, digest, initiator and predecessor with the mutation. The fixture reads these links after consumption. |
| 22 | Keep earlier releases | Migration 36 adds revision ordering and predecessor links. The list and detail operations scope by workspace and installation. The fixture pages through successful and rejected attempts. |
| 23 | Recover after activation failure | The rejection fixture injects a failure during validation and checks the previous release, records and replay outcome. The ordinary managed checkpoint and restoration paths handle rollback. |
| 24 | Distinguish recovery failure | A failed restoration leaves the rollback journal and reports `apps.recovery_failed` with a filtered diagnostic. The fixture injects a restoration error, checks the separate diagnostic and retries the same request to finish restoring the previous release. |
| 25 | Handle interruption and restart | `interrupt_unfinished` marks unresolved receipts. Startup can settle prepared work. A retry resumes only a matching action, upload and fingerprint. The fixture cancels a Native request immediately before commit, invokes the startup sweep and resumes through CLI. Also exercise a restart after commit with cleanup pending. |
| 26 | Avoid duplicate updates | The upload mutex, revision check, unique receipt and atomic consumption serialize attempts. The fixture replays both success and rejection and checks that the installation revision and history stay stable. |
| 27 | Protect an App in use | `ensure_app_update_idle` runs under parent admission for initial updates and continuations. Hold an active agent execution, expect `apps.in_use`, release it and retry. |
| 28 | Restore earlier functionality with current data | The fixture writes another record after a successful update, stages a compatible earlier package as a fresh release and checks both records. External services and incompatible migrations require application-specific handling. |
| 29 | Keep earlier Open actions working | The action fixture checks identical workspace and installation markers across two versions. In Desktop and Mobile click a historic message after updating. The shared workflow footer draws a divider and a row of buttons, and the click requests a fresh view. |
| 30 | Support Native and CLI | Both use the same Apps handler, schemas and output policy. The fixture applies through CLI and replays through Native. |
| 31 | Update the selected skill and guide | Explicit Apps 1.5.0 includes the update and recovery procedure, reference digest and the matching public guide in pioneer-docs. |
| 32 | Preserve existing installation and update paths | Client ownership checks remain connection-bound. Registry and development installations retain their channels. Review the manual, registry, developer and first-install fixtures alongside the agent update. |

### Cumulative source review after stage 5

The five matrices contain 130 conditions. The earlier sections describe the scope at each step.

- Stage 1, 1–14. At stage 5 the explicit skill had 26 operations. Discovery still requires no management permission. Turn filtering and output policy cover all three additions.
- Stage 2, 1–37. Source and draft contents stay in the on-disk gix repository. A normal save retains the existing head conflict check. The separate save keeps the base and copy checks.
- Stage 3, 1–20. The same local and remote upload paths support preview. Only an admitted mutation can consume the package.
- Stage 4, 1–27. Initial installation receipts have base revision zero. Runtime status, tool gating, client installation and user-initiated opening retain their original contracts.
- Stage 5, 1–32. Updates use the existing installation, release journal and managed recovery. Deferred updates, development servers and isolated test environments remain outside this stage.

## Stage 6 acceptance matrix

The implementation references below describe a source review. The new regression scenario is `exercise_deferred_updates` in `message/tests/apps_tools.rs`. Its runtime results are unverified. Here `deferred.rs` refers to `message/apps/tools/delivery/deferred.rs` and the queue repository is `crates/crud-packages/src/app_updates.rs`.

| # | Condition | Implementation and verification scenario |
| --- | --- | --- |
| 1 | Develop from an ordinary thread using an App | Select the installation alongside Apps in one turn. Submit an update from the consuming turn. No special conversation type is required. |
| 2 | Identify the exact installation | `apps_capabilities.selected_apps` reads the ready selection's parent IDs and revisions. Select two Apps with matching names and check the IDs. |
| 3 | Separate use and development | `apps_access` independently enforces agent grants, workspace management and tool policy. Selecting a package alone grants no development operations. |
| 4 | Explicit Apps selection | `selected` checks the bundled ID, owner, version, source and explicit resolution reason on both paths. Try an unselected turn. |
| 5 | Concurrent source work | Stage 2 project operations support separate opens. Prepare two builds before either publishes. |
| 6 | Isolated drafts | Each open has its own copy ID and generation. Verify the second agent cannot overwrite the first draft by reusing its open key. |
| 7 | Preserve unpublished work | The worker consumes an immutable upload. It never modifies a copy or source head. Exercise the existing preserve-head scenario. |
| 8 | Source conflicts | Saving a copy still checks its generation and observed project head. Exercise stale saves and explicit separate saves. |
| 9 | Installation conflicts | The worker compares expected revision before admission. The package transaction compares it again under lock. |
| 10 | Protect intervening updates | Queue two releases from the same revision. Confirm that the second records a conflict and cannot replace the installed winner. |
| 11 | Immediate update | `Session::enqueue` uses the synchronous path when free. Omitting the flag preserves stage 5 behaviour. |
| 12 | Deferred update | A busy installation with `apply_when_idle` returns a durable update ID. Without it the existing in-use error remains. |
| 13 | End the initiating turn | Return after queue commit. Finish the CLI turn, drop the connection and let the Gateway handle the request. |
| 14 | Persist the request | Migration 37 stores the workspace, actor, origin, grant, preview identity, source references and bounded state history. |
| 15 | Retain the prepared package | Pending uploads are excluded from expiry and cleanup. Test expiry, discard and cancellation. Archive bytes stay on disk. |
| 16 | Wait automatically | `run_app_updates` subscribes before discovery, uses lifecycle changes and durable deadlines, and sleeps without a timer for an empty queue. |
| 17 | Related executions | `app_has_active_agents` covers native work graph roots and attached tasks. Let the root finish first and keep one child active. |
| 18 | Avoid self-deadlock | The agent gets a receipt before it finishes. No upload lock, parent guard or transaction spans the wait for idle. |
| 19 | Close the idle race | `ready_plugin_selection` locks parents in ID order. `begin_mutation` verifies idle under the same row lock. Race a new consumer with publication. |
| 20 | Multiple queued releases | `AppUpdates::first` orders pending requests by installation and sequence. An earlier cancellation releases the next request. |
| 21 | Different installations | Bounded concurrent processing uses separate upload and parent guards. Hold one App busy and update another. |
| 22 | Duplicate submissions | A unique upload ID, upload guard and `matches_request` reject changed arguments. Replay the identical request after losing the response. |
| 23 | List pending requests | `apps_updates_list` is owner and workspace scoped, supports an installation filter and a sequence cursor. |
| 24 | Read one request | `apps_update_get` returns state, history, delivery and permitted source and release details. Check cross-owner denial. |
| 25 | Cancel | `apps_update_cancel` verifies the observation and excludes activation. Repeat cancellation and run a worker with a stale observation. |
| 26 | Renew authorization | `apps_update_resume` binds a new authorization turn to the same immutable operation. Changing the fingerprint or confirmation fails. |
| 27 | Recheck before applying | The post-turn proof revalidates the actor, current role and grants, skill projection, workspace and tool policy. Revoke rights after enqueue. |
| 28 | Detect package changes | `check_upload` compares provenance, length and archive digest. The lifecycle checks the candidate fingerprint. Replace a waiting archive. |
| 29 | Restart | Requests and deadlines live in PostgreSQL. Start the worker with an existing backlog and no connected client. |
| 30 | Interrupted activation | Reconcile the release ID and use the existing Continue path and activation journal. Interrupt after the package transaction. |
| 31 | Prevent repeated activation | `settled` recognizes installed receipts before considering a retry. Lose the queue acknowledgement after activation and check the installation revision. |
| 32 | Distinguish failure and restoration | Check rolled-back and recovery-failed outcomes and the lifecycle's separate activation and recovery diagnostics. |
| 33 | Remove App or workspace | A missing installation cancels pending publication. Workspace deletion cascades the request and unpins the archive. |
| 34 | Remove origin thread | Cancel before publication. After publication preserve the release and suppress delivery to a missing target. |
| 35 | Deliver the result | `publish_app_update_result` targets the persisted collaboration root after a current message permission check. Reauthorization never redirects it. |
| 36 | Deduplicate delivery | Deterministic turn and item IDs plus atomic event materialization let the worker acknowledge a committed result after a restart. |
| 37 | Old Open buttons | Both actions refer to workspace and installation. Use an earlier button after changing the installed revision. |
| 38 | Shared message actions | The result uses the same marker as `apps_open`. Verify the existing Desktop and Mobile message footer and the absence of a button for headless Apps. |
| 39 | Native and CLI parity | Both paths share operation schemas, policy filtering and handlers. The fixture submits via CLI and inspects from native tools. |
| 40 | Skill and docs | Check the explicit 1.5.0 skill, reference digest, packaged guide and matching public guide. |
| 41 | Preserve existing channels | Existing user, registry, developer, synchronous agent, first-install and recovery paths stay in the Apps lifecycle. Exercise them alongside the new handoff. |

### Cumulative source review after stage 6

| Stage | Conditions | Scope retained |
| --- | --- | --- |
| 1 | 1–14 | Explicit selection and inventory. The shared catalog now has 30 operations. |
| 2 | 1–37 | On-disk gix history, draft isolation and source conflicts. |
| 3 | 1–20 | Local preparation, remote transfer, validation and preview. Pending requests extend retention. |
| 4 | 1–27 | Installation, startup and the existing Open action. |
| 5 | 1–32 | Revision checks, release history, activation and recovery. |
| 6 | 1–41 | Durable handoff, current authorization and original-thread results. |

The six matrices cover 171 conditions. Managed development servers and isolated test environments remain outside stage 6.

## Stage 7. Dev Apps from an authorized turn

This matrix maps the contract to implementation and verification scenarios. It records source review only. Runtime results require a separate run. Use the Gateway fixtures in `message/tests/apps_tools.rs` and `message/plugin_c2_tests.rs`, process tests in `message/apps/dev/server.rs` and a local Desktop session for interactive checks.

| # | Requirement | Implementation and check |
| --- | --- | --- |
| 1 | Discover support | Inspect `apps_capabilities.development` and the filtered operations in an empty workspace. |
| 2 | Explicit selection | `tools::selected` requires the bundled Apps identity, current version and explicit capability. Repeat without selection. |
| 3 | Local working copy | `Session::directory` resolves the scoped project and open or kept local copy. Try a portable copy and a foreign owner. |
| 4 | Local directory | `Session::add` canonicalizes an absolute directory and excludes Gateway storage and its ancestors. |
| 5 | Existing server | `exercise_dev_registration` connects to a loopback fixture without starting a child. |
| 6 | List | `apps_dev_list` filters by workspace, owner and Dev source. Continue past a page of ordinary releases. |
| 7 | Inspect | `apps_dev_status` joins the current revision, diagnostics, components, readiness and managed process state. |
| 8 | Retry | Repeat the native registration through CLI. Compare IDs and ensure one registration remains. |
| 9 | Conflicts | Source identity and origin locks protect registration. Try another URL, a different source on that port and a busy listener. |
| 10 | Project association | `DevSource.copy` stores project and copy IDs in dev.json. Reopen from a new turn and verify both IDs. |
| 11 | Agent choice | The launch schema accepts a program selected by the agent. It has no language or framework switch. |
| 12 | Start | `Servers::launch` owns the child and returns a run ID. Repeat the same request and compare run IDs. |
| 13 | Stop | `Servers::stop` checks run identity and keeps the registration and last output. |
| 14 | Restart | Replace the current run with a complete launch. Retry, then send a stop for the stale ID. |
| 15 | Arguments, cwd, environment | `command` passes individual arguments and limited environment variables. Check cwd containment, duplicate keys and reserved variables. |
| 16 | Launch failures | Check an occupied address, missing executable, invalid cwd and a process exiting with 17. |
| 17 | Bootstrap delivery | `dev_bootstrap` uses the existing developer contract. The child reads the private file through PIONEER_BOOTSTRAP. |
| 18 | Secret handling | Test split credentials on both streams, private file cleanup and exclusions in project selection, local staging and App archive extraction. |
| 19 | Output | `apps_dev_logs` requires the run ID. Verify channel labels, page cursors and truncation after buffer rollover. |
| 20 | Readiness | `probe_dev_server` uses the manifest or a TCP fallback. Change the fixture response from 503 to 204. Reuse a stopped child's port and verify readiness stays false. |
| 21 | Agent opens view | `apps_dev_open` targets the initiating session. ClientCore checks connection generation, local Gateway, workspace and thread. Desktop calls `open_app_view`. Check a thread switch before delivery. |
| 22 | User opens view | Render the returned `message_action` in an ordinary thread, reload it and click Open. |
| 23 | Shared message controls | `delivery::open_action` feeds the existing `message_actions::footer` and `row` shared with workflow messages. |
| 24 | UI interaction | Use separately permitted client interaction tools in that view. Verify a real user action and its result. A queued event alone cannot verify rendering. |
| 25 | HTTP and WebSocket | Use the App's scoped routes in the real view. Check an authenticated request and socket upgrade through `app_ui_endpoint`, then invalidate the lease. |
| 26 | Host API | Compare `host_registered` and `host_connected` before and during an authenticated Host connection. Exercise a Host call and stop the process. |
| 27 | MCP | Inspect the component installation ID, runtime state and sanitized diagnostics. Select the Dev App independently to exercise its MCP. |
| 28 | Skills | Inspect skill IDs and component states. Break and repair a nested skill as in the existing watcher fixture. |
| 29 | Component refresh | `watch_dev_app` applies source changes through the package lifecycle. Verify the revision or a change-not-applied diagnostic. |
| 30 | Iterate | Edit the project repeatedly and reload or restart the server. Preserve the registration ID. |
| 31 | Concurrent work | Register distinct sources on different ports. Compare process IDs, output, data roots and scope after stopping just one. |
| 32 | Turn boundary | The Gateway Dev Apps service owns the handles. End the initiating turn and query the same run from a new selected turn. |
| 33 | Thread boundary | Resume via list and status in another authorized thread. Check denial with a different principal or workspace. |
| 34 | Gateway restart | Durable dev.json and credentials restore the connection and watcher. Commands and process handles are never reconstructed from stored arguments or PIDs. |
| 35 | Unexpected exit | Observe failed state, exit code and retained output. Check Host revocation, view invalidation and a fresh launch. |
| 36 | Cleanup | Stop or remove a managed server. Verify group or job cleanup, temporary file removal and release of the port. Gateway shutdown reconciles all handles. |
| 37 | External ownership | `exercise_dev_registration` attempts stop and removal and then sends another request to the external listener. |
| 38 | Keep sources | Dev removal purges its installation data. Inspect the original manifest and the linked draft after removal. |
| 39 | Copy, project, workspace | Discard refuses a registered copy. Detaching an external source retains project history and drafts. Workspace invalidation revokes Host scopes and lifecycle reconciliation retires absent or inactive owners. |
| 40 | Reauthorization | Check explicit projection, frozen tool catalog, principal, management rights and local execution policy. Recheck before reserve, launch, stop, remove, navigation and returning results. |
| 41 | Release isolation | Compare a same-slug installed release before and after Dev edits, restart and purge. Dev uses a distinct source identity and data directory. |
| 42 | Native and CLI | Both paths use the same nine schemas and handlers. The selected Apps fixture compares native and CLI calls. |
| 43 | Skill and documentation | Apps 1.6.0 includes the Dev workflow, bundled guide and digest. Compare the public agent development guide. |
| 44 | Developer compatibility | Existing CLI and RPC keep their Dev Apps methods. Older dev.json files deserialize with no project link. |
| 45 | Earlier stages | Repeat the preceding six matrices, including recovery and deferred activation while a Dev App exists. |

### Cumulative source review after stage 7

| Stage | Conditions | Scope |
| --- | --- | --- |
| 1 | 1–14 | Explicit Apps selection and discovery, now with 39 operations |
| 2 | 1–37 | On-disk gix history and independent working copies |
| 3 | 1–20 | Package transfer, validation and preview |
| 4 | 1–27 | Installation and shared Open action |
| 5 | 1–32 | Updates and recovery |
| 6 | 1–41 | Deferred activation in ordinary threads |
| 7 | 1–45 | Local Dev Apps and process ownership |

These matrices cover 216 conditions. Isolated release tests, managed development environments and project management UI remain separate work.

## Stage 8. Private release tests

This matrix maps the requirements to implementation and acceptance checks. It is not a record of executed checks. Gateway paths below are relative to `src/message/apps`. Use a disposable workspace, two authorized turns, a second principal, and a package with an observable migration. Use synthetic records for every copy exercise.

| ID | Condition | Implementation and observable outcome |
| --- | --- | --- |
| 1 | Discovery | `tools.rs` exposes `test_installations` with the supported host, recovered runtime, endpoint and permitted create operation. |
| 2 | Explicit selection | `selected`, native materialization and CLI binding require the current Apps skill. Omit it and check that every test tool disappears. |
| 3 | Finalized package | `Session::package` verifies owner, expiry, size, SHA-256 and fingerprint. `stage_test_package` publishes the selected target through the normal loader. |
| 4 | Installed source | `copy_installed` takes the revision guard. A stale, pending, foreign or Dev source fails. |
| 5 | Clean start | `create` prepares an empty original data directory and fresh service allocations. |
| 6 | Prepared records | `fixtures` creates bounded UTF-8 files. Reject traversal and use a test endpoint to populate structured data. |
| 7 | File copy | `clone_data` reuses checkpoint tree copying. Change a file in the test and compare the live file. Reject symlinks. |
| 8 | PostgreSQL | `AppDatabases::clone_for_test` clones into a new role and database. Alter a cloned table and check the original schema and contents. |
| 9 | KiviDB | `VerifiedSnapshot::for_test` verifies source keys and rewrites only the prefix. Check binary values, expiry and the original namespace after removal. |
| 10 | Consistency | `copy_data_and_pause` checks active agents, stops the backend under admission, copies files and services, then waits for a previously running source to become ready even on copy failure. |
| 11 | Filesystem isolation | `Test::parent` selects private paths. Runtime mounts only the selected package, data and new bootstrap. |
| 12 | Managed services | `resources.rs` derives a different tenant for each test and slot. Verify one test can be deleted while another keeps its data. |
| 13 | Credentials | App Runtime issues independent Host, proxy and service grants. The test MCP resolver supplies no vault secrets or OAuth client. Inspect the copying warning for secrets embedded in user data. |
| 14 | External effects | Runtime policy allows gateway DNS and explicit service ports. Host PTY operations and non-Pioneer MCP targets are denied. Check browser CSP and outgoing requests. |
| 15 | Runtime | `ready` uses `admit_app_use_locked` and the regular VM launcher. A skill-only package needs no VM. |
| 16 | Readiness | Observe the launch watch through ready, process failure and timeout. A failed candidate must never be published as active. |
| 17 | Real view | `request_view` uses the initiating Desktop connection. Verify the native test banner and [Test] title, ordinary Open action, grant renewal and revocation on restart. |
| 18 | UI | Use authorized interaction tools in the real view. Verify a state change and reopen it. Denying interaction access must leave that part unverified. |
| 19 | HTTP and WebSocket | `tools/testing/probe.rs` pins a loopback runtime and stops on cancellation. Exercise HTTP status/body and WS text, reject an absolute URL and oversized reply. |
| 20 | Host API | `authority.rs` accepts a current execution credential. Check `host_connected`, render a page and reject the old authority after restart. |
| 21 | MCP | `tools/testing/components.rs` opens a private RMCP session. Discover then call a tool, cancel the execution and confirm the session cannot follow another backend. |
| 22 | Skills | Parse the published snapshot, read the selected SKILL.md and compare its member digest. Confirm the skill remains absent from the workspace catalog. |
| 23 | Diagnostics | `details` returns status, current usage, component diagnostics and bounded runtime logs. Check failed candidate output separately from restored runtime output. |
| 24 | Version change | `transition` stages the matching slug under the next slot. Compare version and components before and after activation. |
| 25 | Migration | Let the App change data during startup. Check migrated records using its endpoints and restart without resetting them. |
| 26 | Failed activation | Fail readiness after a write. Check the reported restoration result, old revision and original records. Repeat with a failing recovery. |
| 27 | Reset | `apps_test_reset` recreates the original release from its untouched baseline. Verify initial fixtures and service state. |
| 28 | Archive reuse | Normal delivery still sees the finalized upload until consumed, discarded or expired. Use the same ID for installation. |
| 29 | Freshness | Supply both tested fields on delivery. Reject a stale test, wrong archive, digest, fingerprint or live revision. Deferred admission retains existing package checks. |
| 30 | Live state | Compare the source ID, package, revision, data and release history before and after rehearsal. Only ordinary delivery should append a release. |
| 31 | Concurrent copies | Create two tests with the same slug. Compare test IDs, locks, paths, execution IDs and tenant keys. |
| 32 | Continuation | List and inspect from a second authorized thread under the same principal. A second principal cannot list or open these tests. |
| 33 | Authorization | `Session::check` repeats the current turn check. Revoke access during preparation and verify that activation is refused. |
| 34 | Removal and expiry | `Test::remove` records intent before stopping and purging. Exercise explicit removal, quota, expiry and a transient purge failure. |
| 35 | Crash and workspace cleanup | `sweep_app_tests` follows VM recovery and lifecycle changes. Interrupt before and after publication, restart, inspect the last committed release and purge after workspace deletion. |
| 36 | Native and CLI | `tests/apps_tools.rs` shares a skill-only test across native and CLI calls and uses its archive for a real install. Compare tool catalogs and policy denials. |
| 37 | Documentation | Compare Apps 1.7.0, the bundled article, public agent development guide, version pair and guide digest. |
| 38 | Earlier stages | Repeat all seven earlier matrices with a test present. Compare ordinary install, update, deferred work and Dev App opening with and without tests. |

### Cumulative source review after stage 8

| Stage | Conditions | Scope |
| --- | --- | --- |
| 1 | 1–14 | Explicit discovery and permission filtering across 49 operations |
| 2 | 1–37 | Project history and working copies |
| 3 | 1–20 | Package delivery and preview |
| 4 | 1–27 | Installation and Open action |
| 5 | 1–32 | Update and recovery |
| 6 | 1–41 | Deferred activation |
| 7 | 1–45 | Dev Apps |
| 8 | 1–38 | Private release tests |

The eight matrices cover 254 conditions. Managed development environments and project management UI remain separate work.
