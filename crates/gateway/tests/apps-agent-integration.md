# Apps agent integration · Stage 1

Target release: Gateway `1.15.0`, system skill `pioneer-system-apps` `1.0.0`.
This is a source review and an acceptance plan. The tests, documentation comparison, builds, real providers and deployed Gateways have not been run for this change. No row represents a passing runtime check.

Paths below are relative to the Pioneer repository. The companion documentation lives in the separate `pioneer-docs` repository.

## Acceptance matrix

| # | Agreed condition | Implementation and evidence to inspect | Verification remaining |
| --- | --- | --- | --- |
| 1 | Apps system domain | `crates/tools/src/domain.rs` defines the four names. `lib.rs` removes the domain from ordinary request schemas. `permissions/mod.rs` and `crates/gateway/src/authorization/catalog.rs` classify the reads. `message/apps/tools.rs` handles errors and records the operation and outcome without arguments. | Domain, authorization and request_tools tests |
| 2 | Empty workspace | `message/artifact_tools.rs` and `message/turn_handlers.rs` register by skill and execution policy independently of package inventory. `selected_apps_reads_share_inventory_scope_and_revocation` reads capabilities and an empty list before seeding any App. | Run the empty inventory scenario |
| 3 | Explicit system skill | `resources/skills/bundled-system-skills.toml` and `pioneer/apps/SKILL.md`. Workspace loading forces explicit selection, policy writes cannot enable implicit use, and invocation checks the system ID, owner, slug, version, explicit reason and current projection. `system_skills.rs` exercises resolution and export. | Verify composer selection, following unselected turn and stale binding |
| 4 | Release documentation | `references/v1/contract.json` pins versions and 17 guide digests. `apps_reference_matches_this_gateway_and_the_reviewed_docs_snapshot` checks the embedded bundle. `scripts/sync-apps-reference.py` compares approved source pages. `pioneer-docs/develop-apps/agent-development.mdx` documents the tools. | Run comparison and bundle test |
| 5 | Exactly four reads | `message/apps/tools.rs` exposes capabilities, keyset-paginated list, details and runtime info. Strict inputs reject workspace overrides, log requests and arbitrary paths. `message/packages.rs` and `message/apps/ui.rs` share service reads with the RPCs. | Schema, pagination, inventory and runtime tests |
| 6 | Native and external agents | `crates/agent/src/chat/mod.rs` passes active skills. `turn_mcp/native_tools.rs`, `cli_runtime/context.rs`, `cli_runtime/acp_mcp.rs` and `mcp_service.rs` connect CLI discovery and execution. `message/tests/apps_tools.rs` covers Codex, Claude, OpenCode and ACP via recording sessions and real Gateway handlers. | Run fixtures and actual supported clients |
| 7 | Real target capabilities | `crates/protocol/src/apps.rs` defines the response. Gateway reads its own host, runtime installation marker, recovery state, image catalog, developer constraints, Host API and package limits. `apps/resources.rs` bounds read-only probes. PostgreSQL checks the private server catalog, KiviDB checks a live process or an idle companion. No tenant or VM is created. | Compare a supported and unsupported host, idle, missing and running services, timeouts and the extension allowlist |
| 8 | Current user and execution | `apps_access` checks the agent envelope, execution lease, initiating user, workspace discovery policy and per-tool permissions. `cli_apps_tools` intersects frozen bindings. `revalidated_turn_skill_bindings` checks the persisted projection before every call. | Exercise denial, collaboration and resume |
| 9 | Disclosure boundary | Package inventory applies existing skill and MCP disclosure rules. `summary`, `details` and `notice` expose selected fields and fixed diagnostic text. No raw logs, registry records, upload IDs, commands, environment, credentials or developer paths. `plugin_c2_tests.rs` adds checks around disabled MCP and native secret overrides. | Execute member, admin and secret regression scenarios |
| 10 | Revocation and workspace change | CLI matrix switches the connection to a second workspace, rejects retargeting, returns to the original workspace, disables Apps and retries previously obtained native and CLI handlers. | Scenario written, execution pending |
| 11 | Local and remote Gateway | Direct Gateway handler and WebSocket fixtures plus remote guide retrieval by topic. The WebSocket test uses loopback with a fixture principal. It does not exercise a deployed remote endpoint, relay or interactive authentication. | Real local and remote sessions pending |
| 12 | Existing installed Apps | Existing Apps RPCs, package selection, MCP usage and developer workflows remain separate from discovery. `plugin_c2_tests.rs` covers package selection, dev refresh, registry changes, secret overrides and damaged installations. | Regression execution pending |
| 13 | Automated tests added | Unit tests in the tool, authorization, skill, resource and package paths. Gateway matrix in `crates/gateway/src/message/tests/apps_tools.rs`. | Test sources added. Compilation and execution pending |
| 14 | Ordinary user thread end to end | `selected_apps_in_a_user_thread_over_websocket` sends workspace/select, thread/start and turn/start. The scripted provider reads the skill, requests hidden tools, uses all four operations and returns a final response. The fixture checks the installation revision and enabled state. | Scripted test and real user-thread acceptance pending |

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

The scope ends at read-only discovery. Projects, sources, build environments, uploads, preview, opening, installation, updates, rollback, publishing and Dev App management have no new agent operations here.
