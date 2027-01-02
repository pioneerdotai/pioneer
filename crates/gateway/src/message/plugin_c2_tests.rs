//! Plugin projections through in-memory Gateway/native-session harnesses.
//! No provider executable is launched.
use super::*;
use pioneer_protocol::{
    AgentExecutionProfileId, AgentExecutionProfileSelection, AgentExecutionSelection,
    AgentIdentitySelection, AgentLaunchSelection, PackageKind, SkillId, TurnCapability,
    TurnCapabilityKind,
};

async fn seed_owned_c2_skill(
    store: &CrudStore,
    workspace: &str,
    root: &std::path::Path,
) -> (String, SkillId, TurnCapability) {
    seed_owned_c2_package(
        store,
        workspace,
        root,
        pioneer_protocol::PackageKind::Plugin,
    )
    .await
}
pub(super) async fn seed_owned_c2_package(
    store: &CrudStore,
    workspace: &str,
    root: &std::path::Path,
    kind: pioneer_protocol::PackageKind,
) -> (String, SkillId, TurnCapability) {
    let app = kind == pioneer_protocol::PackageKind::App;
    let parent = if app { "A" } else { "P" }.repeat(21);
    let skill = SkillId::new(if app { "T" } else { "S" }.repeat(21)).unwrap();
    let member_name = if app { "bundled-app" } else { "bundled" };
    let member = root.join(format!("skills/{member_name}"));
    std::fs::create_dir_all(&member).unwrap();
    std::fs::create_dir_all(member.join("scripts")).unwrap();
    std::fs::write(
        member.join("SKILL.md"),
        format!("---\nname: {member_name}\ndescription: Selected packaged skill\n---\nRead scripts/helper.txt\n"),
    )
    .unwrap();
    std::fs::write(member.join("scripts/helper.txt"), "supporting file").unwrap();
    let now = chrono::Utc::now().fixed_offset();
    store
        .insert_package_installation(&pioneer_crud::PackageRecord {
            kind,
            app_registry_origin_json: None,
            app_manifest_json:app.then(||serde_json::json!({"slug":"authoritative-app","name":"Authoritative App","version":"1.0.0","shortDescription":"App regression","developer":{"name":"Author"},"icon":{"light":"icon.png","dark":"icon.png"},"skills":"skills"}).to_string()),
            app_localizations_json:app.then(||"{}".into()),
            operation_error_json: None,
            id: parent.clone(),
            workspace_id: workspace.into(),
            name:if app{"authoritative-app"}else{"authoritative-parent"}.into(),
            version: None,
            source_upload_id:format!("c2-upload-{}",kind.as_str()),
            package_path: root.to_string_lossy().into(),
            data_path: root.with_extension("data").to_string_lossy().into(),
            package_fingerprint: "context".into(),
            enabled: true,
            allow_implicit_invocation: false,
            state: "installing".into(),
            revision: 1,
            display_name: None,
            short_description: None,
            description: None,
            long_description: None,
            developer_name: None,
            author_name: None,
            author_email: None,
            author_url: None,
            homepage: None,
            repository: None,
            documentation_url: None,
            support_url: None,
            privacy_policy_url: None,
            terms_of_service_url: None,
            license: None,
            category: None,
            brand_color: None,
            logo_path: None,
            logo_revision: None,
            composer_icon_path: None,
            composer_icon_revision: None,
            pending_json: None,
            last_error: None,
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();
    store
        .install_skill_lifecycle_with_ownership(
            &pioneer_crud::SkillInstallationRecord {
                skill_id: skill.clone(),
                owner: None,
                slug: member_name.into(),
                version: None,
                source_kind: "user".into(),
                scope_key: workspace.into(),
                source_ref: if app {
                    format!("app:{parent}:{member_name}")
                } else {
                    "c2-package".into()
                },
                install_path: member.to_string_lossy().into(),
                trust_level: "community".into(),
                fingerprint: "member".into(),
                updated_at_unix: 1,
                pack_id: None,
                pack_member_key: None,
            },
            &pioneer_crud::WorkspaceSkillPolicyRecord {
                id: format!("c2-policy-{}", kind.as_str()),
                workspace_id: workspace.into(),
                skill_id: skill.clone(),
                enabled: Some(true),
                allow_implicit_invocation: Some(false),
            },
            &[fixture_skill_lifecycle_audit(
                &skill, "bundled", "install", 1,
            )],
            None,
            Some(&pioneer_crud::PluginOwnershipWrite {
                kind,
                plugin_id: parent.clone(),
                expected_revision: 1,
                member_key: member_name.into(),
                member_path: Some(format!("skills/{member_name}")),
                package_fingerprint: "member".into(),
                child_id: skill.to_string(),
            }),
            1,
        )
        .await
        .unwrap();
    store
        .settle_plugin_installation(&parent, 1, "installed", None)
        .await
        .unwrap();
    let mut selection = pioneer_protocol::package_capability(kind, &parent, 1);
    selection.label = Some("fabricated-label".into());
    (parent, skill, selection)
}

fn task_parent_launch(selected: TurnCapability) -> AgentLaunchSelection {
    AgentLaunchSelection {
        agent: AgentIdentitySelection::DefaultPioneer,
        execution: AgentExecutionSelection {
            profile: AgentExecutionProfileSelection::Exact {
                profile_id: AgentExecutionProfileId::new("P".repeat(21)).unwrap(),
            },
            reasoning: None,
            permission_profile: None,
            skill_ids: vec![],
            mcp_server_ids: vec![],
            selected_capabilities: vec![selected],
        },
    }
}

#[pioneer_postgres_test::postgres_test]
async fn linked_resources_resolve_owned_children_at_destination_and_reject_forged_input() {
    use pioneer_protocol::{PackageKind, linked_tasks::ResourceRequest};
    let harness = setup_cli_runtime_security_harness(None).await;
    let root = unique_temp_dir("linked-package-choices");
    let store = &harness.crud_store;
    let workspace = &harness.workspace_id;
    let p = &harness.processor;
    let (app_id, app_skill, app) =
        seed_owned_c2_package(store, workspace, &root.join("app"), PackageKind::App).await;
    let (plugin_id, plugin_skill, plugin) =
        seed_owned_c2_skill(store, workspace, &root.join("plugin")).await;
    let mut launch = task_parent_launch(plugin.clone());
    launch.execution.selected_capabilities.clear();
    let mut request = ResourceRequest {
        selected: vec![app.clone(), plugin.clone()],
        ..Default::default()
    };
    let result = p
        .prepare_resource_request(workspace, &request, &mut launch)
        .await
        .unwrap();
    assert_eq!(result.presentation.len(), 2);
    assert_eq!(
        result.presentation[0].label.as_deref(),
        Some("Authoritative App")
    );
    assert_eq!(
        result.presentation[1].label.as_deref(),
        Some("authoritative-parent")
    );
    assert_eq!(result.execution.len(), 2);
    assert_eq!(launch.execution.selected_capabilities, result.presentation);
    for skill in [&app_skill, &plugin_skill] {
        assert!(launch.execution.skill_ids.contains(skill));
    }
    let recovered = p
        .normalize_task_launch_capabilities(workspace, &launch.execution)
        .await
        .unwrap();
    assert_eq!(recovered.execution, result.execution);
    // The same mixed selection can also be inherited by an immediate child.
    // Display metadata must not turn a pinned pack member back into a pack.
    let mut mixed = recovered.clone();
    let member_id = SkillId::new("Z".repeat(21)).unwrap();
    let member = TurnCapability {
        id: pioneer_protocol::skill_capability_key(&member_id),
        kind: TurnCapabilityKind::Skill {
            skill_id: member_id.clone(),
            pack_id: None,
        },
        label: None,
    };
    mixed.presentation.push(TurnCapability {
        kind: TurnCapabilityKind::Skill {
            skill_id: member_id,
            pack_id: Some(pioneer_protocol::SkillPackId::new("P".repeat(21)).unwrap()),
        },
        ..member.clone()
    });
    mixed.execution.push(member.clone());
    let mut child = launch.clone();
    super::super::agent_action_tools::pin_immediate_task_capabilities(&mut child, &mixed.execution)
        .unwrap();
    child.execution.selected_capabilities = mixed.task_selection();
    assert_eq!(
        super::super::agent_action_tools::task_launch_selection_capabilities(&child.execution)
            .unwrap(),
        [result.presentation.clone(), vec![member]].concat()
    );
    let raw = TurnCapability {
        id: pioneer_protocol::skill_capability_key(&app_skill),
        kind: TurnCapabilityKind::Skill {
            skill_id: app_skill,
            pack_id: None,
        },
        label: None,
    };
    for invalid in [
        vec![raw],
        vec![app.clone(), app],
        vec![pioneer_protocol::package_capability(
            PackageKind::Plugin,
            &app_id,
            1,
        )],
        vec![pioneer_protocol::package_capability(
            PackageKind::Plugin,
            &plugin_id,
            2,
        )],
    ] {
        request.selected = invalid;
        assert!(
            p.check_resource_request(workspace, &request, None)
                .await
                .is_err()
        );
    }
    request.selected = vec![plugin];
    request
        .installations
        .insert("mcp-server:workspace:other".into(), "unknown".into());
    assert!(
        p.check_resource_request(workspace, &request, None)
            .await
            .is_err()
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[pioneer_postgres_test::postgres_test]
async fn task_parent_pinning_uses_server_expansion_and_preserves_a_native_ceiling() {
    let harness = setup_cli_runtime_security_harness(None).await;
    let root = unique_temp_dir("c2-task-parent");
    let (parent, skill, selected) =
        seed_owned_c2_skill(&harness.crud_store, &harness.workspace_id, &root).await;
    let mut forged = task_parent_launch(selected.clone());
    forged.execution.skill_ids = vec![skill.clone()];
    assert!(
        harness
            .processor
            .normalize_new_task_launch_capabilities(&harness.workspace_id, &mut forged)
            .await
            .is_err(),
        "public native fields cannot adopt owned children"
    );
    let mut launch = task_parent_launch(selected);
    let normalized = harness
        .processor
        .normalize_new_task_launch_capabilities(&harness.workspace_id, &mut launch)
        .await
        .unwrap();
    assert_eq!(normalized.execution.len(), 1);
    assert_eq!(launch.execution.skill_ids, [skill.clone()]);
    assert_eq!(launch.execution.selected_capabilities.len(), 1);
    assert!(
        matches!(&launch.execution.selected_capabilities[0].kind, TurnCapabilityKind::Plugin { plugin_id, expected_revision: 1 } if plugin_id == &parent)
    );
    assert_eq!(
        launch.execution.selected_capabilities[0].label.as_deref(),
        Some("authoritative-parent")
    );
    use super::super::packages::{PluginAdmission, lock_plugin_selection};
    let snapshot = normalized.plugin_selection.as_ref().unwrap();
    let admit = |mode| {
        lock_plugin_selection(
            &harness.crud_store,
            &harness.processor.plugin_mutation_locks,
            &harness.workspace_id,
            snapshot,
            mode,
        )
    };
    let first = admit(PluginAdmission::Task).await.unwrap();
    assert!(admit(PluginAdmission::Immediate).await.is_err());
    let mut waiting = Box::pin(admit(PluginAdmission::Task));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    drop(first);
    let second = waiting.await.unwrap();
    assert_eq!(second.len(), 1);
    drop(second);

    let restored = harness
        .processor
        .normalize_task_launch_capabilities(&harness.workspace_id, &launch.execution)
        .await
        .unwrap();
    assert_eq!(restored.execution, normalized.execution);
    let mut restricted = launch.execution.clone();
    restricted.skill_ids.clear();
    let restored = harness
        .processor
        .normalize_task_launch_capabilities(&harness.workspace_id, &restricted)
        .await
        .unwrap();
    assert!(
        restored.execution.is_empty(),
        "inheritance cannot widen a durable native grant"
    );
    assert_eq!(
        restored.presentation.len(),
        1,
        "an empty native grant retains one parent chip"
    );
    let mut forged = launch.execution.clone();
    forged.skill_ids.push(SkillId::new("F".repeat(21)).unwrap());
    assert!(
        harness
            .processor
            .normalize_task_launch_capabilities(&harness.workspace_id, &forged)
            .await
            .is_err()
    );
    harness
        .crud_store
        .begin_plugin_mutation(
            &harness.workspace_id,
            &parent,
            1,
            "updating",
            true,
            "{\"kind\":\"update\"}",
        )
        .await
        .unwrap();
    assert!(admit(PluginAdmission::Task).await.is_err());
    assert!(
        harness
            .processor
            .normalize_task_launch_capabilities(&harness.workspace_id, &launch.execution)
            .await
            .is_err(),
        "pending/revision change blocks Task recovery, without silent revision refresh"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[pioneer_postgres_test::postgres_test]
async fn cli_restore_requires_committed_ready_bindings_and_current_parent_authority() {
    use sea_orm::ConnectionTrait;
    let harness = setup_cli_runtime_security_harness(None).await;
    let root = unique_temp_dir("c2-ready");
    let (parent, skill, selected) =
        seed_owned_c2_skill(&harness.crud_store, &harness.workspace_id, &root).await;
    let normalized = harness
        .processor
        .normalize_turn_skill_capabilities(&harness.workspace_id, &[selected])
        .await
        .unwrap();
    let snapshot = normalized.plugin_selection.unwrap();
    assert!(
        harness
            .crud_store
            .prepare_plugin_selection("c2-ready-turn", &snapshot)
            .await
            .is_err(),
        "prepared metadata requires a durable Turn"
    );
    harness.crud_store.database_connection().execute_unprepared(&format!(
        "INSERT INTO thread(id,workspace_id,preview,mode,model,model_provider,status,origin_kind,sidebar_visibility,access_class,created_at,updated_at) VALUES('c2-ready-thread','{}','','chat','test','test','active','user','visible','workspace',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP); INSERT INTO turn(id,thread_id,status,prompt_manifest_json,turn_kind,origin,created_at,updated_at) VALUES('c2-ready-turn','c2-ready-thread','in_progress','{{}}','user','user',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);", harness.workspace_id
    )).await.unwrap();
    harness
        .crud_store
        .prepare_plugin_selection("c2-ready-turn", &snapshot)
        .await
        .unwrap();
    assert!(
        super::super::packages::validate_cli_plugin_selection(
            &harness.crud_store,
            &harness.workspace_id,
            "c2-ready-turn"
        )
        .await
        .is_err()
    );
    assert!(
        harness
            .crud_store
            .ready_plugin_selection("c2-ready-turn", &[skill.clone()])
            .await
            .is_err(),
        "resolved event without committed binding is not ready"
    );
    assert_eq!(
        harness
            .crud_store
            .get_plugin_selection("c2-ready-turn")
            .await
            .unwrap()
            .unwrap()
            .phase,
        "prepared"
    );
    harness
        .crud_store
        .replace_turn_skill_bindings(
            "c2-ready-turn",
            &[pioneer_crud::TurnSkillBindingRecord {
                skill_id: skill,
                skill_owner: None,
                skill_slug: "bundled".into(),
                skill_version: None,
                fingerprint: "member".into(),
                source_kind: "user".into(),
                resolved_reason: "explicit_composer_capability".into(),
            }],
            1,
        )
        .await
        .unwrap();
    harness
        .crud_store
        .ready_plugin_selection("c2-ready-turn", &[SkillId::new("S".repeat(21)).unwrap()])
        .await
        .unwrap();
    let presentation = harness
        .processor
        .inherited_plugin_presentation(
            &harness.workspace_id,
            "c2-ready-turn",
            &normalized.execution,
        )
        .await
        .unwrap();
    assert_eq!(presentation.len(), 1);
    assert!(matches!(
        presentation[0].kind,
        TurnCapabilityKind::Plugin { .. } | TurnCapabilityKind::App { .. }
    ));
    let mut omitted = snapshot.clone();
    omitted.children.clear();
    harness
        .crud_store
        .prepare_plugin_selection("c2-ready-turn", &omitted)
        .await
        .unwrap();
    harness
        .crud_store
        .ready_plugin_selection("c2-ready-turn", &[])
        .await
        .unwrap();
    assert!(
        super::super::packages::validate_cli_plugin_selection(
            &harness.crud_store,
            &harness.workspace_id,
            "c2-ready-turn"
        )
        .await
        .is_err(),
        "partial metadata cannot authorize frozen owned bindings outside selection"
    );
    harness
        .crud_store
        .prepare_plugin_selection("c2-ready-turn", &snapshot)
        .await
        .unwrap();
    harness
        .crud_store
        .ready_plugin_selection("c2-ready-turn", &[SkillId::new("S".repeat(21)).unwrap()])
        .await
        .unwrap();
    let guards = harness
        .processor
        .acquire_plugin_launch_guards(&harness.workspace_id, "c2-ready-turn")
        .await
        .unwrap();
    assert!(
        harness
            .processor
            .acquire_plugin_mutation(&harness.workspace_id, &parent, 1)
            .await
            .is_err()
    );
    drop(guards);
    harness
        .crud_store
        .begin_plugin_mutation(
            &harness.workspace_id,
            &parent,
            1,
            "updating",
            false,
            "{\"kind\":\"enabled\"}",
        )
        .await
        .unwrap();
    assert!(
        super::super::packages::validate_cli_plugin_selection(
            &harness.crud_store,
            &harness.workspace_id,
            "c2-ready-turn"
        )
        .await
        .is_err(),
        "historical ready binding does not authorize continuation after disable"
    );
    assert!(
        harness
            .processor
            .inherited_plugin_presentation(
                &harness.workspace_id,
                "c2-ready-turn",
                &normalized.execution
            )
            .await
            .is_err()
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn ordinary_owned_cli_start_uses_native_skill_and_ready_parent_for_both_providers() {
    run_standard_stack_message_test("C2 owned native projection", async {
        for kind in [CLIAgentRuntimeKind::Claude, CLIAgentRuntimeKind::Codex] {
            for explicit_agent in [false, true] {
                let mut harness = setup_cli_runtime_skill_preflight_harness(kind, false).await;
                let root = harness.user_root.join("owned-context");
                let (parent, skill, selected) =
                    seed_owned_c2_skill(&harness.crud_store, &harness.workspace_id, &root).await;
                let thread = format!("c2-owned-thread-{kind:?}");
                let turn = format!("c2-owned-turn-{kind:?}");
                seed_cli_runtime_skill_preflight_thread(&harness, &thread).await;
                let request = cli_runtime_turn_start_request_with_capabilities(
                    &generate_test_request_id("c2owned", "start"),
                    &thread,
                    &turn,
                    &harness.runtime_id,
                    kind,
                    vec![serde_json::to_value(&selected).unwrap()],
                );
                let mut envelope: JsonValue = serde_json::from_str(&request).unwrap();
                if explicit_agent {
                    let mut launch = exact_cli_task_launch_for_test(
                        &harness.processor,
                        &harness.workspace_id,
                        "openai",
                        if kind == CLIAgentRuntimeKind::Claude {
                            "claude-sonnet"
                        } else {
                            "o4-mini"
                        },
                        &harness.runtime_id,
                    )
                    .await
                    .unwrap();
                    launch.execution.permission_profile =
                        Some(pioneer_protocol::TurnPermissionProfileSelection::full_access());
                    envelope["params"]["agent_launch"] = serde_json::to_value(launch).unwrap();
                }
                let request = envelope.to_string();
                harness
                    .processor
                    .process_request_for_connection(harness.connection_id, &request)
                    .await;
                let request_id = envelope["id"].as_str().unwrap();
                let response = recv_jsonrpc_payload_by_id(&mut harness.rx, request_id).await;
                let response: JsonValue = serde_json::from_str(&response).unwrap();
                assert!(
                    response.get("error").is_none(),
                    "{kind:?}, explicit_agent={explicit_agent}: native plugin launch rejected: {response}"
                );
                let native = wait_for_recorded_cli_runtime_turn_start(&harness.cli_session).await;
                let selection = harness
                    .crud_store
                    .get_plugin_selection(&turn)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(selection.phase, "ready");
                assert_eq!(selection.parents[0].id, parent);
                assert_eq!(selection.children[0].id, skill.to_string());
                let bindings = harness
                    .crud_store
                    .list_turn_skill_bindings(&turn)
                    .await
                    .unwrap();
                assert_eq!(
                    bindings
                        .iter()
                        .filter(|binding| binding.skill_id == skill)
                        .count(),
                    1,
                    "the selected plugin skill has exactly one committed binding"
                );
                let install_name = "bundled";
                let receipt = pioneer_skills::read_external_runtime_receipt(
                    &harness
                        .runtime_home
                        .join(pioneer_skills::EXTERNAL_RUNTIME_RECEIPT_FILE_NAME),
                )
                .unwrap();
                let installed = receipt
                    .entries
                    .iter()
                    .find(|entry| {
                        entry.skill_id == skill
                            && entry.runtime_id == harness.runtime_id
                            && entry.plugin_id.as_deref() == Some(parent.as_str())
                    })
                    .unwrap();
                assert_eq!(installed.install_name, install_name);
                let context = std::path::PathBuf::from(&installed.install_path);
                assert_eq!(
                    context,
                    harness.native_home.join("skills").join(install_name)
                );
                assert_eq!(
                    std::fs::read(context.join("scripts/helper.txt")).unwrap(),
                    b"supporting file"
                );
                assert_eq!(
                    std::fs::read(context.join("SKILL.md")).unwrap(),
                    std::fs::read(root.join("skills/bundled/SKILL.md")).unwrap()
                );
                if kind == CLIAgentRuntimeKind::Codex {
                    let items: Vec<pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputItem> =
                        serde_json::from_value(native.input).unwrap();
                    assert!(items.iter().any(|item| matches!(item, pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputItem::Skill { name, path } if name == install_name && path == &context.join("SKILL.md").to_string_lossy())), "Codex receives its genuine explicit native Skill item");
                }
                let owners = harness
                    .cli_manager
                    .plugin_stop_inventory(&harness.workspace_id, &parent);
                assert_eq!(owners.len(), 1);
                assert!(
                    owners[0].owns_turn(&turn),
                    "lifecycle owns the actual CLI instance used by this durable Turn"
                );
                assert_eq!(
                    harness
                        .cli_manager
                        .plugin_selection_for_instance(owners[0].instance())
                        .unwrap(),
                    Some(selection)
                );
            }
        }
    });
}

#[pioneer_postgres_test::postgres_test]
async fn plugin_previews_and_update_require_the_full_authenticated_transfer_owner() {
    let mut harness = setup_cli_runtime_security_harness(None).await;
    let root = unique_temp_dir("plugin-transfer-owner");
    let package = root.join("parent/package");
    std::fs::create_dir_all(&package).unwrap();
    let manifest = serde_json::to_vec(&json!({
        "$schema": pioneer_plugins::PLUGIN_SCHEMA, "name": "owned-transfer"
    }))
    .unwrap();
    std::fs::write(package.join("plugin.json"), &manifest).unwrap();
    let snapshot = pioneer_packages::Snapshot::capture(
        &package,
        harness.processor.package_delivery_context().plugin_limits(),
        || false,
    )
    .unwrap();
    let plan = pioneer_plugins::load(&snapshot).unwrap();
    let archive = build_test_directory_archive(&package);
    let upload_id = "U".repeat(21);
    let payload = root.join("uploads").join(&upload_id).join("payload.tar.gz");
    std::fs::create_dir_all(payload.parent().unwrap()).unwrap();
    std::fs::write(&payload, &archive).unwrap();
    let now = now_timestamp_secs();
    harness
        .crud_store
        .insert_skill_upload_session(&pioneer_crud::SkillUploadSessionRecord {
            purpose: "plugin".into(),
            upload_id: upload_id.clone(),
            workspace_id: harness.workspace_id.clone(),
            owner: pioneer_crud::PackageUploadOwner::Connection(harness.connection_id),
            status: "finalized".into(),
            file_name: "valid.tar.gz".into(),
            archive_format: "tar_gz".into(),
            compressed_size_bytes: archive.len() as u64,
            received_bytes: archive.len() as u64,
            sha256: hex::encode(Sha256::digest(&archive)),
            payload_path: payload.to_string_lossy().into(),
            created_at_unix: now,
            expires_at_unix: now + 3600,
            finalized_at_unix: Some(now),
            consumed_at_unix: None,
            aborted_at_unix: None,
        })
        .await
        .unwrap();
    let parent = "P".repeat(21);
    let timestamp = chrono::Utc::now().fixed_offset();
    harness
        .crud_store
        .insert_plugin_installation(&pioneer_crud::PackageRecord {
            kind: pioneer_crud::PackageKind::Plugin,
            app_registry_origin_json: None,
            app_manifest_json: None,
            app_localizations_json: None,
            operation_error_json: None,
            id: parent.clone(),
            workspace_id: harness.workspace_id.clone(),
            name: plan.manifest.name.clone(),
            version: None,
            source_upload_id: "old-source".into(),
            package_path: package.to_string_lossy().into(),
            data_path: root.join("parent/data").to_string_lossy().into(),
            package_fingerprint: plan.tree_digest.clone(),
            enabled: true,
            allow_implicit_invocation: false,
            state: "installing".into(),
            revision: 1,
            display_name: None,
            short_description: None,
            description: None,
            long_description: None,
            developer_name: None,
            author_name: None,
            author_email: None,
            author_url: None,
            homepage: None,
            repository: None,
            documentation_url: None,
            support_url: None,
            privacy_policy_url: None,
            terms_of_service_url: None,
            license: None,
            category: None,
            brand_color: None,
            logo_path: None,
            logo_revision: None,
            composer_icon_path: None,
            composer_icon_revision: None,
            pending_json: None,
            last_error: None,
            created_at: timestamp,
            updated_at: timestamp,
        })
        .await
        .unwrap();
    harness
        .crud_store
        .settle_plugin_installation(&parent, 1, "installed", None)
        .await
        .unwrap();
    let context = registered_request_context(
        &harness.processor,
        harness.connection_id,
        methods::PLUGINS_PREVIEW,
    )
    .await;
    let owner = AuthenticatedTransferOwner::from_request_context(&context);
    // A genuine finalized archive and full owner form the positive control.
    // Missing/foreign owner negatives below keep all archive facts valid.
    let runtime = harness.processor.package_delivery_context();
    harness
        .processor
        .skill_upload_owners
        .lock()
        .await
        .insert(upload_id.clone(), owner.clone().into());
    let source = harness
        .processor
        .materialize_uploaded_archive_source(
            &owner,
            &harness.workspace_id,
            &upload_id,
            &runtime,
            &RequestId::new(generate_test_request_id("transfer", "archive-control")).unwrap(),
            "plugin",
            None,
        )
        .await
        .unwrap();
    assert_eq!(source.upload.status, "finalized");
    drop(source);
    // Positive control through the actual preview RPC, with the same archive.
    harness
        .processor
        .skill_upload_owners
        .lock()
        .await
        .insert(upload_id.clone(), owner.clone().into());
    let preview_id = generate_test_request_id("transfer", "owned-preview");
    let request = json!({"jsonrpc":"2.0","id":preview_id,"method":methods::PLUGINS_PREVIEW,
        "params":{"workspace_id":harness.workspace_id,"upload_id":upload_id}});
    harness
        .processor
        .process_request_for_connection(harness.connection_id, &request.to_string())
        .await;
    let preview = recv_response_by_id(&mut harness.rx, &preview_id).await;
    let fingerprint = preview.result["fingerprint"].as_str().unwrap().to_owned();
    for foreign in [false, true] {
        harness
            .processor
            .skill_upload_owners
            .lock()
            .await
            .remove(&upload_id);
        if foreign {
            let mut foreign_owner = owner.clone();
            foreign_owner.auth_session_id =
                pioneer_protocol::AuthSessionId::new("F".repeat(21)).unwrap();
            harness
                .processor
                .skill_upload_owners
                .lock()
                .await
                .insert(upload_id.clone(), foreign_owner.into());
        }
        for (suffix, method, params) in [
            (
                "preview",
                methods::PLUGINS_PREVIEW,
                json!({"workspace_id":harness.workspace_id,"upload_id":upload_id}),
            ),
            (
                "update-preview",
                methods::PLUGINS_PREVIEW,
                json!({"workspace_id":harness.workspace_id,"upload_id":upload_id,"target":{"plugin_id":parent,"expected_revision":1}}),
            ),
            (
                "update",
                methods::PLUGINS_UPDATE,
                json!({"workspace_id":harness.workspace_id,"plugin_id":parent,"expected_revision":1,"upload_id":upload_id,"expected_fingerprint":fingerprint,"confirm_changes":true}),
            ),
        ] {
            let id = generate_test_request_id(&format!("transfer-{foreign}"), suffix);
            let request = json!({"jsonrpc":"2.0","id":id,"method":method,"params":params});
            harness
                .processor
                .process_request_for_connection(harness.connection_id, &request.to_string())
                .await;
            let _rejected = recv_error_by_id(&mut harness.rx, &id).await;
            let current = harness
                .crud_store
                .find_plugin_installation(&parent)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(current.revision, 1);
            assert!(current.pending_json.is_none());
            assert_eq!(
                harness
                    .crud_store
                    .find_skill_upload_session(&upload_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .status,
                "finalized"
            );
        }
    }
    // Alternate Skills entry must not read/abort a foreign malformed Plugin
    // transfer even when its persisted numeric owner matches this connection.
    let bad_id = "B".repeat(21);
    let bad_payload = root.join("uploads").join(&bad_id).join("payload.tar.gz");
    std::fs::create_dir_all(bad_payload.parent().unwrap()).unwrap();
    std::fs::write(&bad_payload, b"finalized but not gzip").unwrap();
    let mut bad = harness
        .crud_store
        .find_skill_upload_session(&upload_id)
        .await
        .unwrap()
        .unwrap();
    bad.upload_id = bad_id.clone();
    bad.payload_path = bad_payload.to_string_lossy().into();
    bad.sha256 = hex::encode(Sha256::digest(b"finalized but not gzip"));
    bad.compressed_size_bytes = b"finalized but not gzip".len() as u64;
    bad.received_bytes = bad.compressed_size_bytes;
    harness
        .crud_store
        .insert_skill_upload_session(&bad)
        .await
        .unwrap();
    let request_id =
        RequestId::new(generate_test_request_id("transfer", "alternate-entry")).unwrap();
    assert!(
        harness
            .processor
            .materialize_uploaded_skill_source(&owner, &harness.workspace_id, &bad_id, &request_id)
            .await
            .is_err()
    );
    assert_eq!(
        harness
            .crud_store
            .find_skill_upload_session(&bad_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "finalized"
    );
    assert_eq!(
        std::fs::read(&bad_payload).unwrap(),
        b"finalized but not gzip"
    );
    // Matching owner with wrong purpose is also rejected before extraction.
    harness
        .processor
        .skill_upload_owners
        .lock()
        .await
        .insert(bad_id.clone(), owner.clone().into());
    assert!(
        harness
            .processor
            .materialize_uploaded_skill_pack_source(
                &owner,
                &harness.workspace_id,
                &bad_id,
                &request_id
            )
            .await
            .is_err()
    );
    assert_eq!(
        harness
            .crud_store
            .find_skill_upload_session(&bad_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "finalized"
    );
    // Genuine owner + matching Plugin purpose reaches extraction and may abort
    // its own invalid bytes; no competing transfer is touched.
    assert!(
        harness
            .processor
            .materialize_uploaded_archive_source(
                &owner,
                &harness.workspace_id,
                &bad_id,
                &runtime,
                &request_id,
                "plugin",
                None,
            )
            .await
            .is_err()
    );
    assert_eq!(
        harness
            .crud_store
            .find_skill_upload_session(&bad_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "aborted"
    );
    assert!(!bad_payload.parent().unwrap().exists());
    assert_eq!(std::fs::read(&payload).unwrap(), archive);
    assert_eq!(
        std::fs::read(package.join("plugin.json")).unwrap(),
        manifest
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[pioneer_postgres_test::postgres_test]
async fn plugin_policy_rpc_preserves_independent_toggles_and_frozen_task_grants() {
    let mut harness = setup_cli_runtime_security_harness(None).await;
    let root = unique_temp_dir("plugin-implicit-policy");
    let (parent, skill, selected) =
        seed_owned_c2_skill(&harness.crud_store, &harness.workspace_id, &root).await;
    let mut frozen = task_parent_launch(selected.clone()).execution;
    frozen.skill_ids.clear();
    frozen.selected_capabilities.clear();
    let initial = harness
        .processor
        .normalize_turn_skill_capabilities(&harness.workspace_id, &[])
        .await
        .unwrap();
    assert!(initial.execution.is_empty());
    // These are the same RPC payloads as the two header buttons. The enabled
    // button deliberately omits implicit to preserve that independent setting.
    for (revision, enabled, implicit) in [
        (1, true, Some(true)),
        (2, false, None),
        (3, true, None),
        (4, true, Some(false)),
    ] {
        let id = generate_test_request_id("plugin-policy", &revision.to_string());
        let mut params = json!({
            "workspace_id":harness.workspace_id, "plugin_id":parent,
            "expected_revision":revision, "enabled":enabled,
        });
        if let Some(implicit) = implicit {
            params["allow_implicit_invocation"] = json!(implicit);
        }
        harness.processor.process_request_for_connection(harness.connection_id,
            &json!({"jsonrpc":"2.0","id":id,"method":methods::PLUGINS_SET_ENABLED,"params":params}).to_string(),
        ).await;
        let response = recv_response_by_id(&mut harness.rx, &id).await;
        let item: pioneer_protocol::PluginItem = serde_json::from_value(response.result).unwrap();
        assert_eq!(item.enabled, enabled);
        assert_eq!(item.allow_implicit_invocation, revision != 4);
        assert_eq!(item.revision, revision + 1);
        let stored = harness
            .crud_store
            .find_plugin_installation(&parent)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.enabled, enabled);
        assert_eq!(stored.allow_implicit_invocation, revision != 4);
        let automatic = harness
            .processor
            .normalize_turn_skill_capabilities(&harness.workspace_id, &[])
            .await
            .unwrap();
        if enabled && revision != 4 {
            assert!(automatic.execution.iter().any(|cap| matches!(&cap.kind,
                TurnCapabilityKind::Skill { skill_id, .. } if skill_id == &skill)));
            assert_eq!(
                automatic.plugin_selection.unwrap().parents[0].revision,
                revision + 1
            );
        } else {
            assert!(automatic.execution.is_empty());
            assert!(automatic.plugin_selection.is_none());
        }
        // Opting into a plugin cannot widen an already persisted task ceiling.
        let restored = harness
            .processor
            .normalize_task_launch_capabilities(&harness.workspace_id, &frozen)
            .await
            .unwrap();
        assert!(restored.execution.is_empty());
        assert!(restored.plugin_selection.is_none());
    }
    // Turning implicit off keeps explicit selection available.
    let mut current = selected;
    if let TurnCapabilityKind::Plugin {
        expected_revision, ..
    } = &mut current.kind
    {
        *expected_revision = 5;
    }
    let explicit = harness
        .processor
        .normalize_turn_skill_capabilities(&harness.workspace_id, &[current])
        .await
        .unwrap();
    assert!(explicit.execution.iter().any(|cap| matches!(&cap.kind,
        TurnCapabilityKind::Skill { skill_id, .. } if skill_id == &skill)));
    std::fs::remove_dir_all(root).unwrap();
}

// NOT_RUN / NOT_COMPILED. Native catalog and owner admission, no provider process.
#[test]
fn app_selection_preserves_both_parent_domains_and_blocks_owned_leaf_bypass() {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async{
         pioneer_postgres_test::with_test_databases(async {
            let harness=setup_cli_runtime_security_harness(None).await;
            let root=unique_temp_dir("app-selection-owner");
            let (app,skill,selected)=seed_owned_c2_package(&harness.crud_store,&harness.workspace_id,&root.join("app"),pioneer_protocol::PackageKind::App).await;
            let (plugin,_,plugin_selected)=seed_owned_c2_skill(&harness.crud_store,&harness.workspace_id,&root.join("plugin")).await;
            let result=harness.processor.normalize_turn_skill_capabilities(&harness.workspace_id,&[selected.clone(),plugin_selected.clone()]).await.unwrap();
            assert_eq!(result.presentation.len(),2);
            assert_eq!(result.presentation[0].label.as_deref(),Some("Authoritative App"));
            assert!(matches!(&result.presentation[0].kind,TurnCapabilityKind::App{app_id,expected_revision:1} if app_id==&app));
            let snapshot=result.plugin_selection.unwrap();assert_eq!(snapshot.parents.len(),2);
            assert_eq!(snapshot.parents[0].kind,pioneer_protocol::PackageKind::App);
            assert_eq!(snapshot.parents[1].kind,pioneer_protocol::PackageKind::Plugin);
            assert!(snapshot.children.iter().any(|c|c.parent_id==app&&c.id==skill.as_str()));
            let raw=TurnCapability{id:pioneer_protocol::skill_capability_key(&skill),kind:TurnCapabilityKind::Skill{skill_id:skill,pack_id:None},label:None};
            assert!(harness.processor.normalize_turn_skill_capabilities(&harness.workspace_id,&[raw]).await.is_err());
            assert!(harness.processor.normalize_turn_skill_capabilities(&harness.workspace_id,&[pioneer_protocol::package_capability(pioneer_protocol::PackageKind::Plugin,&app,1)]).await.is_err());
            assert!(harness.processor.normalize_turn_skill_capabilities("foreign-workspace",&[selected.clone()]).await.is_err());
            let guards=super::super::packages::acquire_plugin_selection_admission(&harness.crud_store,&harness.processor.plugin_mutation_locks,&harness.workspace_id,&snapshot).await.unwrap();drop(guards);
            harness.crud_store.begin_plugin_mutation(&harness.workspace_id,&app,1,"updating",false,"{\"kind\":\"enable\"}").await.unwrap();
            assert!(harness.processor.normalize_turn_skill_capabilities(&harness.workspace_id,&[selected]).await.is_err());
            assert!(harness.processor.normalize_turn_skill_capabilities(&harness.workspace_id,&[plugin_selected]).await.is_ok());
            assert!(harness.crud_store.find_package_installation(&plugin).await.unwrap().unwrap().enabled);
            std::fs::remove_dir_all(root).unwrap();
         })
         .await
         .expect("close isolated PostgreSQL test databases")
     });
}

// NOT_RUN / NOT_COMPILED. Real authenticated transfer and App facade, no providers.
async fn app_rpc(
    harness: &mut CliRuntimeSecurityHarness,
    method: &str,
    params: serde_json::Value,
) -> serde_json::Value {
    let id = pioneer_protocol::generate_id(21);
    harness
        .processor
        .process_request_for_connection(
            harness.connection_id,
            &json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}).to_string(),
        )
        .await;
    recv_response_by_id(&mut harness.rx, &id).await.result
}

async fn install_rpc_app(
    harness: &mut CliRuntimeSecurityHarness,
    root: &std::path::Path,
    slug: &str,
    decorated_paths: bool,
    strict_skill: bool,
) -> pioneer_protocol::AppItem {
    let package = root.join(slug);
    std::fs::create_dir_all(package.join("assets")).unwrap();
    std::fs::create_dir_all(package.join("skills").join(slug)).unwrap();
    let mut revisions = Vec::new();
    for (name, size) in [("light", 1), ("dark", 2)] {
        let mut png = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgba8(size, size)
            .write_to(&mut png, image::ImageFormat::Png)
            .unwrap();
        let bytes = png.into_inner();
        revisions.push(hex::encode(Sha256::digest(&bytes)));
        std::fs::write(package.join(format!("assets/{name}.png")), bytes).unwrap();
    }
    let path = |name| {
        if decorated_paths {
            format!("./assets/{name}.png/")
        } else {
            format!("assets/{name}.png")
        }
    };
    let icons = json!({"light":path("light"),"dark":path("dark")});
    std::fs::write(
        package.join("app.json"),
        json!({
            "slug":slug,"name":format!("App {slug}"),"version":"1.2.3",
            "shortDescription":"Saved description","developer":{"name":"Author","logo":icons},
            "icon":icons,"skills":"./skills/","mcp":{"config":"./mcp.json"},
            "locales":{"en":"en.json"},"defaultLocale":"en"
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        package.join("en.json"),
        r#"{"name":"Localized App","shortDescription":"Localized description"}"#,
    )
    .unwrap();
    std::fs::write(
        package.join("skills").join(slug).join("SKILL.md"),
        if strict_skill {
            format!("---\nname: {slug}\ndescription: App regression skill\n---\nUse this installed skill.\n")
        } else {
            // Installation accepts this OpenClaw-compatible definition.
            // Normalization projects operational members; the native resolver
            // applies strict execution policy later.
            "---\nname: Display title\nallowed-tools: [Read]\n---\nUse this installed skill.\n".to_owned()
        },
    )
    .unwrap();
    std::fs::write(
        package.join("mcp.json"),
        json!({"$schema":"native-config-reference","mcpServers":{
            format!("mcp-{slug}"):{"command":"must-not-start-disabled-fixture",
                "env":{"TOKEN":"bundled-canary"},"disabled":true,
                "startup_timeout_sec":5,"tool_timeout_sec":9}
        }})
        .to_string(),
    )
    .unwrap();
    let upload = create_finalized_archive_upload_with_purpose(
        &harness.processor,
        &mut harness.rx,
        harness.connection_id,
        &harness.workspace_id,
        build_test_directory_archive(&package),
        format!("{slug}.tar.gz"),
        slug,
        pioneer_protocol::SkillUploadPurpose::App,
    )
    .await;
    assert_eq!(
        harness
            .crud_store
            .find_skill_upload_session(&upload)
            .await
            .unwrap()
            .unwrap()
            .purpose,
        "app"
    );
    let workspace = harness.workspace_id.clone();
    let preview: pioneer_protocol::AppsPreviewResponse = serde_json::from_value(
        app_rpc(
            harness,
            methods::APPS_PREVIEW,
            json!({"workspace_id":workspace,"upload_id":upload}),
        )
        .await,
    )
    .unwrap();
    assert_eq!(preview.components.len(), 2);
    assert!(preview.diagnostics.is_empty());
    let installed_wire = app_rpc(
        harness,
        methods::APPS_INSTALL,
        json!({
            "workspace_id":workspace,"upload_id":upload,"expected_fingerprint":preview.fingerprint
        }),
    )
    .await;
    assert!(installed_wire.get("slug").is_some());
    assert!(installed_wire.get("plugin").is_none());
    let installed: pioneer_protocol::AppItem = serde_json::from_value(installed_wire).unwrap();
    assert_eq!(installed.slug, slug);
    assert_eq!(installed.name, "Localized App");
    assert_eq!(
        installed.description.as_deref(),
        Some("Localized description")
    );
    assert_eq!(installed.version.as_deref(), Some("1.2.3"));
    assert_eq!(installed.state, "installed");
    assert_eq!(installed.status, "installed");
    assert_eq!(installed.revision, 1);
    let artwork = installed.metadata.app.as_ref().unwrap();
    let icon = artwork
        .icon
        .as_ref()
        .expect("both validated themes must reach presentation");
    assert_eq!(
        icon.light,
        pioneer_protocol::ImageReference::app_icon(&workspace, &installed.id, &revisions[0])
    );
    assert_eq!(
        icon.dark,
        pioneer_protocol::ImageReference::app_icon(&workspace, &installed.id, &revisions[1])
    );
    assert_eq!(artwork.composer_icon.as_ref(), Some(icon));
    assert_eq!(artwork.developer_logo.as_ref(), Some(icon));
    assert_eq!(
        artwork.localizations["en"].name.as_deref(),
        Some("Localized App")
    );
    let stored = harness
        .crud_store
        .find_package_installation(&installed.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.kind, pioneer_protocol::PackageKind::App);
    assert_eq!(stored.name, slug);
    let manifest: serde_json::Value =
        serde_json::from_str(stored.app_manifest_json.as_deref().unwrap()).unwrap();
    assert_eq!(manifest["name"], format!("App {slug}"));
    assert_eq!(stored.package_fingerprint, preview.fingerprint);
    let skill = installed
        .components
        .iter()
        .find_map(|c| c.skill_id.as_ref())
        .unwrap();
    let mcp = installed
        .components
        .iter()
        .find(|c| c.kind == "mcp")
        .unwrap();
    let row = harness
        .crud_store
        .find_mcp_server_installation("workspace", &workspace, &mcp.member_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.id.as_ref(), mcp.mcp_installation_id.as_ref());
    assert!(!row.enabled);
    let native = crate::mcp_service::installation_from_record(&row).unwrap();
    assert!(!native.required);
    let pioneer_mcp::McpTransportConfig::Stdio {
        env,
        startup_timeout_ms,
        tool_timeout_ms,
        ..
    } = &native.transport
    else {
        panic!("expected native stdio");
    };
    assert_eq!((*startup_timeout_ms, *tool_timeout_ms), (5000, 9000));
    let pioneer_mcp::McpConfigValue::SecretRef { ref_id } = &env["TOKEN"] else {
        panic!("expected native secret ref");
    };
    assert_eq!(
        harness
            .processor
            .gateway_secrets
            .get_mcp_secret(ref_id)
            .unwrap()
            .as_deref(),
        Some("bundled-canary")
    );
    let mcp_owner = harness
        .crud_store
        .native_package_owner("mcp", row.id.as_deref().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(mcp_owner.kind, pioneer_protocol::PackageKind::App);
    assert_eq!(mcp_owner.package_id, installed.id);
    let owner = harness
        .crud_store
        .native_package_owner("skill", skill.as_str())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner.kind, pioneer_protocol::PackageKind::App);
    assert_eq!(owner.package_id, installed.id);
    let selected = pioneer_protocol::package_capability(
        pioneer_protocol::PackageKind::App,
        &installed.id,
        installed.revision,
    );
    let normalized = harness
        .processor
        .normalize_turn_skill_capabilities(&workspace, &[selected])
        .await
        .unwrap();
    assert_eq!(normalized.presentation.len(), 1);
    assert!(
        matches!(&normalized.presentation[0].kind, TurnCapabilityKind::App {app_id,expected_revision:1} if app_id==&installed.id)
    );
    assert!(
        normalized.execution.iter().any(
            |cap| matches!(&cap.kind,TurnCapabilityKind::Skill{skill_id,..} if skill_id==skill)
        )
    );
    assert!(!normalized.execution.iter().any(|cap| matches!(&cap.kind,
        TurnCapabilityKind::McpServer { name, .. } if name == &mcp.member_key)));
    let frozen = normalized.plugin_selection.unwrap();
    assert_eq!(frozen.parents[0].kind, pioneer_protocol::PackageKind::App);
    assert_eq!(frozen.parents[0].revision, 1);
    assert!(
        frozen
            .children
            .iter()
            .any(|child| child.parent_id == installed.id && child.id == skill.as_str())
    );
    installed
}

#[pioneer_postgres_test::postgres_test]
async fn prepared_app_update_cancel_and_legacy_recovery_keep_documents_and_respect_removal() {
    let mut harness = setup_cli_runtime_security_harness(None).await;
    let root = tempfile::tempdir().unwrap();
    let app = install_rpc_app(&mut harness, root.path(), "rpc-recovery", false, true).await;
    let workspace = harness.workspace_id.clone();
    let store = harness.crud_store.clone();
    let before = store
        .find_package_installation(&app.id)
        .await
        .unwrap()
        .unwrap();
    let package = std::path::Path::new(&before.package_path);
    let next = package.with_file_name("package-next");
    let document = std::path::Path::new(&before.data_path).join("only-copy");
    std::fs::write(&document, "original").unwrap();
    for (kind, phase, remove) in [
        ("update", Some("prepared"), false),
        ("update", Some("switching"), false),
        ("update", Some("components"), false),
        ("rollback_registry", Some("validating"), false),
        ("rollback_registry", None, false),
        ("rollback_registry", None, true),
    ] {
        let current = store
            .find_package_installation(&app.id)
            .await
            .unwrap()
            .unwrap();
        let links = store.list_plugin_components(&app.id).await.unwrap();
        let journal = serde_json::to_vec(&links).unwrap();
        std::fs::write(
            package.with_file_name("registry-previous-components.json"),
            &journal,
        )
        .unwrap();
        std::fs::create_dir(&next).unwrap();
        let mut action = json!({
            "kind":kind, "children":[], "purge_data":false, "retain_after_rollback":remove,
            "target_fingerprint":"f".repeat(64),
            "registry_previous":{"fingerprint":before.package_fingerprint, "upload_id":before.source_upload_id,
                "links_sha256":hex::encode(Sha256::digest(&journal))}
        });
        if let Some(phase) = phase {
            action["update_phase"] = json!(phase);
        }
        if phase == Some("switching") {
            std::fs::rename(package, package.with_file_name("package-backup")).unwrap();
        }
        if matches!(phase, Some("components" | "validating")) {
            let backup = package.with_file_name("data-before-update");
            std::fs::create_dir(&backup).unwrap();
            std::fs::copy(&document, backup.join("only-copy")).unwrap();
            std::fs::write(&document, "candidate").unwrap();
        }
        if phase == Some("validating") {
            action["update_failure"] = json!("apps.runtime_probe_failed");
            std::fs::write(
                package.with_file_name("registry-previous-components.json"),
                "incomplete",
            )
            .unwrap();
        }
        store
            .begin_plugin_mutation(
                &workspace,
                &app.id,
                current.revision,
                "updating",
                true,
                &action.to_string(),
            )
            .await
            .unwrap();
        store.interrupt_unfinished_plugins().await.unwrap();
        if phase != Some("prepared") {
            harness
                .processor
                .recover_app_update_staging()
                .await
                .unwrap();
            harness
                .processor
                .recover_app_update_staging()
                .await
                .unwrap();
        }
        if phase == Some("components") {
            for _ in 0..2 {
                let observed = store
                    .find_package_installation(&app.id)
                    .await
                    .unwrap()
                    .unwrap();
                harness
                    .processor
                    .recover_crashed_activation(&observed)
                    .await
                    .unwrap();
            }
        }
        if matches!(phase, Some("prepared" | "validating")) || remove {
            let pending = store
                .find_package_installation(&app.id)
                .await
                .unwrap()
                .unwrap();
            if phase == Some("prepared") {
                // A different App is still installable. An overlapping manual
                // update may not consume the pending App's journal or upload.
                let other =
                    install_rpc_app(&mut harness, root.path(), "rpc-independent", false, true)
                        .await;
                assert_eq!(other.state, "installed");
                let upload = create_finalized_archive_upload_with_purpose(
                    &harness.processor,
                    &mut harness.rx,
                    harness.connection_id,
                    &workspace,
                    build_test_directory_archive(&root.path().join("rpc-recovery")),
                    "rpc-recovery.tar.gz".into(),
                    "rpc-recovery",
                    pioneer_protocol::SkillUploadPurpose::App,
                )
                .await;
                let id = pioneer_protocol::generate_id(21);
                harness
                    .processor
                    .process_request_for_connection(
                        harness.connection_id,
                        &json!({
                            "jsonrpc":"2.0","id":id,"method":methods::APPS_PREVIEW,
                            "params":{"workspace_id":workspace, "upload_id":upload,
                                "target":{"app_id":app.id, "expected_revision":pending.revision}}
                        })
                        .to_string(),
                    )
                    .await;
                assert_eq!(
                    recv_error_by_id(&mut harness.rx, &id).await.error.message,
                    "plugins.use_continue_or_remove"
                );
                assert_eq!(
                    store
                        .find_package_installation(&app.id)
                        .await
                        .unwrap()
                        .unwrap()
                        .pending_json,
                    pending.pending_json
                );
            }
            if phase == Some("validating") {
                let id = pioneer_protocol::generate_id(21);
                harness.processor.process_request_for_connection(harness.connection_id, &json!({
                    "jsonrpc":"2.0","id":id,"method":methods::APPS_CONTINUE,
                    "params":{"workspace_id":workspace, "app_id":app.id, "expected_revision":pending.revision}
                }).to_string()).await;
                let _ = recv_jsonrpc_payload_by_id(&mut harness.rx, &id).await;
                let details: pioneer_protocol::AppItem = serde_json::from_value(
                    app_rpc(
                        &mut harness,
                        methods::APPS_DETAILS,
                        json!({"workspace_id":workspace,"app_id":app.id}),
                    )
                    .await,
                )
                .unwrap();
                assert_eq!(details.state, "interrupted");
                assert!(
                    details
                        .diagnostics
                        .iter()
                        .any(|d| d.code == "app_update_failure"
                            && d.message == "apps.runtime_probe_failed")
                );
                assert!(
                    details
                        .diagnostics
                        .iter()
                        .any(|d| d.code == "app_recovery_failure")
                );
                std::fs::write(
                    package.with_file_name("registry-previous-components.json"),
                    &journal,
                )
                .unwrap();
            }
            let pending = store
                .find_package_installation(&app.id)
                .await
                .unwrap()
                .unwrap();
            assert!(pending.pending_json.is_some());
            app_rpc(
                &mut harness,
                methods::APPS_CONTINUE,
                json!({
                    "workspace_id":workspace, "app_id":app.id, "expected_revision":pending.revision,
                    "cancel_update":kind == "update"
                }),
            )
            .await;
        }
        let settled = store
            .find_package_installation(&app.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(std::fs::read_to_string(&document).unwrap(), "original");
        assert!(!next.exists());
        if remove {
            let result: serde_json::Value =
                serde_json::from_str(settled.pending_json.as_deref().unwrap()).unwrap();
            assert_eq!(result["kind"], "retained");
            assert!(!package.exists());
        } else {
            assert_eq!(settled.state, "installed");
            assert!(settled.pending_json.is_none());
            assert_eq!(settled.package_fingerprint, before.package_fingerprint);
            assert_eq!(store.list_plugin_components(&app.id).await.unwrap(), links);
            assert!(package.is_dir());
        }
    }
}

#[pioneer_postgres_test::postgres_test]
async fn app_rpc_install_read_selection_and_damaged_inventory_removal() {
    let mut harness = setup_cli_runtime_security_harness(None).await;
    let root = unique_temp_dir("app-rpc-correction");
    // One scenario owns the real install contract and path→themed presentation
    // regression. No direct insertion of parent rows or fabricated fingerprints.
    let a = install_rpc_app(&mut harness, &root, "rpc-app-a", false, true).await;
    let b = install_rpc_app(&mut harness, &root, "rpc-app-b", true, false).await;
    let workspace = harness.workspace_id.clone();
    let list: pioneer_protocol::AppsListResponse = serde_json::from_value(
        app_rpc(
            &mut harness,
            methods::APPS_LIST,
            json!({"workspace_id":workspace}),
        )
        .await,
    )
    .unwrap();
    assert_eq!(list.apps.len(), 2);
    let details: pioneer_protocol::AppItem = serde_json::from_value(
        app_rpc(
            &mut harness,
            methods::APPS_DETAILS,
            json!({"workspace_id":workspace,"app_id":a.id}),
        )
        .await,
    )
    .unwrap();
    assert_eq!(details, a);
    let stored = harness
        .crud_store
        .find_package_installation(&a.id)
        .await
        .unwrap()
        .unwrap();
    for missing in [false, true] {
        if missing {
            std::fs::remove_dir_all(&stored.package_path).unwrap();
        } else {
            // Keep the manifest and both raster files valid, but change the
            // selected tree digest: this must hit fingerprint verification.
            std::fs::copy(
                std::path::Path::new(&stored.package_path).join("assets/dark.png"),
                std::path::Path::new(&stored.package_path).join("assets/light.png"),
            )
            .unwrap();
        }
        let list: pioneer_protocol::AppsListResponse = serde_json::from_value(
            app_rpc(
                &mut harness,
                methods::APPS_LIST,
                json!({"workspace_id":workspace}),
            )
            .await,
        )
        .unwrap();
        assert_eq!(list.apps.len(), 2);
        assert_eq!(list.apps.iter().find(|item| item.id == b.id).unwrap(), &b);
        let damaged = list.apps.iter().find(|item| item.id == a.id).unwrap();
        assert_eq!(damaged.slug, a.slug);
        assert_eq!(damaged.name, a.name);
        assert_eq!(damaged.version, a.version);
        assert_eq!(damaged.description, a.description);
        assert_eq!(damaged.revision, a.revision);
        assert_eq!(damaged.components, a.components);
        assert_eq!(damaged.status, "partial");
        let artwork = damaged.metadata.app.as_ref().unwrap();
        assert_eq!(
            artwork.localizations,
            a.metadata.app.as_ref().unwrap().localizations
        );
        assert!(
            artwork.icon.is_none()
                && artwork.composer_icon.is_none()
                && artwork.developer_logo.is_none()
        );
        assert!(damaged.metadata.logo.is_none() && damaged.metadata.composer_icon.is_none());
        let diagnostic = damaged
            .diagnostics
            .iter()
            .find(|d| d.code == "app_package_unavailable")
            .unwrap();
        assert!(diagnostic.path.is_empty());
        assert_eq!(
            diagnostic.message,
            "Installed App files could not be verified"
        );
        assert!(
            !serde_json::to_string(damaged)
                .unwrap()
                .contains(&stored.package_path)
        );
        let details: pioneer_protocol::AppItem = serde_json::from_value(
            app_rpc(
                &mut harness,
                methods::APPS_DETAILS,
                json!({"workspace_id":workspace,"app_id":a.id}),
            )
            .await,
        )
        .unwrap();
        assert_eq!(&details, damaged);
    }
    let removed: pioneer_protocol::AppsMutationResponse = serde_json::from_value(app_rpc(&mut harness,
        methods::APPS_REMOVE,json!({"workspace_id":workspace,"app_id":a.id,"expected_revision":a.revision,"purge_data":true})).await).unwrap();
    assert!(removed.removed && removed.app.is_none());
    assert!(
        harness
            .crud_store
            .find_package_installation(&a.id)
            .await
            .unwrap()
            .is_none()
    );
    let list: pioneer_protocol::AppsListResponse = serde_json::from_value(
        app_rpc(
            &mut harness,
            methods::APPS_LIST,
            json!({"workspace_id":workspace}),
        )
        .await,
    )
    .unwrap();
    assert_eq!(list.apps, vec![b]);
    std::fs::remove_dir_all(root).unwrap();
}

// NOT_RUN / NOT_COMPILED. Native edits and package updates share real secret storage.
#[pioneer_postgres_test::postgres_test]
async fn app_update_preserves_native_mcp_secret_override() {
    let mut harness = setup_cli_runtime_security_harness(None).await;
    let root = unique_temp_dir("app-native-mcp-override");
    let slug = "native-mcp-override";
    let app = install_rpc_app(&mut harness, &root, slug, false, true).await;
    let workspace = harness.workspace_id.clone();
    let member = app.components.iter().find(|c| c.kind == "mcp").unwrap();
    let row = harness
        .crud_store
        .find_mcp_server_installation("workspace", &workspace, &member.member_key)
        .await
        .unwrap()
        .unwrap();
    let installed = crate::mcp_service::installation_from_record(&row).unwrap();
    let pioneer_mcp::McpTransportConfig::Stdio { env, .. } = &installed.transport else {
        panic!("expected stdio");
    };
    let pioneer_mcp::McpConfigValue::SecretRef {
        ref_id: bundled_ref,
    } = &env["TOKEN"]
    else {
        panic!("expected secret ref");
    };
    let edited: pioneer_protocol::McpInstallResponse = serde_json::from_value(app_rpc(
        &mut harness,methods::MCP_INSTALL,json!({"workspace_id":workspace,
            "config_json":json!({"mcpServers":{(member.member_key.clone()):{
                "command":"must-not-start-disabled-fixture","disabled":true,"env":{"TOKEN":"native-user-canary"}
            }}}).to_string()})).await).unwrap();
    assert_eq!(edited.servers.len(), 1);
    assert!(matches!(
        edited.servers[0].status,
        pioneer_protocol::McpInstallResultStatus::Updated
    ));
    let overridden = harness
        .crud_store
        .find_mcp_server_installation("workspace", &workspace, &member.member_key)
        .await
        .unwrap()
        .unwrap();
    let native = crate::mcp_service::installation_from_record(&overridden).unwrap();
    let pioneer_mcp::McpTransportConfig::Stdio { env, .. } = &native.transport else {
        panic!("expected stdio");
    };
    let pioneer_mcp::McpConfigValue::SecretRef { ref_id: user_ref } = &env["TOKEN"] else {
        panic!("expected secret ref");
    };
    assert_ne!(user_ref, bundled_ref);
    // Agent discovery and the existing RPC read the same installation.
    // Neither an MCP config nor its native or bundled secret is an App field.
    for principal in [
        authenticated_test_superuser(),
        authenticated_test_member_collaborator(),
    ] {
        let (item, origin) = harness
            .processor
            .package_details_for(&principal, &workspace, PackageKind::App, &app.id, true)
            .await
            .unwrap();
        let details = crate::message::apps::tools::details(
            pioneer_protocol::AppItem::from_package(item),
            origin,
            true,
        );
        let serialized = details.to_string();
        for private in [
            "native-user-canary",
            "must-not-start-disabled-fixture",
            user_ref.as_str(),
            bundled_ref.as_str(),
        ] {
            assert!(!serialized.contains(private));
        }
        let disclosed = details["components"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["kind"] == "mcp" && c["member_key"] == member.member_key);
        assert_eq!(
            disclosed,
            principal.kind == pioneer_protocol::PrincipalKind::Superuser
        );
    }
    assert_eq!(
        harness
            .processor
            .gateway_secrets
            .get_mcp_secret(user_ref)
            .unwrap()
            .as_deref(),
        Some("native-user-canary")
    );
    assert!(
        harness
            .processor
            .gateway_secrets
            .get_mcp_secret(bundled_ref)
            .unwrap()
            .is_none()
    );
    let current: pioneer_protocol::AppItem = serde_json::from_value(
        app_rpc(
            &mut harness,
            methods::APPS_DETAILS,
            json!({"workspace_id":workspace,"app_id":app.id}),
        )
        .await,
    )
    .unwrap();
    let config_path = root.join(slug).join("mcp.json");
    let mut config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&config_path).unwrap()).unwrap();
    config["mcpServers"][&member.member_key]["env"]["TOKEN"] = json!("new-package-canary");
    std::fs::write(&config_path, config.to_string()).unwrap();
    // Updating an owned Skill uses native admission too, without the former
    // package-only strict conformance gate. Runtime policy is unchanged.
    std::fs::write(
        root.join(slug).join("skills").join(slug).join("SKILL.md"),
        "---\nname: Updated title\nallowed-tools: [Read]\n---\nUse updated native skill.\n",
    )
    .unwrap();
    let upload = create_finalized_archive_upload_with_purpose(
        &harness.processor,
        &mut harness.rx,
        harness.connection_id,
        &workspace,
        build_test_directory_archive(&root.join(slug)),
        "update.tar.gz".into(),
        "native-mcp-update",
        pioneer_protocol::SkillUploadPurpose::App,
    )
    .await;
    let preview: pioneer_protocol::AppsUpdatePreviewResponse = serde_json::from_value(
        app_rpc(
            &mut harness,
            methods::APPS_PREVIEW,
            json!({"workspace_id":workspace,"upload_id":upload,
            "target":{"app_id":app.id,"expected_revision":current.revision}}),
        )
        .await,
    )
    .unwrap();
    assert!(
        preview
            .authorization_changes
            .iter()
            .any(|c| c.kind == "mcp" && c.member_key == member.member_key)
    );
    // Compare the two projections before the client consumes its own upload.
    let staged = harness
        .crud_store
        .find_skill_upload_session(&upload)
        .await
        .unwrap()
        .unwrap();
    let principal = authenticated_test_superuser();
    let agent = harness
        .processor
        .preview_agent_package(
            &principal,
            staged.clone(),
            Some((&app.id, current.revision)),
        )
        .await
        .unwrap();
    let parity: pioneer_protocol::AppsUpdatePreviewResponse =
        serde_json::from_value(agent).unwrap();
    assert_eq!(parity, preview);
    let stale = harness
        .processor
        .preview_agent_package(&principal, staged, Some((&app.id, current.revision + 1)))
        .await
        .unwrap_err();
    assert_eq!(stale.error.message, "plugins.stale");
    assert_eq!(
        harness
            .crud_store
            .find_package_installation(&app.id)
            .await
            .unwrap()
            .unwrap()
            .revision,
        current.revision
    );
    let updated: pioneer_protocol::AppsMutationResponse = serde_json::from_value(app_rpc(&mut harness,
        methods::APPS_UPDATE,json!({"workspace_id":workspace,"app_id":app.id,"expected_revision":current.revision,
            "upload_id":upload,"expected_fingerprint":preview.package.fingerprint,"confirm_changes":true})).await).unwrap();
    let updated = updated.app.unwrap();
    assert_eq!(updated.state, "installed");
    assert_eq!(updated.status, "installed");
    let updated_skill_id = updated
        .components
        .iter()
        .find_map(|component| component.skill_id.as_ref())
        .unwrap();
    let updated_skill = harness
        .crud_store
        .find_skill_installation(updated_skill_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(std::path::Path::new(&updated_skill.install_path).join("SKILL.md"))
            .unwrap(),
        "---\nname: Updated title\nallowed-tools: [Read]\n---\nUse updated native skill.\n"
    );
    let final_row = harness
        .crud_store
        .find_mcp_server_installation("workspace", &workspace, &member.member_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(final_row.id, overridden.id);
    assert_eq!(final_row.transport_json, overridden.transport_json);
    assert_eq!(final_row.auth_json, overridden.auth_json);
    assert_eq!(final_row.secret_refs_json, overridden.secret_refs_json);
    assert_eq!(
        harness
            .processor
            .gateway_secrets
            .get_mcp_secret(user_ref)
            .unwrap()
            .as_deref(),
        Some("native-user-canary")
    );
    assert!(
        harness
            .processor
            .gateway_secrets
            .get_mcp_secret(bundled_ref)
            .unwrap()
            .is_none(),
        "unused package credentials must not be materialized after native override"
    );
    let removed:pioneer_protocol::AppsMutationResponse=serde_json::from_value(app_rpc(&mut harness,methods::APPS_REMOVE,
        json!({"workspace_id":workspace,"app_id":updated.id,"expected_revision":updated.revision,"purge_data":true})).await).unwrap();
    assert!(removed.removed, "App removal must finish: {removed:?}");
    std::fs::remove_dir_all(root).unwrap();
}

pub(super) async fn dev_fixture_endpoint(
    readiness: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> (String, tokio::task::JoinHandle<std::io::Result<()>>) {
    use std::sync::atomic::Ordering;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let app = axum::Router::new().route(
        "/",
        axum::routing::get(move || async move {
            if readiness.load(Ordering::Acquire) {
                axum::http::StatusCode::NO_CONTENT
            } else {
                axum::http::StatusCode::SERVICE_UNAVAILABLE
            }
        }),
    );
    (
        origin,
        tokio::spawn(async move { axum::serve(listener, app).await }),
    )
}

#[pioneer_postgres_test::postgres_test]
async fn dev_app_sources_refresh_recover_and_remove_without_touching_release() {
    let mut harness = setup_cli_runtime_security_harness(None).await;
    let grants = crate::view_grants::ViewGrantService::new(&Default::default()).unwrap();
    harness.processor.set_view_grant_service(grants.clone());
    let root = tempfile::tempdir().unwrap();
    let slug = "dev-app-fixture";
    let release = install_rpc_app(&mut harness, root.path(), slug, false, true).await;
    let workspace = harness.workspace_id.clone();
    let project = root.path().join(slug);
    let release_parent = harness
        .crud_store
        .find_package_installation(&release.id)
        .await
        .unwrap()
        .unwrap();
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(project.join("app.json")).unwrap()).unwrap();
    manifest["runtime"] = json!({"environment":"node","cwd":"not-built","command":["node","main.js"],"port":3000,"readiness":{"path":"/"}});
    manifest["ui"] = json!({"path":"/"});
    std::fs::write(project.join("app.json"), manifest.to_string()).unwrap();
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (origin, endpoint) = dev_fixture_endpoint(ready.clone()).await;
    let add = json!({"workspace_id":workspace,"project":project,"url":origin});
    let identity = crate::identity::bootstrap_identity(&harness.crud_store.database_connection())
        .await
        .unwrap()
        .snapshot;
    harness
        .processor
        .set_gateway_listen_addr("127.0.0.1:17878".parse().unwrap());
    let storage = harness
        .processor
        .package_storage_root(&workspace, pioneer_protocol::PackageKind::App);
    let managed_files = || {
        std::fs::read_dir(&storage)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<std::collections::BTreeSet<_>>()
    };
    let before_add = managed_files();
    let fail = &harness.processor.dev_apps.fail_credentials_write;
    fail.store(true, std::sync::atomic::Ordering::SeqCst);
    let fresh_error = harness
        .processor
        .local_dev_app(
            &identity,
            pioneer_protocol::DevAppOperation::Add(serde_json::from_value(add.clone()).unwrap()),
        )
        .await
        .unwrap_err();
    assert_eq!(fresh_error.to_string(), "apps.disk_capacity");
    assert!(!fail.load(std::sync::atomic::Ordering::SeqCst));
    let devs = app_rpc(
        &mut harness,
        methods::APPS_DEV_LIST,
        json!({"workspace_id":workspace}),
    )
    .await;
    assert_eq!(devs, json!([]));
    // The unpublished directory is owned by the asynchronous staging cleanup.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while managed_files() != before_add {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(project.join("app.json").is_file());

    let existing = app_rpc(&mut harness, methods::APPS_DEV_ADD, add.clone()).await;
    let existing_id = existing["id"].as_str().unwrap();
    let (dev_item, dev_origin) = harness
        .processor
        .package_details_for(
            &authenticated_test_superuser(),
            &workspace,
            PackageKind::App,
            existing_id,
            false,
        )
        .await
        .unwrap();
    assert_eq!(dev_origin, "development");
    let dev_read = crate::message::apps::tools::details(
        pioneer_protocol::AppItem::from_package(dev_item),
        dev_origin,
        false,
    )
    .to_string();
    assert!(!dev_read.contains(project.to_string_lossy().as_ref()));
    let existing_parent = harness
        .crud_store
        .find_package_installation(existing_id)
        .await
        .unwrap()
        .unwrap();
    let data = std::path::Path::new(&existing_parent.data_path).join("retained.txt");
    std::fs::write(&data, "existing data").unwrap();
    harness
        .processor
        .dev_apps
        .fail_credentials_write
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let existing_error = harness
        .processor
        .local_dev_app(
            &identity,
            pioneer_protocol::DevAppOperation::Add(serde_json::from_value(add.clone()).unwrap()),
        )
        .await
        .unwrap_err();
    assert_eq!(existing_error.to_string(), "apps.disk_capacity");
    assert_eq!(
        harness
            .crud_store
            .find_package_installation(existing_id)
            .await
            .unwrap()
            .unwrap()
            .revision,
        existing_parent.revision
    );
    assert_eq!(std::fs::read_to_string(data).unwrap(), "existing data");
    let added = harness
        .processor
        .local_dev_app(
            &identity,
            pioneer_protocol::DevAppOperation::Add(serde_json::from_value(add.clone()).unwrap()),
        )
        .await
        .unwrap();
    let id = added["id"].as_str().unwrap().to_owned();
    assert_eq!(id, existing_id);
    assert_ne!(id, release.id);
    assert_eq!(
        app_rpc(&mut harness, methods::APPS_DEV_ADD, add.clone()).await["id"],
        id
    );
    // Both transitions go through the same real MCP stop barrier as updates,
    // removal and continuation. The release server has the same member key.
    for enabled in [false, true] {
        let parent = harness
            .crud_store
            .find_package_installation(&id)
            .await
            .unwrap()
            .unwrap();
        let changed: pioneer_protocol::AppItem = serde_json::from_value(app_rpc(
            &mut harness, methods::APPS_SET_ENABLED,
            json!({"workspace_id":workspace,"app_id":id,"expected_revision":parent.revision,"enabled":enabled}),
        ).await).unwrap();
        assert_eq!(changed.enabled, enabled);
        assert!(
            harness
                .crud_store
                .find_package_installation(&release.id)
                .await
                .unwrap()
                .unwrap()
                .enabled
        );
    }
    // Crash fixture: a real installed member's retry was reserved durably,
    // then Gateway interrupted it before the common stop barrier ran.
    let current = harness
        .crud_store
        .find_package_installation(&id)
        .await
        .unwrap()
        .unwrap();
    let mcp_child = harness
        .crud_store
        .list_plugin_components(&id)
        .await
        .unwrap()
        .into_iter()
        .find(|child| child.kind == "mcp")
        .unwrap();
    let pending = json!({"kind":"retry","target_fingerprint":current.package_fingerprint,
        "children":[{"kind":"mcp","key":mcp_child.member_key,"id":mcp_child.mcp_installation_id}]})
    .to_string();
    let reserved = harness
        .crud_store
        .begin_plugin_mutation(
            &workspace,
            &id,
            current.revision,
            "updating",
            true,
            &pending,
        )
        .await
        .unwrap();
    harness
        .crud_store
        .interrupt_unfinished_plugins()
        .await
        .unwrap();
    // A pending operation is not a successful duplicate add. The observer
    // reports it without resuming it on its own lifecycle notifications.
    let interrupted = harness
        .crud_store
        .find_package_installation(&id)
        .await
        .unwrap()
        .unwrap();
    let request = pioneer_protocol::generate_id(21);
    harness
        .processor
        .process_request_for_connection(
            harness.connection_id,
            &json!({"jsonrpc":"2.0","id":request,"method":methods::APPS_DEV_ADD,"params":add})
                .to_string(),
        )
        .await;
    let response: serde_json::Value =
        serde_json::from_str(&recv_jsonrpc_payload_by_id(&mut harness.rx, &request).await).unwrap();
    assert!(
        response["error"]["message"]
            .as_str()
            .unwrap()
            .contains("apps.dev_operation_pending")
    );
    assert!(response.get("result").is_none());
    harness.processor.start_dev_apps().await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while harness
            .processor
            .app_view_status(&id)
            .await
            .failure
            .as_deref()
            != Some("apps.dev_mutation_pending")
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    harness.processor.shutdown_dev_apps().await;
    let observed = harness
        .crud_store
        .find_package_installation(&id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(observed.revision, interrupted.revision);
    assert_eq!(observed.state, "interrupted");
    assert_eq!(observed.pending_json, interrupted.pending_json);

    let resumed: pioneer_protocol::AppsMutationResponse = serde_json::from_value(
        app_rpc(
            &mut harness,
            methods::APPS_CONTINUE,
            json!({"workspace_id":workspace,"app_id":id,"expected_revision":reserved.revision}),
        )
        .await,
    )
    .unwrap();
    assert_eq!(resumed.app.unwrap().state, "installed");
    let retained = harness
        .crud_store
        .list_plugin_components(&id)
        .await
        .unwrap()
        .into_iter()
        .find(|child| child.kind == "mcp")
        .unwrap();
    assert_eq!(retained.member_key, mcp_child.member_key);
    assert_eq!(retained.mcp_installation_id, mcp_child.mcp_installation_id);
    let initial = harness
        .crud_store
        .find_package_installation(&id)
        .await
        .unwrap()
        .unwrap();
    let storage = std::path::Path::new(&initial.package_path)
        .parent()
        .unwrap()
        .to_path_buf();
    assert_eq!(
        harness
            .crud_store
            .list_plugin_components(&id)
            .await
            .unwrap()
            .len(),
        2
    );
    let mcp = harness
        .crud_store
        .list_mcp_server_installations("workspace", &workspace)
        .await
        .unwrap();
    assert!(
        mcp.iter()
            .any(|server| server.name == format!("mcp-{slug}-dev"))
    );
    assert!(
        mcp.iter()
            .any(|server| server.name == format!("mcp-{slug}"))
    );

    // Persisted installation names are attributes, not ownership keys.
    // Model a previously saved public name while preserving the real ID/link.
    // The source refresh below must stop and remove this exact MCP installation.
    {
        use sea_orm::{ActiveModelTrait, EntityTrait, Set};
        let row = pioneer_entity::mcp_server_installation::Entity::find_by_id(
            mcp_child.mcp_installation_id.clone().unwrap(),
        )
        .one(&harness.crud_store.database_connection())
        .await
        .unwrap()
        .unwrap();
        let mut row: pioneer_entity::mcp_server_installation::ActiveModel = row.into();
        row.name = Set(format!("saved-public-name-{id}"));
        row.update(&harness.crud_store.database_connection())
            .await
            .unwrap();
    }

    harness.processor.start_dev_apps().await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let status = harness.processor.app_view_status(&id).await;
            assert_ne!(status.state, "ready");
            if status.failure.as_deref() == Some("apps.dev_server_unavailable") {
                assert!(status.execution_id.is_none());
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    ready.store(true, std::sync::atomic::Ordering::Release);
    tokio::time::timeout(Duration::from_secs(10), async {
        while harness.processor.app_view_status(&id).await.state != "ready" {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let first: pioneer_protocol::AppViewBootstrap = serde_json::from_value(
        app_rpc(
            &mut harness,
            methods::APPS_OPEN_VIEW,
            json!({"workspace_id":workspace,"app_id":id}),
        )
        .await,
    )
    .unwrap();
    let second: pioneer_protocol::AppViewBootstrap = serde_json::from_value(
        app_rpc(
            &mut harness,
            methods::APPS_OPEN_VIEW,
            json!({"workspace_id":workspace,"app_id":id}),
        )
        .await,
    )
    .unwrap();
    assert!(first.development);
    assert_eq!(first.dev_url.as_deref(), Some(origin.as_str()));
    assert_eq!(first.dev_url, second.dev_url);
    assert_ne!(first.relative_url, second.relative_url);
    for params in [
        json!({"workspace_id":"foreign-workspace","app_id":id}),
        json!({"workspace_id":workspace,"app_id":id,"dev_url":"http://localhost:4000"}),
    ] {
        let request = pioneer_protocol::generate_id(21);
        harness.processor.process_request_for_connection(
            harness.connection_id,
            &json!({"jsonrpc":"2.0","id":request,"method":methods::APPS_OPEN_VIEW,"params":params}).to_string(),
        ).await;
        let response: serde_json::Value =
            serde_json::from_str(&recv_jsonrpc_payload_by_id(&mut harness.rx, &request).await)
                .unwrap();
        assert!(response.get("error").is_some());
        assert!(response.get("result").is_none());
    }
    let second_secret = second
        .relative_url
        .expose_secret()
        .strip_prefix("/storage/app-views/")
        .unwrap()
        .split('/')
        .next()
        .unwrap();
    let scope = grants.app_scope(second_secret).unwrap();
    let crate::view_grants::ViewGrantSubject::App(app_scope) = &scope.subject else {
        panic!("expected App lease");
    };
    let connection = harness
        .processor
        .session_manager
        .connection_context(harness.connection_id)
        .await
        .unwrap();
    let authenticated = crate::request_context::AuthenticatedRequestContext::new(
        connection.principal_arc().clone(),
        None,
        crate::request_context::SourceTransport::HttpStorage,
        crate::request_context::RequestNetworkContext::Unavailable,
        crate::request_context::CanonicalMethod::rpc(methods::APPS_OPEN_VIEW),
    );
    let (address, credential, cancel, dev_origin) = harness
        .processor
        .app_ui_endpoint(&authenticated, app_scope)
        .await
        .unwrap();
    assert_eq!(format!("http://{address}"), origin);
    assert_eq!(
        credential.expose_secret(),
        added["ui_proxy"]["credential"].as_str().unwrap()
    );
    assert_eq!(dev_origin.unwrap().ascii_serialization(), origin);
    assert!(!cancel.is_cancelled());
    app_rpc(
        &mut harness,
        methods::APPS_CLOSE_VIEW,
        json!({"relative_url":first.relative_url}),
    )
    .await;
    let renewed = app_rpc(
        &mut harness,
        methods::APPS_RENEW_VIEW,
        json!({"relative_url":second.relative_url}),
    )
    .await;
    assert!(renewed["expires_at"].as_u64().unwrap() > 0);
    std::fs::write(project.join("app.json"), "{invalid").unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while harness
            .processor
            .app_view_status(&id)
            .await
            .failure
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let rejected = harness
        .crud_store
        .find_package_installation(&id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rejected.package_fingerprint, initial.package_fingerprint);
    assert_eq!(rejected.revision, initial.revision);
    assert!(grants.app_scope(second_secret).is_ok());

    // Manifest and locale events must publish metadata and remove native members.
    manifest.as_object_mut().unwrap().remove("skills");
    manifest.as_object_mut().unwrap().remove("mcp");
    std::fs::write(project.join("en.json"), r#"{"name":"Dev changed"}"#).unwrap();
    std::fs::write(project.join("app.json"), manifest.to_string()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let current = harness
                .crud_store
                .find_package_installation(&id)
                .await
                .unwrap()
                .unwrap();
            if current.revision > initial.revision
                && current.state == "installed"
                && current.pending_json.is_none()
                && harness
                    .processor
                    .app_view_status(&id)
                    .await
                    .failure
                    .is_none()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let details: pioneer_protocol::AppItem = serde_json::from_value(
        app_rpc(
            &mut harness,
            methods::APPS_DETAILS,
            json!({"workspace_id":workspace,"app_id":id}),
        )
        .await,
    )
    .unwrap();
    assert_eq!(details.name, "Dev changed (dev)");
    assert!(grants.app_scope(second_secret).is_err());
    assert!(details.components.is_empty());
    assert_eq!(
        harness
            .crud_store
            .list_plugin_components(&release.id)
            .await
            .unwrap()
            .len(),
        2
    );
    let mcp = harness
        .crud_store
        .list_mcp_server_installations("workspace", &workspace)
        .await
        .unwrap();
    assert_eq!(mcp.len(), 1);
    assert_eq!(mcp[0].name, format!("mcp-{slug}"));

    // Drop/recreate the observer owner against the same durable registration.
    harness.processor.shutdown_dev_apps().await;
    harness.processor.start_dev_apps().await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while harness.processor.app_view_status(&id).await.state != "ready" {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let offline = root.path().join("offline-project");
    std::fs::rename(&project, &offline).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while harness
            .processor
            .app_view_status(&id)
            .await
            .failure
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        harness
            .crud_store
            .find_package_installation(&id)
            .await
            .unwrap()
            .is_some()
    );
    std::fs::rename(&offline, &project).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while harness
            .processor
            .app_view_status(&id)
            .await
            .failure
            .is_some()
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();

    let disabled_view: pioneer_protocol::AppViewBootstrap = serde_json::from_value(
        app_rpc(
            &mut harness,
            methods::APPS_OPEN_VIEW,
            json!({"workspace_id":workspace,"app_id":id}),
        )
        .await,
    )
    .unwrap();
    let disabled_secret = disabled_view
        .relative_url
        .expose_secret()
        .strip_prefix("/storage/app-views/")
        .unwrap()
        .split('/')
        .next()
        .unwrap();
    for enabled in [false, true] {
        let current = harness
            .crud_store
            .find_package_installation(&id)
            .await
            .unwrap()
            .unwrap();
        let changed: pioneer_protocol::AppItem = serde_json::from_value(app_rpc(
            &mut harness, methods::APPS_SET_ENABLED,
            json!({"workspace_id":workspace,"app_id":id,"expected_revision":current.revision,"enabled":enabled}),
        ).await).unwrap();
        assert_eq!(changed.enabled, enabled);
        assert!(grants.app_scope(disabled_secret).is_err());
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while harness.processor.app_view_status(&id).await.state != "ready" {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let final_view: pioneer_protocol::AppViewBootstrap = serde_json::from_value(
        app_rpc(
            &mut harness,
            methods::APPS_OPEN_VIEW,
            json!({"workspace_id":workspace,"app_id":id}),
        )
        .await,
    )
    .unwrap();
    assert_eq!(final_view.dev_url.as_deref(), Some(origin.as_str()));
    let final_secret = final_view
        .relative_url
        .expose_secret()
        .strip_prefix("/storage/app-views/")
        .unwrap()
        .split('/')
        .next()
        .unwrap();
    let removed = app_rpc(
        &mut harness,
        methods::APPS_DEV_REMOVE,
        json!({"workspace_id":workspace,"app_id":id}),
    )
    .await;
    endpoint.abort();
    assert!(cancel.is_cancelled());
    assert_eq!(removed["removed"], true);
    assert!(grants.app_scope(final_secret).is_err());
    harness.processor.shutdown_dev_apps().await;
    assert!(!storage.exists());
    assert!(project.join("app.json").exists());
    assert!(
        harness
            .crud_store
            .find_package_installation(&id)
            .await
            .unwrap()
            .is_none()
    );
    let untouched = harness
        .crud_store
        .find_package_installation(&release.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        untouched.package_fingerprint,
        release_parent.package_fingerprint
    );
    assert_eq!(untouched.revision, release_parent.revision);
    assert!(untouched.enabled);
}

// File-event regression sources only: NOT_RUN / NOT_COMPILED.
#[pioneer_postgres_test::postgres_test]
async fn dev_app_observes_repairs_of_invalid_nested_skills_after_restart_and_creation() {
    let mut harness = setup_cli_runtime_security_harness(None).await;
    let root = tempfile::tempdir().unwrap();
    let slug = "dev-watch-repair";
    let _release = install_rpc_app(&mut harness, root.path(), slug, false, true).await;
    let project = root.path().join(slug);
    let workspace = harness.workspace_id.clone();
    let (origin, endpoint) =
        dev_fixture_endpoint(Arc::new(std::sync::atomic::AtomicBool::new(true))).await;
    let added = app_rpc(
        &mut harness,
        methods::APPS_DEV_ADD,
        json!({"workspace_id":workspace,"project":project,"url":origin}),
    )
    .await;
    let id = added["id"].as_str().unwrap().to_owned();
    let original = harness
        .crud_store
        .find_package_installation(&id)
        .await
        .unwrap()
        .unwrap();
    let existing_skill = project.join("skills").join(slug).join("SKILL.md");
    let valid = std::fs::read(&existing_skill).unwrap();
    // There is no observer while this accepted Skill becomes invalid.
    std::fs::write(&existing_skill, "").unwrap();
    harness.processor.start_dev_apps().await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while harness
            .processor
            .app_view_status(&id)
            .await
            .failure
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        harness
            .crud_store
            .find_package_installation(&id)
            .await
            .unwrap()
            .unwrap()
            .package_fingerprint,
        original.package_fingerprint
    );
    // Only file content changes: no parent directory or manifest event repairs it.
    let repaired = String::from_utf8(valid).unwrap() + "\nRepaired instruction.\n";
    std::fs::write(&existing_skill, repaired).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let current = harness
                .crud_store
                .find_package_installation(&id)
                .await
                .unwrap()
                .unwrap();
            if current.package_fingerprint != original.package_fingerprint
                && current.state == "installed"
                && harness
                    .processor
                    .app_view_status(&id)
                    .await
                    .failure
                    .is_none()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let accepted = harness
        .crud_store
        .find_package_installation(&id)
        .await
        .unwrap()
        .unwrap();
    let added_skill = project.join("skills/added/SKILL.md");
    std::fs::create_dir_all(added_skill.parent().unwrap()).unwrap();
    std::fs::write(&added_skill, "").unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while harness
            .processor
            .app_view_status(&id)
            .await
            .failure
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        harness
            .crud_store
            .find_package_installation(&id)
            .await
            .unwrap()
            .unwrap()
            .package_fingerprint,
        accepted.package_fingerprint
    );
    assert!(
        !harness
            .crud_store
            .list_plugin_components(&id)
            .await
            .unwrap()
            .iter()
            .any(|c| c.member_key == "added")
    );
    std::fs::write(
        &added_skill,
        "---\nname: added\ndescription: Added skill\n---\nNew instructions.\n",
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let components = harness
                .crud_store
                .list_plugin_components(&id)
                .await
                .unwrap();
            if components
                .iter()
                .any(|c| c.member_key == "added" && c.status == "installed")
                && harness
                    .processor
                    .app_view_status(&id)
                    .await
                    .failure
                    .is_none()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let snapshot = harness
        .crud_store
        .find_package_installation(&id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(
            std::path::Path::new(&snapshot.package_path).join("skills/added/SKILL.md")
        )
        .unwrap(),
        "---\nname: added\ndescription: Added skill\n---\nNew instructions.\n"
    );
    endpoint.abort();
    harness.processor.shutdown_dev_apps().await;
}

#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
enum FreshOAuthStorageFault {
    Full,
    Pause {
        entered: Arc<tokio::sync::Notify>,
        release: std::sync::mpsc::Receiver<()>,
    },
}

#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
#[derive(Default)]
struct MarketplaceFixtureSecrets {
    inner: MemorySecretStore,
    fresh_oauth_storage: std::sync::Mutex<Option<FreshOAuthStorageFault>>,
    fail_retained_new_mcp_after_skill:
        std::sync::Mutex<Option<(std::path::PathBuf, std::path::PathBuf)>>,
    #[cfg(unix)]
    fail_readonly_dev_refresh: std::sync::Mutex<Option<std::path::PathBuf>>,
    fail_fresh_mcp_secret: std::sync::atomic::AtomicBool,
    fail_retained_replacement_write: std::sync::atomic::AtomicBool,
    fail_new_oauth_after_skill:
        std::sync::Mutex<Option<(std::path::PathBuf, std::collections::BTreeSet<String>)>>,
    fail_write_after: std::sync::Mutex<Option<MarketplaceSecretWriteFault>>,
    keystore_full: std::sync::atomic::AtomicBool,
    fail_previous_consent_write: std::sync::Mutex<Option<(SecretId, serde_json::Value)>>,
    fail_promotion_delete: std::sync::Mutex<Option<SecretId>>,
    fail_promotion_fence: std::sync::Mutex<Option<SecretId>>,
    fail_delete: std::sync::Mutex<Option<SecretId>>,
}

#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
struct MarketplaceSecretWriteFault {
    old_first: SecretId,
    old_second: SecretId,
    staged_first: Option<SecretId>,
    storage_full: bool,
}

#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
impl SecretStore for MarketplaceFixtureSecrets {
    fn get_string(&self, id: &SecretId) -> pioneer_keystore::Result<Option<String>> {
        self.inner.get_string(id)
    }

    fn put_string(
        &self,
        id: &SecretId,
        value: &str,
        meta: pioneer_keystore::SecretMeta,
    ) -> pioneer_keystore::Result<()> {
        use std::sync::atomic::Ordering::SeqCst;
        let mut fence = self.fail_promotion_fence.lock().unwrap();
        if fence.as_ref() == Some(id) {
            assert_eq!(value, "app-replacement");
            fence.take();
            return Err(pioneer_keystore::KeystoreError::StorageFull);
        }
        drop(fence);
        let mut consent = self.fail_previous_consent_write.lock().unwrap();
        if consent.as_ref().is_some_and(|(target, previous)| {
            target == id
                && serde_json::from_str::<serde_json::Value>(value)
                    .is_ok_and(|record| &record == previous)
        }) {
            consent.take();
            return Err(pioneer_keystore::KeystoreError::StorageFull);
        }
        drop(consent);
        if self.keystore_full.load(SeqCst) {
            return Err(pioneer_keystore::KeystoreError::StorageFull);
        }
        #[cfg(unix)]
        if value == "readonly-dev-refresh"
            && let Some(path) = self.fail_readonly_dev_refresh.lock().unwrap().take()
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o555
            );
            assert!(
                std::fs::read_to_string(path.join("SKILL.md"))
                    .unwrap()
                    .contains("Changed Dev Skill")
            );
            return Err(pioneer_keystore::KeystoreError::StorageFull);
        }
        if value == "old-second-value" && self.fail_fresh_mcp_secret.swap(false, SeqCst) {
            return Err(pioneer_keystore::KeystoreError::StorageFull);
        }
        if value == "new-second-value"
            && id.user().starts_with("plugin_secret_")
            && self
                .fail_retained_replacement_write
                .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(pioneer_keystore::KeystoreError::StorageFull);
        }
        if value == "retained-late-write"
            && let Some((path, mcp_journal)) = self
                .fail_retained_new_mcp_after_skill
                .lock()
                .unwrap()
                .take()
        {
            assert!(
                std::fs::read_to_string(path)
                    .unwrap()
                    .contains("Use the Sheets app 1.4.0.")
            );
            assert!(
                mcp_journal.is_file(),
                "the reused MCP has no rollback journal"
            );
            return Err(pioneer_keystore::KeystoreError::StorageFull);
        }
        let mut fail = self.fail_write_after.lock().unwrap();
        if let Some(fault) = fail.as_mut()
            && matches!(value, "new-first-value" | "new-second-value")
        {
            assert_ne!(id, &fault.old_first);
            assert_ne!(id, &fault.old_second);
            if value == "new-first-value" {
                self.inner.put_string(id, value, meta)?;
                fault.staged_first = Some(id.clone());
                return Ok(());
            }
            let fault = fail.take().unwrap();
            assert_eq!(
                self.inner
                    .get_string(&fault.staged_first.unwrap())?
                    .as_deref(),
                Some("new-first-value")
            );
            if fault.storage_full {
                self.keystore_full.store(true, SeqCst);
                return Err(pioneer_keystore::KeystoreError::StorageFull);
            }
            return Err(pioneer_keystore::KeystoreError::WriteFailed(
                "fixture write failure".into(),
            ));
        }
        self.inner.put_string(id, value, meta)
    }

    fn delete(&self, id: &SecretId) -> pioneer_keystore::Result<bool> {
        let mut promotion = self.fail_promotion_delete.lock().unwrap();
        if promotion.as_ref() == Some(id) {
            promotion.take();
            return Err(pioneer_keystore::KeystoreError::StorageFull);
        }
        drop(promotion);
        let mut fail = self.fail_delete.lock().unwrap();
        if fail.as_ref() == Some(id) {
            fail.take();
            return Err(pioneer_keystore::KeystoreError::DeleteFailed(
                "fixture retirement failure".into(),
            ));
        }
        self.inner.delete(id)
    }

    fn exists(&self, id: &SecretId) -> pioneer_keystore::Result<bool> {
        if pioneer_keystore::SecretKind::from_service(id.service())
            == Some(pioneer_keystore::SecretKind::McpOAuth)
            && !id.user().ends_with("::promotion")
        {
            let fault = self.fresh_oauth_storage.lock().unwrap().take();
            match fault {
                Some(FreshOAuthStorageFault::Full) => {
                    return Err(pioneer_keystore::KeystoreError::StorageFull);
                }
                Some(FreshOAuthStorageFault::Pause { entered, release }) => {
                    entered.notify_one();
                    release.recv_timeout(Duration::from_secs(10)).unwrap();
                }
                None => {}
            }
            let mut fail = self.fail_new_oauth_after_skill.lock().unwrap();
            if fail
                .as_ref()
                .is_some_and(|(_, installed)| !installed.contains(id.user()))
            {
                let (skill, _) = fail.take().unwrap();
                assert!(
                    std::fs::read_to_string(skill.join("SKILL.md"))
                        .unwrap()
                        .contains("Use the Sheets app 1.1.0.")
                );
                assert!(
                    std::fs::read_to_string(
                        skill
                            .with_file_name(".retained-app-update")
                            .join("SKILL.md")
                    )
                    .unwrap()
                    .contains("Use the Sheets app 1.0.0.")
                );
                return Err(pioneer_keystore::KeystoreError::StorageFull);
            }
        }
        self.inner.exists(id)
    }

    fn list(
        &self,
        filter: SecretFilter,
    ) -> pioneer_keystore::Result<Vec<pioneer_keystore::SecretEntryMeta>> {
        self.inner.list(filter)
    }
}

#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
async fn assert_marketplace_skills_during_cleanup(
    processor: &MessageProcessor,
    parent: &pioneer_crud::PackageRecord,
    fixture: &std::path::Path,
) {
    use pioneer_skills::{
        ResolvedSkill, SkillAvailability, SkillResolvedReason, SkillUnavailableReason,
    };

    let workspace = &parent.workspace_id;
    let context = processor.skills_runtime_context(workspace).unwrap();
    let catalog = processor
        .load_skills_catalog(workspace, &context)
        .await
        .unwrap();
    let installed = |slug| {
        let definition = catalog
            .skills
            .iter()
            .find(|skill| skill.identity.slug == slug)
            .unwrap();
        ResolvedSkill {
            skill_id: definition.identity.skill_id.clone(),
            slug: definition.identity.slug.clone(),
            reason: SkillResolvedReason::ExplicitCapability,
            definition: definition.clone(),
        }
    };
    let active = installed("old-cell");
    let retired = installed("retired-cell");
    assert!(active.definition.is_available());
    assert_eq!(
        retired.definition.availability,
        SkillAvailability::Unavailable {
            reason: SkillUnavailableReason::HostPolicy
        },
    );
    let capability = pioneer_protocol::package_capability(parent.kind, &parent.id, parent.revision);
    let normalized = processor
        .normalize_turn_skill_capabilities(workspace, &[capability])
        .await
        .unwrap();
    let selected = normalized
        .execution
        .iter()
        .filter_map(|capability| match &capability.kind {
            TurnCapabilityKind::Skill { skill_id, .. } => Some(skill_id),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert!(selected.contains(&&active.skill_id));
    assert!(!selected.contains(&&retired.skill_id));

    let runtime = processor
        .load_cli_runtime_instances()
        .unwrap()
        .into_iter()
        .find(|instance| instance.kind == pioneer_config::GatewayCliAgentRuntimeKindConfig::Codex)
        .unwrap();
    let receipt = fixture.join("cli-skills-receipt.json");
    let plans = crate::cli_runtime::skills::build_cli_runtime_owned_skill_install_plans(
        &processor.crud_store,
        workspace,
        &runtime,
        CLIAgentRuntimeKind::Codex,
        std::slice::from_ref(&active),
        &receipt,
    )
    .await
    .unwrap();
    assert_eq!(plans[0].skill_id, active.skill_id);
    assert_eq!(
        plans[0].package_owner.as_ref(),
        Some(&pioneer_protocol::PackageIdentity {
            kind: parent.kind,
            id: parent.id.clone(),
        })
    );
    // A preflight can hold a resolved skill while its release is being replaced.
    let denied = crate::cli_runtime::skills::build_cli_runtime_owned_skill_install_plans(
        &processor.crud_store,
        workspace,
        &runtime,
        CLIAgentRuntimeKind::Codex,
        &[retired],
        &receipt,
    )
    .await
    .unwrap_err();
    assert_eq!(denied.to_string(), "plugin skill source unavailable");
}

#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
#[pioneer_postgres_test::postgres_test]
async fn app_marketplace_sheets_preserves_installation_and_rejects_unverified_releases() {
    use crate::message::apps::marketplace::Registry;
    use crate::session::test_support::OutboundTestReceiver;
    use axum::response::IntoResponse;
    use pioneer_protocol::{
        AppCatalogEntry, AppCatalogInstallation, AppItem, AppPreviewTarget,
        AppsCatalogInstallParams, AppsCatalogPage, JsonRpcRequest,
    };
    use ring::signature::{Ed25519KeyPair, KeyPair};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    async fn marketplace_fixture_rpc(
        harness: &mut CliRuntimeSecurityHarness,
        method: &str,
        params: serde_json::Value,
    ) -> serde_json::Value {
        let id = pioneer_protocol::generate_id(21);
        let payload = json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}).to_string();
        let processor = harness.processor.clone();
        let connection = harness.connection_id;
        // Poll the RPC as its own runtime task, just as the WebSocket does.
        // The fixture itself holds several earlier RPC results and plans.
        let fail_lock = crate::message::skills::FAIL_APP_SKILL_LOCK_UNINSTALL
            .try_with(Clone::clone)
            .ok();
        let mut operation = tokio::spawn(async move {
            let rpc = processor.process_request_for_connection(connection, &payload);
            if let Some(path) = fail_lock {
                crate::message::skills::FAIL_APP_SKILL_LOCK_UNINSTALL
                    .scope(path, rpc)
                    .await;
            } else {
                rpc.await;
            }
        });
        let response = tokio::select! {
            response = harness.rx.recv_response(&id) => {
                operation.await.unwrap();
                response
            }
            completed = &mut operation => {
                completed.unwrap();
                timeout(Duration::from_secs(2), harness.rx.recv_response(&id))
                    .await
                    .unwrap_or_else(|_| panic!("timed out waiting for {method}"))
            }
        };
        let Some(Message::Text(payload)) = response else {
            panic!("missing response for {method}");
        };
        serde_json::from_str::<JsonRpcResponse>(&payload)
            .unwrap_or_else(|error| panic!("invalid response for {method}: {error}; {payload}"))
            .result
    }

    let secrets = Arc::new(MarketplaceFixtureSecrets::default());
    let mut harness = setup_cli_runtime_security_harness_with_secrets(
        None,
        None,
        Arc::new(GatewaySecrets::new(secrets.clone())),
    )
    .await;
    // This signed package fixture exercises the real update owner without a VM.
    *harness.processor.app_runtime.update_probe.lock().unwrap() = Some(|_| Ok(()));
    let fixture = tempfile::tempdir().unwrap();
    let mut releases = Vec::new();
    let key = Ed25519KeyPair::from_seed_unchecked(&[72; 32]).unwrap();
    for version in [
        "1.0.0", "1.1.0", "1.2.0", "1.3.0", "1.4.0", "1.5.0", "1.6.0", "1.1.1",
    ] {
        let package = fixture.path().join(version);
        std::fs::create_dir(&package).unwrap();
        image::DynamicImage::new_rgba8(1, 1)
            .save(package.join("icon.png"))
            .unwrap();
        std::fs::create_dir(package.join("runtime")).unwrap();
        std::fs::write(package.join("runtime/server.js"), "/* Lifecycle fixture */").unwrap();
        std::fs::create_dir_all(package.join("skills/sheets")).unwrap();
        std::fs::write(
            package.join("skills/sheets/SKILL.md"),
            format!("---\nname: sheets\ndescription: Sheets lifecycle fixture\n---\nUse the Sheets app {version}.\n"),
        )
        .unwrap();
        let member = match version {
            "1.0.0" => "retired-cell",
            "1.3.0" => "new-cell",
            _ => "old-cell",
        };
        std::fs::create_dir_all(package.join("skills").join(member)).unwrap();
        std::fs::write(
            package.join("skills").join(member).join("SKILL.md"),
            format!("---\nname: {member}\ndescription: Sheets fixture member\n---\nUse the Sheets app.\n"),
        )
        .unwrap();
        let url = if version == "1.0.0" {
            "https://old-sheets.invalid/mcp"
        } else {
            "https://new-sheets.invalid/mcp"
        };
        let mut tools = json!({
            "sheets-settings":{"command":"disabled-fixture","disabled":true,
                "env":{"TOKEN":"bundled-sheets-token"}},
            "sheets-http":{"url":url,"disabled":true, "headers":{
                "X-Sheets-First": if version == "1.0.0" { "old-first-value" } else { "new-first-value" },
                "X-Sheets-Second": if version == "1.0.0" { "old-second-value" } else { "new-second-value" },
            }}
        });
        if version == "1.4.0" {
            tools["sheets-settings"]["startup_timeout_sec"] = json!(9);
            tools["sheets-http"]["url"] = json!("https://changed-retained-sheets.invalid/mcp");
            tools["zz-sheets-late"] = json!({
                "command": "disabled-fixture", "disabled": true,
                "env": {"TOKEN": "retained-late-write"},
            });
        }
        if version == "1.0.0" {
            tools["sheets-obsolete"] = json!({"command":"disabled-fixture","disabled":true,
                "env":{"TOKEN":"retired-value"}});
        }
        if matches!(version, "1.1.0" | "1.1.1") {
            tools["zz-sheets-new-stdio"] = json!({"command":"disabled-fixture","disabled":true});
        }
        if version == "1.3.0" {
            tools["sheets-conflict"] = json!({"command":"disabled-fixture","disabled":true});
        }
        if matches!(version, "1.5.0" | "1.6.0") {
            // Two skills, two ordinary MCP servers, and 252 disabled servers
            // fill the actual package limit without starting extra processes.
            for index in 0..252 {
                let name = if version == "1.6.0" && index == 0 {
                    "sheets-limit-added".to_owned()
                } else {
                    format!("sheets-limit-{index}")
                };
                tools[&name] = json!({"command":"disabled-fixture","disabled":true});
            }
        }
        std::fs::write(
            package.join("mcp.json"),
            json!({"mcpServers":tools}).to_string(),
        )
        .unwrap();
        let manifest = json!({
            "slug":"sheets", "name":"Sheets", "version":version, "shortDescription":"Sheets fixture",
            "developer":{"name":"Pioneer"}, "icon":{"light":"icon.png", "dark":"icon.png"},
            "runtime":{"environment":"node","cwd":"runtime","command":["node","server.js"],"port":3000,"readiness":{"path":"/"}},
            "ui":{"path":"/"}, "skills":"skills", "mcp":{"config":"mcp.json"}
        });
        std::fs::write(package.join("app.json"), manifest.to_string()).unwrap();
        let archive = build_test_directory_archive(&package);
        let digest = hex::encode(Sha256::digest(&archive));
        let size = archive.len();
        let developer_proof = format!("pas-release-v1\npioneer\n{digest}\n{size}");
        let app_proof = format!("pas-release-v1\nsheets\n{digest}\n{size}");
        let signature = json!({
            "scheme":"pas-release-v1",
            "public_key":hex::encode(key.public_key()),
            "signature":hex::encode(key.sign(developer_proof.as_bytes()))
        });
        let listing = json!({
            "id":"2f63758d-df67-49a3-8a8d-0d344572c5cc", "slug":"sheets",
            "name":"Sheets", "description":"Sheets fixture",
            "developer":{"id":"e54ad3f1-f904-4592-a837-7e8c522962b9","slug":"pioneer","name":"Pioneer"},
            "release":{"version":version,"sha256":digest,"archive_bytes":size}
        });
        releases.push((
            version,
            listing,
            signature,
            archive,
            hex::encode(key.sign(app_proof.as_bytes())),
        ));
    }
    let releases = Arc::new(releases);
    let latest = Arc::new(AtomicUsize::new(0));
    let publisher_changed = Arc::new(AtomicBool::new(false));
    let wrong_signature = Arc::new(AtomicBool::new(false));
    let archive_requests = Arc::new(AtomicUsize::new(0));
    let extra_apps = Arc::new(AtomicUsize::new(56));
    fn publisher(mut listing: serde_json::Value, changed: bool) -> serde_json::Value {
        if changed {
            listing["developer"]["id"] = json!("0982a576-209e-44b4-b222-0ad71a651a54");
        }
        listing
    }
    let router = axum::Router::new()
        .route(
            "/apps/v1/apps",
            axum::routing::get({
                let (releases, latest, changed, extra_apps) = (
                    releases.clone(),
                    latest.clone(),
                    publisher_changed.clone(),
                    extra_apps.clone(),
                );
                move |axum::extract::Query(query): axum::extract::Query<
                    std::collections::BTreeMap<String, String>,
                >| {
                    let sheets = publisher(
                        releases[latest.load(Ordering::SeqCst)].1.clone(),
                        changed.load(Ordering::SeqCst),
                    );
                    let extra_apps = extra_apps.load(Ordering::SeqCst);
                    async move {
                        let limit = query["limit"].parse::<usize>().unwrap();
                        let after = query.get("after").map(String::as_str);
                        if after == Some("oversized-catalog") {
                            // Valid JSON with trailing whitespace, streamed without a
                            // Content-Length and well beyond the catalog's byte budget.
                            use axum::body::{Body, Bytes};
                            let padding = Bytes::from(vec![b' '; 1024 * 1024]);
                            let chunks = std::iter::once(Bytes::from_static(
                                br#"{"apps":[],"next_after":null}"#,
                            ))
                            .chain(std::iter::repeat_n(padding, 13))
                            .map(Ok::<_, std::convert::Infallible>);
                            return Body::from_stream(futures_util::stream::iter(chunks))
                                .into_response();
                        }
                        let apps =
                            std::iter::once(sheets.clone()).chain((0..extra_apps).map(|i| {
                                let mut app = sheets.clone();
                                app["id"] = json!(format!("e6d488cb-d1ae-4a63-a3db-{i:012x}"));
                                app["slug"] = json!(format!("sheets-fixture-{i:03}"));
                                app["long_description"] = json!("a".repeat(16_000));
                                app
                            }));
                        let mut apps = apps
                            .filter(|app| {
                                after.is_none_or(|after| app["slug"].as_str().unwrap() > after)
                            })
                            .take(limit + 1)
                            .collect::<Vec<_>>();
                        // Use the Registry's limit+1 contract and last slug cursor.
                        let next_after = if apps.len() > limit {
                            apps.truncate(limit);
                            apps.last()
                                .and_then(|app| app["slug"].as_str())
                                .map(str::to_owned)
                        } else {
                            None
                        };
                        axum::Json(json!({"apps":apps,"next_after":next_after})).into_response()
                    }
                }
            }),
        )
        .route(
            "/apps/v1/apps/sheets/releases/{version}",
            axum::routing::get({
                let (releases, changed) = (releases.clone(), publisher_changed.clone());
                move |axum::extract::Path(version): axum::extract::Path<String>| {
                    let release = releases
                        .iter()
                        .find(|release| release.0 == version)
                        .unwrap();
                    let listing = publisher(release.1.clone(), changed.load(Ordering::SeqCst));
                    async move { axum::Json(listing) }
                }
            }),
        )
        .route(
            "/apps/v1/apps/sheets/releases/{version}/signature",
            axum::routing::get({
                let (releases, wrong_signature) = (releases.clone(), wrong_signature.clone());
                move |axum::extract::Path(version): axum::extract::Path<String>| {
                    let release = releases
                        .iter()
                        .find(|release| release.0 == version)
                        .unwrap();
                    let mut proof = release.2.clone();
                    if wrong_signature.load(Ordering::SeqCst) {
                        proof["signature"] = json!(release.4);
                    }
                    async move { axum::Json(proof) }
                }
            }),
        )
        .route(
            "/apps/v1/apps/sheets/releases/{version}/archive",
            axum::routing::get({
                let (releases, archive_requests) = (releases.clone(), archive_requests.clone());
                move |axum::extract::Path(version): axum::extract::Path<String>| {
                    let first_request = archive_requests.fetch_add(1, Ordering::SeqCst) == 0;
                    let mut archive = releases
                        .iter()
                        .find(|release| release.0 == version)
                        .unwrap()
                        .3
                        .clone();
                    if version == "1.2.0" {
                        archive[0] ^= 1;
                    }
                    async move {
                        use axum::response::IntoResponse as _;
                        if first_request {
                            return (
                                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                                [(axum::http::header::RETRY_AFTER, "1")],
                                axum::Json(json!({"error":"downloads_busy"})),
                            )
                                .into_response();
                        }
                        archive.into_response()
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let registry = Arc::new(Registry::from_base(&format!("http://{address}/apps/")).unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let connection = harness
        .processor
        .session_manager
        .connection_context(harness.connection_id)
        .await
        .unwrap();
    let workspace = harness.workspace_id.clone();
    async fn request(
        processor: &Arc<MessageProcessor>,
        registry: &Arc<Registry>,
        connection: &crate::request_context::ConnectionContext,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, JsonRpcErrorResponse> {
        let processor = processor.clone();
        let registry = registry.clone();
        let connection = connection.clone();
        let method = method.to_owned();
        tokio::spawn(async move {
            let id = RequestId::new(pioneer_protocol::generate_id(21)).unwrap();
            let context = crate::request_context::RequestContext::new(
                &connection,
                Some(id.clone()),
                crate::request_context::CanonicalMethod::rpc(&method),
            );
            let request = JsonRpcRequest {
                jsonrpc: "2.0".into(),
                id,
                method,
                params: Some(params),
            };
            processor
                .authorize_normal_request(&context, &request)
                .await?;
            processor
                .app_marketplace_result(&context, &request, &registry)
                .await
        })
        .await
        .unwrap()
    }
    let processor = harness.processor.clone();
    let catalog = || async {
        let page: AppsCatalogPage = serde_json::from_value(
            request(
                &processor,
                &registry,
                &connection,
                methods::APPS_CATALOG,
                json!({"workspace_id":workspace}),
            )
            .await
            .unwrap(),
        )
        .unwrap();
        page.apps.into_iter().next().unwrap()
    };
    // Drain notifications while in-process mutations are still publishing.
    async fn with_notifications<T>(
        rx: &mut OutboundTestReceiver,
        operation: impl std::future::Future<Output = T>,
    ) -> T {
        tokio::pin!(operation);
        loop {
            tokio::select! {
                result = &mut operation => return result,
                frame = rx.recv() => assert!(frame.is_some(), "test websocket closed"),
            }
        }
    }

    let install = async |rx: &mut OutboundTestReceiver, app: AppCatalogEntry, target| {
        let params = serde_json::to_value(AppsCatalogInstallParams {
            workspace_id: workspace.clone(),
            slug: app.slug,
            release: app.release,
            target,
            confirm_component_changes: true,
        })
        .unwrap();
        with_notifications(
            rx,
            request(
                &processor,
                &registry,
                &connection,
                methods::APPS_CATALOG_INSTALL,
                params,
            ),
        )
        .await
    };
    let mut after = None;
    let mut slugs = Vec::new();
    loop {
        let page: AppsCatalogPage = serde_json::from_value(
            request(
                &processor,
                &registry,
                &connection,
                methods::APPS_CATALOG,
                json!({"workspace_id":workspace,"after":after}),
            )
            .await
            .unwrap(),
        )
        .unwrap();
        if after.is_none() {
            assert_eq!(page.apps.len(), 50);
            // The first page carries 49 ASCII descriptions of 16,000 bytes
            // each, so it crossed the old 512 KiB ceiling on this field alone.
            assert_eq!(page.next_after.as_deref(), Some("sheets-fixture-048"));
        }
        slugs.extend(page.apps.into_iter().map(|app| app.slug));
        let Some(next_after) = page.next_after else {
            break;
        };
        assert!(after.as_ref().is_none_or(|after| after < &next_after));
        after = Some(next_after);
    }
    assert_eq!(
        slugs,
        std::iter::once("sheets".to_owned())
            .chain((0..56).map(|i| format!("sheets-fixture-{i:03}")))
            .collect::<Vec<_>>(),
    );
    let oversized = request(
        &processor,
        &registry,
        &connection,
        methods::APPS_CATALOG,
        json!({"workspace_id":workspace,"after":"oversized-catalog"}),
    )
    .await
    .unwrap_err();
    assert_eq!(oversized.error.message, "apps.registry_unavailable");
    extra_apps.store(0, Ordering::SeqCst);
    let app = catalog().await;
    assert_eq!(app.installation, AppCatalogInstallation::Available);
    wrong_signature.store(true, Ordering::SeqCst);
    let wrong = install(&mut harness.rx, app.clone(), None)
        .await
        .unwrap_err();
    assert_eq!(wrong.error.message, "apps.registry_verification_failed");
    assert_eq!(archive_requests.load(Ordering::SeqCst), 0);
    wrong_signature.store(false, Ordering::SeqCst);
    let mcp: pioneer_protocol::McpInstallResponse = serde_json::from_value(
        marketplace_fixture_rpc(
            &mut harness,
            methods::MCP_INSTALL,
            json!({"workspace_id":workspace,
                "config_json":json!({"mcpServers":{
                    "sheets-conflict":{"command":"disabled-fixture","disabled":true}
                }}).to_string()
            }),
        )
        .await,
    )
    .unwrap();
    assert_eq!(
        mcp.servers[0].status,
        pioneer_protocol::McpInstallResultStatus::Installed
    );
    latest.store(3, Ordering::SeqCst);
    let partial: AppItem = serde_json::from_value(
        install(&mut harness.rx, catalog().await, None)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(archive_requests.load(Ordering::SeqCst), 2);
    assert_eq!(partial.state, "installed");
    assert_eq!(partial.status, "partial");
    assert!(
        partial
            .components
            .iter()
            .any(|link| link.member_key == "sheets-conflict" && link.status == "failed")
    );
    assert!(matches!(
        catalog().await.installation,
        AppCatalogInstallation::Installed { partial: true, .. }
    ));
    marketplace_fixture_rpc(&mut harness, methods::APPS_REMOVE, json!({
        "workspace_id":workspace,"app_id":partial.id,"expected_revision":partial.revision,"purge_data":true
    })).await;
    latest.store(0, Ordering::SeqCst);
    let sheets_admission = processor
        .try_app_install(&workspace, &app.slug)
        .await
        .unwrap();
    let writer = sheets_admission.clone();
    let lock = processor.app_install_lock(&workspace, &app.slug).await;
    let mut launch_waiter = std::pin::pin!(lock.lock_owned());
    assert!(futures_util::poll!(launch_waiter.as_mut()).is_pending());
    drop(sheets_admission);
    assert_eq!(
        install(&mut harness.rx, app.clone(), None)
            .await
            .unwrap_err()
            .error
            .message,
        "apps.install_busy"
    );
    assert!(futures_util::poll!(launch_waiter.as_mut()).is_pending());
    drop(writer);
    let std::task::Poll::Ready(launch_guard) = futures_util::poll!(launch_waiter.as_mut()) else {
        panic!("App launch admission was not released by the last owner");
    };
    drop(launch_guard);

    let terminal_admission = processor
        .try_app_install(&workspace, "terminal")
        .await
        .unwrap();
    let first: AppItem =
        serde_json::from_value(install(&mut harness.rx, app, None).await.unwrap()).unwrap();
    assert_eq!(first.state, "installed");
    drop(terminal_admission);
    let parent = harness
        .crud_store
        .find_package_installation(&first.id)
        .await
        .unwrap()
        .unwrap();
    let mut dev_copy = parent.clone();
    dev_copy.source_upload_id = format!("dev:{}", "a".repeat(64));
    let store_key = crate::message::packages::app_install_key(&parent);
    let dev_key = crate::message::packages::app_install_key(&dev_copy);
    assert_eq!(store_key, parent.name.as_str());
    assert_eq!(dev_key, dev_copy.source_upload_id.as_str());
    let _store = processor
        .try_app_install(&workspace, store_key)
        .await
        .unwrap();
    let _dev = processor
        .try_app_install(&workspace, dev_key)
        .await
        .unwrap();
    assert!(
        processor
            .try_app_install(&workspace, dev_key)
            .await
            .is_err()
    );
    drop((_store, _dev));

    // Real view admission and grant lifecycle, with a fixture in place of
    // VM/image startup so this test does not depend on external image services.
    let view_grants = crate::view_grants::ViewGrantService::new(&Default::default()).unwrap();
    harness
        .processor
        .set_view_grant_service(view_grants.clone());
    let (execution, _) = harness
        .processor
        .app_runtime
        .seed_ready_for_app_test(&parent, Some(address))
        .await;
    let opened: pioneer_protocol::AppViewBootstrap = serde_json::from_value(
        marketplace_fixture_rpc(
            &mut harness,
            methods::APPS_OPEN_VIEW,
            json!({"workspace_id":workspace,"app_id":first.id}),
        )
        .await,
    )
    .unwrap();
    assert_eq!(opened.execution_id, execution);
    assert_eq!(opened.package_revision, first.revision);
    marketplace_fixture_rpc(
        &mut harness,
        methods::APPS_CLOSE_VIEW,
        json!({"relative_url":opened.relative_url}),
    )
    .await;
    let configured: AppItem = serde_json::from_value(
        marketplace_fixture_rpc(
            &mut harness,
            methods::APPS_SET_ENABLED,
            json!({
                "workspace_id":workspace,"app_id":first.id,"expected_revision":first.revision,
                "enabled":true,"auto_unload":false,
            }),
        )
        .await,
    )
    .unwrap();
    assert_eq!(configured.auto_unload, Some(false));
    assert_eq!(configured.components.len(), 5);
    let override_result: pioneer_protocol::McpInstallResponse = serde_json::from_value(marketplace_fixture_rpc(
        &mut harness, methods::MCP_INSTALL, json!({"workspace_id":workspace,
            "config_json":json!({"mcpServers":{"sheets-settings":{
                "command":"disabled-fixture","disabled":true,"env":{"TOKEN":"sheets-user-canary"}
            }}}).to_string()
        }),
    ).await).unwrap();
    assert_eq!(
        override_result.servers[0].status,
        pioneer_protocol::McpInstallResultStatus::Updated
    );
    let policy: pioneer_protocol::McpPolicySetResponse = serde_json::from_value(
        marketplace_fixture_rpc(
            &mut harness,
            methods::MCP_POLICY_SET,
            json!({"workspace_id":workspace,"name":"sheets-settings",
            "enabled":false,"allow_implicit_invocation":true}),
        )
        .await,
    )
    .unwrap();
    assert!(!policy.server.policy.enabled && policy.server.policy.allow_implicit_invocation);
    let store = harness.crud_store.clone();
    let tool = |name: &'static str| {
        let store = store.clone();
        let workspace = workspace.clone();
        async move {
            store
                .find_mcp_server_installation("workspace", &workspace, name)
                .await
                .unwrap()
        }
    };
    let saved_tool = tool("sheets-settings").await.unwrap();
    let saved_plan = crate::mcp_service::installation_from_record(&saved_tool).unwrap();
    let pioneer_mcp::McpTransportConfig::Stdio { env, .. } = &saved_plan.transport else {
        panic!("expected fixture stdio");
    };
    let pioneer_mcp::McpConfigValue::SecretRef { ref_id } = &env["TOKEN"] else {
        panic!("expected native secret reference");
    };
    let settings_revision = harness
        .crud_store
        .find_package_installation(&first.id)
        .await
        .unwrap()
        .unwrap()
        .revision;
    assert!(settings_revision >= configured.revision);
    let data = std::path::Path::new(&parent.data_path).join("saved.txt");
    std::fs::write(&data, "user document").unwrap();

    latest.store(1, Ordering::SeqCst);
    let app = catalog().await;
    assert!(matches!(
        app.installation,
        AppCatalogInstallation::Installed {
            update_available: true,
            ..
        }
    ));
    let target = |item: &AppItem| {
        Some(AppPreviewTarget {
            app_id: item.id.clone(),
            expected_revision: item.revision,
        })
    };
    async fn assert_version_opens(
        harness: &mut CliRuntimeSecurityHarness,
        id: &str,
        address: std::net::SocketAddr,
    ) -> pioneer_crud::PackageRecord {
        let parent = harness
            .crud_store
            .find_package_installation(id)
            .await
            .unwrap()
            .unwrap();
        let (execution, _) = harness
            .processor
            .app_runtime
            .seed_ready_for_app_test(&parent, Some(address))
            .await;
        let opened: pioneer_protocol::AppViewBootstrap = serde_json::from_value(
            marketplace_fixture_rpc(
                harness,
                methods::APPS_OPEN_VIEW,
                json!({"workspace_id":parent.workspace_id,"app_id":id}),
            )
            .await,
        )
        .unwrap();
        assert_eq!(opened.execution_id, execution);
        assert_eq!(opened.package_revision, parent.revision);
        marketplace_fixture_rpc(
            harness,
            methods::APPS_CLOSE_VIEW,
            json!({"relative_url":opened.relative_url}),
        )
        .await;
        parent
    }

    let old_http = tool("sheets-http").await.unwrap();
    let http_refs: Vec<pioneer_mcp::McpSecretRef> =
        serde_json::from_str(&old_http.secret_refs_json).unwrap();
    let first_ref = http_refs
        .iter()
        .find(|r| r.name == "x-sheets-first")
        .unwrap()
        .ref_id
        .clone();
    let second_ref = http_refs
        .iter()
        .find(|r| r.name == "x-sheets-second")
        .unwrap()
        .ref_id
        .clone();
    let mut revision = settings_revision;
    for storage_full in [false, true] {
        *secrets.fail_write_after.lock().unwrap() = Some(MarketplaceSecretWriteFault {
            old_first: SecretId::mcp_secret(&first_ref).unwrap(),
            old_second: SecretId::mcp_secret(&second_ref).unwrap(),
            staged_first: None,
            storage_full,
        });
        let rejected = install(
            &mut harness.rx,
            app.clone(),
            Some(AppPreviewTarget {
                app_id: first.id.clone(),
                expected_revision: revision,
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(
            rejected.error.message,
            if storage_full {
                "apps.disk_capacity"
            } else {
                "apps.registry_previous_restored"
            }
        );
        assert!(secrets.fail_write_after.lock().unwrap().is_none());
        let rolled_back_http = tool("sheets-http").await.unwrap();
        assert_eq!(rolled_back_http.id, old_http.id);
        assert_eq!(rolled_back_http.secret_refs_json, old_http.secret_refs_json);
        assert_eq!(rolled_back_http.transport_json, old_http.transport_json);
        assert_eq!(
            harness
                .processor
                .gateway_secrets
                .get_mcp_secret(&first_ref)
                .unwrap()
                .as_deref(),
            Some("old-first-value")
        );
        assert_eq!(
            harness
                .processor
                .gateway_secrets
                .get_mcp_secret(&second_ref)
                .unwrap()
                .as_deref(),
            Some("old-second-value")
        );
        let restored = assert_version_opens(&mut harness, &first.id, address).await;
        assert_eq!(restored.app_manifest_json, parent.app_manifest_json);
        assert!(restored.pending_json.is_none());
        assert_eq!(
            secrets.keystore_full.swap(false, Ordering::SeqCst),
            storage_full
        );
        revision = restored.revision;
    }

    let retired_skill_id = store
        .list_plugin_components(&first.id)
        .await
        .unwrap()
        .into_iter()
        .find(|link| link.kind == "skill" && link.member_key == "retired-cell")
        .and_then(|link| link.skill_id)
        .map(|id| pioneer_protocol::SkillId::new(id).unwrap())
        .unwrap();
    let retired_skill = store
        .find_skill_installation(&retired_skill_id)
        .await
        .unwrap()
        .unwrap();
    let retired_path = std::path::Path::new(&retired_skill.install_path);
    let skill_lock = retired_path
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("skills-lock.toml");
    let lock = pioneer_skills::read_skills_lock(&skill_lock).unwrap();
    assert!(pioneer_skills::find_lock_entry(&lock, &retired_skill_id).is_some());
    let obsolete = tool("sheets-obsolete").await.unwrap();
    let obsolete_refs: Vec<pioneer_mcp::McpSecretRef> =
        serde_json::from_str(&obsolete.secret_refs_json).unwrap();
    let obsolete_token = obsolete_refs
        .iter()
        .find(|reference| reference.name == "TOKEN")
        .unwrap();
    *secrets.fail_delete.lock().unwrap() =
        Some(SecretId::mcp_secret(&obsolete_token.ref_id).unwrap());
    let committed: AppItem = serde_json::from_value(
        install(
            &mut harness.rx,
            catalog().await,
            Some(AppPreviewTarget {
                app_id: first.id.clone(),
                expected_revision: revision,
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert!(secrets.fail_delete.lock().unwrap().is_none());
    assert_eq!(committed.state, "installed");
    assert_eq!(committed.version.as_deref(), Some("1.1.0"));
    assert!(
        committed
            .diagnostics
            .iter()
            .any(|d| d.code == "registry_cleanup_pending")
    );
    assert!(tool("sheets-obsolete").await.is_some());
    assert!(
        !store
            .plugin_child_available("mcp", obsolete.id.as_deref().unwrap(), &workspace)
            .await
            .unwrap()
    );
    assert!(
        store
            .plugin_child_available("mcp", old_http.id.as_deref().unwrap(), &workspace)
            .await
            .unwrap()
    );
    // The normal restart sweep must preserve the newly committed release.
    store.interrupt_unfinished_plugins().await.unwrap();
    let pending_cleanup = assert_version_opens(&mut harness, &first.id, address).await;
    assert!(pending_cleanup.registry_cleanup_pending());
    assert_eq!(pending_cleanup.revision, committed.revision);
    // The successful activation has published the removal to the lockfile.
    // The unrelated MCP cleanup error leaves the retired Skill on disk for Continue.
    let lock = pioneer_skills::read_skills_lock(&skill_lock).unwrap();
    assert!(pioneer_skills::find_lock_entry(&lock, &retired_skill_id).is_none());
    assert!(retired_path.join("SKILL.md").is_file());
    assert_marketplace_skills_during_cleanup(&processor, &pending_cleanup, fixture.path()).await;
    assert!(matches!(
        catalog().await.installation,
        AppCatalogInstallation::Installed {
            update_available: false,
            ..
        }
    ));
    let running = harness
        .processor
        .app_runtime
        .status(&first.id)
        .await
        .execution_id;
    let pending = pending_cleanup.pending_json.as_ref().unwrap();
    let plan: serde_json::Value = serde_json::from_str(pending).unwrap();
    let snapshot_id = plan["registry_secret_snapshot"].as_str().unwrap();
    let snapshot = harness
        .processor
        .gateway_secrets
        .get_mcp_secret(snapshot_id)
        .unwrap()
        .unwrap();
    for value in [
        "old-first-value",
        "new-first-value",
        "retired-value",
        "sheets-user-canary",
    ] {
        assert!(!pending.contains(value) && !snapshot.contains(value));
    }
    let outcome: pioneer_protocol::AppsMutationResponse = serde_json::from_value(
        marketplace_fixture_rpc(&mut harness, methods::APPS_CONTINUE,
            json!({"workspace_id":workspace,"app_id":first.id,"expected_revision":committed.revision})).await,
    ).unwrap();
    let mut updated = outcome.app.unwrap();
    assert_eq!(
        harness
            .processor
            .app_runtime
            .status(&first.id)
            .await
            .execution_id,
        running
    );
    assert!(
        harness
            .processor
            .gateway_secrets
            .get_mcp_secret(snapshot_id)
            .unwrap()
            .is_none()
    );
    assert!(!retired_path.exists());
    assert_eq!(pioneer_skills::read_skills_lock(&skill_lock).unwrap(), lock);
    assert_eq!(updated.revision, committed.revision);
    let (registry_item, registry_origin) = harness
        .processor
        .package_details_for(
            &authenticated_test_superuser(),
            &workspace,
            PackageKind::App,
            &updated.id,
            false,
        )
        .await
        .unwrap();
    assert_eq!(registry_origin, "registry");
    assert_eq!(registry_item.revision, updated.revision);
    assert!(
        !updated
            .diagnostics
            .iter()
            .any(|d| d.code == "registry_cleanup_pending")
    );
    assert!(
        store
            .find_package_installation(&first.id)
            .await
            .unwrap()
            .unwrap()
            .pending_json
            .is_none()
    );
    assert_eq!(updated.id, first.id);
    assert_eq!(updated.auto_unload, Some(false));
    assert_eq!(updated.version.as_deref(), Some("1.1.0"));
    let http = tool("sheets-http").await.unwrap();
    assert!(!http.enabled);
    assert!(
        http.transport_json
            .contains("https://new-sheets.invalid/mcp")
    );
    assert_eq!(
        http.auth_json,
        serde_json::to_string(&pioneer_mcp::McpAuthConfig::default()).unwrap()
    );
    Box::pin(async {
        let before = store.find_package_installation(&first.id).await.unwrap().unwrap();
        let installation = crate::mcp_service::installation_from_record(&http).unwrap();
        let http_id = http.id.as_deref().unwrap();
        let pioneer_mcp::McpTransportConfig::StreamableHttp { url, .. } = &installation.transport else {
            panic!("consent fixture requires HTTP");
        };
        let grant = json!({
            "identity": hex::encode(Sha256::digest(serde_json::to_vec(&(
                url.as_str(), &installation.auth, None::<&str>,
                installation.explicit_authorization_overrides_oauth(),
            )).unwrap())),
            "resource": url,
            "issuer": "https://issuer.invalid",
            "registration": {
                "client_id": "sheets-fixture",
                "redirect_uri": "http://127.0.0.1:37643/oauth/mcp/callback",
                "scopes": ["read"],
            },
            "credentials": {"client_id":"sheets-fixture","token_response":{
                "access_token":"saved-grant-fixture","token_type":"Bearer","expires_in":4102444800_u64
            },"granted_scopes":["read"],"token_received_at":42,"issuer":"https://issuer.invalid"}
        });
        let mut pending = grant.clone();
        let mut candidate = grant["credentials"].clone();
        candidate["token_response"]["access_token"] = json!("unconfirmed");
        pending["pending_consent"] = json!({"previous": grant, "candidate": candidate});
        let previous: pioneer_mcp_oauth::AuthorizationRecord =
            serde_json::from_value(grant).unwrap();
        let oauth = processor.gateway_secrets.mcp_oauth_persistence();
        let next = releases.iter().position(|release| release.0 == "1.1.1").unwrap();
        latest.store(next, Ordering::SeqCst);
        let fence = SecretId::mcp_oauth(&format!("{http_id}::promotion")).unwrap();
        for delete in [false, true] {
            processor.mcp_service.oauth().suspend(http_id).await.unwrap();
            oauth.write(http_id, serde_json::from_value(pending.clone()).unwrap()).await.unwrap();
            if delete {
                secrets.put_string(
                    &fence,
                    "pending",
                    pioneer_keystore::SecretMeta::new(pioneer_keystore::SecretKind::McpOAuth, None, 1),
                ).unwrap();
                *secrets.fail_promotion_delete.lock().unwrap() = Some(fence.clone());
            } else {
                *secrets.fail_previous_consent_write.lock().unwrap() =
                    Some((SecretId::mcp_oauth(http_id).unwrap(), serde_json::to_value(&previous).unwrap()));
            }

            let full = install(&mut harness.rx, catalog().await, target(&updated)).await.unwrap_err();
            assert_eq!(full.error.message, "apps.disk_capacity");
            assert!(secrets.fail_previous_consent_write.lock().unwrap().is_none());
            assert!(secrets.fail_promotion_delete.lock().unwrap().is_none());

            let restored = assert_version_opens(&mut harness, &first.id, address).await;
            assert!(restored.pending_json.is_none());
            assert_eq!(restored.package_fingerprint, before.package_fingerprint);
            assert_eq!(restored.app_manifest_json, before.app_manifest_json);
            let restored_http = tool("sheets-http").await.unwrap();
            assert_eq!(restored_http.id, http.id);
            assert_eq!(restored_http.transport_json, http.transport_json);
            assert_eq!(std::fs::read_to_string(&data).unwrap(), "user document");
            let saved = oauth.read(http_id).await.unwrap().unwrap();
            assert_eq!(serde_json::to_value(saved).unwrap(), serde_json::to_value(&previous).unwrap());
            updated = serde_json::from_value(
                marketplace_fixture_rpc(
                    &mut harness,
                    methods::APPS_DETAILS,
                    json!({"workspace_id":workspace,"app_id":first.id}),
                )
                .await,
            )
            .unwrap();
            assert_eq!(updated.revision, restored.revision);
        }
        oauth.delete(http_id).await.unwrap();
    }).await;
    assert!(tool("sheets-obsolete").await.is_none());
    let independent: pioneer_protocol::McpInstallResponse = serde_json::from_value(
        marketplace_fixture_rpc(
            &mut harness,
            methods::MCP_INSTALL,
            json!({"workspace_id":workspace,
                "config_json":json!({"mcpServers":{
                    "sheets-obsolete":{"command":"disabled-independent","disabled":true,
                        "env":{"TOKEN":"reclaimed-value"}}
                }}).to_string()
            }),
        )
        .await,
    )
    .unwrap();
    assert_eq!(
        independent.servers[0].status,
        pioneer_protocol::McpInstallResultStatus::Installed
    );
    assert_eq!(
        harness
            .processor
            .gateway_secrets
            .get_mcp_secret(&obsolete_token.ref_id)
            .unwrap()
            .as_deref(),
        Some("reclaimed-value")
    );

    latest.store(2, Ordering::SeqCst);
    let rejected = install(&mut harness.rx, catalog().await, target(&updated))
        .await
        .unwrap_err();
    assert_eq!(rejected.error.message, "apps.registry_verification_failed");
    let working: AppItem = serde_json::from_value(
        marketplace_fixture_rpc(
            &mut harness,
            methods::APPS_DETAILS,
            json!({"workspace_id":workspace,"app_id":updated.id}),
        )
        .await,
    )
    .unwrap();
    assert_eq!(working, updated);

    // A target accepted and swapped by the package lifecycle fails in the
    // native installer because an unrelated installation owns its MCP name.
    let before = harness
        .crud_store
        .find_package_installation(&first.id)
        .await
        .unwrap()
        .unwrap();
    let before_links = harness
        .crud_store
        .list_plugin_components(&first.id)
        .await
        .unwrap();
    latest.store(3, Ordering::SeqCst);
    let failed = install(&mut harness.rx, catalog().await, target(&updated))
        .await
        .unwrap_err();
    assert_eq!(failed.error.message, "apps.registry_previous_restored");
    let assert_previous = |old: pioneer_crud::PackageRecord| {
        let id = old.id.clone();
        let store = harness.crud_store.clone();
        let links = before_links.clone();
        let data = data.clone();
        async move {
            let current = store.find_package_installation(&id).await.unwrap().unwrap();
            assert_eq!(current.state, "installed");
            assert_eq!(current.pending_json, None);
            assert!(current.revision > old.revision);
            assert_eq!(current.package_fingerprint, old.package_fingerprint);
            assert_eq!(current.source_upload_id, old.source_upload_id);
            assert_eq!(current.app_manifest_json, old.app_manifest_json);
            assert_eq!(current.app_localizations_json, old.app_localizations_json);
            assert_eq!(
                current.app_registry_origin_json,
                old.app_registry_origin_json
            );
            let package = std::path::Path::new(&current.package_path);
            assert!(package.join("skills/old-cell/SKILL.md").exists());
            assert!(!package.join("skills/new-cell").exists());
            assert!(
                std::fs::read_to_string(package.join("skills/sheets/SKILL.md"))
                    .unwrap()
                    .contains("Sheets app 1.1.0")
            );
            assert_eq!(store.list_plugin_components(&id).await.unwrap(), links);
            let native_id = links
                .iter()
                .find(|member| member.member_key == "sheets")
                .and_then(|member| member.skill_id.clone())
                .unwrap();
            let native = store
                .find_skill_installation(&SkillId::new(native_id).unwrap())
                .await
                .unwrap()
                .unwrap();
            assert!(
                std::fs::read_to_string(
                    std::path::Path::new(&native.install_path).join("SKILL.md")
                )
                .unwrap()
                .contains("Sheets app 1.1.0")
            );
            assert_eq!(std::fs::read_to_string(data).unwrap(), "user document");
            current
        }
    };
    let recovered = assert_previous(before.clone()).await;
    // Simulate restart after the verified package was swapped while the
    // forward plan was still pending. Continue hits the same late failure.
    let package = std::path::Path::new(&recovered.package_path);
    let staged = package.with_file_name("package-next");
    let candidate = fixture.path().join("1.3.0");
    std::fs::create_dir(&staged).unwrap();
    for name in [
        "app.json",
        "icon.png",
        "mcp.json",
        "runtime/server.js",
        "skills/new-cell/SKILL.md",
        "skills/sheets/SKILL.md",
    ] {
        let dest = staged.join(name);
        std::fs::create_dir_all(dest.parent().unwrap()).unwrap();
        std::fs::copy(candidate.join(name), dest).unwrap();
    }
    let snapshot =
        pioneer_apps::capture_release(&staged, pioneer_apps::SOURCE_LIMITS, || false).unwrap();
    let next = pioneer_apps::load_for_architecture(
        &snapshot,
        crate::message::apps::architecture().unwrap(),
    )
    .unwrap();
    let new_cell_id = SkillId::new(pioneer_protocol::generate_id(21)).unwrap();
    let interrupted = harness.crud_store.begin_plugin_mutation(
        &workspace, &first.id, recovered.revision, "updating", recovered.enabled,
        &json!({
            "kind":"update", "target_fingerprint":next.tree_digest,
            "children":[
                {"kind":"skill","key":"new-cell","id":new_cell_id},
                {"kind":"skill","key":"sheets","id":before_links.iter().find(|link| link.member_key=="sheets").unwrap().skill_id},
                {"kind":"mcp","key":"sheets-conflict","id":pioneer_protocol::generate_id(21)},
                {"kind":"mcp","key":"sheets-settings","id":before_links.iter().find(|link| link.member_key=="sheets-settings").unwrap().mcp_installation_id},
                {"kind":"mcp","key":"sheets-http","id":before_links.iter().find(|link| link.member_key=="sheets-http").unwrap().mcp_installation_id}
            ],
            "source_upload_id":"interrupted-fixture",
            "registry_origin":catalog().await.release.identity,
            "registry_previous":{
                "fingerprint":before.package_fingerprint,
                "upload_id":before.source_upload_id,
                "components":before_links,
            },
        }).to_string(),
    ).await.unwrap();
    drop(snapshot);
    std::fs::rename(package, package.with_file_name("package-backup")).unwrap();
    std::fs::rename(staged, package).unwrap();
    harness
        .crud_store
        .interrupt_unfinished_plugins()
        .await
        .unwrap();
    let continue_id = RequestId::new(pioneer_protocol::generate_id(21)).unwrap();
    let context = crate::request_context::RequestContext::new(
        &connection,
        Some(continue_id.clone()),
        crate::request_context::CanonicalMethod::rpc(methods::APPS_CONTINUE),
    );
    let failed = with_notifications(
        &mut harness.rx,
        processor.mutate_plugin(
            &context,
            &continue_id,
            pioneer_protocol::PluginsMutateParams {
                workspace_id: workspace.clone(),
                plugin_id: first.id.clone(),
                expected_revision: interrupted.revision,
                intent: pioneer_protocol::PluginManagementIntent::Continue,
            },
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(failed.error.message, "apps.registry_previous_restored");
    let recovered = assert_previous(recovered).await;
    let trial_audit = harness
        .crud_store
        .list_skill_audit_event_records(&new_cell_id, 16)
        .await
        .unwrap();
    assert!(trial_audit.iter().any(|event| event.action == "install"));
    assert!(trial_audit.iter().any(|event| event.action == "uninstall"));
    let (execution, _) = harness
        .processor
        .app_runtime
        .seed_ready_for_app_test(&recovered, Some(address))
        .await;
    let opened: pioneer_protocol::AppViewBootstrap = serde_json::from_value(
        marketplace_fixture_rpc(
            &mut harness,
            methods::APPS_OPEN_VIEW,
            json!({"workspace_id":workspace,"app_id":recovered.id}),
        )
        .await,
    )
    .unwrap();
    assert_eq!(opened.execution_id, execution);
    assert_eq!(opened.package_revision, recovered.revision);
    marketplace_fixture_rpc(
        &mut harness,
        methods::APPS_CLOSE_VIEW,
        json!({"relative_url":opened.relative_url}),
    )
    .await;
    let updated = AppItem {
        revision: recovered.revision,
        ..updated
    };

    latest.store(1, Ordering::SeqCst);
    marketplace_fixture_rpc(&mut harness, methods::APPS_REMOVE, json!({
        "workspace_id":workspace, "app_id":updated.id, "expected_revision":updated.revision, "purge_data":false,
    })).await;
    let removed_tool = tool("sheets-settings").await.unwrap();
    assert_eq!(removed_tool.id, saved_tool.id);
    assert_eq!(removed_tool.transport_json, saved_tool.transport_json);
    assert!(!removed_tool.enabled && removed_tool.allow_implicit_invocation);
    assert!(
        !harness
            .crud_store
            .plugin_child_available("mcp", removed_tool.id.as_deref().unwrap(), &workspace,)
            .await
            .unwrap()
    );
    // The verified authored MCP configuration still matches even though the
    // Store offers a different app archive after removal.
    latest.store(4, Ordering::SeqCst);
    let retained = catalog().await;
    let AppCatalogInstallation::Retained {
        target: retained_target,
    } = &retained.installation
    else {
        panic!("expected retained installation");
    };
    publisher_changed.store(true, Ordering::SeqCst);
    let other_publisher = catalog().await;
    assert_eq!(
        other_publisher.installation,
        AppCatalogInstallation::Unavailable
    );
    let rejected = install(
        &mut harness.rx,
        other_publisher,
        Some(retained_target.clone()),
    )
    .await
    .unwrap_err();
    assert_eq!(rejected.error.message, "apps.registry_installation_changed");
    publisher_changed.store(false, Ordering::SeqCst);
    let retained_http = tool("sheets-http").await.unwrap();
    let retained_refs: Vec<pioneer_mcp::McpSecretRef> =
        serde_json::from_str(&retained_http.secret_refs_json).unwrap();
    let retained_second_ref = retained_refs
        .iter()
        .find(|reference| reference.name == "x-sheets-second")
        .unwrap();
    secrets
        .fail_retained_replacement_write
        .store(true, Ordering::SeqCst);
    let failed = install(
        &mut harness.rx,
        retained.clone(),
        Some(retained_target.clone()),
    )
    .await
    .unwrap_err();
    assert_eq!(failed.error.message, "apps.disk_capacity");
    assert!(
        !secrets
            .fail_retained_replacement_write
            .load(Ordering::SeqCst)
    );
    assert_eq!(tool("sheets-http").await.unwrap(), retained_http);
    assert_eq!(tool("sheets-settings").await.unwrap(), removed_tool);
    assert_eq!(
        harness
            .processor
            .gateway_secrets
            .get_mcp_secret(&retained_second_ref.ref_id)
            .unwrap()
            .as_deref(),
        Some("new-second-value")
    );
    assert_eq!(std::fs::read_to_string(&data).unwrap(), "user document");

    let retained = catalog().await;
    let AppCatalogInstallation::Retained {
        target: retained_target,
    } = &retained.installation
    else {
        panic!("expected retained installation after ENOSPC");
    };
    let sheets_id = harness
        .crud_store
        .list_plugin_components(&first.id)
        .await
        .unwrap()
        .into_iter()
        .find(|link| link.kind == "skill" && link.member_key == "sheets")
        .and_then(|link| link.skill_id)
        .unwrap();
    let sheets_id = pioneer_protocol::SkillId::new(sheets_id).unwrap();
    let previous_skill = harness
        .crud_store
        .find_skill_installation(&sheets_id)
        .await
        .unwrap()
        .unwrap();
    let original_skill_path = std::path::Path::new(&previous_skill.install_path).join("SKILL.md");
    let previous_skill_bytes = std::fs::read(&original_skill_path).unwrap();
    let lock_path = std::path::Path::new(&previous_skill.install_path)
        .parent()
        .and_then(std::path::Path::parent)
        .unwrap()
        .join("skills-lock.toml");
    let previous_lock = pioneer_skills::read_skills_lock(&lock_path).unwrap();
    let previous_lock = pioneer_skills::find_lock_entry(&previous_lock, &sheets_id)
        .unwrap()
        .clone();
    let retained_parent = store
        .find_package_installation(&first.id)
        .await
        .unwrap()
        .unwrap();
    let mcp_journal = std::path::Path::new(&retained_parent.package_path)
        .with_file_name("package-retained-native")
        .join(format!(
            "mcp-{}.json",
            hex::encode(Sha256::digest(removed_tool.id.as_deref().unwrap()))
        ));
    *secrets.fail_retained_new_mcp_after_skill.lock().unwrap() =
        Some((original_skill_path.clone(), mcp_journal));
    let failed = install(
        &mut harness.rx,
        retained.clone(),
        Some(retained_target.clone()),
    )
    .await
    .unwrap_err();
    assert_eq!(failed.error.message, "apps.disk_capacity");
    assert!(
        secrets
            .fail_retained_new_mcp_after_skill
            .lock()
            .unwrap()
            .is_none()
    );
    assert_eq!(
        harness
            .crud_store
            .find_skill_installation(&sheets_id)
            .await
            .unwrap()
            .unwrap(),
        previous_skill
    );
    assert_eq!(
        std::fs::read(&original_skill_path).unwrap(),
        previous_skill_bytes
    );
    let lock = pioneer_skills::read_skills_lock(&lock_path).unwrap();
    assert_eq!(
        pioneer_skills::find_lock_entry(&lock, &sheets_id),
        Some(&previous_lock)
    );
    assert_eq!(tool("sheets-settings").await.unwrap(), removed_tool);
    assert!(tool("zz-sheets-late").await.is_none());
    let retained = catalog().await;
    let AppCatalogInstallation::Retained {
        target: retained_target,
    } = &retained.installation
    else {
        panic!("expected retained installation after native rollback");
    };
    let restored: AppItem = serde_json::from_value(
        install(
            &mut harness.rx,
            retained.clone(),
            Some(retained_target.clone()),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(restored.id, first.id);
    assert_eq!(restored.state, "installed");
    assert_eq!(restored.version.as_deref(), Some("1.4.0"));
    assert_eq!(restored.auto_unload, Some(false));
    assert_eq!(restored.components.len(), 5);
    assert!(
        restored
            .components
            .iter()
            .any(|component| component.skill_id.is_some())
    );
    let replacement_http = tool("sheets-http").await.unwrap();
    assert_ne!(replacement_http.id, retained_http.id);
    assert_ne!(
        replacement_http.secret_refs_json,
        retained_http.secret_refs_json
    );
    let restored_tool = tool("sheets-settings").await.unwrap();
    assert_eq!(restored_tool.id, saved_tool.id);
    assert_eq!(restored_tool.transport_json, saved_tool.transport_json);
    assert_eq!(restored_tool.secret_refs_json, saved_tool.secret_refs_json);
    assert!(!restored_tool.enabled && restored_tool.allow_implicit_invocation);
    assert_eq!(
        harness
            .processor
            .gateway_secrets
            .get_mcp_secret(ref_id)
            .unwrap()
            .as_deref(),
        Some("sheets-user-canary")
    );
    assert_eq!(std::fs::read_to_string(&data).unwrap(), "user document");

    marketplace_fixture_rpc(&mut harness, methods::APPS_REMOVE, json!({
        "workspace_id":workspace, "app_id":restored.id, "expected_revision":restored.revision, "purge_data":true,
    })).await;
    assert!(!data.exists());
    assert!(tool("sheets-settings").await.is_none());
    assert!(
        harness
            .processor
            .gateway_secrets
            .get_mcp_secret(ref_id)
            .unwrap()
            .is_none()
    );
    marketplace_fixture_rpc(
        &mut harness,
        methods::MCP_UNINSTALL,
        json!({
            "workspace_id":workspace, "name":"sheets-obsolete", "scope_kind":"workspace"
        }),
    )
    .await;
    Box::pin(async {
        // Keep the earlier Continue from registry_cleanup. Recreate that
        // checkpoint and take the Remove path while the retired files remain.
        latest.store(0, Ordering::SeqCst);
        let installed: AppItem = serde_json::from_value(
            install(&mut harness.rx, catalog().await, None)
                .await
                .unwrap(),
        )
        .unwrap();
        let parent = store
            .find_package_installation(&installed.id)
            .await
            .unwrap()
            .unwrap();
        let retained_data = std::path::Path::new(&parent.data_path).join("retained.txt");
        std::fs::write(&retained_data, "retained data").unwrap();
        let retired_id = store
            .list_plugin_components(&installed.id)
            .await
            .unwrap()
            .into_iter()
            .find(|link| link.kind == "skill" && link.member_key == "retired-cell")
            .and_then(|link| link.skill_id)
            .map(|id| SkillId::new(id).unwrap())
            .unwrap();
        let retired = store
            .find_skill_installation(&retired_id)
            .await
            .unwrap()
            .unwrap();
        let retired_file = std::path::Path::new(&retired.install_path).join("SKILL.md");
        let lock_path = std::path::Path::new(&retired.install_path)
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("skills-lock.toml");
        let obsolete = tool("sheets-obsolete").await.unwrap();
        let refs: Vec<pioneer_mcp::McpSecretRef> =
            serde_json::from_str(&obsolete.secret_refs_json).unwrap();
        let credential = SecretId::mcp_secret(
            &refs
                .iter()
                .find(|reference| reference.name == "TOKEN")
                .unwrap()
                .ref_id,
        )
        .unwrap();

        latest.store(1, Ordering::SeqCst);
        *secrets.fail_delete.lock().unwrap() = Some(credential.clone());
        let installed: AppItem = serde_json::from_value(
            install(&mut harness.rx, catalog().await, target(&installed))
                .await
                .unwrap(),
        )
        .unwrap();
        let parent = store
            .find_package_installation(&installed.id)
            .await
            .unwrap()
            .unwrap();
        assert!(parent.registry_cleanup_pending());
        assert!(retired_file.is_file());
        let lock = pioneer_skills::read_skills_lock(&lock_path).unwrap();
        assert!(pioneer_skills::find_lock_entry(&lock, &retired_id).is_none());
        let lock_bytes = std::fs::read(&lock_path).unwrap();

        // Interrupt Remove again on the unrelated credential, after it has
        // persisted the Remove plan but before it reaches the retired Skill.
        *secrets.fail_delete.lock().unwrap() = Some(credential);
        let fail_lock = &crate::message::skills::FAIL_APP_SKILL_LOCK_UNINSTALL;
        fail_lock
            .scope(
                lock_path.clone(),
                marketplace_fixture_rpc(
                    &mut harness,
                    methods::APPS_REMOVE,
                    json!({
                        "workspace_id":workspace, "app_id":installed.id,
                        "expected_revision":installed.revision, "purge_data":false,
                    }),
                ),
            )
            .await;
        assert!(secrets.fail_delete.lock().unwrap().is_none());
        let interrupted = store
            .find_package_installation(&installed.id)
            .await
            .unwrap()
            .unwrap();
        let pending: serde_json::Value =
            serde_json::from_str(interrupted.pending_json.as_deref().unwrap()).unwrap();
        assert_eq!(interrupted.state, "interrupted");
        assert_eq!(pending["kind"], "remove");
        assert!(retired_file.is_file());

        // The lock writer would return ENOSPC even after reclaiming the
        // retired files. Provenance is already gone, so Continue can finish.
        let outcome: pioneer_protocol::AppsMutationResponse = serde_json::from_value(
            fail_lock
                .scope(
                    lock_path.clone(),
                    marketplace_fixture_rpc(
                        &mut harness,
                        methods::APPS_CONTINUE,
                        json!({
                            "workspace_id":workspace, "app_id":installed.id,
                            "expected_revision":interrupted.revision,
                        }),
                    ),
                )
                .await,
        )
        .unwrap();
        let retained = outcome.app.unwrap();
        assert_eq!(retained.state, "retained");
        assert!(!retired_file.exists());
        assert!(
            store
                .find_skill_installation(&retired_id)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(pioneer_skills::read_skills_lock(&lock_path).unwrap(), lock);
        assert_eq!(std::fs::read(&lock_path).unwrap(), lock_bytes);
        assert_eq!(
            std::fs::read_to_string(&retained_data).unwrap(),
            "retained data"
        );

        marketplace_fixture_rpc(
            &mut harness,
            methods::APPS_REMOVE,
            json!({
                "workspace_id":workspace, "app_id":retained.id,
                "expected_revision":retained.revision, "purge_data":true,
            }),
        )
        .await;
    })
    .await;
    latest.store(1, Ordering::SeqCst);
    async fn upload_manual(
        harness: &mut CliRuntimeSecurityHarness,
        workspace: &str,
        archive: Vec<u8>,
    ) -> String {
        let processor = harness.processor.clone();
        let connection = harness.connection_id;
        let workspace_id = workspace.to_owned();
        let mut rx = std::mem::replace(
            &mut harness.rx,
            crate::session::test_support::outbound_channel(2).1,
        );
        let (upload, rx) = tokio::spawn(async move {
            let upload = create_finalized_archive_upload_with_purpose(
                &processor,
                &mut rx,
                connection,
                &workspace_id,
                archive,
                "local-sheets.tar.gz".into(),
                "sheets",
                pioneer_protocol::SkillUploadPurpose::App,
            )
            .await;
            (upload, rx)
        })
        .await
        .unwrap();
        harness.rx = rx;
        upload
    }
    async fn prepare_confirmed_manual_update(
        harness: &mut CliRuntimeSecurityHarness,
        workspace: &str,
        app_id: &str,
        revision: i64,
        archive: Vec<u8>,
    ) -> (String, String) {
        let upload = upload_manual(harness, workspace, archive).await;
        let preview: pioneer_protocol::AppsUpdatePreviewResponse = serde_json::from_value(
            marketplace_fixture_rpc(
                harness,
                methods::APPS_PREVIEW,
                json!({"workspace_id":workspace,"upload_id":upload,
                    "target":{"app_id":app_id,"expected_revision":revision}}),
            )
            .await,
        )
        .unwrap();
        let request_id = pioneer_protocol::generate_id(21);
        let update = json!({"jsonrpc":"2.0","id":request_id,"method":methods::APPS_UPDATE,
            "params":{"workspace_id":workspace,"app_id":app_id,"expected_revision":revision,
            "upload_id":upload,"expected_fingerprint":preview.package.fingerprint,"confirm_changes":true}})
            .to_string();
        (request_id, update)
    }

    async fn confirmed_manual_update_error(
        harness: &mut CliRuntimeSecurityHarness,
        workspace: &str,
        app_id: &str,
        revision: i64,
        archive: Vec<u8>,
    ) -> JsonRpcErrorResponse {
        let (request_id, update) =
            prepare_confirmed_manual_update(harness, workspace, app_id, revision, archive).await;
        let gateway = harness.processor.clone();
        let connection_id = harness.connection_id;
        let operation = tokio::spawn(async move {
            gateway
                .process_request_for_connection(connection_id, &update)
                .await;
        });
        let result = recv_error_by_id(&mut harness.rx, &request_id).await;
        operation.await.unwrap();
        result
    }
    async fn install_manual(
        harness: &mut CliRuntimeSecurityHarness,
        workspace: &str,
        archive: Vec<u8>,
    ) -> AppItem {
        let upload = upload_manual(harness, workspace, archive).await;
        let preview: pioneer_protocol::AppsPreviewResponse = serde_json::from_value(
            marketplace_fixture_rpc(
                harness,
                methods::APPS_PREVIEW,
                json!({"workspace_id":workspace,"upload_id":upload}),
            )
            .await,
        )
        .unwrap();
        serde_json::from_value(marketplace_fixture_rpc(harness, methods::APPS_INSTALL, json!({
        "workspace_id":workspace, "upload_id":upload, "expected_fingerprint":preview.fingerprint,
    })).await).unwrap()
    }
    let manual = install_manual(&mut harness, &workspace, releases[0].3.clone()).await;
    let parent = harness
        .crud_store
        .find_package_installation(&manual.id)
        .await
        .unwrap()
        .unwrap();
    assert!(parent.app_registry_origin_json.is_none());
    let data = std::path::Path::new(&parent.data_path).join("manual-document.txt");
    std::fs::write(&data, "manual document").unwrap();
    let app = catalog().await;
    assert!(
        matches!(app.installation, AppCatalogInstallation::Manual { ref version, .. } if version.as_deref() == Some("1.0.0"))
    );
    latest.store(3, Ordering::SeqCst);
    let failed = install(&mut harness.rx, catalog().await, target(&manual))
        .await
        .unwrap_err();
    assert_eq!(failed.error.message, "apps.registry_previous_restored");
    let recovered_manual = harness
        .crud_store
        .find_package_installation(&manual.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered_manual.state, "installed");
    assert_eq!(recovered_manual.pending_json, None);
    assert_eq!(
        recovered_manual.package_fingerprint,
        parent.package_fingerprint
    );
    assert_eq!(recovered_manual.app_registry_origin_json, None);
    assert_eq!(std::fs::read_to_string(&data).unwrap(), "manual document");

    // A process may migrate its storage before failing HTTP readiness.
    *harness.processor.app_runtime.update_probe.lock().unwrap() = Some(|root| {
        std::fs::write(root.join("manual-document.txt"), "migrated")?;
        std::fs::write(root.join("candidate-only"), "new schema")?;
        anyhow::bail!("apps.runtime_probe_failed")
    });
    let failed = confirmed_manual_update_error(
        &mut harness,
        &workspace,
        &manual.id,
        recovered_manual.revision,
        releases[1].3.clone(),
    )
    .await;
    assert_eq!(failed.error.message, "apps.previous_restored");
    *harness.processor.app_runtime.update_probe.lock().unwrap() = Some(|_| Ok(()));
    let recovered_manual = store
        .find_package_installation(&manual.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered_manual.state, "installed");
    assert_eq!(
        recovered_manual.package_fingerprint,
        parent.package_fingerprint
    );
    assert_eq!(std::fs::read_to_string(&data).unwrap(), "manual document");
    assert!(!data.with_file_name("candidate-only").exists());

    let original_sheets = store
        .list_plugin_components(&manual.id)
        .await
        .unwrap()
        .into_iter()
        .find(|link| link.kind == "skill" && link.member_key == "sheets")
        .unwrap();
    let sheets_id =
        pioneer_protocol::SkillId::new(original_sheets.skill_id.clone().unwrap()).unwrap();

    let old_skill = store
        .find_skill_installation(&sheets_id)
        .await
        .unwrap()
        .unwrap();
    let old_skill_path = std::path::Path::new(&old_skill.install_path);
    let skill_lock = old_skill_path
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("skills-lock.toml");
    let previous_lock = pioneer_skills::read_skills_lock(&skill_lock).unwrap();
    let previous_files = std::fs::read(old_skill_path.join("SKILL.md")).unwrap();

    async fn pause_manual_activation(
        harness: &mut CliRuntimeSecurityHarness,
        rpc: String,
    ) -> tokio::task::JoinHandle<()> {
        let entered = Arc::new(tokio::sync::Notify::new());
        let gateway = harness.processor.clone();
        let client = harness.connection_id;
        let interrupted = tokio::spawn(
            crate::message::packages::PAUSE_APP_ACTIVATION.scope(entered.clone(), async move {
                gateway.process_request_for_connection(client, &rpc).await
            }),
        );
        with_notifications(
            &mut harness.rx,
            tokio::time::timeout(Duration::from_secs(10), entered.notified()),
        )
        .await
        .unwrap();
        interrupted
    }
    let (_, rpc) = prepare_confirmed_manual_update(
        &mut harness,
        &workspace,
        &manual.id,
        recovered_manual.revision,
        releases[1].3.clone(),
    )
    .await;
    let interrupted = pause_manual_activation(&mut harness, rpc).await;
    let pending = store
        .find_package_installation(&manual.id)
        .await
        .unwrap()
        .unwrap();
    let candidate = store
        .find_skill_installation(&sheets_id)
        .await
        .unwrap()
        .unwrap();
    let candidate_files =
        std::fs::read(std::path::Path::new(&candidate.install_path).join("SKILL.md")).unwrap();
    assert_ne!(candidate.fingerprint, old_skill.fingerprint);
    assert_ne!(candidate_files, previous_files);
    assert_eq!(
        pioneer_skills::read_skills_lock(&skill_lock).unwrap(),
        previous_lock
    );
    assert!(!pending.registry_cleanup_pending());
    // Simulate cancellation at COMMIT with a settled rollback. Native
    // writes and the unpublished patch are durable at this point.
    interrupted.abort();
    assert!(interrupted.await.unwrap_err().is_cancelled());

    marketplace_fixture_rpc(
        &mut harness,
        methods::APPS_REMOVE,
        json!({
            "workspace_id":workspace, "app_id":manual.id,
            "expected_revision":pending.revision, "purge_data":false,
        }),
    )
    .await;
    let removed = harness
        .crud_store
        .find_package_installation(&manual.id)
        .await
        .unwrap()
        .unwrap();
    let retained_pending = removed.pending_json.as_deref().unwrap();
    assert_eq!(removed.state, "interrupted");
    assert!(!std::path::Path::new(&removed.package_path).exists());
    assert!(matches!(
        catalog().await.installation,
        AppCatalogInstallation::RetainedManual { .. }
    ));
    assert!(
        store
            .list_plugin_components(&manual.id)
            .await
            .unwrap()
            .contains(&original_sheets)
    );
    let retained_skill = store
        .find_skill_installation(&sheets_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retained_skill.fingerprint, old_skill.fingerprint);
    assert_eq!(retained_skill.install_path, old_skill.install_path);
    assert_eq!(
        std::fs::read(old_skill_path.join("SKILL.md")).unwrap(),
        previous_files,
    );
    assert_eq!(
        pioneer_skills::read_skills_lock(&skill_lock).unwrap(),
        previous_lock
    );
    // Model the old write boundary after filesystem removal and before the
    // state became interrupted.
    let removal = harness
        .crud_store
        .resume_plugin_mutation(
            &workspace,
            &manual.id,
            removed.revision,
            retained_pending,
            retained_pending,
            "removing",
        )
        .await
        .unwrap();
    latest.store(1, Ordering::SeqCst);
    assert_eq!(
        catalog().await.installation,
        AppCatalogInstallation::Unavailable
    );
    let still_removing = Some(AppPreviewTarget {
        app_id: manual.id.clone(),
        expected_revision: removal.revision,
    });
    let refused = install(&mut harness.rx, catalog().await, still_removing)
        .await
        .unwrap_err();
    assert_eq!(refused.error.message, "apps.registry_installation_changed");
    // Resume removal, then use only the catalog target and explicit consent.
    let removal: pioneer_protocol::AppsMutationResponse = serde_json::from_value(marketplace_fixture_rpc(
        &mut harness, methods::APPS_CONTINUE,
        json!({"workspace_id":workspace,"app_id":manual.id,"expected_revision":removal.revision}),
    ).await).unwrap();
    assert_eq!(removal.app.as_ref().unwrap().state, "retained");
    let app = catalog().await;
    let AppCatalogInstallation::RetainedManual {
        target: retained_target,
        version,
        downgrade,
    } = &app.installation
    else {
        panic!("expected retained manual installation");
    };
    assert_eq!(version.as_deref(), Some("1.0.0"));
    assert!(!downgrade);
    let refused = request(&processor, &registry, &connection, methods::APPS_CATALOG_INSTALL,
        json!({"workspace_id":workspace,"slug":app.slug,"release":app.release,"target":retained_target,
               "confirm_component_changes":false}),
    ).await.unwrap_err();
    assert_eq!(refused.error.message, "apps.registry_installation_changed");
    let refused = install(&mut harness.rx, app.clone(), None)
        .await
        .unwrap_err();
    assert_eq!(refused.error.message, "apps.registry_installation_changed");
    assert_eq!(std::fs::read_to_string(&data).unwrap(), "manual document");
    let adopt_target = retained_target.clone();
    let adopted: AppItem = serde_json::from_value(
        install(&mut harness.rx, app, Some(adopt_target))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(adopted.id, manual.id);
    assert_eq!(adopted.version.as_deref(), Some("1.1.0"));
    assert!(
        adopted.components.iter().any(|link| {
            link.member_key == "sheets" && link.skill_id.as_ref() == Some(&sheets_id)
        })
    );
    let adopted_skill = store
        .find_skill_installation(&sheets_id)
        .await
        .unwrap()
        .unwrap();
    let adopted_lock = pioneer_skills::read_skills_lock(&skill_lock).unwrap();
    let adopted_entry = pioneer_skills::find_lock_entry(&adopted_lock, &sheets_id).unwrap();
    assert_eq!(adopted_entry.fingerprint, candidate.fingerprint);
    assert_eq!(adopted_entry.fingerprint, adopted_skill.fingerprint);
    assert_eq!(adopted_entry.install_path, adopted_skill.install_path);
    assert_eq!(
        std::fs::read(std::path::Path::new(&adopted_skill.install_path).join("SKILL.md")).unwrap(),
        candidate_files,
    );
    assert_eq!(std::fs::read_to_string(&data).unwrap(), "manual document");
    assert!(matches!(
        catalog().await.installation,
        AppCatalogInstallation::Installed {
            update_available: false,
            ..
        }
    ));
    marketplace_fixture_rpc(
        &mut harness,
        methods::APPS_REMOVE,
        json!({
            "workspace_id":workspace, "app_id":adopted.id, "expected_revision":adopted.revision,
            "purge_data":true,
        }),
    )
    .await;
    Box::pin(async {
        let manual = install_manual(&mut harness, &workspace, releases[0].3.clone()).await;
        let (_, rpc) = prepare_confirmed_manual_update(
            &mut harness,
            &workspace,
            &manual.id,
            manual.revision,
            releases[1].3.clone(),
        )
        .await;
        let interrupted = pause_manual_activation(&mut harness, rpc).await;
        let pending = store
            .find_package_installation(&manual.id)
            .await
            .unwrap()
            .unwrap();
        let link = store
            .list_plugin_components(&pending.id)
            .await
            .unwrap()
            .into_iter()
            .find(|link| link.kind == "skill" && link.member_key == "sheets")
            .unwrap();
        assert_eq!(link.status, "installed");
        let id = SkillId::new(link.skill_id.unwrap()).unwrap();
        let native = store.find_skill_installation(&id).await.unwrap().unwrap();
        let draft = std::path::Path::new(&pending.package_path)
            .with_file_name("package-retained-native")
            .join(format!(
                "skill-{}.lock.toml",
                hex::encode(Sha256::digest(id.as_str()))
            ));
        interrupted.abort();
        assert!(interrupted.await.unwrap_err().is_cancelled());
        std::fs::remove_file(draft).unwrap();
        let before = pioneer_skills::read_skills_lock(&skill_lock).unwrap();
        assert_ne!(
            pioneer_skills::find_lock_entry(&before, &id)
                .unwrap()
                .fingerprint,
            native.fingerprint
        );
        let resumed: pioneer_protocol::AppsMutationResponse = serde_json::from_value(
            marketplace_fixture_rpc(&mut harness, methods::APPS_CONTINUE, json!({
                "workspace_id":workspace, "app_id":pending.id, "expected_revision":pending.revision,
            })).await,
        ).unwrap();
        let resumed = resumed.app.unwrap();
        assert_eq!(resumed.state, "installed");
        assert_eq!(resumed.version.as_deref(), Some("1.1.0"));
        let repaired = pioneer_skills::read_skills_lock(&skill_lock).unwrap();
        assert_eq!(
            pioneer_skills::find_lock_entry(&repaired, &id)
                .unwrap()
                .fingerprint,
            native.fingerprint
        );
        assert!(repaired.entries.iter().any(|entry| entry.skill_id == id));
        marketplace_fixture_rpc(
            &mut harness,
            methods::APPS_REMOVE,
            json!({
                "workspace_id":workspace, "app_id":resumed.id, "expected_revision":resumed.revision,
                "purge_data":true,
            }),
        )
        .await;
    })
    .await;
    for (interrupted, late) in [(false, false), (true, false), (false, true), (true, true)] {
        let upload = upload_manual(&mut harness, &workspace, releases[0].3.clone()).await;
        let preview: pioneer_protocol::AppsPreviewResponse = serde_json::from_value(
            marketplace_fixture_rpc(
                &mut harness,
                methods::APPS_PREVIEW,
                json!({"workspace_id":workspace,"upload_id":upload}),
            )
            .await,
        )
        .unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let (release, wait_for_release) = std::sync::mpsc::channel();
        if interrupted {
            *secrets.fresh_oauth_storage.lock().unwrap() = Some(FreshOAuthStorageFault::Pause {
                entered: entered.clone(),
                release: wait_for_release,
            });
        } else if late {
            secrets.fail_fresh_mcp_secret.store(true, Ordering::SeqCst);
        } else {
            *secrets.fresh_oauth_storage.lock().unwrap() = Some(FreshOAuthStorageFault::Full);
        }
        let install_id = pioneer_protocol::generate_id(21);
        let rpc = json!({"jsonrpc":"2.0","id":install_id,"method":methods::APPS_INSTALL,
            "params":{"workspace_id":workspace,"upload_id":upload,
                      "expected_fingerprint":preview.fingerprint}})
        .to_string();
        let gateway = harness.processor.clone();
        let client = harness.connection_id;
        let lock_path = skill_lock.clone();
        let work = tokio::spawn(async move {
            let rpc = gateway.process_request_for_connection(client, &rpc);
            if late {
                crate::message::skills::FAIL_APP_SKILL_LOCK_UNINSTALL
                    .scope(lock_path, rpc)
                    .await;
            } else {
                rpc.await;
            }
        });
        if interrupted {
            tokio::time::timeout(Duration::from_secs(10), entered.notified())
                .await
                .unwrap();
            let pending = store.find_plugin_by_upload(&upload).await.unwrap().unwrap();
            assert!(pending.pending_json.is_some());
            assert!(
                store
                    .list_plugin_components(&pending.id)
                    .await
                    .unwrap()
                    .is_empty()
            );
            work.abort();
            assert!(work.await.unwrap_err().is_cancelled());
            release.send(()).unwrap();
            if late {
                secrets.fail_fresh_mcp_secret.store(true, Ordering::SeqCst);
            } else {
                *secrets.fresh_oauth_storage.lock().unwrap() = Some(FreshOAuthStorageFault::Full);
            }
            let id = pioneer_protocol::generate_id(21);
            let rpc = json!({"jsonrpc":"2.0","id":id,"method":methods::APPS_CONTINUE,
                "params":{"workspace_id":workspace,"app_id":pending.id,
                          "expected_revision":pending.revision}})
            .to_string();
            let gateway = harness.processor.clone();
            let lock_path = skill_lock.clone();
            let continued = tokio::spawn(async move {
                let rpc = gateway.process_request_for_connection(client, &rpc);
                if late {
                    crate::message::skills::FAIL_APP_SKILL_LOCK_UNINSTALL
                        .scope(lock_path, rpc)
                        .await;
                } else {
                    rpc.await;
                }
            });
            assert_eq!(
                recv_error_by_id(&mut harness.rx, &id).await.error.message,
                "apps.disk_capacity"
            );
            continued.await.unwrap();
            assert!(!std::path::Path::new(&pending.package_path).exists());
            assert!(!std::path::Path::new(&pending.data_path).exists());
        } else {
            assert_eq!(
                recv_error_by_id(&mut harness.rx, &install_id)
                    .await
                    .error
                    .message,
                "apps.disk_capacity"
            );
            work.await.unwrap();
        }
        if late {
            assert!(!secrets.fail_fresh_mcp_secret.load(Ordering::SeqCst));
            let pending = store.find_plugin_by_upload(&upload).await.unwrap().unwrap();
            let action: serde_json::Value =
                serde_json::from_str(pending.pending_json.as_deref().unwrap()).unwrap();
            assert_eq!(action["kind"], "remove");
            assert_eq!(action["failed_fresh_install"], true);
            assert!(!std::path::Path::new(&pending.package_path).exists());
            assert!(!std::path::Path::new(&pending.data_path).exists());
            let links = store.list_plugin_components(&pending.id).await.unwrap();
            assert!(links.iter().any(|link| link.skill_id.is_some()));
            // The native failure persisted a resumable Remove even though the
            // original request already returned apps.disk_capacity.
            marketplace_fixture_rpc(&mut harness, methods::APPS_CONTINUE, json!({
                "workspace_id":workspace, "app_id":pending.id, "expected_revision":pending.revision,
            })).await;
        }
        assert!(secrets.fresh_oauth_storage.lock().unwrap().is_none());
        assert!(
            store
                .find_plugin_by_upload(&upload)
                .await
                .unwrap()
                .is_none()
        );
        assert!(tool("sheets-settings").await.is_none());
    }
    Box::pin(async {
        let project = fixture.path().join("1.0.0");
        let connected = fixture.path().join("dev-connected");
        std::fs::create_dir_all(connected.join("runtime")).unwrap();
        std::fs::copy(project.join("icon.png"), connected.join("icon.png")).unwrap();
        std::fs::copy(
            project.join("runtime/server.js"),
            connected.join("runtime/server.js"),
        )
        .unwrap();
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(project.join("app.json")).unwrap()).unwrap();
        let fields = manifest.as_object_mut().unwrap();
        for field in ["skills", "mcp"] {
            fields.remove(field);
        }
        manifest["slug"] = json!("dev-connected");
        std::fs::write(connected.join("app.json"), manifest.to_string()).unwrap();

        let (origin, endpoint) = dev_fixture_endpoint(Arc::new(AtomicBool::new(true))).await;
        let other = marketplace_fixture_rpc(
            &mut harness,
            methods::APPS_DEV_ADD,
            json!({
                "workspace_id":workspace,"project":connected,"url":origin,
            }),
        )
        .await;
        let connected_id = other["id"].as_str().unwrap();

        #[cfg(unix)]
        let readonly_members = {
            use std::os::unix::fs::PermissionsExt;

            let source_skill = project.join("skills/sheets");
            let original_mode = std::fs::metadata(&source_skill)
                .unwrap()
                .permissions()
                .mode();
            let set_mode = |path: &std::path::Path, mode| {
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
            };
            let mode = |path: &std::path::Path| {
                std::fs::metadata(path).unwrap().permissions().mode() & 0o777
            };
            set_mode(&source_skill, 0o555);
            let added = marketplace_fixture_rpc(
                &mut harness,
                methods::APPS_DEV_ADD,
                json!({"workspace_id":workspace,"project":project,"url":origin}),
            )
            .await;
            let dev_id = added["id"].as_str().unwrap();
            let parent = store
                .find_package_installation(dev_id)
                .await
                .unwrap()
                .unwrap();
            let links = store.list_plugin_components(dev_id).await.unwrap();
            let skill = links
                .iter()
                .find(|link| link.kind == "skill" && link.member_key == "sheets")
                .unwrap();
            let skill_id = pioneer_protocol::SkillId::new(skill.skill_id.clone().unwrap()).unwrap();
            let previous = store
                .find_skill_installation(&skill_id)
                .await
                .unwrap()
                .unwrap();
            let native = std::path::Path::new(&previous.install_path);
            let backup = native.with_file_name(".retained-app-update");
            assert_eq!(mode(native), 0o555);
            let prior_lock = pioneer_skills::read_skills_lock(&skill_lock).unwrap();
            let saved = std::path::Path::new(&parent.data_path).join("retained.txt");
            std::fs::write(&saved, "Dev data").unwrap();

            let skill_file = source_skill.join("SKILL.md");
            let previous_markdown = std::fs::read_to_string(&skill_file).unwrap();
            std::fs::write(
                &skill_file,
                previous_markdown.replace("Use the Sheets app 1.0.0.", "Changed Dev Skill."),
            )
            .unwrap();
            let mcp_path = project.join("mcp.json");
            let previous_mcp = std::fs::read_to_string(&mcp_path).unwrap();
            std::fs::write(
                &mcp_path,
                previous_mcp.replace("old-second-value", "readonly-dev-refresh"),
            )
            .unwrap();
            *secrets.fail_readonly_dev_refresh.lock().unwrap() = Some(native.to_owned());
            let context = crate::request_context::RequestContext::new(
                &connection,
                None,
                crate::request_context::CanonicalMethod::rpc(methods::APPS_DEV_ADD),
            );
            let capture = || {
                pioneer_apps::PreparedAppSource::capture(
                    &project,
                    pioneer_apps::SOURCE_LIMITS,
                    || false,
                )
                .unwrap()
            };
            let full = with_notifications(
                &mut harness.rx,
                processor.refresh_dev_app(&context, &parent, capture()),
            )
            .await
            .unwrap_err();
            assert_eq!(full.to_string(), "apps.disk_capacity");
            assert!(secrets.fail_readonly_dev_refresh.lock().unwrap().is_none());

            let restored = store
                .find_package_installation(dev_id)
                .await
                .unwrap()
                .unwrap();
            assert!(restored.pending_json.is_none());
            assert_eq!(restored.state, "installed");
            assert_eq!(restored.package_fingerprint, parent.package_fingerprint);
            assert_eq!(
                store
                    .find_skill_installation(&skill_id)
                    .await
                    .unwrap()
                    .unwrap(),
                previous
            );
            assert_eq!(
                pioneer_skills::read_skills_lock(&skill_lock).unwrap(),
                prior_lock
            );
            assert_eq!(
                std::fs::read_to_string(native.join("SKILL.md")).unwrap(),
                previous_markdown
            );
            assert_eq!(std::fs::read_to_string(&saved).unwrap(), "Dev data");
            assert_eq!(mode(native), 0o555);
            assert_eq!(mode(&source_skill), 0o555);
            assert!(!backup.exists());

            // The successful retry must discard the old read-only backup and
            // keep the new native directory's writable mode.
            set_mode(&source_skill, 0o755);
            with_notifications(
                &mut harness.rx,
                processor.refresh_dev_app(&context, &restored, capture()),
            )
            .await
            .unwrap();
            let committed = store
                .find_package_installation(dev_id)
                .await
                .unwrap()
                .unwrap();
            assert!(committed.pending_json.is_none());
            assert_eq!(mode(native), 0o755);
            assert!(!backup.exists());
            assert!(
                std::fs::read_to_string(native.join("SKILL.md"))
                    .unwrap()
                    .contains("Changed Dev Skill")
            );
            marketplace_fixture_rpc(
                &mut harness,
                methods::APPS_DEV_REMOVE,
                json!({"workspace_id":workspace,"app_id":dev_id}),
            )
            .await;

            std::fs::write(&skill_file, previous_markdown).unwrap();
            std::fs::write(&mcp_path, previous_mcp).unwrap();
            set_mode(&source_skill, 0o555);
            let other_skill = project.join("skills/retired-cell");
            let other_mode = std::fs::metadata(&other_skill)
                .unwrap()
                .permissions()
                .mode();
            set_mode(&other_skill, 0o555);
            [(source_skill, original_mode), (other_skill, other_mode)]
        };

        let id = pioneer_protocol::generate_id(21);
        let rpc = json!({
            "jsonrpc":"2.0","id":id,"method":methods::APPS_DEV_ADD,
            "params":{"workspace_id":workspace,"project":project,"url":origin},
        })
        .to_string();
        secrets.fail_fresh_mcp_secret.store(true, Ordering::SeqCst);
        let gateway = harness.processor.clone();
        let client = harness.connection_id;
        let lock_path = skill_lock.clone();
        let work = tokio::spawn(async move {
            crate::message::skills::FAIL_APP_SKILL_LOCK_UNINSTALL
                .scope(
                    lock_path,
                    gateway.process_request_for_connection(client, &rpc),
                )
                .await;
        });
        assert_eq!(
            recv_error_by_id(&mut harness.rx, &id).await.error.message,
            "apps.disk_capacity"
        );
        work.await.unwrap();
        assert!(!secrets.fail_fresh_mcp_secret.load(Ordering::SeqCst));

        let failed = store
            .list_package_installations(&workspace, pioneer_protocol::PackageKind::App)
            .await
            .unwrap()
            .into_iter()
            .find(|app| app.id != connected_id && app.source_upload_id.starts_with("dev:"))
            .unwrap();
        let pending: serde_json::Value =
            serde_json::from_str(failed.pending_json.as_deref().unwrap()).unwrap();
        assert_eq!(pending["kind"], "remove");
        assert_eq!(pending["failed_fresh_install"], true);
        let package = std::path::Path::new(&failed.package_path);
        let app_root = package.parent().unwrap();
        assert!(!package.exists());
        assert!(!std::path::Path::new(&failed.data_path).exists());
        assert!(app_root.join("dev.json").is_file());
        let remaining = store.list_plugin_components(&failed.id).await.unwrap();
        let skill = remaining
            .iter()
            .find(|link| link.skill_id.is_some())
            .unwrap();
        let skill = store
            .find_skill_installation(
                &pioneer_protocol::SkillId::new(skill.skill_id.clone().unwrap()).unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(!std::path::Path::new(&skill.install_path).exists());

        let connections: Vec<pioneer_protocol::AppDevConnection> = serde_json::from_value(
            marketplace_fixture_rpc(
                &mut harness,
                methods::APPS_DEV_LIST,
                json!({
                    "workspace_id":workspace,
                }),
            )
            .await,
        )
        .unwrap();
        assert!(
            connections
                .iter()
                .any(|item| item.id == connected_id && item.state == "connected")
        );
        assert!(connections.iter().any(|item| item.id == failed.id));

        // The metadata unlink may have committed even when the parent DELETE
        // was cancelled. A boot sweep can leave the same Remove interrupted.
        std::fs::remove_file(app_root.join("dev.json")).unwrap();
        store.interrupt_unfinished_plugins().await.unwrap();
        let failed = store
            .find_package_installation(&failed.id)
            .await
            .unwrap()
            .unwrap();
        let connections: Vec<pioneer_protocol::AppDevConnection> = serde_json::from_value(
            marketplace_fixture_rpc(
                &mut harness,
                methods::APPS_DEV_LIST,
                json!({"workspace_id":workspace}),
            )
            .await,
        )
        .unwrap();
        assert_eq!(connections.len(), 1);
        assert_eq!(connections[0].id, connected_id);

        let removed: pioneer_protocol::AppsMutationResponse = serde_json::from_value(
            marketplace_fixture_rpc(
                &mut harness,
                methods::APPS_CONTINUE,
                json!({
                    "workspace_id":workspace,"app_id":failed.id,"expected_revision":failed.revision,
                }),
            )
            .await,
        )
        .unwrap();
        assert!(removed.removed);
        assert!(
            store
                .find_package_installation(&failed.id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(!app_root.exists());
        assert!(
            store
                .find_skill_installation(&skill.skill_id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(project.join("app.json").is_file());
        #[cfg(unix)]
        for (path, original_mode) in readonly_members {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o555
            );
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(original_mode)).unwrap();
        }
        let connections: Vec<pioneer_protocol::AppDevConnection> = serde_json::from_value(
            marketplace_fixture_rpc(
                &mut harness,
                methods::APPS_DEV_LIST,
                json!({
                    "workspace_id":workspace,
                }),
            )
            .await,
        )
        .unwrap();
        assert_eq!(connections.len(), 1);
        assert_eq!(connections[0].id, connected_id);
        marketplace_fixture_rpc(
            &mut harness,
            methods::APPS_DEV_REMOVE,
            json!({
                "workspace_id":workspace,"app_id":connected_id,
            }),
        )
        .await;
        endpoint.abort();
    })
    .await;
    let mut active_manual = install_manual(&mut harness, &workspace, releases[0].3.clone()).await;
    let parent = harness
        .crud_store
        .find_package_installation(&active_manual.id)
        .await
        .unwrap()
        .unwrap();
    let data = std::path::Path::new(&parent.data_path).join("active-manual.txt");
    std::fs::write(&data, "another document").unwrap();
    marketplace_fixture_rpc(
        &mut harness,
        methods::MCP_UNINSTALL,
        json!({"workspace_id":workspace,"scope_kind":"workspace","name":"sheets-obsolete"}),
    )
    .await;
    assert!(tool("sheets-obsolete").await.is_none());
    let removed = store
        .find_package_installation(&active_manual.id)
        .await
        .unwrap()
        .unwrap();
    let removed_link = store
        .list_plugin_components(&active_manual.id)
        .await
        .unwrap()
        .into_iter()
        .find(|link| link.member_key == "sheets-obsolete")
        .unwrap();
    assert_eq!(removed_link.status, "removed_by_user");
    assert!(removed_link.mcp_installation_id.is_none());
    *secrets.fresh_oauth_storage.lock().unwrap() = Some(FreshOAuthStorageFault::Full);
    let id = pioneer_protocol::generate_id(21);
    let rpc = json!({"jsonrpc":"2.0","id":id,"method":methods::APPS_RETRY,
        "params":{"workspace_id":workspace,"app_id":active_manual.id,
                  "expected_revision":removed.revision,
                  "restore_removed":true,
                  "components":[{"kind":"mcp","member_key":"sheets-obsolete"}]}})
    .to_string();
    let gateway = harness.processor.clone();
    let client = harness.connection_id;
    let retry = tokio::spawn(async move {
        gateway.process_request_for_connection(client, &rpc).await;
    });
    let failure = recv_error_by_id(&mut harness.rx, &id).await;
    retry.await.unwrap();
    assert_eq!(failure.error.message, "apps.disk_capacity");
    assert!(secrets.fresh_oauth_storage.lock().unwrap().is_none());
    assert!(tool("sheets-obsolete").await.is_none());
    let interrupted = store
        .find_package_installation(&active_manual.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(interrupted.state, "interrupted");
    assert_eq!(interrupted.package_fingerprint, removed.package_fingerprint);
    assert_eq!(std::fs::read_to_string(&data).unwrap(), "another document");
    let resumed: pioneer_protocol::AppsMutationResponse = serde_json::from_value(
        marketplace_fixture_rpc(
            &mut harness,
            methods::APPS_CONTINUE,
            json!({"workspace_id":workspace,"app_id":active_manual.id,
                   "expected_revision":interrupted.revision}),
        )
        .await,
    )
    .unwrap();
    active_manual = resumed.app.unwrap();
    assert_eq!(active_manual.state, "installed");
    assert!(tool("sheets-obsolete").await.is_some());

    let sheets_id = store
        .list_plugin_components(&active_manual.id)
        .await
        .unwrap()
        .into_iter()
        .find(|link| link.kind == "skill" && link.member_key == "sheets")
        .and_then(|link| link.skill_id)
        .map(|id| pioneer_protocol::SkillId::new(id).unwrap())
        .unwrap();
    let sheets_before = store
        .find_skill_installation(&sheets_id)
        .await
        .unwrap()
        .unwrap();
    let sheets_path = std::path::Path::new(&sheets_before.install_path);
    let skill_file = sheets_path.join("SKILL.md");
    let skill_bytes = std::fs::read(&skill_file).unwrap();
    let skill_lock = sheets_path
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("skills-lock.toml");
    let previous_lock = pioneer_skills::read_skills_lock(&skill_lock).unwrap();
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt as _;
    #[cfg(unix)]
    let old_inode = std::fs::metadata(&skill_file).unwrap().ino();
    let installed_mcp_ids = store
        .list_mcp_server_installations("workspace", &workspace)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|row| row.id)
        .collect();
    let old_mcp_row = tool("sheets-http").await.unwrap();
    let old_mcp = crate::mcp_service::installation_from_record(&old_mcp_row).unwrap();
    let old_id = old_mcp_row.id.as_deref().unwrap();
    let pioneer_mcp::McpTransportConfig::StreamableHttp { url, .. } = &old_mcp.transport else {
        panic!("fixture requires a saved HTTP grant");
    };
    let grant: pioneer_mcp_oauth::AuthorizationRecord = serde_json::from_value(json!({
        "identity": hex::encode(Sha256::digest(serde_json::to_vec(&(
            url.as_str(), &old_mcp.auth, None::<&str>, old_mcp.explicit_authorization_overrides_oauth(),
        )).unwrap())),
        "resource": url,
        "issuer": "https://issuer.invalid",
        "registration": {
            "client_id": "sheets-fixture",
            "redirect_uri": "http://127.0.0.1:37643/oauth/mcp/callback",
            "scopes": ["read"],
        },
        "credentials": {"client_id":"sheets-fixture","token_response":{
            "access_token":"saved-grant-fixture","token_type":"Bearer","expires_in":4102444800_u64
        },"granted_scopes":["read"],"token_received_at":42,"issuer":"https://issuer.invalid"}
    })).unwrap();
    let oauth = processor.gateway_secrets.mcp_oauth_persistence();
    oauth.write(old_id, grant.clone()).await.unwrap();
    *secrets.fail_promotion_fence.lock().unwrap() =
        Some(SecretId::mcp_oauth(&format!("{old_id}::app-promotion")).unwrap());
    let refused = confirmed_manual_update_error(
        &mut harness,
        &workspace,
        &active_manual.id,
        active_manual.revision,
        releases[1].3.clone(),
    )
    .await;
    assert_eq!(refused.error.message, "apps.disk_capacity");
    assert!(secrets.fail_promotion_fence.lock().unwrap().is_none());
    let recovered_oauth = assert_version_opens(&mut harness, &active_manual.id, address).await;
    assert_eq!(recovered_oauth.app_manifest_json, parent.app_manifest_json);
    assert_eq!(tool("sheets-http").await.unwrap(), old_mcp_row);
    assert_eq!(
        serde_json::to_value(oauth.read(old_id).await.unwrap().unwrap()).unwrap(),
        serde_json::to_value(&grant).unwrap(),
    );

    *secrets.fail_new_oauth_after_skill.lock().unwrap() =
        Some((sheets_path.to_owned(), installed_mcp_ids));
    let full = confirmed_manual_update_error(
        &mut harness,
        &workspace,
        &active_manual.id,
        recovered_oauth.revision,
        releases[1].3.clone(),
    )
    .await;
    assert_eq!(full.error.message, "apps.disk_capacity");
    assert!(secrets.fail_new_oauth_after_skill.lock().unwrap().is_none());
    assert!(tool("zz-sheets-new-stdio").await.is_none());
    assert_eq!(
        store
            .find_skill_installation(&sheets_id)
            .await
            .unwrap()
            .unwrap(),
        sheets_before
    );
    assert_eq!(std::fs::read(&skill_file).unwrap(), skill_bytes);
    #[cfg(unix)]
    assert_eq!(std::fs::metadata(&skill_file).unwrap().ino(), old_inode);
    assert_eq!(
        pioneer_skills::read_skills_lock(&skill_lock).unwrap(),
        previous_lock
    );
    let rolled_back_manual = assert_version_opens(&mut harness, &active_manual.id, address).await;
    assert_eq!(
        rolled_back_manual.app_manifest_json,
        parent.app_manifest_json
    );
    assert_eq!(rolled_back_manual.app_registry_origin_json, None);
    assert!(rolled_back_manual.pending_json.is_none());

    assert_eq!(
        serde_json::to_value(oauth.read(old_id).await.unwrap().unwrap()).unwrap(),
        serde_json::to_value(&grant).unwrap(),
    );
    oauth.delete(old_id).await.unwrap();

    let transitioned: AppItem = serde_json::from_value(
        install(
            &mut harness.rx,
            catalog().await,
            Some(AppPreviewTarget {
                app_id: active_manual.id.clone(),
                expected_revision: rolled_back_manual.revision,
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(transitioned.id, active_manual.id);
    assert_eq!(transitioned.version.as_deref(), Some("1.1.0"));
    assert!(!sheets_path.with_file_name(".retained-app-update").exists());
    assert_eq!(std::fs::read_to_string(data).unwrap(), "another document");
    latest.store(5, Ordering::SeqCst);
    let at_limit: AppItem = serde_json::from_value(
        install(&mut harness.rx, catalog().await, target(&transitioned))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(at_limit.status, "installed");
    assert_eq!(at_limit.components.len(), 256);
    let retiring = tool("sheets-limit-0").await.unwrap();
    latest.store(6, Ordering::SeqCst);
    let replaced: AppItem = serde_json::from_value(
        install(&mut harness.rx, catalog().await, target(&at_limit))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(replaced.status, "installed");
    assert_eq!(replaced.version.as_deref(), Some("1.6.0"));
    assert_eq!(replaced.components.len(), 256);
    assert!(
        replaced
            .components
            .iter()
            .any(|link| link.member_key == "sheets-limit-added")
    );
    assert!(tool("sheets-limit-0").await.is_none());
    let reclaimed: pioneer_protocol::McpInstallResponse = serde_json::from_value(
        marketplace_fixture_rpc(
            &mut harness,
            methods::MCP_INSTALL,
            json!({"workspace_id":workspace,
                "config_json":json!({"mcpServers":{
                    "sheets-limit-0":{"command":"disabled-independent","disabled":true}
                }}).to_string()
            }),
        )
        .await,
    )
    .unwrap();
    assert_eq!(
        reclaimed.servers[0].status,
        pioneer_protocol::McpInstallResultStatus::Installed
    );
    assert_ne!(tool("sheets-limit-0").await.unwrap().id, retiring.id);
    server.abort();
}
