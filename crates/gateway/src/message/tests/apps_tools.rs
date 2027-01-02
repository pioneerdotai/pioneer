//! Exercise the shared native handler and frozen CLI bindings against the
//! same authorized execution. No provider process or managed App VM is needed.
use super::cli_task_tools::invoke_task as invoke_cli;
use super::*;
use crate::message::apps::tools::SKILL_ID;
use pioneer_agent::TurnToolProvider;
use pioneer_protocol::{PackageKind, SkillId, TurnCapability, TurnCapabilityKind};

fn assert_cli_matches(mut cli: JsonValue, native: &JsonValue) {
    let fields = cli.as_object_mut().unwrap();
    assert_eq!(fields.remove("truncated"), Some(json!(false)));
    assert_eq!(
        fields.remove("partial_output").unwrap()["is_partial"],
        false
    );
    assert!(fields.remove("tool_outcome").is_some());
    assert_eq!(&cli, native);
}

fn apps_selection() -> TurnCapability {
    let skill_id = SkillId::new(SKILL_ID).unwrap();
    TurnCapability {
        id: pioneer_protocol::skill_capability_key(&skill_id),
        kind: TurnCapabilityKind::Skill {
            skill_id,
            pack_id: None,
        },
        label: Some("Apps".into()),
    }
}

#[test]
fn selected_apps_reads_share_inventory_scope_and_revocation_codex() {
    run_standard_stack_message_test("Apps skill reads (Codex)", async {
        Box::pin(exercise_cli(CLIAgentRuntimeKind::Codex)).await;
    });
}

#[test]
fn selected_apps_reads_share_inventory_scope_and_revocation_claude() {
    run_standard_stack_message_test("Apps skill reads (Claude)", async {
        Box::pin(exercise_cli(CLIAgentRuntimeKind::Claude)).await;
    });
}

#[test]
fn selected_apps_reads_share_inventory_scope_and_revocation_opencode() {
    run_standard_stack_message_test("Apps skill reads (OpenCode)", async {
        Box::pin(exercise_cli(CLIAgentRuntimeKind::OpenCode)).await;
    });
}

#[test]
fn selected_apps_reads_share_inventory_scope_and_revocation_acp() {
    run_standard_stack_message_test("Apps skill reads (Acp)", async {
        Box::pin(exercise_cli(CLIAgentRuntimeKind::Acp)).await;
    });
}

// The binding becomes "running" before context publication and MCP activation.
// A real facade cannot issue a call until the runtime has received this grant.
async fn wait_for_apps_activation(harness: &CliRuntimeSkillPreflightHarness, turn: &str) {
    let prompt = timeout(Duration::from_secs(30), async {
        loop {
            if let Some(prompt) = harness.cli_session.mcp_activations.lock().await.get(turn) {
                return prompt.clone();
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("MCP was not activated for {turn}"));
    let binding = harness
        .crud_store
        .get_cli_runtime_turn_binding(turn)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(binding.status, "running");
    assert!(binding.mcp.is_some());
    assert_eq!(prompt.0, binding.native_thread_id);
    assert_eq!(Some(prompt.1), binding.native_turn_id);
}

async fn exercise_cli(kind: CLIAgentRuntimeKind) {
    let mut harness = setup_cli_runtime_skill_preflight_harness(kind, false).await;
    *harness.cli_session.projected_mcp_store.lock().await = Some(harness.crud_store.clone());
    let thread = "apps_tools_thread";
    let turn = "apps_tools_turn";
    seed_cli_runtime_skill_preflight_thread(&harness, thread).await;
    let processor = Arc::new(harness.processor.clone());
    processor.bind_agent_tool_bridges().await;
    let runtime = processor
        .skills_runtime_context(&harness.workspace_id)
        .unwrap();
    let catalog = processor
        .load_skills_catalog(&harness.workspace_id, &runtime)
        .await
        .unwrap();
    let definition = catalog
        .skills
        .iter()
        .find(|skill| skill.identity.skill_id.as_str() == SKILL_ID)
        .unwrap();
    assert!(definition.host_explicit_only);
    assert_eq!(
        definition.identity.version_hint.as_deref(),
        Some(crate::message::apps::tools::SKILL_VERSION)
    );
    let implicit_id = generate_test_request_id("apps", "implicit");
    let implicit = json!({"jsonrpc":"2.0","id":implicit_id,"method":"skills/policy/set","params":{
        "workspace_id":harness.workspace_id,"skill_id":SKILL_ID,"allow_implicit_invocation":true
    }});
    processor
        .process_request_for_connection(harness.connection_id, &implicit.to_string())
        .await;
    let _ = recv_error_by_id(&mut harness.rx, &implicit_id).await;
    let capability = apps_selection();
    let request = cli_runtime_turn_start_request_with_capabilities(
        &generate_test_request_id("apps", "selected"),
        thread,
        turn,
        &harness.runtime_id,
        kind,
        vec![json!(capability)],
    );
    processor
        .process_request_for_connection(harness.connection_id, &request)
        .await;
    wait_for_recorded_cli_runtime_turn_start(&harness.cli_session).await;
    wait_for_apps_activation(&harness, turn).await;
    let runtime_config = processor
        .load_cli_runtime_instances()
        .unwrap()
        .into_iter()
        .find(|instance| instance.id == harness.runtime_id)
        .unwrap();
    let exported =
        crate::cli_runtime::skills::cli_runtime_native_skills_root(&runtime_config, kind)
            .unwrap()
            .join("pioneer-system-apps");
    assert!(exported.join("SKILL.md").is_file());
    assert_eq!(
        std::fs::read_to_string(exported.join("references/v1/guides/manifest.md")).unwrap(),
        crate::system_skills::apps_reference_pages()
            .find(|(name, _)| *name == "manifest")
            .unwrap()
            .1
    );
    let context = pioneer_agent::TurnToolContext {
        workspace_id: harness.workspace_id.clone(),
        thread_id: thread.into(),
        turn_id: turn.into(),
    };
    let provider = crate::message::artifact_tools::GatewayArtifactToolProvider::new(
        Arc::downgrade(&processor),
    );
    let ordinary = provider
        .materialize_turn_tools(context.clone(), &[])
        .await
        .unwrap();
    assert!(
        !ordinary
            .bundles
            .iter()
            .flat_map(|b| &b.specs)
            .any(|s| pioneer_tools::APPS_DOMAIN_TOOL_NAMES.contains(&s.spec.name.as_str()))
    );
    let skills = processor
        .revalidated_turn_skill_bindings(thread, turn)
        .await
        .unwrap();
    assert!(crate::message::apps::tools::selected(&skills));
    let tools = provider
        .materialize_turn_tools(context.clone(), &skills)
        .await
        .unwrap();
    let bindings = harness
        .crud_store
        .list_turn_mcp_bindings(turn)
        .await
        .unwrap();
    for name in pioneer_tools::APPS_DOMAIN_TOOL_NAMES {
        assert!(
            tools
                .bundles
                .iter()
                .flat_map(|b| &b.specs)
                .any(|s| s.spec.name == *name)
        );
        assert!(
            bindings
                .iter()
                .any(|b| b.raw_tool_name == *name && b.server_name == "pioneer_apps")
        );
    }
    for name in ["apps_list", "apps_capabilities"] {
        let native = thread_launch_choices::call(&tools, name, name, json!({})).await;
        let cli = invoke_cli(&processor, turn, name, name, json!({}))
            .await
            .unwrap();
        assert!(!cli.is_error);
        assert_cli_matches(cli.structured_content.unwrap(), &native);
        if name == "apps_list" {
            assert_eq!(native["apps"], json!([]));
        } else {
            assert_eq!(
                native["operations"],
                json!(pioneer_tools::APPS_DOMAIN_TOOL_NAMES)
            );
            assert_eq!(
                native["package_limits"]["archive_bytes"],
                pioneer_apps::MAX_UPLOAD_ARCHIVE_BYTES
            );
        }
    }
    Box::pin(exercise_projects(&processor, turn, &tools)).await;
    let pending = Box::pin(exercise_delivery(
        &processor,
        turn,
        &tools,
        harness._temp.path(),
    ))
    .await;
    // A different thread can discover the unreleased project without the
    // first transcript. Even an identical open key must allocate its own copy.
    let next_thread = "apps_other_thread";
    let next_turn = "apps_other_turn";
    seed_cli_runtime_skill_preflight_thread(&harness, next_thread).await;
    // The first turn stays live while the second thread uses its own MCP
    // projection. The recording runtime otherwise reuses native_turn_default.
    harness
        .cli_session
        .set_next_native_turn_id("apps_other_native_turn")
        .await;
    let next_id = generate_test_request_id("apps", "other");
    let next_request = cli_runtime_turn_start_request_with_capabilities(
        &next_id,
        next_thread,
        next_turn,
        &harness.runtime_id,
        kind,
        vec![json!(apps_selection())],
    );
    processor
        .process_request_for_connection(harness.connection_id, &next_request)
        .await;
    let _ = recv_response_by_id(&mut harness.rx, &next_id).await;
    wait_for_apps_activation(&harness, next_turn).await;
    let next_skills = processor
        .revalidated_turn_skill_bindings(next_thread, next_turn)
        .await
        .expect("the second thread must retain its own skill projection");
    assert!(crate::message::apps::tools::selected(&next_skills));
    let list = invoke_cli(
        &processor,
        next_turn,
        "find-project",
        "apps_projects_list",
        json!({}),
    )
    .await
    .unwrap()
    .structured_content
    .unwrap();
    let project = &list["projects"][0];
    assert_eq!(project["name"], "Contacts");
    let another = invoke_cli(
        &processor,
        next_turn,
        "another-copy",
        "apps_project_open",
        json!({"project_id":project["project_id"],"request_id":"first"}),
    )
    .await
    .unwrap()
    .structured_content
    .unwrap();
    assert_eq!(another["generation"], 0);
    assert_eq!(another["base_revision_id"], project["head_revision_id"]);
    let file = invoke_cli(
        &processor,
        next_turn,
        "another-read",
        "apps_project_read",
        json!({"project_id":project["project_id"],"copy_id":another["copy_id"],"path":"main"}),
    )
    .await
    .unwrap()
    .structured_content
    .unwrap();
    assert_eq!(file["text"], "two");
    let guide = invoke_cli(
        &processor,
        turn,
        "guide",
        "apps_capabilities",
        json!({"topic":"manifest"}),
    )
    .await
    .unwrap()
    .structured_content
    .unwrap();
    assert!(
        guide["guide"]["markdown"]
            .as_str()
            .unwrap()
            .contains("app.json")
    );
    assert_eq!(guide["gateway_version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(guide["resources"]["postgres"]["state"], "not_configured");
    assert_eq!(guide["resources"]["kividb"]["state"], "not_configured");
    Box::pin(exercise_install(
        &processor,
        &tools,
        harness._temp.path(),
        next_turn,
        project,
    ))
    .await;
    let root = harness._temp.path().join("app-tools-inventory");
    let (app, child, _) = plugin_c2_tests::seed_owned_c2_package(
        &harness.crud_store,
        &harness.workspace_id,
        &root.join("app"),
        PackageKind::App,
    )
    .await;
    let (plugin, _, _) = plugin_c2_tests::seed_owned_c2_package(
        &harness.crud_store,
        &harness.workspace_id,
        &root.join("plugin"),
        PackageKind::Plugin,
    )
    .await;
    let list = thread_launch_choices::call(&tools, "apps_list", "installed", json!({})).await;
    assert_eq!(list["apps"].as_array().unwrap().len(), 2);
    let seeded = list["apps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == app)
        .unwrap();
    assert_eq!(seeded["id"], app);
    assert_eq!(seeded["description"], "App regression");
    assert_eq!(seeded["version"], "1.0.0");
    assert_eq!(seeded["components"].as_array().unwrap().len(), 1);
    assert_eq!(seeded["components"][0]["kind"], "skill");
    for name in ["apps_get", "apps_runtime_info"] {
        let args = json!({"app_id":app});
        let native = thread_launch_choices::call(&tools, name, name, args.clone()).await;
        let cli = invoke_cli(&processor, turn, name, name, args)
            .await
            .unwrap();
        assert!(!cli.is_error);
        assert_cli_matches(cli.structured_content.unwrap(), &native);
        assert!(native.get("logs").is_none());
        if name == "apps_get" {
            assert_eq!(native["origin"], "package");
            assert!(native.get("release").is_none());
            let history = thread_launch_choices::call(
                &tools,
                "apps_releases_list",
                "no-provenance",
                json!({"app_id":app}),
            )
            .await;
            assert_eq!(history["releases"], json!([]));
            assert!(native["metadata"].is_object());
            assert_eq!(native["components"], seeded["components"]);
            assert_eq!(native["description"], seeded["description"]);
            assert_eq!(native["components"][0]["skill_id"], json!(child));
            assert!(native.get("resource_usage").is_none());
        }
        assert!(
            !native
                .to_string()
                .contains(&root.to_string_lossy().to_string())
        );
        assert!(
            thread_launch_choices::invoke_with_mutation(
                &tools,
                name,
                "wrong-kind",
                json!({"app_id":plugin}),
                None
            )
            .await
            .is_err()
        );
    }
    let member = authenticated_test_member_collaborator();
    assert!(
        processor
            .package_details_for(&member, "another-workspace", PackageKind::App, &app, false)
            .await
            .is_err()
    );
    // An unavailable package skill must not leak its ID or member key in a member read.
    let gate = harness
        .crud_store
        .begin_plugin_mutation(
            &harness.workspace_id,
            &app,
            1,
            "updating",
            true,
            r#"{"kind":"native","action":"policy","native_committed":false}"#,
        )
        .await
        .unwrap();
    let disabled = pioneer_crud::WorkspaceSkillPolicyRecord {
        id: "c2-policy-app".into(),
        workspace_id: harness.workspace_id.clone(),
        skill_id: child.clone(),
        enabled: Some(false),
        allow_implicit_invocation: Some(false),
    };
    harness
        .crud_store
        .upsert_workspace_skill_policy_with_plugin_change(
            &disabled,
            Some(&pioneer_crud::PluginNativeWrite {
                kind: PackageKind::App,
                plugin_id: app.clone(),
                expected_revision: gate.revision,
                member_key: "bundled-app".into(),
                child_id: child.to_string(),
                override_fields_json: r#"["enabled"]"#.into(),
                pending_after: r#"{"kind":"native","action":"policy","native_committed":true}"#
                    .into(),
            }),
            2,
        )
        .await
        .unwrap();
    harness
        .crud_store
        .finish_plugin_mutation(&app, gate.revision, "installed", None)
        .await
        .unwrap();
    let (member_item, _) = processor
        .package_details_for(&member, &harness.workspace_id, PackageKind::App, &app, true)
        .await
        .unwrap();
    assert!(member_item.components.is_empty());
    assert!(member_item.resource_usage.is_none());
    let disclosed = json!(member_item).to_string();
    assert!(!disclosed.contains(child.as_str()) && !disclosed.contains("bundled-app"));
    // A connection may switch its UI scope. It cannot retarget an already
    // authorized execution to observe an installation in the new workspace.
    let other = processor
        .workspace_manager
        .create_workspace("apps_peer", Some("Apps peer"))
        .await
        .unwrap()
        .id;
    processor
        .session_manager
        .set_connection_workspace(harness.connection_id, Some(other.clone()))
        .await;
    let mut foreign = context;
    foreign.workspace_id = other.clone();
    assert!(processor.apps_tools(foreign).await.is_none());
    let spoofed = invoke_cli(
        &processor,
        turn,
        "spoof",
        "apps_list",
        json!({"workspace_id":other}),
    )
    .await;
    assert!(spoofed.is_err() || spoofed.unwrap().is_error);
    processor
        .session_manager
        .set_connection_workspace(harness.connection_id, Some(harness.workspace_id.clone()))
        .await;
    let current = thread_launch_choices::call(&tools, "apps_list", "after-switch", json!({})).await;
    assert!(
        current["apps"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["id"] == app)
    );

    let id = generate_test_request_id("apps", "revoke");
    let update = json!({"jsonrpc":"2.0","id":id,"method":"skills/policy/set","params":{
        "workspace_id":harness.workspace_id,"skill_id":SKILL_ID,"enabled":false,"allow_implicit_invocation":false
    }});
    processor
        .process_request_for_connection(harness.connection_id, &update.to_string())
        .await;
    let response = recv_response_by_id(&mut harness.rx, &id).await;
    assert_eq!(response.result["policy"]["enabled"], false);
    assert!(
        processor
            .receive_app_package_chunk(&pending, &"a".repeat(64), 0, axum::body::Body::from("x"))
            .await
            .is_err()
    );
    assert!(
        thread_launch_choices::invoke_with_mutation(
            &tools,
            "apps_package_get",
            "revoked-upload",
            json!({"package_id":pending}),
            None
        )
        .await
        .is_err()
    );
    assert!(
        thread_launch_choices::invoke_with_mutation(
            &tools,
            "apps_list",
            "revoked",
            json!({}),
            None
        )
        .await
        .is_err()
    );
    let denied_update = json!({"app_id":app, "package_id":pending, "expected_revision":1, "expected_fingerprint":"unused"});
    assert!(
        thread_launch_choices::invoke_with_mutation(
            &tools,
            "apps_update",
            "update-revoked",
            denied_update.clone(),
            None
        )
        .await
        .is_err()
    );
    let blocked_update = invoke_cli(
        &processor,
        turn,
        "update-revoked",
        "apps_update",
        denied_update,
    )
    .await;
    assert!(blocked_update.is_err() || blocked_update.unwrap().is_error);
    let blocked = invoke_cli(
        &processor,
        turn,
        "projects-revoked",
        "apps_project_create",
        json!({"request_id":"blocked","name":"blocked"}),
    )
    .await;
    assert!(blocked.is_err() || blocked.unwrap().is_error);
    let denied = invoke_cli(&processor, turn, "revoked", "apps_list", json!({})).await;
    assert!(denied.is_err() || denied.unwrap().is_error);
}

// Exercise thread/start and turn/start through the ordinary Gateway pump.
// Only the authenticated principal and the provider responses are fixtures.
#[test]
fn selected_apps_in_a_user_thread_over_websocket() {
    exercise_apps_websocket(ThreadOriginKind::User);
}

#[test]
fn selected_apps_in_a_collaborative_thread_over_websocket() {
    exercise_apps_websocket(ThreadOriginKind::Collaborative);
}

fn exercise_apps_websocket(origin: ThreadOriginKind) {
    run_standard_stack_message_test("Apps WebSocket thread", async move {
        use axum::{Router, extract::ws::WebSocketUpgrade, routing::get};
        use futures_util::{SinkExt, StreamExt};
        use pioneer_protocol::TaskDeliveryStatus;
        use tokio_tungstenite::{connect_async, tungstenite::Message as Frame};

        let harness =
            setup_cli_runtime_skill_preflight_harness(CLIAgentRuntimeKind::Codex, false).await;
        let store = &harness.crud_store;
        let identity = crate::identity::bootstrap_identity(&store.database_connection())
            .await
            .unwrap()
            .snapshot;
        let auth = Arc::new(
            crate::auth::GatewayAuthService::new(
                store.database_connection(),
                pioneer_config::GatewayAuthConfig::default(),
                Arc::new(identity),
                &crate::secrets::AuthKeyMaterial::from_test_bytes(vec![8; 64]),
                &crate::secrets::AuthKeyMaterial::from_test_bytes(vec![9; 64]),
            )
            .unwrap(),
        );
        let processor = Arc::new(harness.processor.with_auth_service(auth.clone()));
        processor.bind_agent_tool_bridges().await;
        processor.bind_context_compaction().await;
        let (app, _, _) = plugin_c2_tests::seed_owned_c2_package(
            store,
            &harness.workspace_id,
            &harness._temp.path().join("ws-app"),
            PackageKind::App,
        )
        .await;
        let rounds = [
            (
                "read_skill",
                json!({"skill_id":format!("skill:{SKILL_ID}")}),
            ),
            ("apps_capabilities", json!({"topic":"manifest"})),
            ("apps_list", json!({})),
            ("apps_get", json!({"app_id":app})),
            ("apps_runtime_info", json!({"app_id":app})),
        ]
        .into_iter()
        .map(|(name, args)| {
            vec![ProviderToolCall {
                id: format!("call_{name}"),
                name: name.into(),
                arguments: args.to_string(),
            }]
        })
        .collect();
        let model = Arc::new(
            SequencedToolProvider::new(vec![], "Apps discovery completed")
                .with_tool_call_rounds(rounds),
        );
        processor
            .provider_registry
            .insert("openai", model.clone())
            .unwrap();
        // A final answer can be deferred behind earlier tool events. Run the
        // Gateway worker that resumes projection, finalization and live delivery.
        let projection = tokio::spawn(MessageProcessor::run_projection_delivery_resilience_worker(
            Arc::downgrade(&processor),
        ));
        // Collaborative messages finish at admission. The lifecycle worker
        // delivers the detached Task's answer back to the originating thread.
        let detached = origin == ThreadOriginKind::Collaborative;
        let lifecycle = detached.then(|| {
            tokio::spawn(MessageProcessor::run_task_lifecycle_resilience_worker(
                Arc::downgrade(&processor),
            ))
        });
        let (stop, stop_rx) = tokio::sync::watch::channel(false);
        let router = Router::new().route(
            "/ws",
            get(move |upgrade: WebSocketUpgrade| {
                let processor = processor.clone();
                let auth = auth.clone();
                let stop_rx = stop_rx.clone();
                async move {
                    upgrade.on_upgrade(move |socket| async move {
                        let mut principal = (*authenticated_test_superuser()).clone();
                        principal.access_expires_at_unix = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap()
                            .as_secs()
                            + 3600;
                        crate::transport::run_normal_connection(
                            socket,
                            crate::isolated_test_app_config().unwrap(),
                            Arc::new(principal),
                            auth,
                            processor.clone(),
                            processor.session_manager.clone(),
                            stop_rx,
                        )
                        .await
                        .unwrap();
                    })
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let (mut client, _) = connect_async(format!("ws://{address}/ws")).await.unwrap();
        let thread = "appsUserThread0000001";
        let turn = "appsUserTurn000000001";
        // Each completed item advances the ordered live queue. An unrelated
        // invalidation or a replay must not keep a stalled turn alive.
        let idle = Duration::from_secs(45);
        let limit = tokio::time::Instant::now() + Duration::from_secs(180);
        let mut completed = std::collections::HashSet::new();
        let mut live_answer: Option<(String, String)> = None;
        let mut timeline = None;
        let mut terminal = false;
        let mut last_event = String::new();
        let mut phase = "connect";
        let result = tokio::time::timeout_at(limit, async {
            for (method, params) in [
                ("workspace/select", json!({"workspace_id":harness.workspace_id,"make_current":true})),
                ("thread/start",json!({
                    "thread_id":thread,"workspace_id":harness.workspace_id,
                    "name":"Apps discovery","model":"o4-mini","model_provider":"openai",
                    "sandbox":SandboxMode::FullAccess,"mode":"Agent","origin_kind":origin,
                    "sidebar_visibility":"visible","visibility":"workspace"
                })),
                ("turn/start",json!({
                    "thread_id":thread,"turn_id":turn,
                    "model":"o4-mini","model_provider":"openai","mode":"Agent",
                    "permission_profile":{"mode":"full_access"},
                    "input":[{"type":"text","text":"Inspect the Gateway and my installed Apps."}],
                    "capabilities":[apps_selection()]
                })),
                // Refresh only after both the terminal event and the live answer.
                ("thread/timeline/page", json!({"threadId":thread,"anchor":{"kind":"newest"},"limit":10})),
            ] {
                phase = method;
                let id = generate_test_request_id("apps",method);
                let message = json!({"jsonrpc":"2.0","id":id,"method":method,"params":params});
                client.send(Frame::Text(message.to_string().into())).await.unwrap();
                let mut acknowledged = false;
                let mut deadline = tokio::time::Instant::now() + idle;
                while !acknowledged || (method == "turn/start" && (!terminal || live_answer.is_none())) {
                    let frame = tokio::time::timeout_at(deadline, client.next()).await?;
                    let Frame::Text(text) = frame.unwrap().unwrap() else {
                        continue;
                    };
                    let value: JsonValue = serde_json::from_str(&text).unwrap();
                    if value["id"] == id && !acknowledged {
                        assert!(value.get("error").is_none(),"{method} failed: {value}");
                        if method == "thread/timeline/page" {
                            timeline = Some(serde_json::from_value(value["result"].clone()).unwrap());
                        }
                        acknowledged = true;
                        deadline = tokio::time::Instant::now() + idle;
                        continue;
                    }
                    let Some(event) = value["method"].as_str() else { continue };
                    last_event = event.to_owned();
                    match event {
                        "turn/failed" | "turn/blocked" => panic!("Apps discovery stopped: {value}"),
                        "item/completed" => {
                            let item: pioneer_protocol::ItemCompletedNotification =
                                serde_json::from_value(value["params"].clone()).unwrap();
                            if item.thread_id != thread || (!detached && item.turn_id != turn) {
                                continue;
                            }
                            assert_eq!(item.workspace_id, harness.workspace_id);
                            if completed.insert(item.item.item_id().to_owned()) {
                                deadline = tokio::time::Instant::now() + idle;
                            }
                            if let pioneer_protocol::TurnItem::AgentMessage {
                                id, text, phase: pioneer_protocol::AgentMessagePhase::FinalAnswer, ..
                            } = item.item {
                                assert_eq!(text, "Apps discovery completed");
                                live_answer = Some((item.turn_id, id));
                            }
                        }
                        "turn/completed" => {
                            let notification: pioneer_protocol::TurnCompletedNotification =
                                serde_json::from_value(value["params"].clone()).unwrap();
                            if notification.thread_id == thread && notification.turn.id == turn {
                                assert_eq!(notification.turn.status, pioneer_protocol::TurnStatus::Completed);
                                terminal = true;
                            }
                        }
                        _ => {}
                    }
                }
            }
            Ok::<(), tokio::time::error::Elapsed>(())
        }).await;
        for worker in [Some(projection), lifecycle].into_iter().flatten() {
            worker.abort();
            if let Err(error) = worker.await {
                assert!(error.is_cancelled(), "{error}");
            }
        }
        if !matches!(result, Ok(Ok(()))) {
            use pioneer_entity::turn_event_delivery::{Column, Entity};
            use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder};

            let status = store
                .get_turn(thread, turn)
                .await
                .unwrap()
                .map(|(_, t)| (t.status, t.error));
            let pending = Entity::find()
                .filter(Column::ThreadId.eq(thread))
                .filter(Column::TurnId.eq(turn))
                .filter(Column::Consumer.eq(pioneer_crud::NATIVE_TURN_EVENT_LIVE_CONSUMER))
                .filter(Column::DeliveredAt.is_null())
                .order_by_asc(Column::Sequence)
                .one(&store.database_connection())
                .await
                .unwrap()
                .map(|row| (row.sequence, row.status, row.attempt_count, row.last_error));
            panic!(
                "Apps websocket stalled at {phase} after {} provider calls and {} completed items, last event {last_event}, answer {live_answer:?}, terminal {terminal}, turn {status:?}, first pending delivery {pending:?}",
                model.snapshot_requests().len(),
                completed.len()
            );
        }
        let (answer_turn, answer_id) = live_answer.expect("missing live Apps answer");
        if detached {
            let delivery_id = pioneer_protocol::task_delivery_id_from_result_item_id(&answer_id)
                .expect("expected a detached Task delivery");
            let delivery = store.get_task_delivery(delivery_id).await.unwrap().unwrap();
            assert_eq!(delivery.status, TaskDeliveryStatus::Delivered);
            assert_eq!(delivery.target_thread_id.as_deref(), Some(thread));
            assert_eq!(delivery.run_id, answer_turn);
            assert_eq!(delivery.delivered_turn_id.as_ref(), Some(&answer_turn));
            let state = store.get_task(&delivery.task_id).await.unwrap().unwrap();
            let work = state.task.metadata.unwrap().composer_work.unwrap();
            assert_eq!(work.launch.thread_id, thread);
            assert_eq!(work.launch.turn_id, turn);
        } else {
            assert_eq!(answer_turn, turn);
        }
        let page = timeline.expect("missing timeline response");
        let timeline_id = apps_timeline_answer(page, &harness.workspace_id, thread, &answer_turn);
        assert_eq!(timeline_id, answer_id, "live and timeline answers disagree");
        let stored = store.get_turn_item(&answer_turn, &answer_id).await.unwrap();
        assert!(matches!(
            stored,
            Some(pioneer_protocol::TurnItem::AgentMessage {
                text,
                phase: pioneer_protocol::AgentMessagePhase::FinalAnswer,
                ..
            }) if text == "Apps discovery completed"
        ));
        let requests = model.snapshot_requests();
        for (index, (name, expected)) in [
            ("read_skill", "apps_capabilities"),
            ("apps_capabilities", "app.json"),
            ("apps_list", app.as_str()),
            ("apps_get", "origin"),
            ("apps_runtime_info", "execution_id"),
        ]
        .into_iter()
        .enumerate()
        {
            assert!(
                requests[index + 1]
                    .messages
                    .iter()
                    .any(|msg| msg.role == pioneer_provider::Role::Tool
                        && msg.name.as_deref() == Some(name)
                        && msg.content.contains(expected)),
                "missing result for {name}"
            );
        }
        let unchanged = store
            .find_package_installation(&app)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(unchanged.revision, 1);
        assert!(unchanged.enabled);
        client.close(None).await.unwrap();
        let _ = stop.send(true);
        server.abort();
    });
}

fn apps_timeline_answer(
    page: pioneer_protocol::ThreadTimelinePageResponse,
    workspace: &str,
    thread: &str,
    turn: &str,
) -> String {
    use pioneer_protocol::{TimelineBlockKind, TurnWorkItemStatus};

    assert_eq!(page.workspace_id, workspace);
    assert_eq!(page.thread_id, thread);
    let mut answers = page.blocks.into_iter().filter_map(|block| {
        if block.turn_id.as_deref() != Some(turn) {
            return None;
        }
        let TimelineBlockKind::AssistantMessage {
            item_id,
            text,
            status,
            ..
        } = block.kind
        else {
            return None;
        };
        let expected_block = pioneer_crud::assistant_block_id(turn, &item_id);
        assert_eq!(block.block_id, expected_block);
        assert_eq!(status, TurnWorkItemStatus::Completed);
        assert_eq!(text, "Apps discovery completed");
        Some(item_id)
    });
    let id = answers.next().expect("missing final Apps timeline answer");
    assert!(answers.next().is_none(), "duplicate final Apps answer");
    id
}

async fn exercise_projects(
    processor: &Arc<MessageProcessor>,
    turn: &str,
    tools: &pioneer_agent::TurnToolMaterialization,
) {
    use thread_launch_choices::call;
    let args = json!({"name":"Contacts","request_id":"create"});
    let p = call(tools, "apps_project_create", "create-p", args.clone()).await;
    let retry = invoke_cli(processor, turn, "retry-p", "apps_project_create", args)
        .await
        .unwrap();
    assert_cli_matches(retry.structured_content.unwrap(), &p);
    let id = &p["project_id"];
    assert!(id.is_string());
    let copy = call(
        tools,
        "apps_project_open",
        "open-p",
        json!({"project_id":id,"request_id":"first"}),
    )
    .await;
    let key = &copy["copy_id"];
    let edit = json!({"project_id":id,"copy_id":key,"generation":0,"request_id":"write","path":"main","text":"one"});
    let edited = invoke_cli(processor, turn, "edit-p", "apps_project_edit", edit.clone())
        .await
        .unwrap()
        .structured_content
        .unwrap();
    assert_eq!(edited["generation"], 1);
    assert_eq!(
        call(tools, "apps_project_edit", "retry-edit", edit).await["generation"],
        1
    );
    let revision=call(tools,"apps_project_save","save-p",json!({"project_id":id,"copy_id":key,"generation":1,"request_id":"save","message":"Initial sources"})).await;
    let base = &revision["revision_id"];
    assert!(base.is_string());
    assert!(revision["commit_oid"].is_string());
    assert!(revision["tree_oid"].is_string());
    assert_eq!(revision["tree_oid"], edited["tree_oid"]);
    assert_eq!(revision.get("git_commit"), Some(&JsonValue::Null));
    let other = call(
        tools,
        "apps_project_open",
        "open-other",
        json!({"project_id":id,"request_id":"other","revision_id":base}),
    )
    .await;
    assert_ne!(&other["copy_id"], key);
    let read = invoke_cli(
        processor,
        turn,
        "read-p",
        "apps_project_read",
        json!({"project_id":id,"revision_id":base,"path":"main"}),
    )
    .await
    .unwrap()
    .structured_content
    .unwrap();
    assert_eq!(read["text"], "one");
    call(tools,"apps_project_edit","edit-second",json!({"project_id":id,"copy_id":key,"generation":2,"request_id":"write-two","path":"main","text":"two"})).await;
    let status = call(
        tools,
        "apps_project_get",
        "check-dirty",
        json!({"project_id":id,"copy_id":key}),
    )
    .await;
    assert_eq!(status["comparison"]["dirty"], true);
    let second=call(tools,"apps_project_save","second-p",json!({"project_id":id,"copy_id":key,"generation":3,"request_id":"save-two","message":"Change"})).await;
    assert_eq!(&second["parent_id"], base);
    assert_ne!(revision["tree_oid"], second["tree_oid"]);
    assert_ne!(revision["commit_oid"], second["commit_oid"]);
    let status = call(
        tools,
        "apps_project_get",
        "check-clean",
        json!({"project_id":id,"copy_id":key}),
    )
    .await;
    assert_eq!(status["comparison"]["dirty"], false);
    let conflict=call(tools,"apps_project_save","conflict-p",json!({"project_id":id,"copy_id":other["copy_id"],"generation":0,"request_id":"conflict","message":"Parallel"})).await;
    assert_eq!(conflict["code"], "apps.head_conflict");
    assert_eq!(conflict["head_revision_id"], second["revision_id"]);
    let kept = call(
        tools,
        "apps_project_close",
        "keep-p",
        json!({"project_id":id,"copy_id":other["copy_id"],"generation":0,"discard":false}),
    )
    .await;
    assert_eq!(kept["state"], "kept");
    let resumed = call(
        tools,
        "apps_project_open",
        "resume-p",
        json!({"project_id":id,"copy_id":other["copy_id"],"request_id":"resume"}),
    )
    .await;
    assert_eq!(resumed["generation"], 2);
    assert_eq!(
        call(
            tools,
            "apps_project_read",
            "copy-read",
            json!({"project_id":id,"copy_id":other["copy_id"],"path":"main"})
        )
        .await["text"],
        "one"
    );
    let history = call(
        tools,
        "apps_project_history",
        "history-p",
        json!({"project_id":id}),
    )
    .await;
    assert_eq!(history["revisions"].as_array().unwrap().len(), 2);
    assert_eq!(
        call(tools, "apps_list", "no-install", json!({})).await["apps"],
        json!([])
    );
}

async fn exercise_install(
    processor: &Arc<MessageProcessor>,
    tools: &pioneer_agent::TurnToolMaterialization,
    root: &std::path::Path,
    other_turn: &str,
    project: &JsonValue,
) {
    use sha2::{Digest, Sha256};
    use thread_launch_choices::call;
    let bytes = build_test_directory_archive(&root.join("release"));
    let secret = "c".repeat(64);
    let start = call(
        tools,
        "apps_package_upload_start",
        "stage-install",
        json!({
            "request_id": "stage-install",
            "sha256": hex::encode(Sha256::digest(&bytes)),
            "compressed_size_bytes": bytes.len(),
            "proof_sha256": hex::encode(Sha256::digest(secret.as_bytes())),
            "project_id": project["project_id"],
            "revision_id": project["head_revision_id"]
        }),
    )
    .await;
    let id = start["package_id"].as_str().unwrap();
    let mut offset = 0;
    for chunk in bytes.chunks(start["transfer"]["chunk_bytes"].as_u64().unwrap() as usize) {
        offset = processor
            .receive_app_package_chunk(id, &secret, offset, axum::body::Body::from(chunk.to_vec()))
            .await
            .unwrap();
    }
    let args = json!({"package_id":id});
    call(
        tools,
        "apps_package_upload_finish",
        "finish-install",
        args.clone(),
    )
    .await;
    let preview = call(tools, "apps_preview", "check-install", args).await;
    let row = processor
        .crud_store
        .find_skill_upload_session(id)
        .await
        .unwrap()
        .unwrap();
    let mismatch = call(
        tools,
        "apps_install",
        "mismatch",
        json!({"package_id":id,"expected_fingerprint":"different"}),
    )
    .await;
    assert_eq!(mismatch["code"], "apps.fingerprint_mismatch");
    assert!(
        processor
            .crud_store
            .app_release(&row.workspace_id, id)
            .await
            .unwrap()
            .is_none()
    );
    let install = json!({"package_id":id,"expected_fingerprint":preview["package"]["fingerprint"]});
    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    let install = if crate::message::apps::architecture().is_ok() {
        Box::pin(exercise_test_release(processor, tools, other_turn, install)).await
    } else {
        install
    };
    let result = call(tools, "apps_install", "install", install.clone()).await;
    assert_eq!(result["installed"], true, "{result}");
    assert!(result["runtime"]["state"].is_string());
    assert_eq!(result["app"]["components"].as_array().unwrap().len(), 1);
    let app_id = result["app_id"].as_str().unwrap();
    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    if install.get("tested_id").is_some() {
        let previous = processor.app_runtime.set_test_recovery(true);
        let remove =
            json!({"test_id":install["tested_id"],"expected_revision":install["tested_revision"]});
        assert_eq!(
            call(tools, "apps_test_remove", "remove-test", remove).await["removed"],
            install["tested_id"]
        );
        processor.app_runtime.set_test_recovery(previous);
    }
    let app = json!({"app_id":app_id});
    let found = invoke_cli(
        processor,
        other_turn,
        "discover-installed",
        "apps_list",
        json!({}),
    )
    .await
    .unwrap()
    .structured_content
    .unwrap();
    assert_eq!(found["apps"][0]["id"], app_id);
    assert!(!std::path::Path::new(&row.payload_path).exists());
    assert!(
        processor
            .crud_store
            .app_release("another", id)
            .await
            .unwrap()
            .is_none()
    );
    let replay = invoke_cli(
        processor,
        other_turn,
        "install-retry",
        "apps_install",
        install,
    )
    .await
    .unwrap()
    .structured_content
    .unwrap();
    assert_eq!(replay["app_id"], app_id);
    assert_eq!(replay["replayed"], true);
    let list = call(tools, "apps_list", "post-install", json!({})).await;
    assert_eq!(list["apps"].as_array().unwrap().len(), 1);
    assert_eq!(list["apps"][0]["id"], app_id);
    let details = invoke_cli(
        processor,
        other_turn,
        "release-owner",
        "apps_get",
        app.clone(),
    )
    .await
    .unwrap()
    .structured_content
    .unwrap();
    assert_eq!(
        details["release"]["revision_id"],
        project["head_revision_id"]
    );
    assert_eq!(details["release"]["project_id"], project["project_id"]);
    assert_eq!(details["release"]["release_id"], id);
    assert_eq!(details["release"]["state"], "installed");
    let linked = call(
        tools,
        "apps_project_get",
        "release-project",
        json!({"project_id":project["project_id"]}),
    )
    .await;
    assert_eq!(linked["installations"][0]["app_id"], app_id);
    assert_eq!(linked["installations"][0]["current"], true);
    assert_eq!(
        call(tools, "apps_open", "headless", app.clone()).await["code"],
        "apps.no_ui"
    );
    assert!(call(tools, "apps_start", "start-install", app).await["runtime"]["state"].is_string());
    Box::pin(exercise_update(
        processor, tools, root, other_turn, project, &details,
    ))
    .await;
}

async fn exercise_update(
    processor: &Arc<MessageProcessor>,
    tools: &pioneer_agent::TurnToolMaterialization,
    root: &std::path::Path,
    other_turn: &str,
    project: &JsonValue,
    installed: &JsonValue,
) {
    use sha2::{Digest, Sha256};
    use thread_launch_choices::call;
    let app = installed["id"].as_str().unwrap();
    let first = &installed["release"];
    let project_id = &project["project_id"];
    let parent = processor
        .crud_store
        .find_package_installation(app)
        .await
        .unwrap()
        .unwrap();
    let data = std::path::Path::new(&parent.data_path).join("customers.txt");
    std::fs::write(&data, b"Alice").unwrap();

    // Another thread has moved the source head since this release shipped.
    let draft = call(
        tools,
        "apps_project_open",
        "open-unpublished",
        json!({
            "request_id":"open-unpublished","project_id":project_id
        }),
    )
    .await;
    let changed = call(
        tools,
        "apps_project_edit",
        "edit-unpublished",
        json!({
            "project_id":project_id,"copy_id":draft["copy_id"],"generation":draft["generation"],
            "request_id":"edit-unpublished","path":"main","text":"unpublished"
        }),
    )
    .await;
    let unpublished = call(
        tools,
        "apps_project_save",
        "save-unpublished",
        json!({
            "project_id":project_id,"copy_id":draft["copy_id"],"generation":changed["generation"],
            "request_id":"save-unpublished","message":"Unreleased work"
        }),
    )
    .await;
    assert_eq!(unpublished["parent_id"], first["revision_id"]);
    assert!(unpublished["revision_id"].is_string());
    let copy = call(
        tools,
        "apps_project_open",
        "open-installed",
        json!({
            "request_id":"open-installed","project_id":project_id,"revision_id":first["revision_id"]
        }),
    )
    .await;
    let edited = call(
        tools,
        "apps_project_edit",
        "edit-release",
        json!({
            "project_id":project_id,"copy_id":copy["copy_id"],"generation":copy["generation"],
            "request_id":"edit-release","path":"main","text":"reminders"
        }),
    )
    .await;
    let saved = call(
        tools,
        "apps_project_save",
        "save-release",
        json!({
            "project_id":project_id,"copy_id":copy["copy_id"],"generation":edited["generation"],
            "request_id":"save-release","message":"Reminders","preserve_head":true
        }),
    )
    .await;
    assert_eq!(saved["parent_id"], first["revision_id"]);
    assert!(saved["revision_id"].is_string());
    let source = root.join("release");
    let manifest = source.join("app.json");
    let original = std::fs::read(&manifest).unwrap();
    let mut doc: JsonValue = serde_json::from_slice(&original).unwrap();
    doc["version"] = json!("1.1.0");
    std::fs::write(&manifest, serde_json::to_vec(&doc).unwrap()).unwrap();

    let mut active = installed.clone();
    for (label, revision, secret) in [
        ("reject", &saved["revision_id"], "f".repeat(64)),
        ("recover", &saved["revision_id"], "9".repeat(64)),
        ("upgrade", &saved["revision_id"], "d".repeat(64)),
        ("return", &first["revision_id"], "e".repeat(64)),
    ] {
        if label == "return" {
            std::fs::write(&manifest, &original).unwrap();
            std::fs::write(&data, b"Alice and Bob").unwrap();
        }
        let bytes = build_test_directory_archive(&source);
        let start = call(
            tools,
            "apps_package_upload_start",
            label,
            json!({
                "request_id":label, "project_id":project_id,"revision_id":revision,
                "sha256":hex::encode(Sha256::digest(&bytes)),"compressed_size_bytes":bytes.len(),
                "proof_sha256":hex::encode(Sha256::digest(secret.as_bytes()))
            }),
        )
        .await;
        let package = start["package_id"].as_str().unwrap();
        let mut offset = 0;
        for chunk in bytes.chunks(start["transfer"]["chunk_bytes"].as_u64().unwrap() as usize) {
            offset = processor
                .receive_app_package_chunk(
                    package,
                    &secret,
                    offset,
                    axum::body::Body::from(chunk.to_vec()),
                )
                .await
                .unwrap();
        }
        call(
            tools,
            "apps_package_upload_finish",
            &format!("{label}-finish"),
            json!({"package_id":package}),
        )
        .await;
        let mut args =
            json!({"package_id":package,"app_id":app,"expected_revision":active["revision"]});
        let preview = call(
            tools,
            "apps_preview",
            &format!("{label}-preview"),
            args.clone(),
        )
        .await;
        assert_eq!(preview["mode"], "update", "{preview}");
        assert_eq!(preview["changes"]["unchanged"], false);
        args["expected_fingerprint"] = preview["package"]["fingerprint"].clone();
        if matches!(label, "reject" | "recover") {
            let mut failed = crate::message::packages::REJECT_APP_ACTIVATION
                .scope(
                    label == "recover",
                    call(
                        tools,
                        "apps_update",
                        &format!("{label}-activation"),
                        args.clone(),
                    ),
                )
                .await;
            if label == "recover" {
                assert_eq!(failed["code"], "apps.recovery_failed", "{failed}");
                assert_eq!(
                    failed["release"]["diagnostic"]["code"],
                    "apps.rollback_failed"
                );
                assert_eq!(failed["release"]["current"], false);
                failed = call(tools, "apps_update", "resume-recovery", args.clone()).await;
                assert_eq!(failed["replayed"], true);
            }
            assert_eq!(failed["code"], "apps.activation_rolled_back", "{failed}");
            assert_eq!(failed["app"]["release"]["release_id"], first["release_id"]);
            assert_eq!(std::fs::read_to_string(&data).unwrap(), "Alice");
            let again = call(tools, "apps_update", &format!("retry-{label}"), args).await;
            assert_eq!(again["release"]["state"], "rolled_back");
            active = failed["app"].clone();
            continue;
        }
        if label == "upgrade" {
            let mut stale = args.clone();
            stale["expected_revision"] = json!(parent.revision);
            assert_eq!(
                call(tools, "apps_update", "stale", stale).await["code"],
                "plugins.stale"
            );
            let mut wrong = args.clone();
            wrong["expected_fingerprint"] = json!("wrong");
            assert_eq!(
                call(tools, "apps_update", "wrong-hash", wrong).await["code"],
                "plugins.fingerprint_changed"
            );
            assert!(
                processor
                    .crud_store
                    .app_release(&parent.workspace_id, package)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        if label == "return" {
            // Drop the native request at the last reversible checkpoint.
            // Run the startup sweep and continue from a different CLI thread.
            let entered = Arc::new(tokio::sync::Notify::new());
            tokio::select! {
                result = Box::pin(crate::message::packages::PAUSE_APP_ACTIVATION.scope(
                    entered.clone(), call(tools, "apps_update", "pause-return", args.clone())
                )) => panic!("activation finished before cancellation: {result}"),
                _ = entered.notified() => {},
                _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => panic!("activation checkpoint not reached"),
            }
            processor
                .crud_store
                .interrupt_unfinished_plugins()
                .await
                .unwrap();
            let interrupted = call(
                tools,
                "apps_release_get",
                "interrupted-return",
                json!({"app_id":app,"release_id":package}),
            )
            .await;
            assert_eq!(interrupted["state"], "interrupted");
            assert_eq!(interrupted["current"], false);
        }
        let applied = invoke_cli(
            processor,
            other_turn,
            &format!("{label}-apply"),
            "apps_update",
            args.clone(),
        )
        .await
        .unwrap()
        .structured_content
        .unwrap();
        assert_eq!(applied["updated"], true, "{applied}");
        assert_eq!(applied["replayed"], label == "return");
        assert_eq!(
            applied["release"]["previous_release_id"],
            active["release"]["release_id"]
        );
        assert_eq!(applied["release"]["revision_id"], *revision);
        assert_eq!(applied["app_id"], app);
        let replay = call(tools, "apps_update", &format!("{label}-again"), args).await;
        assert_eq!(replay["replayed"], true);
        assert_eq!(replay["app"]["revision"], applied["app"]["revision"]);
        active = applied["app"].clone();
        assert_eq!(
            active["components"][0]["skill_id"],
            installed["components"][0]["skill_id"]
        );
        assert_eq!(active["release"]["release_id"], package);
        assert_eq!(
            std::fs::read_to_string(&data).unwrap(),
            if label == "upgrade" {
                "Alice"
            } else {
                "Alice and Bob"
            }
        );
    }
    let history = call(
        tools,
        "apps_releases_list",
        "history-for-app",
        json!({"app_id":app}),
    )
    .await;
    assert_eq!(history["releases"].as_array().unwrap().len(), 5);
    assert_eq!(history["releases"][0]["current"], true);
    assert_eq!(history["releases"][2]["state"], "rolled_back");
    assert_eq!(history["releases"][3]["state"], "rolled_back");
    assert_eq!(history["releases"][4]["current"], false);
    let prior = call(
        tools,
        "apps_releases_list",
        "history-before-upgrade",
        json!({
            "app_id":app, "before_revision":history["releases"][1]["base_revision"]
        }),
    )
    .await;
    assert_eq!(prior["releases"].as_array().unwrap().len(), 3);
    assert_eq!(prior["releases"][2]["release_id"], first["release_id"]);
    let older = call(
        tools,
        "apps_release_get",
        "first-release",
        json!({"app_id":app,"release_id":first["release_id"]}),
    )
    .await;
    assert_eq!(older["fingerprint"], active["release"]["fingerprint"]);
    assert_eq!(older["current"], false);
    let after = call(
        tools,
        "apps_project_get",
        "unpublished",
        json!({"project_id":project_id}),
    )
    .await;
    assert_eq!(after["head_revision_id"], unpublished["revision_id"]);
    let preserved = call(
        tools,
        "apps_project_read",
        "read-unpublished",
        json!({
            "project_id":project_id,"revision_id":unpublished["revision_id"],"path":"main"
        }),
    )
    .await;
    assert_eq!(preserved["text"], "unpublished");
    let exact = call(
        tools,
        "apps_project_read",
        "saved-release",
        json!({"project_id":project_id,"revision_id":saved["revision_id"],"path":"main"}),
    )
    .await;
    assert_eq!(exact["text"], "reminders");
    Box::pin(exercise_deferred_updates(
        processor, tools, &source, other_turn, &active,
    ))
    .await;
}

async fn exercise_deferred_updates(
    processor: &Arc<MessageProcessor>,
    tools: &pioneer_agent::TurnToolMaterialization,
    source: &std::path::Path,
    turn: &str,
    installed: &JsonValue,
) {
    use sha2::{Digest, Sha256};
    use thread_launch_choices::call;
    let store = &processor.crud_store;
    let queue = store.app_updates();
    let app = installed["id"].as_str().unwrap();
    let revision = installed["revision"].as_i64().unwrap();
    let (thread, workspace) = store.get_turn_location(turn).await.unwrap().unwrap();
    let owner = processor
        .load_turn_execution_authorization_context(turn)
        .await
        .unwrap()
        .initiating_principal_id()
        .to_string();
    // The second ordinary CLI turn is both a consumer and the requester.
    let selection = pioneer_protocol::PluginSelectionSnapshot {
        phase: "prepared".into(),
        children: Vec::new(),
        parents: vec![pioneer_protocol::PluginSelectedParent {
            kind: PackageKind::App,
            id: app.into(),
            revision,
        }],
    };
    store
        .prepare_plugin_selection(turn, &selection)
        .await
        .unwrap();
    store.ready_plugin_selection(turn, &[]).await.unwrap();
    let caps = invoke_cli(
        processor,
        turn,
        "selected-context",
        "apps_capabilities",
        json!({}),
    )
    .await
    .unwrap()
    .structured_content
    .unwrap();
    assert_eq!(
        caps["selected_apps"],
        json!([{"app_id":app,"revision":revision}])
    );
    assert_eq!(caps["deferred_updates"], true);
    let mut ids = Vec::new();
    for (index, name) in ["cancel", "tamper", "deliver", "stale-queued"]
        .into_iter()
        .enumerate()
    {
        let manifest = source.join("app.json");
        let mut doc: JsonValue =
            serde_json::from_slice(&std::fs::read(&manifest).unwrap()).unwrap();
        doc["version"] = json!(format!("1.2.{index}"));
        std::fs::write(&manifest, serde_json::to_vec(&doc).unwrap()).unwrap();
        let bytes = build_test_directory_archive(source);
        let proof = format!("{:064x}", index + 1);
        let start=call(tools,"apps_package_upload_start",&format!("queue-start-{name}"),json!({
            "request_id":format!("queue-{name}"),"sha256":hex::encode(Sha256::digest(&bytes)),
            "compressed_size_bytes":bytes.len(),"proof_sha256":hex::encode(Sha256::digest(proof.as_bytes()))
        })).await;
        let id = start["package_id"].as_str().unwrap();
        let mut offset = 0;
        for chunk in bytes.chunks(start["transfer"]["chunk_bytes"].as_u64().unwrap() as usize) {
            offset = processor
                .receive_app_package_chunk(
                    id,
                    &proof,
                    offset,
                    axum::body::Body::from(chunk.to_vec()),
                )
                .await
                .unwrap();
        }
        call(
            tools,
            "apps_package_upload_finish",
            &format!("finish-queue-{name}"),
            json!({"package_id":id}),
        )
        .await;
        let mut args = json!({"app_id":app,"expected_revision":revision,"package_id":id});
        let preview = call(
            tools,
            "apps_preview",
            &format!("preview-queue-{name}"),
            args.clone(),
        )
        .await;
        args["expected_fingerprint"] = preview["package"]["fingerprint"].clone();
        if index == 0 {
            assert_eq!(
                call(tools, "apps_update", "foreground-busy", args.clone()).await["code"],
                "apps.in_use"
            );
        }
        args["apply_when_idle"] = json!(true);
        let queued = invoke_cli(
            processor,
            turn,
            &format!("schedule-{name}"),
            "apps_update",
            args.clone(),
        )
        .await
        .unwrap()
        .structured_content
        .unwrap();
        assert_eq!(queued["state"], "waiting_for_idle", "{queued}");
        assert_eq!(queued["update_id"], id);
        assert_eq!(
            call(
                tools,
                "apps_update",
                &format!("replay-{name}"),
                args.clone()
            )
            .await["update_id"],
            id
        );
        let q = queue.get(&workspace, &owner, id).await.unwrap().unwrap();
        assert_eq!(q.thread_id, thread);
        assert!(queue.get(&workspace, "other", id).await.unwrap().is_none());
        assert!(queue.get("other", &owner, id).await.unwrap().is_none());
        let staged = store.find_skill_upload_session(id).await.unwrap().unwrap();
        assert_eq!(staged.expires_at_unix, i64::MAX);
        assert_eq!(
            call(
                tools,
                "apps_package_discard",
                &format!("reserved-{name}"),
                json!({"package_id":id})
            )
            .await["code"],
            "apps.package_reserved"
        );
        if index == 0 {
            args["confirm_changes"] = json!(true);
            assert_eq!(
                call(tools, "apps_update", "changed-confirmation", args).await["code"],
                "apps.request_conflict"
            );
            let cancelled = call(
                tools,
                "apps_update_cancel",
                "cancel-update",
                json!({"update_id":id}),
            )
            .await;
            assert_eq!(cancelled["ok"], true);
            assert_eq!(cancelled["state"], "cancelled");
            processor.advance_update(&q).await.unwrap();
            assert!(store.app_release(&workspace, id).await.unwrap().is_none());
            assert_eq!(
                store
                    .find_skill_upload_session(id)
                    .await
                    .unwrap()
                    .unwrap()
                    .expires_at_unix,
                q.original_expiry
            );
            continue;
        }
        if index == 1 {
            std::fs::write(staged.payload_path, b"changed").unwrap();
        }
        if index == 2 {
            let t = chrono::Utc::now().timestamp();
            queue
                .transition(
                    &q,
                    "authorization_required",
                    Some("apps.unavailable"),
                    t,
                    Some(t + 60),
                    None,
                )
                .await
                .unwrap();
            let mut resume = json!({"update_id":id,"app_id":app,"expected_revision":revision,"expected_fingerprint":"wrong"});
            assert_eq!(
                call(tools, "apps_update_resume", "wrong-grant", resume.clone()).await["code"],
                "apps.request_conflict"
            );
            resume["expected_fingerprint"] = args["expected_fingerprint"].clone();
            assert_eq!(
                call(tools, "apps_update_resume", "renew-grant", resume).await["state"],
                "pending"
            );
        }
        ids.push(id.to_owned());
    }
    let page = call(
        tools,
        "apps_updates_list",
        "my-updates",
        json!({"app_id":app}),
    )
    .await;
    assert_eq!(page["updates"].as_array().unwrap().len(), 3);
    let later = queue
        .get(&workspace, &owner, &ids[2])
        .await
        .unwrap()
        .unwrap();
    processor.advance_update(&later).await.unwrap();
    assert!(
        store
            .app_release(&workspace, &ids[2])
            .await
            .unwrap()
            .is_none()
    );
    // This fixture finishes the recording CLI turn manually. Release its
    // foreground slot as well as the persisted execution before delivery.
    processor
        .thread_manager
        .turn_finish(&thread, turn, pioneer_protocol::TurnStatus::Completed, None)
        .await
        .unwrap();
    store
        .update_turn_status(
            &thread,
            turn,
            pioneer_protocol::TurnStatus::Completed,
            None,
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap();
    if let Some(response) =
        pioneer_crud::load_agent_turn_response(&store.database_connection(), turn)
            .await
            .unwrap()
    {
        store
            .finalize_agent_execution(
                &response.execution_id,
                "completed",
                chrono::Utc::now().fixed_offset(),
            )
            .await
            .unwrap();
    }
    assert!(!store.app_has_active_agents(&workspace, app).await.unwrap());
    for (id, state) in ids.iter().zip(["failed", "completed", "conflict"]) {
        let q = queue.get(&workspace, &owner, id).await.unwrap().unwrap();
        processor.advance_update(&q).await.unwrap();
        let current = call(
            tools,
            "apps_update_get",
            &format!("outcome-{state}"),
            json!({"update_id":id}),
        )
        .await;
        assert_eq!(current["state"], state, "{current}");
        assert_eq!(current["pending"], false);
        if state == "failed" {
            assert_eq!(current["code"], "apps.package_digest");
        }
        if state == "completed" {
            let result = queue.get(&workspace, &owner, id).await.unwrap().unwrap();
            processor.advance_update(&result).await.unwrap();
            let saved = queue.get(&workspace, &owner, id).await.unwrap().unwrap();
            assert_eq!(saved.delivery.as_deref(), Some("delivered"));
            let dest = pioneer_crud::canonical_agent_id('T', &format!("app-update-turn\0{id}"));
            let item = pioneer_crud::canonical_agent_id('I', &format!("app-update-item\0{id}"));
            let message = store.get_turn_item(&dest, &item).await.unwrap().unwrap();
            processor
                .publish_app_update_result(&workspace, &thread, id, "repeat".into())
                .await
                .unwrap();
            assert_eq!(
                store.get_turn_item(&dest, &item).await.unwrap(),
                Some(message)
            );
            processor.advance_update(&q).await.unwrap();
        }
    }
    assert_eq!(
        store
            .find_package_installation(app)
            .await
            .unwrap()
            .unwrap()
            .source_upload_id,
        ids[1]
    );
}

async fn exercise_dev_registration(
    processor: &Arc<MessageProcessor>,
    turn: &str,
    tools: &pioneer_agent::TurnToolMaterialization,
    source: &std::path::Path,
) {
    use std::sync::atomic::{AtomicBool, Ordering};
    use thread_launch_choices::call;
    let endpoint_ready = Arc::new(AtomicBool::new(false));
    let (url, server) = plugin_c2_tests::dev_fixture_endpoint(endpoint_ready.clone()).await;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let mut manifest: JsonValue =
        serde_json::from_slice(&std::fs::read(source.join("app.json")).unwrap()).unwrap();
    manifest["slug"] = json!("development-example");
    manifest["runtime"] = json!({"environment":"node","cwd":"not-built","command":["node","main.js"],"port":3000,"readiness":{"path":"/"}});
    manifest["ui"] = json!({"path":"/"});
    manifest.as_object_mut().unwrap().remove("skills");
    std::fs::write(root.join("app.json"), manifest.to_string()).unwrap();
    std::fs::copy(source.join("icon.png"), root.join("icon.png")).unwrap();
    processor.set_gateway_listen_addr("127.0.0.1:17878".parse().unwrap());
    let add = json!({"directory":root,"url":url});
    let result = call(tools, "apps_dev_add", "dev-add", add.clone()).await;
    let id = result["app_id"].as_str().expect("Dev registration");
    let retry = invoke_cli(processor, turn, "dev-retry", "apps_dev_add", add)
        .await
        .unwrap();
    assert_cli_matches(retry.structured_content.unwrap(), &result);
    let args = json!({"app_id":id});
    let list = call(tools, "apps_dev_list", "dev-list", json!({})).await;
    assert_eq!(list["apps"][0]["app_id"], id);
    let status = call(tools, "apps_dev_status", "dev-status", args.clone()).await;
    assert_eq!(status["ready"], false);
    assert_eq!(status["process"]["managed"], false);
    assert!(!status.to_string().contains("credential"));
    endpoint_ready.store(true, Ordering::Release);
    let status = call(tools, "apps_dev_status", "dev-ready", args.clone()).await;
    assert_eq!(status["ready"], true);
    let conflict = call(
        tools,
        "apps_dev_start",
        "busy",
        json!({"app_id":id,"program":"server","request_id":"attempt"}),
    )
    .await;
    assert_eq!(conflict["code"], "apps.dev_port_in_use");
    let stop = call(
        tools,
        "apps_dev_stop",
        "external",
        json!({"app_id":id,"run_id":"external"}),
    )
    .await;
    assert_eq!(stop["code"], "apps.dev_not_managed");
    let open = call(tools, "apps_dev_open", "open-dev", args.clone()).await;
    assert!(
        open["message_action"]
            .as_str()
            .unwrap()
            .ends_with(&format!(":{id}]]"))
    );
    let claimed = call(
        tools,
        "apps_dev_add",
        "dev-other",
        json!({"directory":source.canonicalize().unwrap(),"url":url}),
    )
    .await;
    assert_eq!(claimed["code"], "apps.dev_port_in_use");
    let remove = call(tools, "apps_dev_remove", "remove-dev", args).await;
    assert_eq!(remove["removed"], true);
    assert!(root.join("app.json").is_file());
    assert!(reqwest::get(&url).await.unwrap().status().is_success());
    #[cfg(unix)]
    {
        let projects = call(tools, "apps_projects_list", "dev-projects", json!({})).await;
        let project = &projects["projects"][0]["project_id"];
        let draft = call(
            tools,
            "apps_project_open",
            "dev-draft",
            json!({"project_id":project,"local":true,"request_id":"dev-source"}),
        )
        .await;
        let folder = std::path::Path::new(draft["gateway_directory"].as_str().unwrap());
        for file in ["icon.png", "app.json"] {
            std::fs::copy(root.join(file), folder.join(file)).unwrap();
        }
        let linked = call(
            tools,
            "apps_dev_add",
            "dev-linked",
            json!({"project_id":project,"copy_id":draft["copy_id"],"url":url}),
        )
        .await;
        assert_eq!(linked["project_id"], *project);
        assert_eq!(linked["copy_id"], draft["copy_id"]);
        assert!(linked.get("directory").is_none());
        let discard = json!({"project_id":project,"copy_id":draft["copy_id"],"generation":draft["generation"],"discard":true});
        let blocked = invoke_cli(
            processor,
            turn,
            "dev-protected",
            "apps_project_close",
            discard.clone(),
        )
        .await;
        assert!(blocked.is_err() || blocked.unwrap().is_error);
        let unlinked = call(
            tools,
            "apps_dev_remove",
            "dev-unlink",
            json!({"app_id":linked["app_id"]}),
        )
        .await;
        assert_eq!(unlinked["removed"], true);
        assert!(folder.join("app.json").is_file());
        let closed = call(tools, "apps_project_close", "dev-cleanup", discard).await;
        assert_eq!(closed["state"], "discarded");
    }
    server.abort();
}

async fn exercise_delivery(
    processor: &Arc<MessageProcessor>,
    turn: &str,
    tools: &pioneer_agent::TurnToolMaterialization,
    root: &std::path::Path,
) -> String {
    use axum::{body::Body, http::StatusCode};
    use sha2::{Digest, Sha256};
    use thread_launch_choices::call;
    let source = root.join("release");
    std::fs::create_dir_all(source.join("skills/contacts")).unwrap();
    image::DynamicImage::new_rgba8(2, 2)
        .save(source.join("icon.png"))
        .unwrap();
    std::fs::write(
        source.join("skills/contacts/SKILL.md"),
        "---\nname: contacts\ndescription: Manage contacts\n---\nRead contacts.\n",
    )
    .unwrap();
    std::fs::write(source.join("app.json"),json!({"slug":"contacts","name":"Contacts","version":"1.0.0","shortDescription":"Manage contacts","developer":{"name":"Author"},"icon":{"light":"icon.png","dark":"icon.png"},"skills":"skills"}).to_string()).unwrap();
    Box::pin(exercise_dev_registration(processor, turn, tools, &source)).await;
    let bytes = build_test_directory_archive(&source);
    let secret = "a".repeat(64);
    let start = json!({"request_id":"release","sha256":hex::encode(Sha256::digest(&bytes)),"compressed_size_bytes":bytes.len(),"proof_sha256":hex::encode(Sha256::digest(secret.as_bytes()))});
    let first = call(
        tools,
        "apps_package_upload_start",
        "release-start",
        start.clone(),
    )
    .await;
    let id = first["package_id"].as_str().unwrap();
    let args = json!({"package_id":id});
    assert!(!first.to_string().contains(&secret));
    assert_eq!(
        processor
            .receive_app_package_chunk(id, &"b".repeat(64), 0, Body::from("x"))
            .await,
        Err(StatusCode::NOT_FOUND)
    );
    assert_eq!(
        processor
            .receive_app_package_chunk(id, &secret, 0, Body::from(bytes[..5].to_vec()))
            .await
            .unwrap(),
        5
    );
    assert_eq!(
        processor
            .receive_app_package_chunk(id, &secret, 0, Body::from("x"))
            .await,
        Err(StatusCode::CONFLICT)
    );
    let incomplete = call(tools, "apps_package_upload_finish", "short", args.clone()).await;
    assert_eq!(incomplete["code"], "apps.package_incomplete");
    // Simulate loss of the ephemeral proof between requests.
    processor.app_upload_grants.lock().await.clear();
    assert!(
        processor
            .receive_app_package_chunk(id, &secret, 5, Body::from("x"))
            .await
            .is_err()
    );
    let resumed = invoke_cli(
        processor,
        turn,
        "resume-release",
        "apps_package_upload_start",
        start.clone(),
    )
    .await
    .unwrap()
    .structured_content
    .unwrap();
    assert_eq!(resumed["package_id"], id);
    assert_eq!(resumed["received_bytes"], 5);
    let mut offset = 5;
    for chunk in bytes[5..].chunks(first["transfer"]["chunk_bytes"].as_u64().unwrap() as usize) {
        offset = processor
            .receive_app_package_chunk(id, &secret, offset, Body::from(chunk.to_vec()))
            .await
            .unwrap();
    }
    let finished = call(tools, "apps_package_upload_finish", "finish", args.clone()).await;
    assert_eq!(finished["status"], "finalized");
    assert_eq!(
        finished,
        call(
            tools,
            "apps_package_upload_finish",
            "finish-again",
            args.clone()
        )
        .await
    );
    assert!(
        processor
            .receive_app_package_chunk(id, &secret, 0, Body::from("x"))
            .await
            .is_err()
    );
    let row = processor
        .crud_store
        .find_skill_upload_session(id)
        .await
        .unwrap()
        .unwrap();

    let preview = call(tools, "apps_preview", "preview", args.clone()).await;
    assert_eq!(preview["mode"], "install", "{preview}");
    assert_eq!(preview["package"]["version"], "1.0.0");
    let cli = invoke_cli(processor, turn, "preview-cli", "apps_preview", args.clone())
        .await
        .unwrap();
    assert_cli_matches(cli.structured_content.unwrap(), &preview);
    let stale = call(
        tools,
        "apps_preview",
        "wrong-target",
        json!({"package_id":id,"app_id":"missing","expected_revision":1}),
    )
    .await;
    assert_eq!(stale["ok"], false);
    let mut conflict = start.clone();
    conflict["compressed_size_bytes"] = json!(bytes.len() + 1);
    assert_eq!(
        call(tools, "apps_package_upload_start", "conflict", conflict).await["code"],
        "apps.request_conflict"
    );
    for key in ["discard", "discard-again"] {
        assert_eq!(
            call(tools, "apps_package_discard", key, args.clone()).await["status"],
            "aborted"
        );
    }
    assert!(!std::path::Path::new(&row.payload_path).exists());
    assert_eq!(
        call(tools, "apps_list", "after-preview", json!({})).await["apps"],
        json!([])
    );
    // Invalid data is diagnosed without returning the bytes or consuming an installation.
    let mut invalid = start.clone();
    invalid["request_id"] = json!("invalid");
    invalid["compressed_size_bytes"] = json!(3);
    invalid["sha256"] = json!(hex::encode(Sha256::digest(b"bad")));
    let broken = call(tools, "apps_package_upload_start", "invalid-start", invalid).await;
    let broken_id = broken["package_id"].as_str().unwrap();
    processor
        .receive_app_package_chunk(broken_id, &secret, 0, Body::from("bad"))
        .await
        .unwrap();
    let args = json!({"package_id":broken_id});
    call(
        tools,
        "apps_package_upload_finish",
        "invalid-finish",
        args.clone(),
    )
    .await;
    let rejected = call(tools, "apps_preview", "invalid-preview", args.clone()).await;
    assert_eq!(rejected["code"], "apps.invalid_archive");
    assert_eq!(rejected["ok"], false);
    let bad = processor
        .crud_store
        .find_skill_upload_session(broken_id)
        .await
        .unwrap()
        .unwrap();
    std::fs::write(&bad.payload_path, b"BAD").unwrap();
    assert_eq!(
        call(tools, "apps_preview", "digest", args).await["code"],
        "apps.package_digest"
    );
    processor
        .cleanup_stale_skill_uploads_for_control(bad.expires_at_unix)
        .await
        .unwrap();
    assert!(!std::path::Path::new(&bad.payload_path).exists());
    assert_eq!(
        processor
            .crud_store
            .find_skill_upload_session(broken_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "expired"
    );
    let mut pending = start;
    pending["request_id"] = json!("pending");
    call(tools, "apps_package_upload_start", "pending", pending).await["package_id"]
        .as_str()
        .unwrap()
        .into()
}

#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
async fn exercise_test_release(
    processor: &Arc<MessageProcessor>,
    tools: &pioneer_agent::TurnToolMaterialization,
    turn: &str,
    mut install: JsonValue,
) -> JsonValue {
    use thread_launch_choices::call;
    // This release only contains a skill, so no VM or service is required.
    let previous = processor.app_runtime.set_test_recovery(true);
    let mut create = install.clone();
    create["request_id"] = json!("private-test");
    create["fixtures"] = json!({"nested/fixture.txt":"initial"});
    let first = call(tools, "apps_test_create", "private-1", create.clone()).await;
    assert_eq!(first["ok"], true, "{first}");
    let id = first["test_id"].as_str().unwrap();
    assert_eq!(first["revision"], 1);
    assert_eq!(first["fingerprint"], install["expected_fingerprint"]);
    assert_eq!(first["package"]["package_id"], install["package_id"]);
    assert_eq!(
        call(tools, "apps_test_create", "private-retry", create.clone()).await["test_id"],
        id
    );
    let cli = invoke_cli(
        processor,
        turn,
        "test-read",
        "apps_test_get",
        json!({"test_id":id}),
    )
    .await
    .unwrap()
    .structured_content
    .unwrap();
    assert_eq!(cli["fingerprint"], first["fingerprint"]);
    let skill = call(
        tools,
        "apps_test_component",
        "test-skill",
        json!({"test_id":id,"expected_revision":1,"component":"skill:contacts"}),
    )
    .await;
    assert!(
        skill["markdown"]
            .as_str()
            .unwrap()
            .contains("Read contacts.")
    );
    create["request_id"] = json!("parallel-test");
    let parallel = call(tools, "apps_test_create", "private-2", create).await;
    assert_eq!(parallel["ok"], true);
    assert_ne!(parallel["test_id"], id);
    assert_eq!(
        call(tools, "apps_list", "hidden-tests", json!({})).await["apps"],
        json!([])
    );
    assert_eq!(
        call(tools, "apps_test_list", "visible-tests", json!({})).await["tests"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    // Recover an interrupted activation from the disk journal. The candidate
    // is disposable, while the last committed slot must survive the sweep.
    let private_root = processor
        .artifact_runtime_home
        .join("app-tests")
        .join(parallel["test_id"].as_str().unwrap());
    let journal = private_root.join("state.json");
    let mut state: JsonValue = serde_json::from_slice(&std::fs::read(&journal).unwrap()).unwrap();
    let mut pending = state["active"].clone();
    pending["slot"] = json!("B");
    state["candidate"] = pending;
    std::fs::create_dir_all(private_root.join("b/data")).unwrap();
    std::fs::write(&journal, serde_json::to_vec(&state).unwrap()).unwrap();
    processor.sweep_app_tests().await;
    let recovered = call(
        tools,
        "apps_test_get",
        "recovered-copy",
        json!({"test_id":parallel["test_id"]}),
    )
    .await;
    assert_eq!(recovered["last_failure"], "apps.test_interrupted");
    assert_eq!(recovered["revision"], 1);
    assert!(private_root.join("a/data/nested/fixture.txt").is_file());
    assert!(!private_root.join("b").exists());
    let remove = json!({"test_id":parallel["test_id"],"expected_revision":1});
    assert_eq!(
        call(tools, "apps_test_remove", "parallel-delete", remove).await["ok"],
        true
    );
    assert!(!private_root.exists());
    let mut expiring = install.clone();
    expiring["request_id"] = json!("expiring");
    let expired = call(tools, "apps_test_create", "expiring-copy", expiring).await;
    let expired_root = processor
        .artifact_runtime_home
        .join("app-tests")
        .join(expired["test_id"].as_str().unwrap());
    let journal = expired_root.join("state.json");
    let mut state: JsonValue = serde_json::from_slice(&std::fs::read(&journal).unwrap()).unwrap();
    state["expires"] = json!(0);
    std::fs::write(&journal, serde_json::to_vec(&state).unwrap()).unwrap();
    processor.sweep_app_tests().await;
    assert!(!expired_root.exists());
    let root = processor.artifact_runtime_home.join("app-tests").join(id);
    let data = root.join("a/data/nested/fixture.txt");
    assert_eq!(std::fs::read_to_string(&data).unwrap(), "initial");
    std::fs::write(&data, "edited").unwrap();
    let mut update = install.clone();
    update["test_id"] = json!(id);
    update["expected_revision"] = json!(1);
    #[cfg(unix)]
    {
        // A failed data checkpoint must preserve the active version and never
        // follow a symlink out of the private installation.
        let link = root.join("a/data/broken-link");
        std::os::unix::fs::symlink("../package", &link).unwrap();
        let failure = call(tools, "apps_test_update", "test-rollback", update.clone()).await;
        assert_eq!(failure["ok"], false);
        assert_eq!(failure["restored"], true);
        assert_eq!(failure["revision"], 1);
        assert_eq!(std::fs::read_to_string(&data).unwrap(), "edited");
        std::fs::remove_file(link).unwrap();
    }
    let updated = call(tools, "apps_test_update", "test-update", update.clone()).await;
    assert_eq!(updated["revision"], 2, "{updated}");
    assert_eq!(
        std::fs::read_to_string(root.join("b/data/nested/fixture.txt")).unwrap(),
        "edited"
    );
    assert_eq!(
        call(tools, "apps_test_update", "stale-update", update).await["code"],
        "apps.test_conflict"
    );
    let reset = call(
        tools,
        "apps_test_reset",
        "test-reset",
        json!({"test_id":id,"expected_revision":2}),
    )
    .await;
    assert_eq!(reset["revision"], 3, "{reset}");
    assert_eq!(std::fs::read_to_string(&data).unwrap(), "initial");
    install["tested_id"] = json!(id);
    install["tested_revision"] = json!(2);
    assert_eq!(
        call(tools, "apps_install", "stale-test", install.clone()).await["code"],
        "apps.request_conflict"
    );
    install["tested_revision"] = json!(3);
    processor.app_runtime.set_test_recovery(previous);
    install
}
