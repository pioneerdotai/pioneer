//! Exercise the shared native handler and frozen CLI bindings against the
//! same authorized execution. No provider process or managed App VM is needed.
use super::cli_task_tools::{invoke_task as invoke_cli, wait_for_task_cli_activation};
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
fn selected_apps_reads_share_inventory_scope_and_revocation() {
    run_standard_stack_message_test("Apps skill reads", async {
        for kind in [
            CLIAgentRuntimeKind::Codex,
            CLIAgentRuntimeKind::Claude,
            CLIAgentRuntimeKind::OpenCode,
            CLIAgentRuntimeKind::Acp,
        ] {
            Box::pin(exercise_cli(kind)).await;
        }
    });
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
    wait_for_task_cli_activation(&processor, turn).await;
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
    assert_eq!(list["apps"].as_array().unwrap().len(), 1);
    assert_eq!(list["apps"][0]["id"], app);
    assert_eq!(list["apps"][0]["description"], "App regression");
    assert_eq!(list["apps"][0]["version"], "1.0.0");
    assert_eq!(list["apps"][0]["components"].as_array().unwrap().len(), 1);
    assert_eq!(list["apps"][0]["components"][0]["kind"], "skill");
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
            assert!(native["metadata"].is_object());
            assert_eq!(native["components"], list["apps"][0]["components"]);
            assert_eq!(native["description"], list["apps"][0]["description"]);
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
    assert_eq!(current["apps"][0]["id"], app);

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
    let denied = invoke_cli(&processor, turn, "revoked", "apps_list", json!({})).await;
    assert!(denied.is_err() || denied.unwrap().is_error);
}

// Exercise thread/start and turn/start through the ordinary Gateway pump.
// Only the authenticated principal and the provider responses are fixtures.
#[test]
fn selected_apps_in_a_user_thread_over_websocket() {
    run_standard_stack_message_test("Apps WebSocket thread", async {
        use axum::{Router, extract::ws::WebSocketUpgrade, routing::get};
        use futures_util::{SinkExt, StreamExt};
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
            .insert("sequenced-tools", model.clone())
            .unwrap();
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
        timeout(Duration::from_secs(45), async {
            for (method, params) in [
                ("workspace/select", json!({"workspace_id":harness.workspace_id,"make_current":true})),
                ("thread/start",json!({
                    "thread_id":thread,"workspace_id":harness.workspace_id,
                    "name":"Apps discovery","model":"native-model","model_provider":"sequenced-tools",
                    "sandbox":SandboxMode::FullAccess,"mode":"Agent","origin_kind":ThreadOriginKind::Collaborative,
                    "sidebar_visibility":"visible","visibility":"workspace"
                })),
                ("turn/start",json!({
                    "thread_id":thread,"turn_id":turn,
                    "input":[{"type":"text","text":"Inspect the Gateway and my installed Apps."}],
                    "capabilities":[apps_selection()]
                })),
            ] {
                let id = generate_test_request_id("apps",method);
                let message = json!({"jsonrpc":"2.0","id":id,"method":method,"params":params});
                client.send(Frame::Text(message.to_string().into())).await.unwrap();
                loop {
                    if let Frame::Text(text) = client.next().await.unwrap().unwrap() {
                        let value: JsonValue = serde_json::from_str(&text).unwrap();
                        if value["id"] == id {
                            assert!(value.get("error").is_none(),"{method} failed: {value}");
                            break;
                        }
                    }
                }
            }
            loop {
                if let Frame::Text(text) = client.next().await.unwrap().unwrap()
                    && text.contains("Apps discovery completed") {
                    break;
                }
            }
        }).await.expect("four Apps results must reach the native provider over a normal turn");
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
