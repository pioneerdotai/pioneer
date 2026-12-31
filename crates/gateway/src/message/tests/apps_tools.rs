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
    let next_request = cli_runtime_turn_start_request_with_capabilities(
        &generate_test_request_id("apps", "other"),
        next_thread,
        next_turn,
        &harness.runtime_id,
        kind,
        vec![json!(apps_selection())],
    );
    processor
        .process_request_for_connection(harness.connection_id, &next_request)
        .await;
    wait_for_task_cli_activation(&processor, next_turn).await;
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
    let result = call(tools, "apps_install", "install", install.clone()).await;
    assert_eq!(result["installed"], true, "{result}");
    assert!(result["runtime"]["state"].is_string());
    assert_eq!(result["app"]["components"].as_array().unwrap().len(), 1);
    let app_id = result["app_id"].as_str().unwrap();
    let app = json!({"app_id":app_id});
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
