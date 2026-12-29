use super::registry::{default_registry, load_registry, load_registry_for_runtime, save_registry};
use super::runtime::is_same_gateway_version;
use pioneer_client::gateway::{
    registry::CURRENT_GATEWAY_REGISTRY_VERSION,
    types::{GatewayEndpoint, GatewayEndpointKind},
};
use pioneer_config::{
    AppConfig, DesktopConfig, GatewayArtifactsConfig, GatewayAuthConfig,
    GatewayCliAgentRuntimeConfig, GatewayCliAgentRuntimeInstancesConfig,
    GatewayComputerUseToolsConfig, GatewayConfig, GatewayDatabaseConfig, GatewayMemoryConfig,
    GatewayProviderConfig, GatewayRuntimeConfig, GatewaySkillsConfig, GatewayThreadConfig,
    GatewayToolLoopBudgetConfig, GatewayToolRetryBudgetConfig, GatewayToolsConfig,
    GatewayVoiceConfig, GatewayWebToolsConfig, InstallConfig,
};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

#[test]
fn gateway_version_comparison_requires_full_version_match() {
    assert!(is_same_gateway_version("0.1.0", "0.1.0"));
    assert!(is_same_gateway_version("v1.2.3", "1.2.3"));
    assert!(!is_same_gateway_version("1.2.3", "1.2.4"));
    assert!(!is_same_gateway_version("1.2.3-beta.1", "1.2.3"));
    assert!(!is_same_gateway_version("nightly", "1.0.0"));
}

#[test]
fn load_registry_creates_file_and_persists_default_state() {
    let config = test_config();
    let temp_dir = unique_temp_dir();
    fs::create_dir_all(&temp_dir).expect("failed to create test temp dir");

    let registry_path = temp_dir.join(config.desktop.gateway.registry_file_name.as_str());
    let registry = load_registry(&registry_path, &config).expect("failed to load registry");

    assert!(registry_path.exists());
    assert_eq!(registry.version, CURRENT_GATEWAY_REGISTRY_VERSION);
    let local = registry.local.as_ref().expect("desktop local gateway");
    assert_eq!(local.id, config.desktop.gateway.local_gateway_id);
    assert_eq!(local.gateway_base_url.as_str(), "http://127.0.0.1:17878/");
    assert!(local.session_ref.is_none());
    assert!(local.server_gateway_id.is_none());
    assert!(registry.active_gateway_id.is_none());
    let content = fs::read_to_string(&registry_path).expect("read registry");
    assert!(!content.contains("auth_token_ref"));
    assert!(!content.contains("auth_token ="));
    assert!(!content.contains("refresh_token"));

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let mode = fs::metadata(&registry_path)
            .expect("registry metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }

    let _ = fs::remove_dir_all(&temp_dir);
}

#[test]
fn load_registry_rejects_unsupported_registry_version() {
    rust_i18n::set_locale("en");

    let config = test_config();
    let temp_dir = unique_temp_dir();
    fs::create_dir_all(&temp_dir).expect("failed to create test temp dir");

    let registry_path = temp_dir.join(config.desktop.gateway.registry_file_name.as_str());
    fs::write(
        &registry_path,
        r#"
version = 99
active_gateway_id = "local"

[local]
id = "local"
name = "Local Gateway"
gateway_base_url = "0.0.0.0:17878"
kind = "local"
service_name = "com.pioneer.gateway"
"#,
    )
    .expect("failed to write unsupported-version registry");

    let error = load_registry(&registry_path, &config)
        .expect_err("unsupported registry version should be rejected");
    assert!(
        format!("{error:#}").contains("unsupported gateway registry version"),
        "unexpected error: {error:#}"
    );

    let _ = fs::remove_dir_all(&temp_dir);
}

#[test]
fn load_registry_accepts_current_v3_registry() {
    rust_i18n::set_locale("en");

    let config = test_config();
    let temp_dir = unique_temp_dir();
    fs::create_dir_all(&temp_dir).expect("failed to create test temp dir");

    let registry_path = temp_dir.join(config.desktop.gateway.registry_file_name.as_str());
    fs::write(
        &registry_path,
        r#"
version = 3
active_gateway_id = "local"

[local]
id = "local"
name = "Local Gateway"
gateway_base_url = "http://127.0.0.1:17878/"
kind = "local"
service_name = "com.pioneer.gateway"
"#,
    )
    .expect("failed to write current registry");

    let registry = load_registry(&registry_path, &config).expect("v3 registry should load");
    assert_eq!(registry.version, 3);
    assert!(registry.installation_id.is_some());

    let _ = fs::remove_dir_all(&temp_dir);
}

#[test]
fn v2_registry_is_migrated_and_immediately_persisted_as_v3() {
    let config = test_config();
    let temp_dir = unique_temp_dir();
    fs::create_dir_all(&temp_dir).expect("failed to create test temp dir");
    let registry_path = temp_dir.join(config.desktop.gateway.registry_file_name.as_str());
    fs::write(
        &registry_path,
        r#"
version = 2
active_gateway_id = "remote-123"

[local]
id = "local"
name = "Old Local"
address = "ws://0.0.0.0:17878"
kind = "local"
workspace_id = "workspace-local"
service_name = "com.pioneer.gateway"

[[remotes]]
id = "remote-123"
name = "Old Remote"
address = "wss://old.example"
kind = "remote"
workspace_id = "workspace-remote"

[[remotes]]
id = "remote-456"
name = "Other Remote"
address = "ws://192.0.2.10:17878"
kind = "remote"
"#,
    )
    .expect("write v2 registry");

    let loaded = load_registry_for_runtime(&registry_path, &config)
        .expect("unambiguous v2 registry should migrate");
    let registry = loaded.registry;
    assert_eq!(registry.version, 3);
    assert_eq!(registry.active_gateway_id.as_deref(), Some("remote-123"));
    assert_eq!(registry.remotes.len(), 2);
    assert_eq!(registry.remotes[0].name, "Old Remote");
    assert_eq!(
        registry.remotes[0].gateway_base_url.as_str(),
        "https://old.example/"
    );
    assert_eq!(
        registry.remotes[0].workspace_id.as_deref(),
        Some("workspace-remote")
    );
    let persisted = fs::read_to_string(&registry_path).expect("read migrated registry");
    assert!(persisted.contains("version = 3"));
    assert!(persisted.contains("gateway_base_url"));
    assert!(!persisted.contains("address ="));
    assert!(persisted.contains("Old Remote"));
    assert!(persisted.contains("Other Remote"));

    let _ = fs::remove_dir_all(&temp_dir);
}

#[test]
fn v2_custom_websocket_path_surfaces_reconfiguration() {
    let config = test_config();
    let temp_dir = unique_temp_dir();
    fs::create_dir_all(&temp_dir).expect("create temp dir");
    let registry_path = temp_dir.join(config.desktop.gateway.registry_file_name.as_str());
    fs::write(
        &registry_path,
        r#"
version = 2
active_gateway_id = "custom"

[[remotes]]
id = "custom"
name = "Custom"
address = "wss://relay.example/socket"
kind = "remote"
"#,
    )
    .expect("write v2 registry");
    let error = load_registry_for_runtime(&registry_path, &config)
        .expect_err("custom WS path must require reconfiguration");
    assert!(format!("{error:#}").contains("custom"));
    assert!(
        fs::read_to_string(&registry_path)
            .unwrap()
            .contains("version = 2")
    );
    let _ = fs::remove_dir_all(temp_dir);
}

#[test]
fn registry_serialization_contains_session_binding_without_credentials() {
    let endpoint = GatewayEndpoint {
        id: "remote-123".to_owned(),
        name: "Remote".to_owned(),
        gateway_base_url: pioneer_client::gateway::endpoint::GatewayBaseUrl::parse_presentation(
            "127.0.0.1:22000",
        )
        .unwrap(),
        kind: GatewayEndpointKind::Remote,
        session_ref: Some("remote-123".to_owned()),
        server_gateway_id: Some(
            pioneer_protocol::GatewayId::new("G00000000000000000001").expect("GatewayId"),
        ),
        workspace_id: None,
        service_name: None,
    };

    let content = toml::to_string_pretty(&endpoint).expect("serialize endpoint");

    assert!(content.contains("session_ref"));
    assert!(content.contains("server_gateway_id"));
    assert!(!content.contains("auth_token_ref"));
    assert!(!content.contains("auth_token ="));
    assert!(!content.contains("refresh_token"));
}

#[test]
fn endpoint_deserialization_rejects_any_persisted_credential_field() {
    for field in [
        r#"auth_token = "secret-token""#,
        r#"auth_token_ref = "old-secret-ref""#,
        r#"refresh_token = "prf_secret""#,
    ] {
        let content = format!(
            r#"
id = "remote-123"
name = "Remote"
gateway_base_url = "http://127.0.0.1:22000/"
kind = "remote"
{field}
"#
        );
        let error = toml::from_str::<GatewayEndpoint>(content.as_str())
            .expect_err("persisted credential field should be rejected");
        assert!(
            error.to_string().contains("unknown field"),
            "unexpected error for {field}: {error}"
        );
    }
}

#[test]
fn save_registry_never_serializes_credentials() {
    let config = test_config();
    let temp_dir = unique_temp_dir();
    fs::create_dir_all(&temp_dir).expect("failed to create test temp dir");
    let registry_path = temp_dir.join(config.desktop.gateway.registry_file_name.as_str());
    let registry = default_registry(&config).expect("default registry");

    save_registry(&registry_path, &registry).expect("save registry");
    save_registry(&registry_path, &registry).expect("replace registry atomically");

    let content = fs::read_to_string(&registry_path).expect("read registry");
    assert!(!content.contains("auth_token_ref"));
    assert!(!content.contains("auth_token ="));
    assert!(!content.contains("refresh_token"));
    assert_eq!(
        fs::read_dir(&temp_dir)
            .expect("read registry directory")
            .count(),
        1,
        "successful registry writes must not leave temporary siblings"
    );

    let _ = fs::remove_dir_all(&temp_dir);
}

pub(crate) fn test_config() -> AppConfig {
    AppConfig {
        home_directory: ".pioneer.test".to_owned(),
        install_state_file_name: "install-state.toml".to_owned(),
        install: InstallConfig {
            unix_root_directory_name: "pioneer-test".to_owned(),
            macos_root_directory_name: "PioneerTest".to_owned(),
            windows_root_directory_name: "PioneerTest".to_owned(),
            managed_directory_name: "managed-test".to_owned(),
            binary_name: "pioneer-test".to_owned(),
            command_name: "pioneer-test".to_owned(),
            macos_background_item_name: "Pioneer Test".to_owned(),
            macos_associated_bundle_identifier: "ai.pioneer.test".to_owned(),
        },
        gateway: GatewayConfig {
            app_idle_timeout_secs: pioneer_config::DEFAULT_APP_IDLE_TIMEOUT_SECS,
            settings_version: 1,
            settings_file_name: "gateway-settings.toml".to_owned(),
            service_name: "com.pioneer.gateway".to_owned(),
            legacy_service_names: Vec::new(),
            listen_addr: "0.0.0.0:17878".to_owned(),
            trusted_proxy_peers: Vec::new(),
            app_view_domain: None,
            relay_app_views: false,
            outbound_queue_capacity: 128,
            outbound: Default::default(),
            keepawake: false,
            telemetry: Default::default(),
            thread: GatewayThreadConfig {
                parallel_catalog_reads: pioneer_config::default_parallel_catalog_reads(),
                recent_window_hours: pioneer_config::default_recent_window_hours(),
                default_model: Some("gpt-5.4".to_owned()),
                default_model_provider: Some("openai".to_owned()),
                summary_model: None,
                summary_model_provider: None,
                title_model: None,
                title_model_provider: None,
                max_context_tokens: 128_000,
                response_reserve_tokens: 16_000,
            },
            tools: GatewayToolsConfig {
                web: GatewayWebToolsConfig::default(),
                computer_use: GatewayComputerUseToolsConfig::default(),
                budget: GatewayToolLoopBudgetConfig::default(),
                execution_windows: Some(pioneer_config::GatewayExecutionWindowsConfig::default()),
                retry: GatewayToolRetryBudgetConfig::default(),
            },
            tasks: Default::default(),
            skills: GatewaySkillsConfig::default(),
            cli_agent_runtime: GatewayCliAgentRuntimeConfig::default(),
            cli_agent_runtimes: GatewayCliAgentRuntimeInstancesConfig::default(),
            remote_access: Default::default(),
            voice: GatewayVoiceConfig::default(),
            calls: Default::default(),
            provider: GatewayProviderConfig::default(),
            database: GatewayDatabaseConfig {
                index_maintenance: true,
                development_url: None,
                max_connections: 10,
                connect_timeout_ms: 5_000,
                acquire_timeout_ms: 5_000,
                idle_timeout_ms: 30_000,
                sqlx_logging: false,
            },
            memory: GatewayMemoryConfig::default(),
            thread_episodic: Default::default(),
            hooks: Default::default(),
            artifacts: GatewayArtifactsConfig::default(),
            resilience: Default::default(),
            context_compaction: Default::default(),
            auth: GatewayAuthConfig {
                jwt_issuer: "pioneer".to_owned(),
                jwt_audience: "pioneer-clients".to_owned(),
                secret_size_bytes: 64,
                ..GatewayAuthConfig::default()
            },
        },
        desktop: DesktopConfig {
            mcp_oauth: Default::default(),
            gateway: GatewayRuntimeConfig {
                connect_timeout_ms: 300,
                startup_timeout_ms: 10_000,
                poll_interval_ms: 200,
                ws_ping_interval_ms: 10_000,
                ws_pong_timeout_ms: 30_000,
                ws_reconnect_initial_ms: 500,
                ws_reconnect_max_ms: 10_000,
                ws_reconnect_jitter_percent: 20,
                registry_file_name: "gateway_registry.toml".to_owned(),
                local_gateway_id: "local".to_owned(),
            },
        },
    }
}

pub(crate) fn unique_temp_dir() -> PathBuf {
    static NEXT_ID: AtomicU64 = AtomicU64::new(1);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before unix epoch")
        .as_nanos();
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);

    std::env::temp_dir().join(format!("pioneer-gateway-tests-{nanos}-{id}"))
}
