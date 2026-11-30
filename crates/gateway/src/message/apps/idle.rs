//! Runtime-use accounting and the persisted workspace policy for idle Apps.
use super::super::*;
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
};
use tokio::time::Instant;

pub(crate) struct AppIdleSettings {
    pub(crate) default_timeout: NonZeroU32,
    pub(crate) workspace_timeouts: BTreeMap<String, NonZeroU32>,
    pub(crate) opted_out: BTreeMap<String, BTreeSet<String>>,
}

impl Default for AppIdleSettings {
    fn default() -> Self {
        Self {
            default_timeout: pioneer_config::DEFAULT_APP_IDLE_TIMEOUT_SECS,
            workspace_timeouts: BTreeMap::new(),
            opted_out: BTreeMap::new(),
        }
    }
}

impl AppIdleSettings {
    pub(super) fn timeout(&self, workspace: &str, app: &str) -> Option<Duration> {
        if self
            .opted_out
            .get(workspace)
            .is_some_and(|apps| apps.contains(app))
        {
            return None;
        }
        Some(Duration::from_secs(u64::from(
            self.workspace_timeouts
                .get(workspace)
                .copied()
                .unwrap_or(self.default_timeout)
                .get(),
        )))
    }
}

impl MessageProcessor {
    pub(crate) fn apply_app_idle_settings(
        &self,
        config: &pioneer_config::GatewayConfig,
        settings: &crate::settings::GatewaySettings,
    ) {
        self.app_idle_settings
            .send_replace(settings.app_idle_settings(config));
    }

    pub(in crate::message) fn app_auto_unload_enabled(&self, workspace: &str, app: &str) -> bool {
        self.app_idle_settings
            .borrow()
            .timeout(workspace, app)
            .is_some()
    }

    pub(in crate::message) async fn persist_app_auto_unload(
        &self,
        workspace: &str,
        app: &str,
        enabled: bool,
    ) -> anyhow::Result<()> {
        let _settings_guard = self.gateway_settings_update_lock.lock().await;
        #[cfg(not(test))]
        let config = pioneer_config::AppConfig::load()?;
        #[cfg(test)]
        let config = crate::isolated_test_app_config()?;
        let file_name = crate::settings::normalize_settings_file_name(
            config.gateway.settings_file_name.as_str(),
        )?;
        let path = self.artifact_runtime_home.join(&file_name);
        let mut settings = crate::settings::load_or_create_gateway_settings(
            &path,
            config.gateway.settings_version,
            &file_name,
        )?;
        settings.set_app_auto_unload(workspace, app, enabled);
        let before = self.app_auto_unload_enabled(workspace, app);
        let saved = crate::settings::save_gateway_settings(&path, &settings);
        let (actual, saved) = match saved {
            Ok(()) => (settings, Ok(())),
            Err(error) => {
                match crate::settings::read_gateway_settings(&path, config.gateway.settings_version)
                {
                    Ok(actual) => (actual, Err(error)),
                    Err(read_error) => {
                        return Err(error.context(format!(
                            "failed to confirm Gateway settings after save error: {read_error:#}"
                        )));
                    }
                }
            }
        };
        self.apply_app_idle_settings(&config.gateway, &actual);
        if before && !self.app_auto_unload_enabled(workspace, app) {
            // A suspended App has no execution watching policy updates.
            // Hand off the committed opt-out before the RPC can be cancelled.
            self.crud_store
                .database_connection()
                .work_signal("apps.lifecycle")
                .notify();
        }
        saved
    }
}

pub(super) struct AppActivity {
    state: std::sync::Mutex<ActivityState>,
    pub(super) changed: tokio::sync::Notify,
}

struct ActivityState {
    holds: usize,
    idle_since: Instant,
}

impl Default for AppActivity {
    fn default() -> Self {
        Self {
            state: std::sync::Mutex::new(ActivityState {
                holds: 0,
                idle_since: Instant::now(),
            }),
            changed: tokio::sync::Notify::new(),
        }
    }
}

impl AppActivity {
    pub(super) fn hold(self: &Arc<Self>) -> AppActivityHold {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .holds += 1;
        self.changed.notify_one();
        AppActivityHold(self.clone())
    }

    pub(super) fn became_ready(&self) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .idle_since = Instant::now();
    }

    pub(super) fn idle_since(&self) -> Option<Instant> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (state.holds == 0).then_some(state.idle_since)
    }
}

/// Dropping a view grant or a completed/cancelled tool call releases its use.
pub(crate) struct AppActivityHold(Arc<AppActivity>);

impl Drop for AppActivityHold {
    fn drop(&mut self) {
        let mut state = self
            .0
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.holds -= 1;
        if state.holds == 0 {
            state.idle_since = Instant::now();
            self.0.changed.notify_one();
        }
    }
}
