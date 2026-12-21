//! One measurement per visible installation and runtime state. Never poll the catalog.
use super::*;
use pioneer_client::packages::runtime::PluginCommandOrigin;
use pioneer_protocol::{AppPreviewTarget, AppResourceUsage};

#[derive(Clone, PartialEq, Eq)]
struct Selection {
    workspace: String,
    origin: PluginCommandOrigin,
    target: AppPreviewTarget,
    runtime: Option<String>,
}

#[derive(Default)]
pub(super) struct DetailsUsage {
    selection: Option<Selection>,
    pub(super) value: Option<AppResourceUsage>,
    task: Option<Task<()>>,
}

impl PackageCatalogView {
    fn resource_selection(&self) -> Option<Selection> {
        let workspace = self.workspace.as_ref()?;
        if self.kind != pioneer_client::plugins::PackageKind::App
            || !self.window_active
            || self.route_child.is_some()
            || !self.connected()
            || !self.client.plugins_management_allowed(workspace)
        {
            return None;
        }
        let app = self.selected_plugin()?;
        app.resource_usage.as_ref()?;
        if app.state != "installed" {
            return None;
        }
        Some(Selection {
            workspace: workspace.clone(),
            origin: self.client.plugin_command_origin(),
            target: AppPreviewTarget {
                app_id: app.id.clone(),
                expected_revision: app.revision,
            },
            runtime: app.runtime_status.clone(),
        })
    }

    pub(super) fn sync_resource_usage(&mut self, cx: &mut Context<Self>) {
        let next = self.resource_selection();
        if self.usage.selection == next {
            return;
        }
        self.usage = DetailsUsage::default();
        cx.notify();
        let Some(selection) = next else { return };
        self.usage.selection = Some(selection.clone());
        let client = self.client.clone();
        let request = selection.clone();
        let executor = cx.background_executor().clone();
        self.usage.task = Some(cx.spawn(async move |view, cx| {
            let measured = executor
                .spawn(async move {
                    client.app_resource_usage(&request.origin, &request.workspace, &request.target)
                })
                .await;
            let _ = view.update(cx, |view, cx| {
                if view.resource_selection().as_ref() == Some(&selection) {
                    view.usage.value = Some(measured.ok().flatten().unwrap_or_default());
                    cx.notify();
                }
            });
        }));
    }
}
