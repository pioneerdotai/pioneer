use super::*;
use pioneer_protocol::PluginManagementIntent;

fn marker<'a>(item: &'a PluginItem, code: &str) -> Option<&'a str> {
    item.diagnostics
        .iter()
        .find(|d| d.code == code)
        .map(|d| d.message.as_str())
}

fn stage_label(phase: &str) -> String {
    t!(match phase {
        "prepared" => "apps.prepared",
        "switching" => "apps.switching",
        "components" => "apps.components",
        "validating" => "apps.validating",
        _ => "apps.repair_notice",
    })
    .to_string()
}

fn recovery_reason(code: &str) -> Option<String> {
    let key = match code {
        "apps.runtime_probe_failed" => "apps.runtime_failed",
        "apps.mcp_probe_failed" => "apps.mcp_failed",
        "apps.data_checkpoint_failed" => "apps.checkpoint_failed",
        "apps.stop_failed" | "apps.session_changed" => "apps.stop_failed",
        "apps.recovery_requires_manager" => "apps.manager_required",
        "plugins.interrupted" => "apps.gateway_interrupted",
        "apps.disk_capacity" | "apps.disk_capacity_unavailable" => "marketplace.capacity",
        "plugins.package_changed" | "plugins.package_rejected" => "marketplace.invalid_package",
        _ => return None,
    };
    Some(t!(key).to_string())
}

impl PackageCatalogView {
    pub(super) fn app_recovery(
        &self,
        item: &PluginItem,
        manage: bool,
        busy: bool,
        cx: &mut Context<Self>,
    ) -> Option<AnyElement> {
        if !manage || self.kind != pioneer_client::plugins::PackageKind::App {
            return None;
        }
        let mut card = v_flex()
            .p_3()
            .gap_2()
            .border_1()
            .border_color(cx.theme().border);
        let pending = marker(item, "app_update_pending");
        let removal = marker(item, "app_rollback_then_remove");
        let phase = pending
            .or(removal)
            .or_else(|| marker(item, "app_rollback_pending"));
        if phase.is_none()
            && !matches!(
                item.state.as_str(),
                "interrupted" | "updating" | "installing" | "removing"
            )
        {
            return None;
        }
        let label = if removal.is_some() {
            "apps.pending_removal"
        } else if pending.is_some() {
            "apps.update_interrupted"
        } else if phase.is_some() {
            "apps.rollback_pending"
        } else {
            "apps.repair_notice"
        };
        card = card.child(div().font_semibold().child(t!(label).to_string()));
        if let Some(previous) = marker(item, "app_previous_version").or(item.version.as_deref()) {
            card = card.child(format!("{}  {}", t!("apps.version"), previous));
        }
        if let Some(next) = marker(item, "app_target_version") {
            card = card.child(format!("{}  {}", t!("apps.target"), next));
        }
        if let Some(phase) = phase {
            card = card.child(stage_label(phase));
        }
        for code in ["app_update_failure", "app_recovery_failure"] {
            if let Some(reason) = marker(item, code).and_then(recovery_reason) {
                card = card.child(reason);
            }
        }
        if marker(item, "app_update_failure")
            .or_else(|| marker(item, "app_recovery_failure"))
            .is_some()
        {
            let id = item.id.clone();
            let expanded = self.marketplace.diagnostics.as_ref() == Some(&id);
            card = card.child(
                Button::new("app-diagnostics")
                    .label(
                        t!(if expanded {
                            "apps.hide_diagnostics"
                        } else {
                            "apps.show_diagnostics"
                        })
                        .to_string(),
                    )
                    .on_click(cx.listener(move |view, _, _, cx| {
                        view.marketplace.diagnostics = (!expanded).then(|| id.clone());
                        cx.notify();
                    })),
            );
        }
        if self.marketplace.diagnostics.as_ref() == Some(&item.id) {
            for (code, label) in [
                ("app_update_failure", "apps.update_error"),
                ("app_recovery_failure", "apps.recovery_error"),
            ] {
                if let Some(error) = marker(item, code) {
                    card =
                        card.child(div().text_sm().text_color(cx.theme().danger).child(format!(
                            "{} · {}",
                            t!(label),
                            error
                        )));
                }
            }
        }
        let resume = item.clone();
        card = card.child(
            Button::new("app-resume")
                .primary()
                .when(
                    pending.is_some() && self.marketplace.waiting.contains_key(&item.id),
                    |button| button.loading(true).tooltip(t!("apps.waiting").to_string()),
                )
                .disabled(busy)
                .label(
                    t!(if removal.is_some() {
                        "apps.finish_removal"
                    } else if pending.is_some() {
                        "apps.resume_update"
                    } else if phase.is_some() {
                        "apps.restore"
                    } else {
                        "plugins.continue"
                    })
                    .to_string(),
                )
                .on_click(cx.listener(move |view, _, _, cx| {
                    view.mutate(resume.clone(), PluginManagementIntent::Continue, cx)
                })),
        );
        if pending.is_some() {
            let cancel = item.clone();
            card = card.child(
                Button::new("app-abort-update")
                    .disabled(busy)
                    .label(t!("apps.cancel_update").to_string())
                    .on_click(cx.listener(move |view, _, _, cx| {
                        view.mutate(cancel.clone(), PluginManagementIntent::CancelUpdate, cx)
                    })),
            );
        }
        if phase.is_some()
            && removal.is_none()
            && !item
                .metadata
                .app
                .as_ref()
                .is_some_and(|app| app.registry_managed)
        {
            let recover = item.clone();
            let cancel = pending.is_some();
            card = card.child(
                Button::new("app-manual-repair")
                    .label(t!("apps.restore_then_manual").to_string())
                    .disabled(busy)
                    .on_click(cx.listener(move |view, _, _, cx| {
                        let intent = if cancel {
                            PluginManagementIntent::CancelUpdate
                        } else {
                            PluginManagementIntent::Continue
                        };
                        let id = recover.id.clone();
                        view.mutate(recover.clone(), intent, cx);
                        if view.presentation_error.is_none()
                            && let Some(workspace) = view.workspace.as_deref()
                            && let Some(publication) = view
                                .client
                                .packages(view.kind)
                                .plugin_details_publication(workspace, &id)
                            && let Some(operation) = publication.operations.get(&id)
                        {
                            view.marketplace.choose_after_repair = Some((id, operation.generation));
                        }
                    })),
            );
        }
        if removal.is_none() && item.state != "removing" {
            let remove = item.clone();
            card = card.child(
                Button::new("app-recovery-remove")
                    .label(t!("apps.remove_keep").to_string())
                    .disabled(busy)
                    .on_click(cx.listener(move |view, _, window, cx| {
                        view.confirm_removal(remove.clone(), true, window, cx);
                    })),
            );
        }
        Some(
            card.child(
                Button::new("app-recovery-refresh")
                    .label(t!("plugins.refresh").to_string())
                    .on_click(cx.listener(|view, _, _, cx| view.refresh(cx))),
            )
            .into_any_element(),
        )
    }
}
