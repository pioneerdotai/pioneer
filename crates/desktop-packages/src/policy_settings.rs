use super::*;
use gpui_kit::component::switch::Switch;

impl PackageCatalogView {
    pub(super) fn render_policy_settings(
        &self,
        plugin: &PluginItem,
        manage: bool,
        busy: bool,
        cx: &Context<Self>,
    ) -> AnyElement {
        use pioneer_desktop_foundation::{
            settings_divider, settings_group, settings_row, settings_section,
        };
        let disabled = !manage || busy || plugin.state != "installed";
        settings_section(
            t!(if self.kind == pioneer_client::plugins::PackageKind::App {
                "apps.details_settings.title"
            } else {
                "plugins.details_settings.title"
            })
            .to_string(),
            settings_group(cx)
                .child(settings_row(
                    t!("plugins.enabled").to_string(),
                    t!(if self.kind == pioneer_client::plugins::PackageKind::App {
                        "apps.details_settings.enabled_description"
                    } else {
                        "plugins.details_settings.enabled_description"
                    })
                    .to_string(),
                    Switch::new("plugin-settings-enabled")
                        .accessibility_label(t!("plugins.enabled").to_string())
                        .checked(plugin.enabled)
                        .disabled(disabled)
                        .on_click(cx.listener({
                            let plugin = plugin.clone();
                            move |view, _, _, cx| view.set_enabled(plugin.clone(), cx)
                        })),
                ))
                .when_some(plugin.resource_usage.as_ref(), |group, usage| {
                    let mut values = Vec::new();
                    if let Some(bytes) = usage.postgres_bytes {
                        values.push(format!("PostgreSQL {:.2} MiB", bytes as f64 / 1048576.0));
                    }
                    if let Some(count) = usage.postgres_connections {
                        values.push(
                            t!("apps.details_settings.connections", count = count).to_string(),
                        );
                    }
                    if let Some(bytes) = usage.kividb_bytes {
                        values.push(format!("KiviDB ≈ {:.2} MiB", bytes as f64 / 1048576.0));
                    }
                    group.child(settings_divider(cx)).child(settings_row(
                        t!("apps.details_settings.resources").to_string(),
                        if values.is_empty() {
                            t!("apps.details_settings.unavailable").to_string()
                        } else {
                            values.join(" · ")
                        },
                        div(),
                    ))
                })
                .when_some(plugin.auto_unload, |group, auto_unload| {
                    group.child(settings_divider(cx)).child(settings_row(
                        t!("apps.details_settings.auto_unload").to_string(),
                        t!("apps.details_settings.auto_unload_description").to_string(),
                        Switch::new("app-settings-auto-unload")
                            .accessibility_label(
                                t!("apps.details_settings.auto_unload").to_string(),
                            )
                            .checked(auto_unload)
                            .disabled(disabled)
                            .on_click(cx.listener({
                                let plugin = plugin.clone();
                                move |view, _, _, cx| {
                                    view.set_auto_unload(plugin.clone(), !auto_unload, cx)
                                }
                            })),
                    ))
                })
                .child(settings_divider(cx))
                .child(settings_row(
                    t!("plugins.implicit").to_string(),
                    t!(if self.kind == pioneer_client::plugins::PackageKind::App {
                        "apps.details_settings.implicit_description"
                    } else {
                        "plugins.details_settings.implicit_description"
                    })
                    .to_string(),
                    Switch::new("plugin-settings-implicit")
                        .accessibility_label(t!("plugins.implicit").to_string())
                        .checked(plugin.allow_implicit_invocation)
                        .disabled(disabled)
                        .on_click(cx.listener({
                            let plugin = plugin.clone();
                            move |view, _, _, cx| view.set_implicit(plugin.clone(), cx)
                        })),
                )),
        )
        .into_any_element()
    }
}
