use super::*;
use gpui_kit::component::menu::{ContextMenuExt, PopupMenuItem};
use pioneer_client::navigation::SemanticDestination;

impl PackageCatalogView {
    pub(super) fn render_catalog_header(&self, cx: &mut Context<Self>) -> AnyElement {
        let available = self.workspace.is_some() && self.connected();
        let install = self
            .workspace
            .as_deref()
            .is_some_and(|workspace| self.client.plugins_management_allowed(workspace))
            .then(|| {
                let label = t!("plugins.install").to_string();
                pioneer_desktop_foundation::catalog_header_install_button(
                    "packages-header-install",
                    label.clone(),
                    !available || self.busy(cx) || self.applying_update.is_some(),
                    cx,
                )
                .when(
                    self.kind != pioneer_client::plugins::PackageKind::App,
                    |button| button.tooltip(label),
                )
                .on_click(cx.listener(|view, _, _, cx| view.begin_install(cx)))
            });
        pioneer_desktop_foundation::catalog_list_header(
            t!(if self.kind == pioneer_client::plugins::PackageKind::App {
                "apps.title"
            } else {
                "plugins.title"
            })
            .to_string(),
            install,
            t!("plugins.refresh").to_string(),
            !available || self.input.busy,
            cx.listener(|view, _, _, cx| view.refresh(cx)),
        )
    }

    pub(super) fn render_list(&self, window: &Window, cx: &mut Context<Self>) -> AnyElement {
        let show_empty = self.input.loaded
            && self.input.error.is_none()
            && self.input.plugins.is_empty()
            && self.connected()
            && self.readable()
            && !self.upload.read(cx).active()
            && self
                .upload
                .read(cx)
                .publication()
                .is_none_or(|upload| upload.plugin_preview.is_none())
            && self.installation_error(cx).is_none();
        let list = v_flex()
            .w_full()
            .when(show_empty, |list| list.h_full())
            .p_6()
            .pt_2()
            .gap_3()
            .when(self.upload.read(cx).active(), |view| {
                view.child(self.upload.clone())
            })
            .children(self.upload_recovery(cx))
            .children(self.install_preview(cx))
            .when_some(self.installation_error(cx), |list, error| {
                list.child(div().text_sm().text_color(cx.theme().danger).child(error))
            })
            .when(self.initial_loading(), |list| {
                list.child(
                    div()
                        .text_sm()
                        .text_color(cx.theme().muted_foreground)
                        .child(
                            t!(if self.kind == pioneer_client::plugins::PackageKind::App {
                                "apps.loading"
                            } else {
                                "plugins.loading"
                            })
                            .to_string(),
                        ),
                )
            })
            .when(self.connected() && !self.readable(), |view| {
                view.child(div().text_sm().child(self.access_label()))
            })
            .when(!self.connected(), |view| {
                view.child(div().text_sm().child(t!("plugins.offline").to_string()))
            })
            .when(self.input.error.is_some(), |list| {
                list.child(
                    div().text_sm().text_color(cx.theme().danger).child(
                        t!(if self.kind == pioneer_client::plugins::PackageKind::App {
                            "apps.error"
                        } else {
                            "plugins.error"
                        })
                        .to_string(),
                    ),
                )
            })
            .when(show_empty, |list| list.child(self.render_empty_state(cx)))
            .when(!self.input.plugins.is_empty(), |list| {
                if self.kind == pioneer_client::plugins::PackageKind::App {
                    list.child(self.render_installed_apps(window, cx))
                } else {
                    list.child(
                        v_flex().w_full().children(
                            self.input
                                .plugins
                                .iter()
                                .map(|plugin| self.render_plugin_row(plugin, cx)),
                        ),
                    )
                }
            });
        v_flex()
            .id("plugins-list-scroll")
            .size_full()
            .min_w_0()
            .min_h_0()
            .overflow_y_scrollbar()
            .child(list)
            .into_any_element()
    }
}

impl PackageCatalogView {
    fn render_installed_apps(&self, window: &Window, cx: &mut Context<Self>) -> Div {
        let rem = window.rem_size();
        let gap = rem;
        let width = window.viewport_size().width - self.sidebar_width - rem * 3.;
        let columns = ((width + gap) / (rem * 7. + gap)).floor().max(1.) as u16;
        div().grid().w_full().grid_cols(columns).gap_4().children(
            self.input
                .plugins
                .iter()
                .map(|app| self.render_installed_app(app, cx)),
        )
    }

    fn render_installed_app(&self, app: &PluginItem, cx: &mut Context<Self>) -> AnyElement {
        let id = app.id.clone();
        let name = app
            .metadata
            .name_for_locale(&app.name, &rust_i18n::locale());
        let logo = app.metadata.logo_for_theme(cx.theme().mode.is_dark());
        let icon = if logo.is_some() {
            self.plugin_images
                .element(logo)
                .size_full()
                .into_any_element()
        } else {
            Icon::new(IconName::Globe).size_7().into_any_element()
        };
        let open_id = id.clone();
        let menu_id = id.clone();
        let owner = cx.weak_entity();
        let can_remove = self.can_remove_installed_app(&id, cx);
        let has_error = self.input.operations.get(&id).is_some_and(|operation| {
            operation.uncertain
                || operation
                    .error
                    .as_deref()
                    .is_some_and(|code| code != "apps.in_use")
        });
        div()
            .id(SharedString::from(format!("installed-app-{id}")))
            .context_menu(move |menu, _, _| {
                let settings_id = menu_id.clone();
                let remove_id = menu_id.clone();
                let settings_owner = owner.clone();
                let remove_owner = owner.clone();
                menu.item(
                    PopupMenuItem::new(t!("apps.details_settings.title").to_string()).on_click(
                        move |_, _, cx| {
                            let _ = settings_owner.update(cx, |view, cx| {
                                if matches!(
                                    view.client.navigation_snapshot().destination(),
                                    SemanticDestination::Apps
                                ) && view.input.plugins.iter().any(|app| app.id == settings_id)
                                {
                                    view.select_plugin(Some(settings_id.clone()), cx);
                                }
                            });
                        },
                    ),
                )
                .separator()
                .item(
                    PopupMenuItem::new(t!("plugins.remove").to_string())
                        .danger()
                        .disabled(!can_remove)
                        .on_click(move |_, window, cx| {
                            let _ = remove_owner.update(cx, |view, cx| {
                                if view.can_remove_installed_app(&remove_id, cx)
                                    && let Some(app) = view
                                        .input
                                        .plugins
                                        .iter()
                                        .find(|app| app.id == remove_id)
                                        .cloned()
                                {
                                    view.confirm_remove(app, window, cx);
                                }
                            });
                        }),
                )
            })
            .child(
                Button::new("installed-app-open")
                    .text()
                    .w_full()
                    .h_auto()
                    .p_0()
                    .accessibility_label(name.clone())
                    .child(
                        v_flex()
                            .w_full()
                            .min_w_0()
                            .items_center()
                            .justify_center()
                            .gap_2()
                            .child(pioneer_desktop_foundation::catalog_icon(
                                div()
                                    .size_full()
                                    .flex()
                                    .items_center()
                                    .justify_center()
                                    .bg(cx.theme().secondary)
                                    .child(icon),
                                rems(3.),
                            ))
                            .child(
                                div()
                                    .max_w(relative(1.))
                                    .text_xs()
                                    .font_medium()
                                    .text_center()
                                    .truncate()
                                    .when(has_error, |label| label.text_color(cx.theme().danger))
                                    .child(name),
                            ),
                    )
                    .on_click(cx.listener(move |view, _, _, cx| {
                        if !matches!(
                            view.client.navigation_snapshot().destination(),
                            SemanticDestination::Apps
                        ) {
                            return;
                        }
                        let Some(app) = view.input.plugins.iter().find(|app| app.id == open_id)
                        else {
                            return;
                        };
                        if app.enabled
                            && app.state == "installed"
                            && view.connected()
                            && app.metadata.app.as_ref().is_some_and(|app| app.has_ui)
                            && let Some(workspace_id) = view.workspace.clone()
                        {
                            cx.emit(PackageCatalogEvent::OpenApp {
                                workspace_id,
                                app_id: open_id.clone(),
                            });
                        } else {
                            view.select_plugin(Some(open_id.clone()), cx);
                        }
                    })),
            )
            .into_any_element()
    }

    pub(super) fn can_remove_installed_app(&self, id: &str, cx: &App) -> bool {
        matches!(
            self.client.navigation_snapshot().destination(),
            SemanticDestination::Apps
        ) && self.workspace.as_deref().is_some_and(|workspace| {
            self.client.plugins_management_allowed(workspace)
                && !self.marketplace.waiting.contains_key(id)
                && self.input.operations.get(id).is_none_or(|operation| {
                    !operation.busy
                        && (!operation.uncertain
                            || self
                                .client
                                .packages(self.kind)
                                .plugin_parent_recovery_available(workspace, id))
                })
        }) && !self.busy(cx)
    }

    fn render_plugin_row(&self, plugin: &PluginItem, cx: &mut Context<Self>) -> AnyElement {
        let id = plugin.id.clone();
        let owner = cx.weak_entity();
        let card = pioneer_desktop_foundation::CatalogCard::new(
            plugin
                .metadata
                .name_for_locale(&plugin.name, &rust_i18n::locale()),
        )
        .icon(
            self.plugin_images
                .element(plugin.metadata.logo_for_theme(cx.theme().mode.is_dark())),
        )
        .description(
            plugin
                .metadata
                .description_for_locale(plugin.description.as_deref(), &rust_i18n::locale())
                .unwrap_or_default(),
        )
        .metadata(format!(
            "{} {} · {}",
            t!("plugins.version"),
            plugin.version.as_deref().unwrap_or("-"),
            t!("plugins.component_count", count = plugin.components.len())
        ))
        .when_some(
            crate::details::summary_status(plugin, self.kind),
            |card, status| {
                card.status(
                    status_label(status),
                    crate::details::status_color(status, cx),
                )
            },
        );
        v_flex()
            .w_full()
            .pb_2p5()
            .child(
                Button::new(SharedString::from(format!("plugin-{}", plugin.id)))
                    .accessibility_label(plugin.name.clone())
                    .cursor_default()
                    .text()
                    .w_full()
                    .h_auto()
                    .p_0()
                    .justify_start()
                    .rounded_lg()
                    .text_color(cx.theme().foreground)
                    .child(card)
                    .on_click(move |_, _, cx| {
                        let _ =
                            owner.update(cx, |view, cx| view.select_plugin(Some(id.clone()), cx));
                    }),
            )
            .into_any_element()
    }

    fn render_empty_state(&self, cx: &mut Context<Self>) -> AnyElement {
        let can_manage = self
            .workspace
            .as_deref()
            .is_some_and(|workspace| self.client.plugins_management_allowed(workspace));
        let install = can_manage.then(|| {
            Button::new("plugins-empty-install")
                .text()
                .group("plugins-empty-install-btn")
                .accessibility_label(t!("plugins.install").to_string())
                .disabled(self.busy(cx) || self.applying_update.is_some())
                .on_click(cx.listener(|view, _, _, cx| view.begin_install(cx)))
        });
        pioneer_desktop_foundation::catalog_empty_state(
            t!(if self.kind == pioneer_client::plugins::PackageKind::App {
                "apps.empty"
            } else {
                "plugins.empty"
            })
            .to_string(),
            t!(if self.kind == pioneer_client::plugins::PackageKind::App {
                "apps.empty_description"
            } else {
                "plugins.empty_description"
            })
            .to_string(),
            install,
            cx,
        )
    }
}
