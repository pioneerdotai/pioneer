use super::*;
use gpui_kit::component::{
    input::{Input, InputEvent, InputState},
    spinner::Spinner,
    tab::TabBar,
};
use pioneer_protocol::{
    AppCatalogEntry, AppCatalogInstallation, AppPreviewTarget, AppsCatalogInstallParams,
    AppsCatalogParams,
};
use std::collections::HashMap;

#[cfg(test)]
type TestCatalogPage = std::sync::Arc<
    dyn Fn(
            AppsCatalogParams,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = anyhow::Result<pioneer_protocol::AppsCatalogPage>>
                    + Send,
            >,
        > + Send
        + Sync,
>;

#[derive(Default)]
pub(super) struct Marketplace {
    pub(super) visible: bool,
    pub(super) in_apps: bool,
    pub(super) tab_selected: bool,
    pub(super) loaded: bool,
    pub(super) apps: Vec<AppCatalogEntry>,
    #[cfg(test)]
    pub(super) test_page: Option<TestCatalogPage>,
    search: Option<Entity<InputState>>,
    search_subscription: Option<Subscription>,
    request: Option<Task<()>>,
    changes: HashMap<String, Task<()>>,
    pub(super) refresh_queued: bool,
    pub(super) catalog_failed: bool,
    pub(super) errors: HashMap<String, String>,
}

impl Marketplace {
    pub(super) fn select_tab(&mut self, store: bool) {
        self.visible = store;
        self.tab_selected = true;
    }
}

fn error_label(error: &anyhow::Error) -> String {
    let code = pioneer_client::rpc::json_rpc_response_error(error).and_then(|error| match error {
        pioneer_client::rpc::JsonRpcResponseError::Server { message, .. } => Some(message.as_str()),
        _ => None,
    });
    match code {
        Some(
            "apps.registry_verification_failed"
            | "apps.package_rejected"
            | "plugins.package_rejected",
        ) => t!("marketplace.invalid_package").to_string(),
        Some(
            "apps.registry_installation_changed"
            | "apps.registry_release_changed"
            | "plugins.stale",
        ) => t!("marketplace.changed").to_string(),
        Some("apps.registry_previous_restored") => t!("marketplace.previous_restored").to_string(),
        Some("apps.registry_oauth_identity_change") => {
            t!("marketplace.oauth_identity_change").to_string()
        }
        Some("apps.registry_incompatible") => t!("marketplace.incompatible").to_string(),
        Some(
            "apps.registry_size_limit" | "apps.disk_capacity" | "apps.disk_capacity_unavailable",
        ) => t!("marketplace.capacity").to_string(),
        Some("apps.install_busy" | "plugins.busy" | "apps.storage_recovering") => {
            t!("marketplace.busy").to_string()
        }
        _ => t!("marketplace.operation_failed").to_string(),
    }
}

impl PackageCatalogView {
    pub(super) fn invalidate_marketplace(&mut self, cx: &mut Context<Self>) {
        if self.marketplace.request.is_some()
            || self.kind != pioneer_client::plugins::PackageKind::App
            || !self.marketplace.visible
            || self.selected.is_some()
        {
            self.marketplace.refresh_queued = true;
        } else {
            self.fetch_marketplace(cx);
        }
    }

    pub(super) fn fetch_marketplace(&mut self, cx: &mut Context<Self>) {
        if self.marketplace.request.is_some()
            || self.kind != pioneer_client::plugins::PackageKind::App
            || !self.connected()
            || !self.readable()
        {
            return;
        }
        let Some(workspace) = self.workspace.clone() else {
            return;
        };
        self.marketplace.refresh_queued = false;
        let context = (workspace.clone(), self.connection, self.authorization);
        let client = self.client.clone();
        let origin = client.plugin_command_origin();
        let request_origin = origin.clone();
        let executor = cx.background_executor().clone();
        #[cfg(test)]
        let test_page = self.marketplace.test_page.clone();
        self.marketplace.request = Some(cx.spawn(async move |view, cx| {
            let result = executor
                .spawn(async move {
                    let mut params = AppsCatalogParams {
                        workspace_id: workspace,
                        after: None,
                    };
                    let mut apps = Vec::new();
                    let mut cursors = std::collections::HashSet::new();
                    loop {
                        #[cfg(test)]
                        let page = if let Some(read) = &test_page {
                            read(params.clone()).await?
                        } else {
                            client.app_catalog_page(&origin, &params)?
                        };
                        #[cfg(not(test))]
                        let page = client.app_catalog_page(&origin, &params)?;
                        apps.extend(page.apps);
                        let Some(after) = page.next_after else {
                            return Ok::<_, anyhow::Error>(apps);
                        };
                        anyhow::ensure!(cursors.insert(after.clone()));
                        params.after = Some(after);
                    }
                })
                .await;
            let _ = view.update(cx, |view, cx| {
                if (view.workspace.as_ref(), view.connection, view.authorization)
                    != (Some(&context.0), context.1, context.2)
                    || view.client.navigation_snapshot().workspace_id() != Some(&context.0)
                    || view.client.plugin_command_origin() != request_origin
                {
                    view.sync_publications(cx);
                    return;
                }
                view.marketplace.request = None;
                if view.marketplace.refresh_queued {
                    if view.marketplace.visible && view.selected.is_none() {
                        view.fetch_marketplace(cx);
                    }
                    cx.notify();
                    return;
                }
                view.marketplace.catalog_failed = result.is_err();
                if let Ok(apps) = result {
                    view.marketplace.apps = apps;
                    view.marketplace.loaded = true;
                }
                cx.notify();
            });
        }));
        cx.notify();
    }

    fn change_marketplace_app(&mut self, params: AppsCatalogInstallParams, cx: &mut Context<Self>) {
        let slug = params.slug.clone();
        if self.marketplace.changes.contains_key(&slug)
            || !self.connected()
            || !self.client.plugins_management_allowed(&params.workspace_id)
        {
            return;
        }
        let workspace = params.workspace_id.clone();
        let client = self.client.clone();
        let origin = client.plugin_command_origin();
        let executor = cx.background_executor().clone();
        self.marketplace.errors.remove(&slug);
        let operation_slug = slug.clone();
        let task = cx.spawn(async move |view, cx| {
            let result = if client.navigation_snapshot().workspace_id() == Some(&workspace) {
                client
                    .install_app_from_catalog_async(&origin, &params, |timeout| {
                        executor.timer(timeout)
                    })
                    .await
            } else {
                Err(anyhow::anyhow!("app_catalog_stale"))
            };
            let _ = view.update(cx, |view, cx| {
                if view.workspace.as_deref() != Some(&workspace)
                    || view.client.navigation_snapshot().workspace_id() != Some(&workspace)
                    || view.client.plugin_command_origin() != origin
                {
                    view.sync_publications(cx);
                    return;
                }
                view.marketplace.changes.remove(&slug);
                // Hide the old Install/Update action immediately on a confirmed
                // result. A catalog refresh will reconcile the rest of the row.
                if let Ok(app) = &result
                    && app.state == "installed"
                    && let Some(row) = view
                        .marketplace
                        .apps
                        .iter_mut()
                        .find(|row| row.slug == slug && row.release == params.release)
                {
                    row.installation = AppCatalogInstallation::Installed {
                        target: AppPreviewTarget {
                            app_id: app.id.clone(),
                            expected_revision: app.revision,
                        },
                        version: app.version.clone(),
                        update_available: false,
                        partial: app.status == "partial",
                    };
                }
                let error = match result {
                    Ok(app)
                        if app
                            .diagnostics
                            .iter()
                            .any(|entry| entry.code == "registry_cleanup_pending") =>
                    {
                        Some(t!("marketplace.cleanup_pending").to_string())
                    }
                    Ok(app) if app.status == "partial" => {
                        Some(t!("marketplace.partial_recovery").to_string())
                    }
                    Ok(app) if app.state == "installed" => None,
                    Ok(_) => Some(t!("marketplace.interrupted").to_string()),
                    Err(error) => Some(error_label(&error)),
                };
                if let Some(error) = error {
                    view.marketplace.errors.insert(slug, error);
                }
                view.invalidate_marketplace(cx);
                if view.kind == pioneer_client::plugins::PackageKind::App {
                    view.refresh(cx);
                }
                cx.notify();
            });
        });
        self.marketplace.changes.insert(operation_slug, task);
        cx.notify();
    }

    fn confirm_marketplace_change(
        &mut self,
        app: AppCatalogEntry,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(workspace_id) = self.workspace.clone() else {
            return;
        };
        if self.marketplace.changes.contains_key(&app.slug) {
            return;
        }
        let current = match &app.installation {
            AppCatalogInstallation::Available => None,
            AppCatalogInstallation::Manual {
                target,
                version,
                downgrade,
            }
            | AppCatalogInstallation::RetainedManual {
                target,
                version,
                downgrade,
            } => Some((target.clone(), version.clone(), *downgrade)),
            AppCatalogInstallation::Installed {
                target,
                version,
                update_available: true,
                ..
            } => Some((target.clone(), version.clone(), false)),
            AppCatalogInstallation::Retained { target } => Some((target.clone(), None, false)),
            _ => return,
        };
        let mut params = AppsCatalogInstallParams {
            workspace_id,
            slug: app.slug,
            release: app.release,
            target: current.as_ref().map(|(target, _, _)| target.clone()),
            confirm_component_changes: false,
        };
        let Some((_, version, downgrade)) = current else {
            self.change_marketplace_app(params, cx);
            return;
        };
        let origin = self.client.plugin_command_origin();
        let description = t!(
            "marketplace.confirm_versions",
            publisher = app.developer,
            installed = version.as_deref().unwrap_or("—"),
            available = params.release.version.as_str(),
        )
        .to_string();
        let description = if matches!(
            app.installation,
            AppCatalogInstallation::RetainedManual { .. }
        ) {
            format!(
                "{description}\n{}",
                t!("marketplace.confirm_retained_manual")
            )
        } else {
            description
        };
        let description = if downgrade {
            format!("{description}\n{}", t!("marketplace.downgrade_notice"))
        } else {
            description
        };
        let answer = window.prompt(
            PromptLevel::Warning,
            &t!("marketplace.confirm_change", name = app.name).to_string(),
            Some(&description),
            &[
                PromptButton::new(t!("marketplace.confirm").to_string()),
                PromptButton::cancel(t!("plugins.cancel").to_string()),
            ],
            cx,
        );
        let slug = params.slug.clone();
        let task = cx.spawn(async move |view: WeakEntity<Self>, cx| {
            let answer = answer.await;
            let _ = view.update(cx, |view, cx| {
                if view.workspace.as_deref() != Some(&params.workspace_id)
                    || view.client.navigation_snapshot().workspace_id()
                        != Some(&params.workspace_id)
                    || view.client.plugin_command_origin() != origin
                {
                    view.sync_publications(cx);
                    return;
                }
                view.marketplace.changes.remove(&params.slug);
                if matches!(answer, Ok(0)) {
                    params.confirm_component_changes = true;
                    view.change_marketplace_app(params, cx);
                }
                cx.notify();
            });
        });
        self.marketplace.changes.insert(slug, task);
        cx.notify();
    }

    pub(super) fn open_marketplace(&mut self, cx: &mut Context<Self>) {
        self.marketplace.select_tab(true);
        self.fetch_marketplace(cx);
        cx.notify();
    }

    fn ensure_marketplace_search(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.marketplace.search.is_none() {
            let input = cx.new(|cx| {
                InputState::new(window, cx).placeholder(t!("marketplace.search").to_string())
            });
            self.marketplace.search_subscription = Some(cx.subscribe(
                &input,
                |_: &mut Self, _, event: &InputEvent, cx| {
                    if matches!(event, InputEvent::Change) {
                        cx.notify();
                    }
                },
            ));
            self.marketplace.search = Some(input);
        }
    }

    pub(super) fn render_marketplace_tabs(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let tabs = TabBar::new("apps-catalog-tabs")
            .pill()
            .when(self.marketplace.tab_selected, |tabs| {
                tabs.selected_index(usize::from(self.marketplace.visible))
            })
            .child(t!("marketplace.installed_tab").to_string())
            .child(t!("marketplace.store_tab").to_string())
            .on_click(cx.listener(|view, &index, _, cx| {
                if index == 0 {
                    view.marketplace.select_tab(false);
                    cx.notify();
                } else {
                    view.open_marketplace(cx);
                }
            }));
        let panel = v_flex().size_full().min_h_0().child(
            h_flex()
                .flex_shrink_0()
                .px_6()
                .py_2()
                .justify_center()
                .child(tabs),
        );
        if !self.marketplace.tab_selected {
            let loading = self.connected() && self.readable() && self.input.error.is_none();
            let status = if loading {
                t!("apps.loading").to_string()
            } else {
                self.missing_parent_label()
            };
            return panel
                .child(
                    v_flex()
                        .flex_1()
                        .min_h_0()
                        .items_center()
                        .justify_center()
                        .gap_2()
                        .p_6()
                        .text_sm()
                        .text_center()
                        .text_color(cx.theme().muted_foreground)
                        .when(loading, |view| view.child(Spinner::new().small()))
                        .child(status),
                )
                .into_any_element();
        }
        if !self.marketplace.visible {
            return panel
                .child(div().flex_1().min_h_0().child(self.render_list(window, cx)))
                .into_any_element();
        }
        if !self.connected() || !self.readable() {
            return panel
                .child(div().p_6().child(if self.connected() {
                    self.access_label()
                } else {
                    t!("plugins.offline").to_string()
                }))
                .into_any_element();
        }
        self.ensure_marketplace_search(window, cx);
        let search = self.marketplace.search.as_ref();
        let query = search
            .map(|search| search.read(cx).value().trim().to_lowercase())
            .unwrap_or_default();
        let rows = self
            .marketplace
            .apps
            .iter()
            .filter(|app| {
                app.name.to_lowercase().contains(&query)
                    || app.developer.to_lowercase().contains(&query)
            })
            .cloned()
            .collect::<Vec<_>>();
        let gap = window.rem_size() * 1.5;
        let width = window.viewport_size().width - self.sidebar_width - gap * 2.;
        let columns = ((width + gap) / (px(280.) + gap)).floor().clamp(1., 4.) as u16;
        let pending = self.marketplace.request.is_some();
        let no_rows = rows.is_empty();
        let status = if pending {
            Some(("marketplace.loading", cx.theme().muted_foreground))
        } else if self.marketplace.catalog_failed {
            Some(("marketplace.catalog_failed", cx.theme().danger))
        } else if self.marketplace.loaded && no_rows {
            Some(("marketplace.empty", cx.theme().muted_foreground))
        } else {
            None
        };
        let refresh_label = t!("marketplace.refresh").to_string();
        let search_bar = h_flex()
            .absolute()
            .bottom_4()
            .left_0()
            .right_0()
            .justify_center()
            .child(
                div().w_full().max_w(px(800.)).px_6().child(
                    h_flex()
                        .occlude()
                        .w_full()
                        .h_10()
                        .items_center()
                        .gap_2()
                        .pl_2()
                        .pr_2()
                        .bg(cx.theme().background)
                        .border_1()
                        .border_color(cx.theme().border)
                        .rounded_2xl()
                        .shadow_xs()
                        .child(div().flex_1().min_w_0().children(
                            search.map(|input| {
                                Input::new(input).appearance(false).w_full().min_w_0()
                            }),
                        ))
                        .child(
                            Button::new("apps-store-refresh")
                                .ghost()
                                .small()
                                .icon(Icon::new(IconName::RefreshCw).path("icons/refresh-cw.svg"))
                                .accessibility_label(refresh_label)
                                .disabled(pending)
                                .on_click(cx.listener(|view, _, _, cx| view.fetch_marketplace(cx))),
                        ),
                ),
            );
        panel
            .child(
                div()
                    .relative()
                    .flex_1()
                    .min_h_0()
                    .child(
                        v_flex()
                            .id("apps-store-results")
                            .size_full()
                            .overflow_y_scrollbar()
                            .child(
                                v_flex()
                                    .px_6()
                                    .pt_4()
                                    .pb_20()
                                    .gap_3()
                                    .when(no_rows, |view| view.min_h(relative(1.)).justify_center())
                                    .when(!no_rows, |view| {
                                        view.child(
                                            div()
                                                .grid()
                                                .w_full()
                                                .grid_cols(columns)
                                                .gap_6()
                                                .children(
                                                    rows.into_iter()
                                                        .map(|app| self.marketplace_cell(app, cx)),
                                                ),
                                        )
                                    })
                                    .when_some(status, |view, (label, color)| {
                                        view.child(
                                            v_flex()
                                                .w_full()
                                                .items_center()
                                                .gap_2()
                                                .py_4()
                                                .text_sm()
                                                .text_center()
                                                .text_color(color)
                                                .when(pending, |status| {
                                                    status.child(Spinner::new().small())
                                                })
                                                .child(t!(label).to_string()),
                                        )
                                    }),
                            ),
                    )
                    .child(search_bar),
            )
            .into_any_element()
    }

    fn marketplace_cell(&self, app: AppCatalogEntry, cx: &mut Context<Self>) -> AnyElement {
        let manage = self
            .workspace
            .as_deref()
            .is_some_and(|workspace| self.client.plugins_management_allowed(workspace));
        let pending = self.marketplace.changes.contains_key(&app.slug);
        let partial = matches!(
            app.installation,
            AppCatalogInstallation::Installed { partial: true, .. }
        );
        let (open, action) = match &app.installation {
            AppCatalogInstallation::Available
            | AppCatalogInstallation::Retained { .. }
            | AppCatalogInstallation::RetainedManual { .. } => (None, Some("marketplace.install")),
            AppCatalogInstallation::Manual { target, .. } => {
                (Some(target), Some("marketplace.adopt"))
            }
            AppCatalogInstallation::Installed {
                target,
                update_available,
                ..
            } => (
                Some(target),
                update_available.then_some("marketplace.update"),
            ),
            AppCatalogInstallation::Unavailable => (None, None),
        };
        let open_primary = matches!(
            app.installation,
            AppCatalogInstallation::Manual {
                downgrade: true,
                ..
            }
        ) || action.is_none()
            || !app.compatible
            || !manage;
        let title = app.name.clone();
        let description = app.description.clone();
        let slug = app.slug.clone();
        let error = self.marketplace.errors.get(&slug).cloned();
        let icon_background = cx.theme().secondary;
        let icon_foreground = cx.theme().muted_foreground;
        let fallback_icon = move || {
            div()
                .size_full()
                .flex()
                .items_center()
                .justify_center()
                .bg(icon_background)
                .text_color(icon_foreground)
                .child(Icon::new(IconName::Globe).size_6())
                .into_any_element()
        };
        let light_icon = app
            .icon_url
            .clone()
            .filter(|url| url.starts_with("https://"));
        let dark_icon = app
            .icon_dark_url
            .clone()
            .filter(|url| url.starts_with("https://"));
        let (preferred_icon, other_icon) = if cx.theme().mode.is_dark() {
            (dark_icon, light_icon)
        } else {
            (light_icon, dark_icon)
        };
        let icon = match (preferred_icon, other_icon) {
            (Some(url), Some(other)) if url != other => img(url)
                .size_full()
                .object_fit(ObjectFit::Cover)
                .with_fallback(move || {
                    img(other.clone())
                        .size_full()
                        .object_fit(ObjectFit::Cover)
                        .with_fallback(fallback_icon)
                        .into_any_element()
                })
                .into_any_element(),
            (Some(url), _) | (None, Some(url)) => img(url)
                .size_full()
                .object_fit(ObjectFit::Cover)
                .with_fallback(fallback_icon)
                .into_any_element(),
            (None, None) => fallback_icon(),
        };
        let open = open
            .filter(|target| {
                self.input.plugins.iter().any(|app| {
                    app.id == target.app_id
                        && app.enabled
                        && app.state == "installed"
                        && app
                            .metadata
                            .app
                            .as_ref()
                            .is_some_and(|metadata| metadata.has_ui)
                })
            })
            .map(|target| target.app_id.clone());
        let app_text = canvas(
            move |bounds, window, cx| {
                let mut title_run = window.text_style().to_run(title.len());
                title_run.font.weight = FontWeight::SEMIBOLD;
                let title_wraps = title.contains('\n')
                    || window
                        .text_system()
                        .layout_line(title.clone(), window.rem_size() * 0.875, &[title_run], None)
                        .width
                        > bounds.size.width;
                let description_lines = if title_wraps { 1 } else { 2 };

                let show_description = error.is_none() && !description.trim().is_empty();
                let mut content = v_flex()
                    .w(bounds.size.width)
                    .h(bounds.size.height)
                    .justify_center()
                    .gap_0p5()
                    .child(
                        div()
                            .text_sm()
                            .font_semibold()
                            .line_height(rems(1.))
                            .line_clamp(2)
                            .text_ellipsis()
                            .child(title),
                    )
                    .when_some(error, |view, error| {
                        view.child(
                            div()
                                .text_xs()
                                .line_height(rems(0.875))
                                .truncate()
                                .text_color(cx.theme().danger)
                                .child(error),
                        )
                    })
                    .when(show_description, |view| {
                        view.child(
                            div()
                                .text_xs()
                                .line_height(rems(0.875))
                                .line_clamp(description_lines)
                                .text_ellipsis()
                                .text_color(cx.theme().muted_foreground)
                                .child(description),
                        )
                    })
                    .into_any_element();
                content.prepaint_as_root(
                    bounds.origin,
                    size(
                        AvailableSpace::Definite(bounds.size.width),
                        AvailableSpace::Definite(bounds.size.height),
                    ),
                    window,
                    cx,
                );
                content
            },
            |_, mut content, window, cx| content.paint(window, cx),
        )
        .size_full();
        let action_button = |id: SharedString, label: String| {
            Button::new(id)
                .small()
                .w_full()
                .rounded_full()
                .label(label)
                .disabled(pending)
        };
        let action = action.filter(|_| app.compatible && manage);
        let has_actions = open.is_some() || partial || action.is_some();
        let actions = v_flex()
            .flex_shrink_0()
            .gap_1()
            .when_some(open, |row, app_id| {
                row.child(
                    action_button(
                        format!("catalog-open-{slug}").into(),
                        t!("marketplace.open").to_string(),
                    )
                    .when(open_primary, |button| button.primary())
                    .on_click(cx.listener(move |view, _, _, cx| {
                        if let Some(workspace_id) = view.workspace.clone() {
                            cx.emit(PackageCatalogEvent::OpenApp {
                                workspace_id,
                                app_id: app_id.clone(),
                            });
                        }
                    })),
                )
            })
            .when(partial, |row| {
                row.child(
                    action_button(
                        format!("catalog-recover-{slug}").into(),
                        t!("marketplace.open_installed").to_string(),
                    )
                    .on_click(cx.listener(|view, _, _, cx| {
                        view.marketplace.select_tab(false);
                        view.refresh(cx);
                        cx.notify();
                    })),
                )
            })
            .when_some(action, |row, action_key| {
                let label = t!(action_key).to_string();
                let button = if pending && action_key == "marketplace.install" {
                    let foreground = cx.theme().button_primary_foreground;
                    Button::new(SharedString::from(format!("catalog-change-{slug}")))
                        .small()
                        .w_full()
                        .rounded_full()
                        .primary()
                        .disabled(true)
                        .bg(cx.theme().tokens.button_primary)
                        .text_color(foreground)
                        .accessibility_label(t!("marketplace.working").to_string())
                        .child(
                            div()
                                .relative()
                                .min_w_0()
                                .child(div().truncate().opacity(0.).child(label))
                                .child(
                                    h_flex()
                                        .absolute()
                                        .inset_0()
                                        .items_center()
                                        .justify_center()
                                        .child(Spinner::new().small().color(foreground)),
                                ),
                        )
                } else {
                    action_button(format!("catalog-change-{slug}").into(), label)
                        .when(!open_primary, |button| button.primary())
                };
                row.child(button.on_click(cx.listener(move |view, _, window, cx| {
                    view.confirm_marketplace_change(app.clone(), window, cx);
                })))
            });

        h_flex()
            .id(SharedString::from(format!("marketplace-app-{slug}")))
            .h(rems(3.))
            .flex_none()
            .items_center()
            .gap_2()
            .overflow_hidden()
            .child(pioneer_desktop_foundation::catalog_icon(icon, rems(3.)))
            .child(
                div()
                    .id("marketplace-app-text")
                    .min_w_0()
                    .h_full()
                    .flex_1()
                    .child(app_text),
            )
            .when(has_actions, |cell| cell.child(actions))
            .into_any_element()
    }
}
