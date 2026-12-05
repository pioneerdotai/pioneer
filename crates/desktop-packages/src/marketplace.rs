use super::*;
use gpui_kit::component::input::{Input, InputEvent, InputState};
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

    pub(super) fn open_marketplace(&mut self, window: &mut Window, cx: &mut Context<Self>) {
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
        self.marketplace.visible = true;
        self.fetch_marketplace(cx);
        cx.notify();
    }

    pub(super) fn render_marketplace_tabs(
        &self,
        installed: Option<AnyElement>,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let mut panel = v_flex().size_full().min_h_0().child(
            h_flex()
                .px_6()
                .pt_4()
                .gap_2()
                .child(
                    Button::new("apps-installed-tab")
                        .label(t!("marketplace.installed_tab").to_string())
                        .selected(!self.marketplace.visible)
                        .on_click(cx.listener(|view, _, _, cx| {
                            view.marketplace.visible = false;
                            cx.notify();
                        })),
                )
                .child(
                    Button::new("apps-store-tab")
                        .label(t!("marketplace.store_tab").to_string())
                        .selected(self.marketplace.visible)
                        .on_click(cx.listener(|view, _, window, cx| {
                            view.open_marketplace(window, cx);
                        })),
                ),
        );
        if let Some(installed) = installed {
            return panel
                .child(div().flex_1().min_h_0().child(installed))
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
        let pending = self.marketplace.request.is_some();
        panel = panel.child(
            h_flex()
                .gap_3()
                .px_6()
                .py_4()
                .child(div().flex_1().children(search.map(Input::new)))
                .child(
                    Button::new("apps-store-refresh")
                        .label(t!("marketplace.refresh").to_string())
                        .disabled(pending)
                        .on_click(cx.listener(|view, _, _, cx| view.fetch_marketplace(cx))),
                ),
        );
        panel
            .child(
                v_flex()
                    .id("apps-store-results")
                    .flex_1()
                    .min_h_0()
                    .overflow_y_scrollbar()
                    .child(
                        v_flex()
                            .px_6()
                            .pb_6()
                            .gap_3()
                            .when(pending, |list| {
                                list.child(t!("marketplace.loading").to_string())
                            })
                            .when(self.marketplace.catalog_failed, |list| {
                                list.child(
                                    div()
                                        .text_color(cx.theme().danger)
                                        .child(t!("marketplace.catalog_failed").to_string()),
                                )
                            })
                            .when(
                                !pending && self.marketplace.loaded && rows.is_empty(),
                                |list| list.child(t!("marketplace.empty").to_string()),
                            )
                            .children(rows.into_iter().map(|app| self.marketplace_row(app, cx))),
                    ),
            )
            .into_any_element()
    }

    fn marketplace_row(&self, app: AppCatalogEntry, cx: &mut Context<Self>) -> AnyElement {
        let manage = self
            .workspace
            .as_deref()
            .is_some_and(|workspace| self.client.plugins_management_allowed(workspace));
        let pending = self.marketplace.changes.contains_key(&app.slug);
        let partial = matches!(
            app.installation,
            AppCatalogInstallation::Installed { partial: true, .. }
        );
        let (open, action, status) = match &app.installation {
            AppCatalogInstallation::Available => (None, Some("marketplace.install"), None),
            AppCatalogInstallation::Manual {
                target, downgrade, ..
            } => (
                Some(target),
                Some("marketplace.adopt"),
                Some(if *downgrade {
                    "marketplace.manual_newer"
                } else {
                    "marketplace.manual"
                }),
            ),
            AppCatalogInstallation::Installed {
                target,
                update_available,
                ..
            } => (
                Some(target),
                update_available.then_some("marketplace.update"),
                Some(if partial {
                    "marketplace.partial"
                } else {
                    "marketplace.installed_tab"
                }),
            ),
            AppCatalogInstallation::Retained { .. }
            | AppCatalogInstallation::RetainedManual { .. } => (
                None,
                Some("marketplace.install"),
                Some("marketplace.retained"),
            ),
            AppCatalogInstallation::Unavailable => (None, None, Some("marketplace.unavailable")),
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
        let current_version = match &app.installation {
            AppCatalogInstallation::Manual { version, .. }
            | AppCatalogInstallation::RetainedManual { version, .. }
            | AppCatalogInstallation::Installed { version, .. } => version.as_deref(),
            _ => None,
        };
        let title = app.name.clone();
        let description = app.description.clone();
        let metadata = format!("{} · {}", app.developer, app.release.version);
        let slug = app.slug.clone();
        let icon = app
            .icon_url
            .as_ref()
            .filter(|url| url.starts_with("https://"))
            .cloned()
            .map(|url| img(url).size_10().rounded_md().into_any_element())
            .unwrap_or_else(|| Icon::new(IconName::Globe).size_10().into_any_element());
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
        h_flex()
            .gap_3()
            .p_3()
            .rounded_lg()
            .border_1()
            .border_color(cx.theme().border)
            .child(div().size_10().flex_none().child(icon))
            .child(
                v_flex()
                    .min_w_0()
                    .flex_1()
                    .gap_1()
                    .child(div().font_semibold().child(title))
                    .child(
                        div()
                            .text_sm()
                            .text_color(cx.theme().muted_foreground)
                            .child(metadata),
                    )
                    .child(div().text_sm().child(description))
                    .when_some(
                        self.marketplace.errors.get(&slug).cloned(),
                        |view, error| {
                            view.child(div().text_sm().text_color(cx.theme().danger).child(error))
                        },
                    )
                    .when_some(current_version, |view, version| {
                        view.child(div().text_sm().child(
                            t!("marketplace.current_version", version = version).to_string(),
                        ))
                    })
                    .when_some(
                        pending.then_some("marketplace.working").or(status),
                        |view, status| view.child(div().text_sm().child(t!(status).to_string())),
                    )
                    .when(!app.compatible, |view| {
                        view.child(
                            div()
                                .text_sm()
                                .child(t!("marketplace.incompatible").to_string()),
                        )
                    }),
            )
            .when_some(open, |row, app_id| {
                row.child(
                    Button::new(SharedString::from(format!("catalog-open-{slug}")))
                        .label(t!("marketplace.open").to_string())
                        .disabled(pending)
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
                    Button::new(SharedString::from(format!("catalog-recover-{slug}")))
                        .label(t!("marketplace.open_installed").to_string())
                        .disabled(pending)
                        .on_click(cx.listener(|view, _, _, cx| {
                            view.marketplace.visible = false;
                            view.refresh(cx);
                            cx.notify();
                        })),
                )
            })
            .when_some(action.filter(|_| app.compatible && manage), |row, label| {
                row.child(
                    Button::new(SharedString::from(format!("catalog-change-{slug}")))
                        .label(t!(label).to_string())
                        .when(!open_primary, |button| button.primary())
                        .disabled(pending)
                        .on_click(cx.listener(move |view, _, window, cx| {
                            view.confirm_marketplace_change(app.clone(), window, cx);
                        })),
                )
            })
            .into_any_element()
    }
}
