use crate::buttons::{default_outline_button, default_primary_button};
use crate::providers::ProviderCatalogView;
use gpui_kit::component::{
    WindowExt,
    button::*,
    dialog::DialogFooter,
    form::{field, v_form},
    input::{Input, InputState, Textarea, TextareaState},
    switch::Switch,
    theme::ActiveTheme,
    *,
};
use gpui_kit::{prelude::*, *};
use pioneer_client::providers::cli_runtime_settings::{
    self as cli_provider_settings, CLIRuntimeProviderDraft, CLIRuntimeProviderDraftField,
    CLIRuntimeProviderDraftMode, CLIRuntimeProviderSettingsRejection,
    cli_runtime_provider_settings_rejection_message,
};
use std::cell::{Cell, RefCell};
use std::rc::Rc;

impl ProviderCatalogView {
    pub(super) fn open_provider_configuration_dialog(
        &mut self,
        provider_id: String,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !self
            .principal_presentation_capabilities()
            .can_manage_capabilities
        {
            return;
        }
        let provider_id = Self::canonical_provider_id(provider_id.as_str());
        let Some(provider) = Self::provider_catalog_entry(provider_id.as_str()) else {
            return;
        };

        let namespace = self.ui_id(provider.id, "configuration-dialog");
        let provider_title = provider.title();
        let provider_description = provider.description();
        let has_api_key = self.providers.provider_has_api_key(provider.id);
        let current_proxy_url = self
            .providers
            .provider_proxy_url(provider.id)
            .map(str::to_owned);
        let current_base_url = self
            .providers
            .provider_base_url(provider.id)
            .map(str::to_owned);
        let current_default_base_url = self
            .providers
            .provider_default_base_url(provider.id)
            .map(str::to_owned);
        let supports_base_url_override = self
            .providers
            .provider_supports_base_url_override(provider.id);
        let api_key_input_state = cx.new(|cx| {
            TextareaState::new(window, cx)
                .auto_grow(2, 7)
                .placeholder(t!("providers.dialog.api_key_placeholder").to_string())
        });
        let proxy_input_state = cx.new(|cx| {
            let mut state = InputState::new(window, cx)
                .placeholder(t!("providers.dialog.proxy_placeholder").to_string());
            if let Some(proxy_url) = current_proxy_url.as_deref() {
                state.set_value(proxy_url.to_owned(), window, cx);
            }
            state
        });
        let proxy_form = crate::credential_form::ProxyForm::new(
            proxy_input_state.clone(),
            &self.client,
            self.active_workspace_id().unwrap_or_default().to_owned(),
            pioneer_client::providers::credentials::ProviderCredentialTarget::Api(
                provider.id.to_owned(),
            ),
            current_proxy_url.clone(),
            window,
            cx,
        );
        let base_url_field_visible = crate::input::provider_base_url_field_visible(
            current_base_url.as_deref(),
            supports_base_url_override,
        );
        let base_url_placeholder = crate::input::provider_base_url_placeholder(
            current_default_base_url.as_deref(),
            t!("providers.dialog.base_url_placeholder").as_ref(),
        );
        let base_url_input_state = cx.new(|cx| {
            let mut state = InputState::new(window, cx).placeholder(base_url_placeholder);
            if let Some(base_url) = current_base_url.as_deref() {
                state.set_value(base_url.to_owned(), window, cx);
            }
            state
        });
        let base_url_form = crate::credential_form::ProxyForm::new(
            base_url_input_state.clone(),
            &self.client,
            self.active_workspace_id().unwrap_or_default().to_owned(),
            pioneer_client::providers::credentials::ProviderCredentialTarget::ApiBaseUrl(
                provider.id.to_owned(),
            ),
            current_base_url.clone(),
            window,
            cx,
        );
        let lifetime = self.own_dialog(
            {
                let key = api_key_input_state.downgrade();
                let proxy = proxy_form.downgrade();
                let base_url = base_url_form.downgrade();
                move |window, cx| {
                    let _ = key.update(cx, |input, cx| {
                        if !input.value().is_empty() {
                            input.set_value("", window, cx);
                        }
                    });
                    let _ = proxy.update(cx, |form, cx| form.clear(window, cx));
                    let _ = base_url.update(cx, |form, cx| form.clear(window, cx));
                }
            },
            window,
            cx,
        );
        lifetime.update(cx, |owner, cx| owner.track_form(&proxy_form, cx));
        lifetime.update(cx, |owner, cx| owner.track_form(&base_url_form, cx));
        let attach = lifetime.clone();
        let desktop_entity = cx.weak_entity();
        let initial_focus_input = api_key_input_state.clone();

        let save_provider_configuration: Rc<dyn Fn(&mut App) -> bool> = Rc::new({
            let desktop_entity = desktop_entity.clone();
            let provider_id = provider.id.to_owned();
            let api_key_input_state = api_key_input_state.clone();
            let proxy_form = proxy_form.clone();
            let base_url_form = base_url_form.clone();
            let lifetime = lifetime.clone();
            move |cx| {
                if !lifetime.read(cx).valid() {
                    return false;
                }
                let api_key = api_key_input_state.read(cx).value().trim().to_owned();
                let api_key = (!api_key.is_empty()).then_some(api_key);
                let (proxy_url, clear_proxy) = proxy_form.read(cx).mutation(cx);
                let (base_url, clear_base_url) = base_url_form.read(cx).mutation(cx);

                if api_key.is_none()
                    && proxy_url.is_none()
                    && !clear_proxy
                    && base_url.is_none()
                    && !clear_base_url
                {
                    return false;
                }

                desktop_entity
                    .update(cx, |view, cx| {
                        view.configure_provider(
                            provider_id.clone(),
                            api_key.clone(),
                            proxy_url.clone(),
                            clear_proxy,
                            base_url.clone(),
                            clear_base_url,
                            cx,
                        )
                    })
                    .unwrap_or(false)
            }
        });

        let delete_provider_id = has_api_key.then(|| provider.id.to_owned());

        window.open_dialog(cx, move |dialog, _window, cx| {
            dialog
                .on_close({
                    let lifetime = lifetime.clone();
                    move |_, window, cx| {
                        lifetime.update(cx, |owner, cx| owner.dismissed(window, cx));
                    }
                })
                .gap_1()
                .rounded_2xl()
                .title(
                    h_flex()
                        .items_center()
                        .gap_2()
                        .child(Self::render_provider_logo(
                            provider.id,
                            provider.logo_path,
                            px(20.),
                            cx.theme().mode.is_dark(),
                        ))
                        .child(
                            div().text_base().font_semibold().child(
                                t!("providers.dialog.title", provider = provider_title.as_str())
                                    .to_string(),
                            ),
                        ),
                )
                .on_ok({
                    let save_provider_configuration = save_provider_configuration.clone();
                    move |_, _, cx| save_provider_configuration(cx)
                })
                .footer(DialogFooter::new().children({
                    let save_provider_configuration = save_provider_configuration.clone();
                    let desktop_entity = desktop_entity.clone();
                    let delete_provider_id = delete_provider_id.clone();

                    let mut actions = vec![
                        default_outline_button(SharedString::from(format!(
                            "{namespace}:provider-dialog-cancel"
                        )))
                        .label(t!("buttons.cancel").to_string())
                        .outline()
                        .on_click(|_, window, cx| {
                            window.close_dialog(cx);
                        })
                        .into_any_element(),
                        default_primary_button(SharedString::from(format!(
                            "{namespace}:provider-dialog-save"
                        )))
                        .label(t!("providers.button.submit").to_string())
                        .on_click({
                            let save_provider_configuration = save_provider_configuration.clone();
                            move |_, window, cx| {
                                if save_provider_configuration(cx) {
                                    window.close_dialog(cx);
                                }
                            }
                        })
                        .into_any_element(),
                    ];

                    if let Some(provider_id) = delete_provider_id.clone() {
                        actions.insert(
                            1,
                            default_outline_button(SharedString::from(format!(
                                "{namespace}:provider-dialog-delete"
                            )))
                            .label(t!("providers.button.remove_key").to_string())
                            .danger()
                            .on_click({
                                let desktop_entity = desktop_entity.clone();
                                let provider_id = provider_id.clone();
                                let lifetime = lifetime.clone();
                                move |_, window, cx| {
                                    if !lifetime.read(cx).valid() {
                                        return;
                                    }
                                    if desktop_entity
                                        .update(cx, |view, cx| {
                                            view.delete_provider_api_key(provider_id.clone(), cx)
                                        })
                                        .unwrap_or(false)
                                    {
                                        window.close_dialog(cx);
                                    }
                                }
                            })
                            .into_any_element(),
                        );
                    }

                    actions
                }))
                .child(
                    v_flex()
                        .w_full()
                        .pb_5()
                        .gap_4()
                        .child(
                            div()
                                .text_sm()
                                .opacity(0.6)
                                .line_height(relative(1.35))
                                .child(provider_description.clone()),
                        )
                        .child(
                            v_form()
                                .child(
                                    field()
                                        .label(t!("providers.dialog.api_key_label").to_string())
                                        .child(Textarea::new(&api_key_input_state).min_w_0()),
                                )
                                .when(base_url_field_visible, |form| {
                                    form.child(
                                        field()
                                            .label(
                                                t!("providers.dialog.base_url_label").to_string(),
                                            )
                                            .child(Input::new(&base_url_input_state).min_w_0()),
                                    )
                                })
                                .child(
                                    field()
                                        .label(t!("providers.dialog.proxy_label").to_string())
                                        .child(Input::new(&proxy_input_state).min_w_0()),
                                ),
                        ),
                )
        });
        attach.update(cx, |owner, cx| owner.attach(window, cx));
        initial_focus_input.update(cx, |state, cx| state.focus(window, cx));
    }

    pub(super) fn open_cli_runtime_provider_dialog(
        &mut self,
        draft: CLIRuntimeProviderDraft,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !self
            .principal_presentation_capabilities()
            .can_manage_capabilities
        {
            return;
        }
        let namespace = self.ui_id(&draft.id, "runtime-dialog");
        self.providers.set_cli_runtime_draft(draft.clone());

        let id_input_state = cx.new(|cx| {
            let mut state = InputState::new(window, cx)
                .placeholder(t!("providers.cli.dialog.id_placeholder").to_string());
            state.set_value(draft.id.clone(), window, cx);
            state
        });
        let display_name_input_state = cx.new(|cx| {
            let mut state = InputState::new(window, cx).placeholder(
                cli_provider_settings::cli_runtime_provider_default_display_name(draft.kind)
                    .to_owned(),
            );
            state.set_value(draft.display_name.clone(), window, cx);
            state
        });
        let (default_binary, default_home) =
            cli_provider_settings::cli_runtime_provider_default_paths(
                draft.kind,
                &draft.id,
                Some(&draft.binary_path),
            );
        let binary_input_state = cx.new(|cx| {
            let mut state = InputState::new(window, cx).placeholder(default_binary.to_owned());
            state.set_value(draft.binary_path.clone(), window, cx);
            state
        });
        let home_input_state = cx.new(|cx| {
            let mut state =
                InputState::new(window, cx).placeholder(if draft.home_path.is_empty() {
                    String::new()
                } else {
                    default_home.to_owned()
                });
            state.set_value(draft.home_path.clone(), window, cx);
            state
        });
        let shadow_home_input_state = cx.new(|cx| {
            let mut state = InputState::new(window, cx).placeholder(
                cli_provider_settings::cli_runtime_provider_default_shadow_home_placeholder(
                    draft.kind,
                )
                .to_owned(),
            );
            state.set_value(draft.shadow_home_path.clone(), window, cx);
            state
        });
        let enabled_state = Rc::new(Cell::new((draft.enabled, draft.enabled_automatically)));
        let initial_focus_input = id_input_state.clone();
        let field_error: Rc<RefCell<Option<CLIRuntimeProviderDialogFieldError>>> =
            Rc::new(RefCell::new(None));
        let desktop_entity = cx.weak_entity();
        let lifetime = self.own_dialog(
            {
                let owner = desktop_entity.clone();
                move |_, cx| {
                    let _ = owner.update(cx, |owner, _| owner.providers.clear_cli_runtime_draft());
                }
            },
            window,
            cx,
        );
        lifetime.update(cx, |owner, cx| owner.track_form(&id_input_state, cx));
        let attach = lifetime.clone();
        let dialog_title = cli_runtime_provider_dialog_title(&draft.mode);

        let compaction_field = CliCompactionField {
            model: Rc::new(RefCell::new(draft.compaction_model.clone())),
            owner: desktop_entity.clone(),
            lifetime: lifetime.clone(),
            picker: self.model_picker.clone(),
            supports_compaction: draft.supports_compaction(),
            runtime_id: match &draft.mode {
                CLIRuntimeProviderDraftMode::Edit { original_id } => Some(original_id.clone()),
                _ => None,
            },
            workspace_id: self.active_workspace_id().map(str::to_owned),
        };
        let save_cli_provider: Rc<dyn Fn(&mut App) -> bool> = Rc::new({
            let desktop_entity = desktop_entity.clone();
            let field_error = field_error.clone();
            let id_input_state = id_input_state.clone();
            let display_name_input_state = display_name_input_state.clone();
            let binary_input_state = binary_input_state.clone();
            let home_input_state = home_input_state.clone();
            let shadow_home_input_state = shadow_home_input_state.clone();
            let enabled_state = enabled_state.clone();
            let draft_seed = draft.clone();
            let compaction_model = compaction_field.model.clone();
            let lifetime = lifetime.clone();
            move |cx| {
                if !lifetime.read(cx).valid() {
                    return false;
                }
                let mut draft = draft_seed.clone();
                draft.set_text_field(
                    CLIRuntimeProviderDraftField::Id,
                    id_input_state.read(cx).value().to_string(),
                );
                draft.set_text_field(
                    CLIRuntimeProviderDraftField::DisplayName,
                    display_name_input_state.read(cx).value().to_string(),
                );
                draft.set_text_field(
                    CLIRuntimeProviderDraftField::BinaryPath,
                    binary_input_state.read(cx).value().to_string(),
                );
                draft.set_text_field(
                    CLIRuntimeProviderDraftField::HomePath,
                    home_input_state.read(cx).value().to_string(),
                );
                draft.set_text_field(
                    CLIRuntimeProviderDraftField::ShadowHomePath,
                    shadow_home_input_state.read(cx).value().to_string(),
                );
                (draft.enabled, draft.enabled_automatically) = enabled_state.get();
                draft.compaction_model = compaction_model.borrow().clone();

                let mut result = Err(CLIRuntimeProviderSettingsRejection::MissingSettings);
                let _ = desktop_entity.update(cx, |view, cx| {
                    view.providers.set_cli_runtime_draft(draft.clone());
                    result = view.save_cli_runtime_provider_draft(draft.clone(), cx);
                    cx.notify();
                });
                match result {
                    Ok(()) => {
                        *field_error.borrow_mut() = None;
                        true
                    }
                    Err(rejection) => {
                        *field_error.borrow_mut() =
                            Some(cli_runtime_provider_dialog_field_error(&rejection));
                        let _ = desktop_entity.update(cx, |_, cx| cx.notify());
                        false
                    }
                }
            }
        });

        window.open_dialog(cx, move |dialog, _window, cx| {
            let field_error_message = field_error.borrow().clone();

            dialog
                .on_close({
                    let lifetime = lifetime.clone();
                    move |_, window, cx| {
                        lifetime.update(cx, |owner, cx| owner.dismissed(window, cx))
                    }
                })
                .w(px(420.))
                .gap_1()
                .rounded_2xl()
                .close_button(true)
                .overlay_closable(true)
                .keyboard(true)
                .title(
                    h_flex()
                        .items_center()
                        .gap_2()
                        .child(Icon::new(crate::assets::PioneerIconName::Terminal).size_4())
                        .child(
                            div()
                                .text_base()
                                .font_semibold()
                                .child(dialog_title.clone()),
                        ),
                )
                .on_ok({
                    let save_cli_provider = save_cli_provider.clone();
                    move |_, _, cx| save_cli_provider(cx)
                })
                .footer(DialogFooter::new().children({
                    let save_cli_provider = save_cli_provider.clone();
                    let desktop_entity = desktop_entity.clone();

                    vec![
                        default_outline_button(SharedString::from(format!(
                            "{namespace}:cli-runtime-provider-dialog-cancel"
                        )))
                        .label(t!("buttons.cancel").to_string())
                        .outline()
                        .on_click({
                            let desktop_entity = desktop_entity.clone();
                            move |_, window, cx| {
                                let _ = desktop_entity.update(cx, |view, cx| {
                                    view.providers.clear_cli_runtime_draft();
                                    cx.notify();
                                });
                                window.close_dialog(cx);
                            }
                        })
                        .into_any_element(),
                        default_primary_button(SharedString::from(format!(
                            "{namespace}:cli-runtime-provider-dialog-save"
                        )))
                        .label(t!("providers.button.submit").to_string())
                        .on_click({
                            let save_cli_provider = save_cli_provider.clone();
                            move |_, window, cx| {
                                if save_cli_provider(cx) {
                                    window.close_dialog(cx);
                                }
                            }
                        })
                        .into_any_element(),
                    ]
                }))
                .child(
                    v_flex()
                        .w_full()
                        .pt_4()
                        .pb_5()
                        .gap_4()
                        .child(
                            v_form()
                                .child(
                                    field()
                                        .label(t!("providers.cli.dialog.id_label").to_string())
                                        .child(Input::new(&id_input_state).min_w_0()),
                                )
                                .when_some(
                                    cli_runtime_provider_dialog_error_for_field(
                                        field_error_message.as_ref(),
                                        Some(CLIRuntimeProviderDraftField::Id),
                                    ),
                                    |this, error| {
                                        this.child(cli_runtime_provider_dialog_error_field(
                                            error, cx,
                                        ))
                                    },
                                )
                                .child(
                                    field()
                                        .label(
                                            t!("providers.cli.dialog.display_name_label")
                                                .to_string(),
                                        )
                                        .child(Input::new(&display_name_input_state).min_w_0()),
                                )
                                .when_some(
                                    cli_runtime_provider_dialog_error_for_field(
                                        field_error_message.as_ref(),
                                        Some(CLIRuntimeProviderDraftField::DisplayName),
                                    ),
                                    |this, error| {
                                        this.child(cli_runtime_provider_dialog_error_field(
                                            error, cx,
                                        ))
                                    },
                                )
                                .child(
                                    field()
                                        .label(t!("providers.cli.dialog.binary_label").to_string())
                                        .child(Input::new(&binary_input_state).min_w_0()),
                                )
                                .when_some(
                                    cli_runtime_provider_dialog_error_for_field(
                                        field_error_message.as_ref(),
                                        Some(CLIRuntimeProviderDraftField::BinaryPath),
                                    ),
                                    |this, error| {
                                        this.child(cli_runtime_provider_dialog_error_field(
                                            error, cx,
                                        ))
                                    },
                                )
                                .child(
                                    field()
                                        .label(t!("providers.cli.dialog.home_label").to_string())
                                        .child(Input::new(&home_input_state).min_w_0()),
                                )
                                .when_some(
                                    cli_runtime_provider_dialog_error_for_field(
                                        field_error_message.as_ref(),
                                        Some(CLIRuntimeProviderDraftField::HomePath),
                                    ),
                                    |this, error| {
                                        this.child(cli_runtime_provider_dialog_error_field(
                                            error, cx,
                                        ))
                                    },
                                )
                                .child(
                                    field()
                                        .label(
                                            t!("providers.cli.dialog.shadow_home_label")
                                                .to_string(),
                                        )
                                        .child(Input::new(&shadow_home_input_state).min_w_0()),
                                )
                                .when_some(
                                    cli_runtime_provider_dialog_error_for_field(
                                        field_error_message.as_ref(),
                                        Some(CLIRuntimeProviderDraftField::ShadowHomePath),
                                    ),
                                    |this, error| {
                                        this.child(cli_runtime_provider_dialog_error_field(
                                            error, cx,
                                        ))
                                    },
                                )
                                .when_some(
                                    cli_runtime_provider_dialog_error_for_field(
                                        field_error_message.as_ref(),
                                        None,
                                    ),
                                    |this, error| {
                                        this.child(cli_runtime_provider_dialog_error_field(
                                            error, cx,
                                        ))
                                    },
                                ),
                        )
                        .child(compaction_field.render(cx))
                        .child(
                            h_flex()
                                .w_full()
                                .items_center()
                                .justify_between()
                                .gap_6()
                                .py_1()
                                .child(
                                    div().text_sm().font_medium().child(
                                        t!("providers.cli.dialog.enabled_label").to_string(),
                                    ),
                                )
                                .child(
                                    Switch::new(SharedString::from(format!(
                                        "{namespace}:cli-runtime-provider-dialog-enabled"
                                    )))
                                    .checked(enabled_state.get().0)
                                    .on_click({
                                        let enabled_state = enabled_state.clone();
                                        let desktop_entity = desktop_entity.clone();
                                        move |enabled, _, cx| {
                                            enabled_state.set((*enabled, false));
                                            let _ = desktop_entity.update(cx, |view, cx| {
                                                view.providers
                                                    .set_cli_runtime_draft_enabled(*enabled);
                                                cx.notify();
                                            });
                                        }
                                    }),
                                ),
                        ),
                )
        });
        attach.update(cx, |owner, cx| owner.attach(window, cx));
        initial_focus_input.update(cx, |state, cx| state.focus(window, cx));
    }
}

fn cli_runtime_provider_dialog_title(mode: &CLIRuntimeProviderDraftMode) -> String {
    match mode {
        CLIRuntimeProviderDraftMode::Create => t!("providers.cli.dialog.title_add").to_string(),
        CLIRuntimeProviderDraftMode::Edit { .. } => {
            t!("providers.cli.dialog.title_edit").to_string()
        }
        CLIRuntimeProviderDraftMode::Duplicate { .. } => {
            t!("providers.cli.dialog.title_duplicate").to_string()
        }
    }
}

#[derive(Clone)]
struct CLIRuntimeProviderDialogFieldError {
    field: Option<CLIRuntimeProviderDraftField>,
    message: String,
}

fn cli_runtime_provider_dialog_field_error(
    rejection: &CLIRuntimeProviderSettingsRejection,
) -> CLIRuntimeProviderDialogFieldError {
    let field = match rejection {
        CLIRuntimeProviderSettingsRejection::EmptyId
        | CLIRuntimeProviderSettingsRejection::InvalidId { .. }
        | CLIRuntimeProviderSettingsRejection::DuplicateId { .. } => {
            Some(CLIRuntimeProviderDraftField::Id)
        }
        CLIRuntimeProviderSettingsRejection::DuplicateDisplayName { .. } => {
            Some(CLIRuntimeProviderDraftField::DisplayName)
        }
        CLIRuntimeProviderSettingsRejection::EmptyPath { field }
        | CLIRuntimeProviderSettingsRejection::InvalidPath { field, .. } => {
            cli_runtime_provider_draft_field_from_settings_field(field.as_str())
        }
        CLIRuntimeProviderSettingsRejection::ShadowHomeMatchesHome => {
            Some(CLIRuntimeProviderDraftField::ShadowHomePath)
        }
        CLIRuntimeProviderSettingsRejection::MissingSettings
        | CLIRuntimeProviderSettingsRejection::MissingRuntime { .. }
        | CLIRuntimeProviderSettingsRejection::UnsupportedKind { .. }
        | CLIRuntimeProviderSettingsRejection::InvalidCompactionModel { .. } => None,
    };

    CLIRuntimeProviderDialogFieldError {
        field,
        message: if matches!(
            rejection,
            CLIRuntimeProviderSettingsRejection::InvalidCompactionModel { .. }
        ) {
            t!("providers.cli.compaction.invalid").to_string()
        } else {
            cli_runtime_provider_settings_rejection_message(rejection)
        },
    }
}

fn cli_runtime_provider_dialog_error_for_field(
    error: Option<&CLIRuntimeProviderDialogFieldError>,
    field: Option<CLIRuntimeProviderDraftField>,
) -> Option<String> {
    let error = error?;
    (error.field == field).then(|| error.message.clone())
}

fn cli_runtime_provider_draft_field_from_settings_field(
    field: &str,
) -> Option<CLIRuntimeProviderDraftField> {
    match field {
        "display_name" => Some(CLIRuntimeProviderDraftField::DisplayName),
        "binary_path" => Some(CLIRuntimeProviderDraftField::BinaryPath),
        "home_path" => Some(CLIRuntimeProviderDraftField::HomePath),
        "shadow_home_path" => Some(CLIRuntimeProviderDraftField::ShadowHomePath),
        _ => None,
    }
}

fn cli_runtime_provider_dialog_error_field(
    error: String,
    cx: &mut App,
) -> gpui_kit::component::form::Field {
    field().label_indent(false).child(
        div()
            .text_sm()
            .text_color(cx.theme().danger)
            .line_height(relative(1.3))
            .whitespace_normal()
            .child(error),
    )
}

#[derive(Clone)]
struct CliCompactionField {
    model: Rc<RefCell<pioneer_client::settings::types::GatewayModelSelection>>,
    owner: WeakEntity<ProviderCatalogView>,
    lifetime: Entity<crate::dialog_lifetime::DialogLifetime>,
    picker: std::sync::Arc<dyn crate::ports::ProviderModelPickerPort>,
    supports_compaction: bool,
    runtime_id: Option<String>,
    workspace_id: Option<String>,
}
impl CliCompactionField {
    fn render(&self, cx: &App) -> AnyElement {
        use pioneer_client::settings::types::GatewayModelSelection;
        let selected = pioneer_client::settings::models::to_selector(&self.model.borrow());
        let label = selected
            .model
            .map(|model| match selected.selected_reasoning_effort {
                Some(effort) => format!("{model} · {effort}"),
                None => model,
            })
            .unwrap_or_else(|| t!("providers.cli.compaction.inherit").to_string());
        let explicit = !matches!(*self.model.borrow(), GatewayModelSelection::Inherit);
        let field = self.clone();
        let reset = self.clone();
        v_flex()
            .gap_2()
            .w_full()
            .child(
                div()
                    .text_sm()
                    .font_medium()
                    .child(t!("providers.cli.compaction.label").to_string()),
            )
            .child(
                div()
                    .text_sm()
                    .text_color(cx.theme().muted_foreground)
                    .child(label),
            )
            .child(
                h_flex()
                    .gap_2()
                    .when(self.supports_compaction, |row| {
                        row.child(
                            default_outline_button("cli-compaction-choose")
                                .label(t!("providers.cli.compaction.choose").to_string())
                                .disabled(self.runtime_id.is_none() || self.workspace_id.is_none())
                                .on_click(move |_, window, cx| field.open(window, cx)),
                        )
                    })
                    .when(explicit, |row| {
                        row.child(
                            default_outline_button("cli-compaction-reset")
                                .label(t!("providers.cli.compaction.reset").to_string())
                                .on_click(move |_, window, cx| {
                                    if reset.lifetime.read(cx).valid() {
                                        *reset.model.borrow_mut() = GatewayModelSelection::Inherit;
                                        Root::update(window, cx, |_, _, cx| cx.notify());
                                    }
                                }),
                        )
                    }),
            )
            .when(
                self.supports_compaction && self.runtime_id.is_none(),
                |column| {
                    column.child(
                        div()
                            .text_sm()
                            .text_color(cx.theme().muted_foreground)
                            .child(t!("providers.cli.compaction.save_first").to_string()),
                    )
                },
            )
            .into_any_element()
    }
    fn open(&self, window: &mut Window, cx: &mut App) {
        if !self.supports_compaction || !self.lifetime.read(cx).valid() {
            return;
        }
        let (Some(runtime), Some(workspace)) = (self.runtime_id.clone(), self.workspace_id.clone())
        else {
            return;
        };
        let mut selected = pioneer_client::settings::models::to_selector(&self.model.borrow());
        selected.provider = Some(pioneer_client::providers::list::cli_runtime_provider_key(
            &runtime,
        ));
        let state = self.clone();
        let refresh_owner = self.owner.clone();
        self.picker.open(crate::ports::ProviderModelPickerRequest::new(
            t!("providers.cli.compaction.label").to_string(), workspace.clone(), selected,
            Rc::new(move |selection, cx| {
                if !state.lifetime.read(cx).valid() { return false; }
                state.owner.update(cx, |view, cx| {
                    if view.active_workspace_id() != Some(workspace.as_str())
                        || !view.principal_presentation_capabilities().can_manage_capabilities { return false; }
                    let Some(settings) = view.gateway.settings.as_ref() else { return false; };
                    let Some(selection) = pioneer_client::settings::models::from_compaction_selector(selection, &settings.cli_runtimes.instances)
                    else { return false; };
                    if !matches!(&selection, pioneer_client::settings::types::GatewayModelSelection::Explicit { instance, .. } if instance == &runtime) { return false; }
                    *state.model.borrow_mut() = selection;
                    cx.notify(); true
                }).unwrap_or(false)
            }),
            Rc::new(move |cx| { let _ = refresh_owner.update(cx, |_, cx| cx.notify()); }),
        ), window, cx);
    }
}
