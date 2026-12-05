use gpui_kit::component::input::{Copy, Cut, Paste, SelectAll};
use gpui_kit::component::{GlobalState, WindowExt, button::Button, h_flex, menu::AppMenuBar};
use gpui_kit::{
    Action, App, ClipboardItem, Entity, Global, KeyBinding, Menu, MenuItem, OperatingSystem,
    OsAction, ParentElement, PlatformTarget, PromptButton, PromptLevel, SharedString, Styled,
    SystemMenuType, Window, actions, div,
};
use pioneer_desktop_update::ManualUpdateResult;

actions!(
    desktop_menu,
    [
        ShowAbout,
        CheckForUpdates,
        HideApp,
        HideOtherApps,
        ShowAllApps,
        QuitApp
    ]
);

pub(crate) fn init_system_menus(cx: &mut App) {
    cx.activate(true);
    cx.on_action(show_about);
    if uses_client_menu_bar(cx) {
        cx.on_action(check_for_updates);
        cx.on_action(quit_app);
        cx.bind_keys([KeyBinding::new("ctrl-q", QuitApp, None)]);
        refresh_client_menus(cx);
        return;
    }
    if cx.platform_info().is_mac() {
        cx.on_action(check_for_updates);
        cx.on_window_closed(|cx, _| {
            if cx.windows().is_empty() {
                refresh_system_menus(cx);
            }
        })
        .detach();
    }
    cx.on_action(hide_app);
    cx.on_action(hide_other_apps);
    cx.on_action(show_all_apps);
    cx.on_action(quit_app);
    // Static keybindings require explicit modifiers, rather than the secondary alias.
    let (hide_key, hide_others_key, quit_key) = if cx.platform_info().is_mac() {
        ("cmd-h", "cmd-alt-h", "cmd-q")
    } else {
        ("ctrl-h", "ctrl-alt-h", "ctrl-q")
    };
    cx.bind_keys([
        KeyBinding::new(hide_key, HideApp, None),
        KeyBinding::new(hide_others_key, HideOtherApps, None),
        KeyBinding::new(quit_key, QuitApp, None),
    ]);
    refresh_system_menus(cx);
}

pub(crate) fn refresh_system_menus(cx: &App) {
    // Without a window, omit CheckForUpdates: AppKit can auto-enable
    // registered global actions during native menu validation.
    cx.set_menus(menu_model(
        cx.platform_info().is_mac() && !cx.windows().is_empty(),
        false,
    ));
}

pub(crate) struct ClientMenusChanged;
impl Global for ClientMenusChanged {}

fn uses_client_menu_bar(cx: &App) -> bool {
    let platform = cx.platform_info();
    platform.target == PlatformTarget::Native
        && matches!(
            platform.os,
            OperatingSystem::Windows | OperatingSystem::Linux
        )
}

pub(crate) fn new_client_menu_bar(cx: &mut App) -> Option<Entity<AppMenuBar>> {
    (uses_client_menu_bar(cx) && cx.has_global::<ClientMenusChanged>()).then(|| AppMenuBar::new(cx))
}

pub(crate) fn refresh_client_menus(cx: &mut App) {
    if uses_client_menu_bar(cx) {
        let menus = menu_model(true, true);
        GlobalState::init(cx);
        GlobalState::global_mut(cx).set_app_menus(menus.into_iter().map(Menu::owned).collect());
        // AppMenuBar snapshots the model. Existing bars explicitly reload it.
        cx.set_global(ClientMenusChanged);
    }
}

fn edit_item(
    label: impl Into<SharedString>,
    action: impl Action,
    selector: OsAction,
    client: bool,
) -> MenuItem {
    if client {
        MenuItem::action(label, action)
    } else {
        // Native selectors let AppKit route editing to the focused WKWebView.
        MenuItem::os_action(label, action, selector)
    }
}

fn menu_model(show_update: bool, client: bool) -> Vec<Menu> {
    let mut app_items = vec![MenuItem::action(t!("menu.app.about"), ShowAbout)];
    if show_update {
        app_items.push(MenuItem::action(
            t!("desktop_update.check_for_updates"),
            CheckForUpdates,
        ));
    }
    if !client {
        app_items.extend([
            MenuItem::separator(),
            MenuItem::os_submenu(t!("menu.app.services"), SystemMenuType::Services),
            MenuItem::separator(),
            MenuItem::action(t!("menu.app.hide"), HideApp),
            MenuItem::action(t!("menu.app.hide_others"), HideOtherApps),
            MenuItem::action(t!("menu.app.show_all"), ShowAllApps),
        ]);
    }
    app_items.extend([
        MenuItem::separator(),
        MenuItem::action(t!("menu.app.quit"), QuitApp),
    ]);
    vec![
        Menu {
            name: t!("menu.app.name").into(),
            disabled: false,
            items: app_items,
        },
        Menu {
            name: t!("menu.edit.name").into(),
            disabled: false,
            items: vec![
                edit_item(t!("menu.edit.cut"), Cut, OsAction::Cut, client),
                edit_item(t!("menu.edit.copy"), Copy, OsAction::Copy, client),
                edit_item(t!("menu.edit.paste"), Paste, OsAction::Paste, client),
                MenuItem::separator(),
                edit_item(
                    t!("menu.edit.select_all"),
                    SelectAll,
                    OsAction::SelectAll,
                    client,
                ),
            ],
        },
    ]
}

fn show_about(_: &ShowAbout, cx: &mut App) {
    let about_title = "Pioneer".to_string();
    let about_details = format!(
        "{}\n{}",
        t!("menu.about.version", version = env!("CARGO_PKG_VERSION")),
        t!("menu.about.copyright")
    );
    let copy_payload = format!("{}\n{}", t!("menu.app.name"), about_details);

    let client_menu = uses_client_menu_bar(cx);
    let origin = if client_menu {
        cx.active_window()
    } else {
        None
    };
    cx.defer(move |cx| {
        let Some(active_window) = (if client_menu {
            origin
        } else {
            cx.active_window()
        }) else {
            return;
        };

        let _ = active_window.update(cx, move |_, window, cx| {
            if client_menu {
                show_client_dialog(
                    about_title,
                    Some(about_details),
                    Some(copy_payload),
                    window,
                    cx,
                );
                return;
            }
            let answer = window.prompt(
                PromptLevel::Info,
                about_title.as_str(),
                Some(about_details.as_str()),
                &[
                    PromptButton::ok(t!("common.ok").to_string()),
                    PromptButton::new(t!("common.copy").to_string()),
                ],
                cx,
            );

            cx.spawn(async move |cx| {
                if let Ok(1) = answer.await {
                    let _ = cx.update(|cx| {
                        cx.write_to_clipboard(ClipboardItem::new_string(copy_payload));
                    });
                }
            })
            .detach();
        });
    });
}

fn check_for_updates(_: &CheckForUpdates, cx: &mut App) {
    let Some(window) = cx
        .active_window()
        .or_else(|| cx.windows().into_iter().next())
    else {
        return;
    };
    cx.defer(move |cx| {
        crate::client_runtime::DesktopRuntimeCoordinator::check_for_desktop_updates(window, cx);
    });
}

pub(crate) fn show_update_result(result: ManualUpdateResult, window: &mut Window, cx: &mut App) {
    let (level, title, detail) = match result {
        ManualUpdateResult::UpToDate => (
            PromptLevel::Info,
            t!("desktop_update.up_to_date").to_string(),
            Some(
                t!(
                    "menu.about.version",
                    version = pioneer_desktop_update::desktop_current_version()
                )
                .to_string(),
            ),
        ),
        ManualUpdateResult::Failed => (
            PromptLevel::Warning,
            t!("desktop_update.check_failed").to_string(),
            None,
        ),
    };
    if cx.platform_info().is_mac() {
        // Same AppKit NSAlert route as About Pioneer.
        let answer = window.prompt(
            level,
            &title,
            detail.as_deref(),
            &[PromptButton::ok(t!("common.ok").to_string())],
            cx,
        );
        cx.spawn(async move |_| {
            let _ = answer.await;
        })
        .detach();
    } else if uses_client_menu_bar(cx) {
        show_client_dialog(title, detail, None, window, cx);
    }
}

fn show_client_dialog(
    title: String,
    detail: Option<String>,
    copy_payload: Option<String>,
    window: &mut Window,
    cx: &mut App,
) {
    window.open_dialog(cx, move |dialog, _, _| {
        let copy = copy_payload.clone().map(|payload| {
            Button::new("menu-dialog-copy")
                .label(t!("common.copy").to_string())
                .on_click(move |_, window, cx| {
                    cx.write_to_clipboard(ClipboardItem::new_string(payload.clone()));
                    window.close_dialog(cx);
                })
        });
        dialog
            .title(title.clone())
            .child(div().whitespace_normal().children(detail.clone()))
            .footer(
                h_flex().justify_end().gap_2().children(copy).child(
                    Button::new("menu-dialog-ok")
                        .label(t!("common.ok").to_string())
                        .on_click(|_, window, cx| window.close_dialog(cx)),
                ),
            )
    });
}

fn hide_app(_: &HideApp, cx: &mut App) {
    cx.hide();
}

fn hide_other_apps(_: &HideOtherApps, cx: &mut App) {
    cx.hide_other_apps();
}

fn show_all_apps(_: &ShowAllApps, cx: &mut App) {
    cx.unhide_other_apps();
}

fn quit_app(_: &QuitApp, cx: &mut App) {
    crate::client_runtime::DesktopRuntimeCoordinator::request_quit(cx);
}

#[cfg(test)]
mod tests {
    use super::*;
    use gpui_kit::{Keystroke, OwnedMenuItem, PlatformInfo, TestAppContext};

    #[gpui_kit::test]
    fn system_menus_initialize_with_host_shortcuts(cx: &mut TestAppContext) {
        for os in [
            OperatingSystem::Mac,
            OperatingSystem::Windows,
            OperatingSystem::Linux,
        ] {
            let mut app = cx.new_app();
            app.set_platform_info(PlatformInfo {
                os,
                target: PlatformTarget::Native,
            });
            app.update(|cx| {
                init_system_menus(cx);

                let keymap = cx.key_bindings();
                let keymap = keymap.borrow();
                let has_shortcut = |action: &dyn Action, shortcut| {
                    let keystroke = Keystroke::parse(shortcut).unwrap();
                    keymap.bindings_for_action(action).any(|binding| {
                        binding.match_keystrokes(&[keystroke.clone()]) == Some(false)
                    })
                };
                if os == OperatingSystem::Mac {
                    assert!(has_shortcut(&HideApp, "cmd-h"));
                    assert!(has_shortcut(&HideOtherApps, "cmd-alt-h"));
                    assert!(has_shortcut(&QuitApp, "cmd-q"));
                } else {
                    assert!(!has_shortcut(&HideApp, "ctrl-h"));
                    assert!(!has_shortcut(&HideOtherApps, "ctrl-alt-h"));
                    assert!(has_shortcut(&QuitApp, "ctrl-q"));
                }
            });
        }
    }

    #[gpui_kit::test]
    fn native_windows_and_linux_publish_portable_client_menus(cx: &mut TestAppContext) {
        for os in [OperatingSystem::Windows, OperatingSystem::Linux] {
            let mut app = cx.new_app();
            app.set_platform_info(PlatformInfo {
                os,
                target: PlatformTarget::Native,
            });
            app.update(|cx| {
                init_system_menus(cx);
                assert!(new_client_menu_bar(cx).is_some());
                let menus = GlobalState::global(cx).app_menus();
                assert_eq!(menus.len(), 2);
                let commands = |items: &[OwnedMenuItem]| {
                    items
                        .iter()
                        .map(|item| match item {
                            OwnedMenuItem::Action {
                                action,
                                os_action: None,
                                ..
                            } => Some(action.name()),
                            OwnedMenuItem::Separator => None,
                            _ => panic!("portable menu contains a platform-specific item"),
                        })
                        .collect::<Vec<_>>()
                };
                assert_eq!(
                    commands(&menus[0].items),
                    [
                        Some(ShowAbout.name()),
                        Some(CheckForUpdates.name()),
                        None,
                        Some(QuitApp.name())
                    ]
                );
                assert_eq!(
                    commands(&menus[1].items),
                    [
                        Some(Cut.name()),
                        Some(Copy.name()),
                        Some(Paste.name()),
                        None,
                        Some(SelectAll.name())
                    ]
                );
            });
        }
        let mut app = cx.new_app();
        app.set_platform_info(PlatformInfo {
            os: OperatingSystem::Linux,
            target: PlatformTarget::Web,
        });
        app.update(|cx| {
            init_system_menus(cx);
            assert!(!cx.has_global::<ClientMenusChanged>());
            assert!(new_client_menu_bar(cx).is_none());
        });
    }
}
