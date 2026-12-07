use crate::assets::PioneerIconName;
use crate::desktop_navigation::MainRoute;
use crate::desktop_navigation::{
    OpenAdministration, OpenApps, OpenMcp, OpenPlugins, OpenProviders, OpenSettings, OpenSkills,
    OpenThreads, ToggleCatalog,
};
use gpui_kit::component::{Icon, button::*, separator::Separator, theme::ActiveTheme, *};
use gpui_kit::{prelude::*, *};

pub(crate) fn bottom_bar_frame(cx: &App) -> Div {
    h_flex()
        .justify_between()
        .items_center()
        .px_2()
        .h_8()
        .border_t_1()
        .border_color(cx.theme().border)
}

pub(crate) fn threads_button(active: bool, cx: &App) -> Button {
    Button::new("bottom-bar-open-threads")
        .ghost()
        .small()
        .compact()
        .child(
            Icon::new(PioneerIconName::FolderTree)
                .size_3p5()
                .opacity(0.6)
                .when(active, |icon| icon.opacity(1.0).text_color(cx.theme().blue)),
        )
}

pub(crate) fn bottom_bar(
    route: MainRoute,
    sidebar_visible: bool,
    can_manage_capabilities: bool,
    action_region: &FocusHandle,
    cx: &mut App,
) -> AnyElement {
    pioneer_observability::record_qualification_diagnostic!(record_render(
        pioneer_observability::RenderRegion::BottomBar
    ));
    let is_threads_sidebar_visible =
        sidebar_visible && matches!(route, MainRoute::Threads | MainRoute::AgentsDoc);
    let is_providers_view_active = route == MainRoute::Providers;
    let is_administration_view_active = route == MainRoute::Administration;
    let is_settings_view_active = route == MainRoute::Settings;
    let is_catalog_active = route.catalog_section().is_some();
    bottom_bar_frame(cx)
        .child(
            h_flex()
                .items_center()
                .gap_1()
                .child(threads_button(is_threads_sidebar_visible, cx).on_click({
                    let target = action_region.clone();
                    move |_, window, cx| target.dispatch_action(&OpenThreads, window, cx)
                }))
                .child(Separator::vertical().h_4().mx_0p5())
                .child(
                    Button::new("bottom-bar-open-providers")
                        .debug_selector(|| "bottom-bar-open-providers".into())
                        .ghost()
                        .small()
                        .compact()
                        .child(
                            Icon::new(IconName::Bot)
                                .size_3p5()
                                .opacity(0.6)
                                .when(is_providers_view_active, |this| {
                                    this.opacity(1.0).text_color(cx.theme().blue)
                                }),
                        )
                        .on_click({
                            let target = action_region.clone();
                            move |_, window, cx| target.dispatch_action(&OpenProviders, window, cx)
                        }),
                )
                .when(can_manage_capabilities, |this| {
                    this.child(
                        Button::new("bottom-bar-open-apps")
                            .debug_selector(|| "bottom-bar-open-apps".into())
                            .accessibility_label(t!("apps.title").to_string())
                            .tooltip(t!("apps.title").to_string())
                            .ghost()
                            .small()
                            .compact()
                            .child(
                                Icon::new(PioneerIconName::LayoutGridCircles)
                                    .size_3p5()
                                    .opacity(0.6)
                                    .when(is_catalog_active, |this| {
                                        this.opacity(1.0).text_color(cx.theme().blue)
                                    }),
                            )
                            .on_click({
                                let target = action_region.clone();
                                move |_, window, cx| {
                                    target.dispatch_action(&ToggleCatalog, window, cx)
                                }
                            }),
                    )
                })
                .child(
                    Button::new("bottom-bar-open-administration")
                        .ghost()
                        .small()
                        .compact()
                        .child(
                            Icon::new(PioneerIconName::Users)
                                .size_3p5()
                                .opacity(0.6)
                                .when(is_administration_view_active, |this| {
                                    this.opacity(1.0).text_color(cx.theme().blue)
                                }),
                        )
                        .on_click({
                            let target = action_region.clone();
                            move |_, window, cx| {
                                target.dispatch_action(&OpenAdministration, window, cx)
                            }
                        }),
                )
                .child(Separator::vertical().h_4().mx_0p5())
                .child(
                    Button::new("bottom-bar-open-settings")
                        .ghost()
                        .small()
                        .compact()
                        .child(
                            Icon::new(PioneerIconName::Bolt)
                                .size_3p5()
                                .opacity(0.6)
                                .when(is_settings_view_active, |this| {
                                    this.opacity(1.0).text_color(cx.theme().blue)
                                }),
                        )
                        .on_click({
                            let target = action_region.clone();
                            move |_, window, cx| target.dispatch_action(&OpenSettings, window, cx)
                        }),
                ),
        )
        .into_any_element()
}

pub(crate) fn catalog_sidebar_navigation(
    section: MainRoute,
    action_region: &FocusHandle,
    cx: &App,
) -> Div {
    v_flex().flex_shrink_0().pt_4().px_2().gap_1().children(
        [
            (
                "catalog-sidebar-apps",
                MainRoute::Apps,
                PioneerIconName::LayoutGridCircles,
                t!("apps.title"),
            ),
            (
                "catalog-sidebar-plugins",
                MainRoute::Plugins,
                PioneerIconName::Plugin,
                t!("plugins.title"),
            ),
            (
                "catalog-sidebar-mcp",
                MainRoute::Mcp,
                PioneerIconName::Mcp,
                t!("mcp.screen.title"),
            ),
            (
                "catalog-sidebar-skills",
                MainRoute::Skills,
                PioneerIconName::Zap,
                t!("skills.screen.title"),
            ),
        ]
        .into_iter()
        .map(|(id, route, icon, label)| {
            let target = action_region.clone();
            Button::new(id)
                .debug_selector(move || id.into())
                .ghost()
                .justify_start()
                .px_2()
                .selected(section == route)
                .when(section == route, |button| {
                    button.bg(cx.theme().sidebar_accent)
                })
                .accessibility_label(label.to_string())
                .child(
                    h_flex()
                        .w_full()
                        .items_center()
                        .gap_2()
                        .child(pioneer_desktop_foundation::catalog_sidebar_menu_icon(icon))
                        .child(pioneer_desktop_foundation::catalog_sidebar_label(
                            label.to_string(),
                        )),
                )
                .on_click(move |_, window, cx| match route {
                    MainRoute::Apps => target.dispatch_action(&OpenApps, window, cx),
                    MainRoute::Plugins => target.dispatch_action(&OpenPlugins, window, cx),
                    MainRoute::Mcp => target.dispatch_action(&OpenMcp, window, cx),
                    MainRoute::Skills => target.dispatch_action(&OpenSkills, window, cx),
                    _ => unreachable!(),
                })
        }),
    )
}
