use crate::assets::PioneerIconName;
use crate::desktop_navigation::MainRoute;
use crate::desktop_navigation::{
    OpenAdministration, OpenApps, OpenMcp, OpenPlugins, OpenProviders, OpenSettings, OpenSkills,
    OpenThreads,
};
use gpui_kit::component::{Icon, button::*, separator::Separator, theme::ActiveTheme, *};
use gpui_kit::{prelude::*, *};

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
    let is_plugins_view_active = route == MainRoute::Plugins;
    let is_mcp_view_active = matches!(route, MainRoute::Mcp | MainRoute::McpDetails);
    let is_skills_view_active = matches!(route, MainRoute::Skills | MainRoute::SkillDetails);
    h_flex()
        .justify_between()
        .items_center()
        .px_2()
        .h_8()
        .border_t_1()
        .border_color(cx.theme().border)
        .child(
            h_flex()
                .items_center()
                .gap_1()
                .child(
                    Button::new("bottom-bar-open-threads")
                        .ghost()
                        .small()
                        .compact()
                        .child(
                            Icon::new(PioneerIconName::FolderTree)
                                .size_3p5()
                                .opacity(0.6)
                                .when(is_threads_sidebar_visible, |this| {
                                    this.opacity(1.0).text_color(cx.theme().blue)
                                }),
                        )
                        .on_click({
                            let target = action_region.clone();
                            move |_, window, cx| target.dispatch_action(&OpenThreads, window, cx)
                        }),
                )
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
                                    .when(route == MainRoute::Apps, |this| {
                                        this.opacity(1.0).text_color(cx.theme().blue)
                                    }),
                            )
                            .on_click({
                                let target = action_region.clone();
                                move |_, window, cx| target.dispatch_action(&OpenApps, window, cx)
                            }),
                    )
                })
                .when(can_manage_capabilities, |this| {
                    this.child(
                        Button::new("bottom-bar-open-plugins")
                            .debug_selector(|| "bottom-bar-open-plugins".into())
                            .accessibility_label(t!("plugins.title").to_string())
                            .tooltip(t!("plugins.title").to_string())
                            .ghost()
                            .small()
                            .compact()
                            .child(
                                Icon::new(PioneerIconName::Plugin)
                                    .size_3p5()
                                    .opacity(0.6)
                                    .when(is_plugins_view_active, |this| {
                                        this.opacity(1.0).text_color(cx.theme().blue)
                                    }),
                            )
                            .on_click({
                                let target = action_region.clone();
                                move |_, window, cx| {
                                    target.dispatch_action(&OpenPlugins, window, cx)
                                }
                            }),
                    )
                })
                .when(can_manage_capabilities, |this| {
                    this.child(
                        Button::new("bottom-bar-open-mcp")
                            .debug_selector(|| "bottom-bar-open-mcp".into())
                            .ghost()
                            .small()
                            .compact()
                            .child(
                                Icon::new(PioneerIconName::Mcp)
                                    .size_3p5()
                                    .opacity(0.6)
                                    .when(is_mcp_view_active, |this| {
                                        this.opacity(1.0).text_color(cx.theme().blue)
                                    }),
                            )
                            .on_click({
                                let target = action_region.clone();
                                move |_, window, cx| target.dispatch_action(&OpenMcp, window, cx)
                            }),
                    )
                })
                .child(
                    Button::new("bottom-bar-open-skills")
                        .debug_selector(|| "bottom-bar-open-skills".into())
                        .ghost()
                        .small()
                        .compact()
                        .child(
                            Icon::new(PioneerIconName::Zap)
                                .size_3p5()
                                .opacity(0.6)
                                .when(is_skills_view_active, |this| {
                                    this.opacity(1.0).text_color(cx.theme().blue)
                                }),
                        )
                        .on_click({
                            let target = action_region.clone();
                            move |_, window, cx| target.dispatch_action(&OpenSkills, window, cx)
                        }),
                )
                .child(Separator::vertical().h_4().mx_0p5())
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
