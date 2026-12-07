use gpui_kit::component::{
    button::{Button, ButtonCustomVariant, ButtonVariants},
    menu::{DropdownMenu, PopupMenuItem},
    theme::ActiveTheme,
    *,
};
use gpui_kit::{prelude::*, *};

/// Shared unfilled native sidebar icon slot. Domain commands stay with callers.
pub fn catalog_sidebar_menu_icon(icon: impl Into<Icon>) -> Div {
    div()
        .size_6()
        .rounded_full()
        .flex()
        .items_center()
        .justify_center()
        .child(Icon::new(icon).size_4().opacity(0.8))
}

/// Shared native sidebar icon slot. The caller supplies domain meaning.
pub fn catalog_sidebar_icon(icon: impl Into<Icon>, filled: bool, cx: &App) -> Div {
    catalog_sidebar_menu_icon(icon)
        .when(filled, |view| view.bg(cx.theme().foreground.opacity(0.075)))
}
pub fn catalog_sidebar_label(label: String) -> Div {
    div().line_height(relative(1.)).opacity(0.8).child(label)
}

pub fn catalog_heading(title: String) -> AnyElement {
    v_flex()
        .child(div().text_xl().font_semibold().child(title))
        .into_any_element()
}

/// Catalogue status geometry; label and semantic color belong to the domain.
/// Position and flex participation belong to the containing row or header.
pub fn catalog_status_badge(label: String, color: Hsla) -> Div {
    div()
        .px_2()
        .py_0p5()
        .rounded_full()
        .border_1()
        .border_color(color)
        .text_xs()
        .text_color(color)
        .font_medium()
        .child(label)
}

pub fn catalog_header_install_button(
    id: &'static str,
    label: String,
    disabled: bool,
    cx: &App,
) -> Button {
    let fill = cx.theme().foreground;
    let foreground = cx.theme().primary_foreground;
    Button::new(id)
        .custom(
            ButtonCustomVariant::new(cx)
                .foreground(foreground)
                .hover(fill.opacity(0.85))
                .active(fill.opacity(0.75)),
        )
        .size_8()
        .rounded_full()
        .bg(if disabled { fill.opacity(0.35) } else { fill })
        .text_color(foreground)
        .icon(Icon::new(IconName::Plus))
        .disabled(disabled)
        .accessibility_label(label)
}

/// Shared catalog title and actions. Callers own permissions and commands.
pub fn catalog_list_header(
    title: String,
    install: Option<Button>,
    refresh_label: String,
    refresh_disabled: bool,
    on_refresh: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
) -> AnyElement {
    let on_refresh = std::rc::Rc::new(on_refresh);

    let menu = Button::new("catalog-header-menu")
        .ghost()
        .size_8()
        .rounded_full()
        .accessibility_label(refresh_label.clone())
        .icon(Icon::new(IconName::Ellipsis))
        .dropdown_menu_with_anchor(Anchor::TopRight, move |menu, _, _| {
            let on_refresh = on_refresh.clone();
            menu.item(
                PopupMenuItem::new(refresh_label.clone())
                    .icon(Icon::new(IconName::RefreshCw).path("icons/refresh-cw.svg"))
                    .disabled(refresh_disabled)
                    .on_click(move |event, window, cx| on_refresh(event, window, cx)),
            )
        });

    h_flex()
        .w_full()
        .flex_shrink_0()
        .items_center()
        .justify_between()
        .py_4()
        .px_6()
        .gap_5()
        .child(catalog_heading(title))
        .child(
            h_flex()
                .flex_shrink_0()
                .gap_2()
                .children(install)
                .child(menu),
        )
        .into_any_element()
}

/// Shared MCP-style empty catalogue. The caller owns permissions and the install command.
pub fn catalog_empty_state(
    title: String,
    description: String,
    install: Option<gpui_kit::component::button::Button>,
    cx: &App,
) -> AnyElement {
    v_flex()
        .w_full()
        .h_full()
        .items_center()
        .justify_center()
        .gap_4()
        .p_8()
        .bg(cx.theme().background)
        .when_some(install, |view, install| {
            view.child(
                install.child(
                    div()
                        .size_10()
                        .rounded_full()
                        .bg(cx.theme().foreground)
                        .flex()
                        .items_center()
                        .justify_center()
                        .text_color(cx.theme().primary_foreground)
                        .child(Icon::new(IconName::Plus).size_6()),
                ),
            )
        })
        .child(
            v_flex()
                .items_center()
                .justify_center()
                .gap_1()
                .child(div().text_base().font_semibold().child(title))
                .child(div().text_sm().opacity(0.6).child(description)),
        )
        .into_any_element()
}
