use gpui_kit::component::{
    ActiveTheme, Icon, IconName, Sizable,
    button::{Button, *},
};
use gpui_kit::{App, div, prelude::*, relative};

pub fn default_primary_button(id: impl Into<gpui_kit::ElementId>) -> Button {
    Button::new(id).small().primary().h_8().px_4()
}

pub fn default_outline_button(id: impl Into<gpui_kit::ElementId>) -> Button {
    Button::new(id).small().outline().h_8().px_4()
}

pub fn small_outline_button(id: impl Into<gpui_kit::ElementId>) -> Button {
    Button::new(id).small().outline().h_7().px_3()
}

pub(crate) fn settings_add_button(id: &'static str, label: String, cx: &App) -> Button {
    let icon_bg = cx.theme().foreground.opacity(0.075);
    let icon_bg_hover = cx.theme().foreground.opacity(0.1);
    Button::new(id)
        .ghost()
        .justify_start()
        .px_2()
        .group(id)
        .accessibility_label(label.clone())
        .child(
            div()
                .flex_none()
                .text_sm()
                .line_height(relative(1.))
                .child(label),
        )
        .child(
            div()
                .id("add-icon")
                .size_6()
                .rounded_full()
                .bg(icon_bg)
                .group_hover(id, move |style| style.bg(icon_bg_hover))
                .flex()
                .items_center()
                .justify_center()
                .child(Icon::new(IconName::Plus).size_4()),
        )
}
