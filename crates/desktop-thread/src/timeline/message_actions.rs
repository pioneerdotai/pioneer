use gpui_kit::{
    component::{h_flex, separator::Separator, v_flex},
    prelude::*,
    *,
};

pub(super) fn row() -> Div {
    h_flex().w_full().min_w_0().flex_wrap().gap_2()
}
pub(super) fn footer(buttons: impl IntoElement) -> Div {
    v_flex()
        .w_full()
        .gap_2()
        .child(Separator::horizontal().h_px())
        .child(buttons)
}
