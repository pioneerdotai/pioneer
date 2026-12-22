use gpui_kit::component::{
    Sizable,
    button::{Button, *},
};
use gpui_kit::prelude::*;

pub fn default_primary_button(id: impl Into<gpui_kit::ElementId>) -> Button {
    Button::new(id).small().primary().h_8().px_4()
}

pub fn default_outline_button(id: impl Into<gpui_kit::ElementId>) -> Button {
    Button::new(id).small().outline().h_8().px_4()
}

pub(crate) fn workflow_reply_button(id: impl Into<gpui_kit::ElementId>) -> Button {
    Button::new(id).small().ghost().rounded_full().h_8().px_4()
}

pub(crate) fn header_button(id: &'static str) -> Button {
    Button::new(id)
        .small()
        .ghost()
        .compact()
        .rounded_full()
        .h_7()
}
