use gpui_kit::base::A11yDisabledExt as _;
use gpui_kit::component::{
    input::{OtpEvent, OtpState, Paste},
    *,
};
use gpui_kit::{prelude::*, *};

/// The device and linked-gateway forms use the same four-cell groups, but
/// different alphabets. Apply the caller's rules before the numeric OTP editor
/// handles a digit. GPUI Kit owns focus, cursor blinking and Backspace.
pub fn gateway_code_input(
    input: &Entity<OtpState>,
    label: String,
    disabled: bool,
    normalize: fn(&str) -> Option<String>,
    window: &Window,
    cx: &App,
) -> impl IntoElement + InteractiveElement + use<> {
    let state = input.read(cx);
    let focus = state.focus_handle(cx);
    let focused = focus.is_focused(window) && !disabled;
    let characters: Vec<_> = state.value().chars().collect();
    let cursor_ix = characters.len().min(state.len().saturating_sub(1));
    let groups = (0..state.len()).step_by(4).map(|start| {
        h_flex()
            .flex_1()
            .min_w_0()
            .gap_1()
            .children((start..(start + 4).min(state.len())).map(|ix| {
                let cell_focused = focused && ix == cursor_ix;
                h_flex()
                    .id(ix)
                    .flex_1()
                    .min_w_0()
                    .h_8()
                    .justify_center()
                    .text_base()
                    .border_1()
                    .border_color(cx.theme().input)
                    .rounded(cx.theme().radius)
                    .bg(cx.theme().input_background())
                    .text_color(cx.theme().foreground)
                    .font_semibold()
                    .when(disabled, |this| {
                        this.opacity(0.5).text_color(cx.theme().muted_foreground)
                    })
                    .when(cell_focused, |this| this.focus_ring_style(window, cx))
                    .when_some(characters.get(ix), |this, character| {
                        this.child(character.to_string())
                    })
                    .when(
                        cell_focused && characters.get(ix).is_none() && state.cursor_visible(cx),
                        |this| {
                            this.child(
                                div()
                                    .h_4()
                                    .w_0()
                                    .border_l_3()
                                    .border_color(cx.theme().caret),
                            )
                        },
                    )
            }))
    });
    let otp = gpui_kit::base::OtpInput::new(input)
        .disabled(disabled)
        .w_full()
        .child(h_flex().w_full().gap_5().children(groups));

    div()
        .id(("gateway-code", input.entity_id()))
        .debug_selector(|| "gateway-code-input".into())
        .w_full()
        .min_w_0()
        .role(Role::TextInput)
        .aria_label(label)
        .when(!disabled, |field| {
            let input = input.clone();
            let paste_target = input.clone();
            field
                .on_mouse_down(MouseButton::Left, move |_, window, cx| {
                    focus.focus(window, cx)
                })
                .on_action(move |_: &Paste, window, cx| {
                    paste_code(&paste_target, normalize, window, cx);
                    cx.stop_propagation();
                })
                .capture_key_down(move |event, window, cx| {
                    let key = &event.keystroke;
                    if key.modifiers.secondary(cx) && key.key.eq_ignore_ascii_case("v") {
                        paste_code(&input, normalize, window, cx);
                    } else {
                        if key.modifiers.control
                            || key.modifiers.alt
                            || key.modifiers.platform
                            || key.modifiers.function
                        {
                            return;
                        }
                        let typed = key.key_char.as_deref().unwrap_or(&key.key);
                        if typed.chars().count() != 1
                            || typed.chars().any(char::is_control)
                            || key.key == "backspace"
                            || key.key == "enter"
                        {
                            return;
                        }
                        let mut candidate = input.read(cx).value().to_string();
                        candidate.push_str(typed);
                        if let Some(value) = normalize(&candidate) {
                            edit_code(&input, value, window, cx);
                        }
                    }
                    window.prevent_default();
                    cx.stop_propagation();
                })
        })
        .child(otp)
        .a11y_disabled(disabled)
}

fn paste_code(
    input: &Entity<OtpState>,
    normalize: fn(&str) -> Option<String>,
    window: &mut Window,
    cx: &mut App,
) {
    if let Some(text) = cx.read_from_clipboard().and_then(|item| item.text())
        && let Some(value) = normalize(text.trim())
        && !value.is_empty()
    {
        edit_code(input, value, window, cx);
    }
}

fn edit_code(input: &Entity<OtpState>, value: String, window: &mut Window, cx: &mut App) {
    input.update(cx, |state, cx| {
        if value == state.value().as_str() || value.len() > state.len() {
            return;
        }
        state.set_value(value, window, cx);
        // set_value is a programmatic edit and emits no keyboard events.
        cx.emit(OtpEvent::Change);
        if state.value().len() == state.len() {
            cx.emit(OtpEvent::Complete);
        }
    });
}
