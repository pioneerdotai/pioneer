use gpui_kit::component::{ActiveTheme, StyledExt, clipboard::Clipboard};
use gpui_kit::{prelude::*, *};

/// Both device activation and gateway pairing use groups of four symbols.
/// An expired code has no value and must not expose a copy action.
pub(crate) fn one_time_code_field(
    id: &'static str,
    code: Option<SharedString>,
    symbols: usize,
    cx: &App,
) -> Div {
    let display = display_code(code.as_deref(), symbols);
    div()
        .flex()
        .w_full()
        .min_w_0()
        .p_4()
        .rounded_2xl()
        .justify_center()
        .bg(cx.theme().muted)
        .text_xl()
        .font_semibold()
        .child(
            div()
                .min_w_0()
                .flex_1()
                .whitespace_normal()
                .text_center()
                .child(display),
        )
        .when_some(code, |field, code| {
            field.child(
                div()
                    .absolute()
                    .top_1p5()
                    .right_1p5()
                    .child(Clipboard::new(id).value(code)),
            )
        })
}

fn display_code(code: Option<&str>, symbols: usize) -> String {
    let value = match code {
        Some(value) => {
            let raw = value.replace('-', "");
            if raw.len() != symbols || !raw.bytes().all(|b| b.is_ascii_alphanumeric()) {
                return value.to_owned();
            }
            raw
        }
        None => "•".repeat(symbols),
    };
    let mut display = String::new();
    for (index, symbol) in value.chars().enumerate() {
        if index > 0 && index % 4 == 0 {
            display.push('-');
        }
        display.push(symbol);
    }
    display
}

#[cfg(test)]
mod tests {
    use super::display_code;

    #[test]
    fn device_and_gateway_codes_preserve_all_symbols() {
        assert_eq!(display_code(Some("ABCD-EFGH"), 8), "ABCD-EFGH");
        assert_eq!(display_code(Some("ABCDEFGHJKLM"), 12), "ABCD-EFGH-JKLM");
        assert_eq!(display_code(Some("ABCD-EFGH-JKLM"), 8), "ABCD-EFGH-JKLM");
        assert_eq!(display_code(None, 12), "••••-••••-••••");
        assert_eq!(display_code(None, 8), "••••-••••");
    }
}
