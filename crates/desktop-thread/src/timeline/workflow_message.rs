use super::{
    layout::USER_MESSAGE_WIDTH_FRACTION, markdown::CodeHighlightPolicy, row_view::RowPresentation,
};
use crate::{
    approvals::PendingRequestView,
    assets::PioneerIconName,
    buttons::{default_outline_button, workflow_reply_button},
    screen::TimelineView,
};
use gpui_kit::component::{
    StyledExt,
    button::*,
    h_flex,
    menu::{ContextMenuExt, PopupMenuItem},
    separator::Separator,
    theme::ActiveTheme,
    v_flex,
};
use gpui_kit::{prelude::*, *};
use pioneer_client::composer::state_machine::{ComposerDomainAction, ComposerReplyTarget};
use pioneer_client::timeline::presentation::TimelinePendingRequestRow;

fn compose(
    view: &mut TimelineView,
    target: ComposerReplyTarget,
    window: &mut Window,
    cx: &mut Context<TimelineView>,
) {
    if view.composer_edit_target().is_some() {
        view.cancel_composer_message_edit(window, cx);
    }
    view.composer_domain_intent(ComposerDomainAction::SetReplyTarget { target }, cx);
    view.focus_composer(cx);
    cx.notify();
}

impl RowPresentation {
    pub(super) fn render_workflow_message(
        &self,
        row: &TimelinePendingRequestRow,
        view: Option<&Entity<PendingRequestView>>,
        cx: &mut App,
    ) -> AnyElement {
        let data = row.request.workflow_form().expect("workflow message");
        let question = &data["questions"][0];
        let title = question["title"].as_str().unwrap_or_default();
        let prompt = question["question"].as_str().unwrap_or_default();
        let answer = &question["answer"];
        let is_answer = answer.is_object();
        let body = if is_answer {
            answer["text"].as_str().unwrap_or_default().to_owned()
        } else {
            [Some(prompt), question["description"].as_str()]
                .into_iter()
                .flatten()
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join("\n\n")
        };
        let open = !is_answer
            && data["closed"] != true
            && self
                .principal_id
                .as_ref()
                .is_some_and(|p| Some(p.as_str()) == data["owner"].as_str());
        let target = ComposerReplyTarget {
            turn_id: row.request.request_id.clone(),
            author_display_name: Some(title.to_owned()),
            preview: Some(
                body.lines()
                    .find(|line| !line.trim().is_empty())
                    .unwrap_or_default()
                    .chars()
                    .take(120)
                    .collect(),
            ),
            workflow_request_id: None,
            workflow_message_version: None,
            workflow_quote: None,
        };
        let pending = view.filter(|view| {
            open && view
                .read(cx)
                .matches_message(question["messageVersion"].as_u64())
        });
        let reply = pending
            .filter(|view| view.read(cx).can_answer_message())
            .map(|_| ComposerReplyTarget {
                workflow_request_id: Some(row.request.request_id.clone()),
                workflow_message_version: question["messageVersion"].as_u64(),
                ..target.clone()
            });
        let quick_replies = pending.filter(|view| view.read(cx).has_workflow_quick_replies());
        let heading = t!("timeline.workflow.from", title = title).to_string();
        let quote = (!body.is_empty()).then(|| ComposerReplyTarget {
            workflow_quote: Some(format!("{heading}\n{body}")),
            ..target
        });
        let heading = match question["updatedAtMs"]
            .as_i64()
            .and_then(chrono::DateTime::from_timestamp_millis)
        {
            Some(date) => {
                let time = date
                    .with_timezone(&chrono::Local)
                    .format("%H:%M")
                    .to_string();
                format!(
                    "{heading} · {}",
                    t!("timeline.workflow.updated", time = time)
                )
            }
            None => heading,
        };
        let menu_reply = reply.clone();
        let owner = self.actions.owner.clone();
        let copy = body.clone();
        let container = v_flex()
            .id(SharedString::from(row.key.clone()))
            .w_full()
            .min_w_0()
            .context_menu(move |menu, _, _| {
                let mut menu = menu;
                for (target, label) in [
                    (menu_reply.clone(), t!("approval.answer").to_string()),
                    (quote.clone(), t!("timeline.workflow.quote").to_string()),
                ] {
                    if let Some(target) = target {
                        let owner = owner.clone();
                        menu = menu.item(
                            PopupMenuItem::new(label)
                                .icon(PioneerIconName::Reply)
                                .on_click(move |_, window, cx| {
                                    let _ = owner.update(cx, |view, cx| {
                                        compose(view, target.clone(), window, cx)
                                    });
                                }),
                        );
                    }
                }
                if !copy.is_empty() {
                    let text = copy.clone();
                    menu = menu.item(
                        PopupMenuItem::new(t!("timeline.message.copy_action").to_string())
                            .icon(PioneerIconName::Copy)
                            .on_click(move |_, _, cx| {
                                cx.write_to_clipboard(ClipboardItem::new_string(text.clone()))
                            }),
                    );
                }
                menu
            });
        let markdown = self.render_markdown_auto(
            &row.key,
            &body,
            row.markdown.as_deref(),
            CodeHighlightPolicy::FinalMessage,
            cx,
        );
        let muted = cx.theme().muted_foreground;
        if is_answer {
            let mine = self
                .principal_id
                .as_ref()
                .is_some_and(|p| Some(p.as_str()) == data["owner"].as_str());
            return container
                .gap_2()
                .when(mine, |v| v.items_end())
                .when(!mine, |v| v.items_start())
                .child(
                    div()
                        .max_w_3_4()
                        .min_w_0()
                        .px_3()
                        .py_2()
                        .text_xs()
                        .text_color(muted)
                        .child(format!("{title} · {prompt}")),
                )
                .when_some(
                    answer["attachments"].as_array().filter(|a| !a.is_empty()),
                    |v, files| {
                        v.child(h_flex().flex_wrap().gap_2().children(
                            files.iter().enumerate().map(|(i, f)| {
                                let id = f["artifactId"].as_str().unwrap_or_default().to_owned();
                                default_outline_button(SharedString::from(format!(
                                    "{}-file-{i}",
                                    row.key
                                )))
                                .label(f["displayName"].as_str().unwrap_or_default().to_owned())
                                .on_click(self.actions.listener(move |v, _, _, cx| {
                                    v.open_thread_artifact_in_sidebar(id.clone(), cx)
                                }))
                            }),
                        ))
                    },
                )
                .when(!body.is_empty(), |v| {
                    v.child(
                        div()
                            .min_w_0()
                            .overflow_hidden()
                            .when(mine, |v| {
                                v.max_w(relative(USER_MESSAGE_WIDTH_FRACTION))
                                    .bg(cx.theme().muted)
                                    .rounded_2xl()
                                    .p_4()
                            })
                            .when(!mine, |v| v.w_full())
                            .child(markdown),
                    )
                })
                .into_any_element();
        }
        let message = v_flex()
            .w_full()
            .min_w_0()
            .gap_2()
            .child(div().text_xs().text_color(muted).child(heading))
            .child(markdown)
            .when(data["closed"] == true && data["answered"] != true, |v| {
                v.child(
                    div()
                        .text_xs()
                        .text_color(muted)
                        .child(t!("timeline.workflow.closed").to_string()),
                )
            });
        container
            .gap_4()
            .child(message)
            .when(quick_replies.is_some() || reply.is_some(), |v| {
                let buttons = h_flex()
                    .w_full()
                    .min_w_0()
                    .flex_wrap()
                    .gap_2()
                    .when_some(quick_replies, |row, view| row.child(view.clone()))
                    .when_some(reply, |row, target| {
                        row.child(
                            workflow_reply_button("workflow-message-answer")
                                .label(format!("{}…", t!("approval.answer")))
                                .on_click(self.actions.listener(move |view, _, window, cx| {
                                    compose(view, target.clone(), window, cx)
                                })),
                        )
                    });
                v.child(
                    v_flex()
                        .w_full()
                        .gap_2()
                        .child(Separator::horizontal().h_px())
                        .child(buttons),
                )
            })
            .into_any_element()
    }
}
