use super::super::TimelineRowTopSpacing;
use super::super::layout::{
    TIMELINE_GROUP_MESSAGE_GAP, TIMELINE_ITEM_BOTTOM_SPACING, TIMELINE_MESSAGE_END_BOTTOM_SPACING,
    is_standalone_media,
};
use super::super::markdown::CodeHighlightPolicy;
use crate::assets::PioneerIconName;
use crate::timeline::row_view::RowPresentation;
use chrono::Local;
use chrono::TimeZone;
use gpui_kit::component::Icon;
use gpui_kit::component::IconName;
use gpui_kit::component::clipboard::Clipboard;
use gpui_kit::component::collapsible::Collapsible;
use gpui_kit::component::h_flex;
use gpui_kit::component::menu::ContextMenuExt;
use gpui_kit::component::menu::PopupMenuItem;
use gpui_kit::component::theme::ActiveTheme;
use gpui_kit::component::v_flex;
use gpui_kit::prelude::*;
use gpui_kit::*;
use pioneer_client::conversation::reducer::ItemView;
use pioneer_client::conversation::reducer::TimelineEntry;
use std::hash::Hash;
use std::hash::Hasher;

impl RowPresentation {
    pub(super) fn render_item_agent_message(
        &self,
        entry: &TimelineEntry,
        item_view: &ItemView,
        content: &pioneer_client::timeline::item_presentation::TimelineItemPresentation,
        top_spacing: TimelineRowTopSpacing,
        is_last_row: bool,
        content_width: Pixels,
        expanded: bool,
        cx: &mut App,
    ) -> AnyElement {
        use pioneer_client::timeline::item_presentation::TimelineAttachmentKind;
        let media_count = content
            .attachments
            .iter()
            .filter(|part| {
                matches!(
                    part.kind,
                    TimelineAttachmentKind::Image
                        | TimelineAttachmentKind::Video
                        | TimelineAttachmentKind::Audio
                )
            })
            .count();
        let media = v_flex()
            .w_full()
            .gap_2()
            .children(self.generated_media.iter().map(|media| {
                if media.read(cx).is_audio() {
                    self.audio_frame()
                        .bg(cx.theme().muted)
                        .child(media.clone())
                        .into_any_element()
                } else if media.read(cx).is_video() {
                    self.media_placeholder_frame()
                        .debug_selector(|| "timeline-video-placeholder".into())
                        .bg(cx.theme().muted)
                        .child(media.clone())
                        .into_any_element()
                } else {
                    media.clone().into_any_element()
                }
            }))
            .when(media_count > self.generated_media.len(), |this| {
                this.child(if self.media_access_pending {
                    t!("artifacts.loading").to_string()
                } else {
                    t!("artifacts.action.error.revoked").to_string()
                })
            });
        if is_standalone_media(content) {
            return self.render_item_row(
                top_spacing,
                is_last_row,
                content_width,
                media.into_any_element(),
            );
        }
        let text = Self::timeline_entry_text(item_view);
        let (text, action) = if !content.task_timeline
            && item_view.status
                == pioneer_client::conversation::reducer::TimelineEntryStatus::Completed
        {
            pioneer_client::apps::split_message_action(text)
        } else {
            (text, None)
        };
        let markdown = content.markdown_presentation.as_ref();
        let open = action
            .filter(|(workspace, _)| self.workspace_id.as_deref() == Some(*workspace))
            .map(|(workspace, app)| {
                let workspace = workspace.to_owned();
                let app = app.to_owned();
                let button = crate::buttons::message_action_button(SharedString::from(format!(
                    "open-app-{}",
                    item_view.id
                )))
                .label(t!("apps.open_view").to_string())
                .on_click(self.actions.listener(move |view, _, _, cx| {
                    if view.thread_workspace_id(&view.thread_id).as_ref() == Some(&workspace) {
                        cx.emit(crate::screen::ThreadScreenEvent::OpenApp {
                            workspace_id: workspace.clone(),
                            app_id: app.clone(),
                        });
                    }
                }));
                super::super::message_actions::footer(
                    super::super::message_actions::row().child(button),
                )
            });

        let timestamp_text = item_view
            .started_at_unix_ms
            .or(item_view.updated_at_unix_ms)
            .or(item_view.completed_at_unix_ms)
            .and_then(|ts| Local.timestamp_millis_opt(ts).single())
            .map(|dt| dt.format("%d.%m.%Y %H:%M").to_string())
            .unwrap_or_default();

        let copy_text = text.to_owned();
        let code_highlight_policy = CodeHighlightPolicy::for_timeline_status(item_view.status);

        let body = v_flex()
            .w_full()
            .gap(TIMELINE_ITEM_BOTTOM_SPACING + TIMELINE_GROUP_MESSAGE_GAP)
            .children(self.html_body());
        let has_text = markdown.map_or_else(
            || !text.trim().is_empty(),
            |document| !document.nodes.is_empty(),
        );
        let text_body = has_text.then(|| {
            self.render_markdown_auto(
                item_view.id.as_str(),
                text,
                markdown,
                code_highlight_policy,
                cx,
            )
        });

        if content.task_timeline {
            let body_element = body.children(text_body).into_any_element();
            let open = expanded;
            let entry_id = entry.id.clone();

            let mut toggle_id_hasher = std::collections::hash_map::DefaultHasher::new();
            entry.id.hash(&mut toggle_id_hasher);
            let toggle_id = toggle_id_hasher.finish();

            let content = Collapsible::new()
                .gap_2()
                .open(open)
                .child(
                    div()
                        .id(("subagent-answer-toggle", toggle_id))
                        .w_full()
                        .flex()
                        .items_center()
                        .opacity(0.68)
                        .hover(|this| this.opacity(0.88))
                        .child(
                            h_flex()
                                .w_full()
                                .items_center()
                                .justify_between()
                                .gap_3()
                                .text_sm()
                                .child(
                                    h_flex()
                                        .flex_1()
                                        .min_w_0()
                                        .items_center()
                                        .gap_2()
                                        .child(
                                            Icon::new(PioneerIconName::MessageCircle)
                                                .size_4()
                                                .opacity(0.8),
                                        )
                                        .child(
                                            div()
                                                .min_w_0()
                                                .overflow_hidden()
                                                .text_ellipsis()
                                                .child(
                                                    t!("timeline.agent_message.subagent_completed")
                                                        .to_string(),
                                                ),
                                        ),
                                )
                                .child(
                                    h_flex()
                                        .flex_none()
                                        .items_center()
                                        .gap_2()
                                        .child(
                                            Clipboard::new(SharedString::from(format!(
                                                "copy-subagent-message:{}:{}",
                                                self.thread_id, entry.id
                                            )))
                                            .value(copy_text.clone()),
                                        )
                                        .child(
                                            Icon::new(if open {
                                                IconName::ChevronUp
                                            } else {
                                                IconName::ChevronDown
                                            })
                                            .size_4(),
                                        ),
                                ),
                        )
                        .on_click({
                            let entry_id = entry_id.clone();
                            self.actions.listener(move |this, _, window, cx| {
                                this.toggle_timeline_item_expanded(entry_id.as_str(), window, cx);
                            })
                        }),
                )
                .content(body_element)
                .into_any_element();

            return self.render_item_row(top_spacing, is_last_row, content_width, content);
        }

        let mut row = div().flex().w_full().justify_center();

        row = row.pt(top_spacing.pixels());

        if is_last_row {
            row = row.pb(TIMELINE_MESSAGE_END_BOTTOM_SPACING);
        }

        row.child(
            v_flex()
                .w(content_width)
                .px_6()
                .group(format!("agent-message-{}", item_view.id))
                .context_menu(move |menu, _, _| {
                    let copy_text = copy_text.clone();
                    let timestamp_text = timestamp_text.clone();
                    let mut menu = menu.item(
                        PopupMenuItem::new(t!("timeline.message.copy_action").to_string())
                            .icon(PioneerIconName::Copy)
                            .disabled(copy_text.trim().is_empty())
                            .on_click(move |_, _, cx| {
                                cx.write_to_clipboard(ClipboardItem::new_string(copy_text.clone()));
                            }),
                    );
                    if !timestamp_text.is_empty() {
                        let label = SharedString::from(timestamp_text.clone());
                        menu = menu.separator().item(
                            PopupMenuItem::element(move |_, _| {
                                div().text_xs().child(label.clone())
                            })
                            .icon(PioneerIconName::Clock),
                        );
                    }
                    menu
                })
                .child(
                    body.overflow_hidden()
                        .when(media_count > 0, |this| this.child(media))
                        .children(text_body),
                )
                .gap_4()
                .children(open),
        )
        .into_any_element()
    }
}
