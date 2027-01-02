mod agent_message;
mod command_execution;
mod download;
mod dynamic_tool_call;
mod file_change;
mod reasoning;
mod system_event;
mod user_message;
mod web_fetch;
mod web_search;
mod workflow;

use super::TimelineRowTopSpacing;
use super::layout::TIMELINE_CONTENT_HORIZONTAL_PADDING;
use super::layout::TIMELINE_END_BOTTOM_SPACING;
use super::layout::TIMELINE_ITEM_BOTTOM_SPACING;
use crate::assets::PioneerIconName;
use crate::timeline::row_view::RowPresentation;
use gpui_kit::component::Icon;
use gpui_kit::component::IconName;
use gpui_kit::component::StyledExt;
use gpui_kit::component::h_flex;
use gpui_kit::component::separator::Separator;
use gpui_kit::component::theme::ActiveTheme;
use gpui_kit::component::v_flex;
use gpui_kit::prelude::*;
use gpui_kit::*;
use pioneer_client::conversation::reducer::ItemView;
use pioneer_client::conversation::reducer::TimelineEntry;
use pioneer_client::security::ClientSecurityEnforcementStatus;
use pioneer_client::security::ClientSecurityFilesystemAccess;
use pioneer_client::security::ClientTurnSecuritySummary;
use pioneer_client::security::security_diagnostic_rows;
use pioneer_client::security::security_summary_label;
use pioneer_client::timeline::labels as timeline_labels;
use pioneer_client::timeline::types::TaskAttachmentMode;
use pioneer_client::timeline::types::TaskStatus;
use pioneer_client::timeline::types::TurnItem;
use std::hash::Hash;
use std::hash::Hasher;

pub(super) fn format_elapsed_ms(elapsed_ms: u64) -> String {
    let total_seconds = elapsed_ms / 1_000;
    let hours = total_seconds / 3_600;
    let minutes = (total_seconds % 3_600) / 60;
    let seconds = total_seconds % 60;

    if hours > 0 {
        t!(
            "timeline.elapsed.hours_minutes",
            hours = hours,
            minutes = format!("{minutes:02}")
        )
        .to_string()
    } else if minutes > 0 {
        t!(
            "timeline.elapsed.minutes_seconds",
            minutes = minutes,
            seconds = format!("{seconds:02}")
        )
        .to_string()
    } else {
        t!("timeline.elapsed.seconds", seconds = seconds).to_string()
    }
}

pub(super) fn host_from_url(url: &str) -> Option<String> {
    timeline_labels::host_from_url(url)
}

fn task_status_label(status: TaskStatus) -> String {
    match status {
        TaskStatus::Draft => t!("timeline.task.status.draft").to_string(),
        TaskStatus::Scheduled => t!("timeline.task.status.scheduled").to_string(),
        TaskStatus::Queued => t!("timeline.task.status.queued").to_string(),
        TaskStatus::Running => t!("timeline.task.status.running").to_string(),
        TaskStatus::Waiting => t!("timeline.task.status.waiting").to_string(),
        TaskStatus::WaitingReview => t!("timeline.task.status.waiting_review").to_string(),
        TaskStatus::Completed => t!("timeline.task.status.completed").to_string(),
        TaskStatus::Blocked => t!("timeline.task.status.blocked").to_string(),
        TaskStatus::Failed => t!("timeline.task.status.failed").to_string(),
        TaskStatus::Cancelled => t!("timeline.task.status.cancelled").to_string(),
    }
}

impl RowPresentation {
    fn finished_work_disclosure(&self, open: bool) -> AnyElement {
        let unsuccessful = self
            .snapshot
            .content()
            .and_then(|content| content.final_status)
            .is_some_and(|status| !status.successful);
        h_flex()
            .flex_none()
            .items_center()
            .gap_2()
            .when(unsuccessful, |this| {
                this.child(Icon::new(IconName::TriangleAlert).size_3p5())
            })
            .child(self.work_disclosure(open))
            .into_any_element()
    }

    fn work_disclosure(&self, open: bool) -> AnyElement {
        if let Some(spinner) = &self.detail_spinner {
            return spinner.clone().into_any_element();
        }
        Icon::new(if open {
            IconName::ChevronUp
        } else {
            IconName::ChevronDown
        })
        .size_4()
        .into_any_element()
    }

    pub(super) fn turn_security_icon(summary: &ClientTurnSecuritySummary) -> PioneerIconName {
        match summary.enforcement {
            ClientSecurityEnforcementStatus::Unavailable => PioneerIconName::ShieldX,
            ClientSecurityEnforcementStatus::Degraded => PioneerIconName::ShieldAlert,
            ClientSecurityEnforcementStatus::Active => match summary.filesystem_access {
                ClientSecurityFilesystemAccess::Unrestricted => PioneerIconName::ShieldCheck,
                ClientSecurityFilesystemAccess::ReadOnly => PioneerIconName::ShieldX,
                ClientSecurityFilesystemAccess::WorkspaceWrite => PioneerIconName::ShieldAlert,
            },
        }
    }

    pub(super) fn render_turn_security_badge(
        &self,
        summary: &ClientTurnSecuritySummary,
        _: &mut App,
    ) -> AnyElement {
        h_flex()
            .items_center()
            .gap_1()
            .text_xs()
            .opacity(0.72)
            .child(Icon::new(Self::turn_security_icon(summary)).size_3())
            .child(
                div()
                    .min_w_0()
                    .overflow_hidden()
                    .text_ellipsis()
                    .child(security_summary_label(summary)),
            )
            .into_any_element()
    }

    pub(super) fn render_turn_security_summary(
        &self,
        summary: &ClientTurnSecuritySummary,
        cx: &mut App,
    ) -> AnyElement {
        let diagnostic_rows = security_diagnostic_rows(summary);

        v_flex()
            .gap_1()
            .child(self.render_turn_security_badge(summary, cx))
            .children(diagnostic_rows.into_iter().take(2).map(|row| {
                h_flex()
                    .items_start()
                    .gap_1()
                    .text_xs()
                    .opacity(0.62)
                    .child(div().font_medium().child(row.label))
                    .child(div().child(row.message))
                    .into_any_element()
            }))
            .into_any_element()
    }

    pub(super) fn timeline_favicon_url(
        &self,
        primary: Option<String>,
        page_url: &str,
    ) -> Option<String> {
        timeline_labels::timeline_favicon_url(primary, page_url)
    }

    pub(super) fn timeline_favicon_icon(
        &self,
        favicon_url: Option<String>,
        size: Pixels,
        cx: &mut App,
    ) -> AnyElement {
        favicon_url
            .map(|url| {
                div()
                    .size(size)
                    .overflow_hidden()
                    .rounded_sm()
                    .bg(cx.theme().muted.opacity(0.5))
                    .child(img(url).w_full().h_full().with_fallback(move || {
                        Icon::new(IconName::Globe)
                            .size(size)
                            .opacity(0.75)
                            .into_any_element()
                    }))
                    .into_any_element()
            })
            .unwrap_or_else(|| {
                Icon::new(IconName::Globe)
                    .size(size)
                    .opacity(0.75)
                    .into_any_element()
            })
    }

    pub(super) fn timeline_host_with_favicon(
        &self,
        host_label: &str,
        favicon_url: Option<String>,
        cx: &mut App,
    ) -> AnyElement {
        h_flex()
            .w_full()
            .items_center()
            .gap_2()
            .child(self.timeline_favicon_icon(favicon_url, px(16.0), cx))
            .child(
                div()
                    .text_sm()
                    .opacity(0.9)
                    .line_height(relative(1.45))
                    .child(Self::truncate_for_card(host_label, 160)),
            )
            .into_any_element()
    }

    pub(super) fn render_turn_item_entry(
        &self,
        entry: &TimelineEntry,
        item_view: &ItemView,
        content: &pioneer_client::timeline::item_presentation::TimelineItemPresentation,
        item: &TurnItem,
        top_spacing: TimelineRowTopSpacing,
        is_last_row: bool,
        content_width: Pixels,
        expanded: bool,
        terminal: Option<Entity<terminal::TerminalView>>,
        cx: &mut App,
    ) -> AnyElement {
        match item {
            TurnItem::UserMessage { .. } => self.render_item_user_message(
                entry,
                item_view,
                content,
                item,
                None,
                None,
                top_spacing,
                is_last_row,
                content_width,
                cx,
            ),
            TurnItem::AgentMessage { .. } => self.render_item_agent_message(
                entry,
                item_view,
                content,
                top_spacing,
                is_last_row,
                content_width,
                expanded,
                cx,
            ),
            TurnItem::Reasoning { .. } => self.render_item_reasoning(
                entry,
                item_view,
                content,
                item,
                top_spacing,
                is_last_row,
                content_width,
                expanded,
                cx,
            ),
            TurnItem::SystemEvent {
                code: Some(code),
                details: Some(details),
                ..
            } if item_view.work_detail().is_none()
                && matches!(code.as_str(), "workflow_run" | "workflow_created") =>
            {
                let card = self.render_workflow_card(entry, details, cx);
                self.render_item_row(top_spacing, is_last_row, content_width, card)
            }
            TurnItem::SystemEvent { .. } => self.render_item_system_event(
                entry,
                item_view,
                item,
                top_spacing,
                is_last_row,
                content_width,
                cx,
            ),
            TurnItem::Task { item: task_item } => self.render_item_task(
                item_view,
                task_item,
                top_spacing,
                is_last_row,
                content_width,
                cx,
            ),
            TurnItem::CommandExecution { .. } => self.render_item_command_execution(
                entry,
                item_view,
                item,
                top_spacing,
                is_last_row,
                content_width,
                expanded,
                terminal,
            ),
            TurnItem::FileChange { .. } => self.render_item_file_change(
                entry,
                item_view,
                item,
                top_spacing,
                is_last_row,
                content_width,
                expanded,
                cx,
            ),
            TurnItem::WebSearch { .. } => self.render_item_web_search(
                entry,
                item_view,
                item,
                top_spacing,
                is_last_row,
                content_width,
                expanded,
                cx,
            ),
            TurnItem::WebFetch { .. } => self.render_item_web_fetch(
                entry,
                item_view,
                item,
                top_spacing,
                is_last_row,
                content_width,
                expanded,
                cx,
            ),
            TurnItem::Download { .. } => self.render_item_download(
                entry,
                item_view,
                item,
                top_spacing,
                is_last_row,
                content_width,
                expanded,
                cx,
            ),
            TurnItem::DynamicToolCall { .. } => self.render_item_dynamic_tool_call(
                entry,
                item_view,
                item,
                top_spacing,
                is_last_row,
                content_width,
                expanded,
                cx,
            ),
        }
    }

    fn render_item_task(
        &self,
        item_view: &ItemView,
        task_item: &pioneer_client::timeline::types::TaskTurnItem,
        top_spacing: TimelineRowTopSpacing,
        is_last_row: bool,
        content_width: Pixels,
        cx: &mut App,
    ) -> AnyElement {
        let status = task_status_label(task_item.status);
        let is_running = task_item.status == TaskStatus::Running;
        let uses_card_shell =
            task_uses_stable_card_shell(task_item.attachment, task_item.child_thread_id.as_deref());
        let detail = task_item
            .error_preview
            .as_ref()
            .or(task_item.progress_preview.as_ref())
            .cloned();
        let running_activity = is_running.then(|| {
            self.render_running_activity_content(
                format!("task:{}", task_item.id),
                task_item
                    .started_at
                    .map(|started_at| started_at.saturating_mul(1_000))
                    .or(item_view.started_at_unix_ms)
                    .or(Some(task_item.created_at.saturating_mul(1_000))),
                Some(pioneer_client::timeline::types::TurnWorkState::Running),
                None,
                true,
                cx,
            )
        });
        let child_thread_id = task_item.child_thread_id.clone();
        let title = task_item.linked.as_ref().map_or_else(
            || task_item.title.clone(),
            |link| format!("{} · {}", task_item.title, link.gateway_name),
        );
        let mut row_id_hasher = std::collections::hash_map::DefaultHasher::new();
        task_item.id.hash(&mut row_id_hasher);
        let row_id = row_id_hasher.finish();

        let content =
            h_flex().w_full().child(
                v_flex()
                    .flex_1()
                    .min_w_0()
                    .gap_2()
                    .child(
                        h_flex()
                            .justify_between()
                            .items_center()
                            .child(
                                div()
                                    .text_sm()
                                    .overflow_hidden()
                                    .text_ellipsis()
                                    .child(title.clone()),
                            )
                            .when(uses_card_shell, |this| {
                                this.child(Icon::new(IconName::ChevronRight).size_4().opacity(0.6))
                            }),
                    )
                    .child(Separator::horizontal())
                    .child(
                        div()
                            .when(!is_running, |this| {
                                this.child(
                                    v_flex()
                                        .py_2()
                                        .child(div().text_sm().font_semibold().child(status))
                                        .when_some(detail, |this, detail| {
                                            this.child(div().text_xs().opacity(0.6).child(
                                                Self::truncate_for_card(detail.as_str(), 160),
                                            ))
                                        }),
                                )
                            })
                            .when_some(running_activity, |this, running_activity| {
                                this.child(div().py_2().child(running_activity))
                            }),
                    ),
            );

        let content = if uses_card_shell {
            let card = content
                .id(("task-anchor-card", row_id))
                .rounded_2xl()
                .px_4()
                .py_2p5()
                .border_1()
                .border_color(cx.theme().border);
            if let Some(child_thread_id) = child_thread_id {
                card.hover(|this| this.bg(cx.theme().muted.opacity(0.6)))
                    .on_click(self.actions.listener(move |view, _, window, cx| {
                        view.open_task_child_thread(
                            child_thread_id.clone(),
                            title.clone(),
                            window,
                            cx,
                        );
                    }))
                    .into_any_element()
            } else {
                card.into_any_element()
            }
        } else {
            content.into_any_element()
        };

        self.render_item_row(top_spacing, is_last_row, content_width, content)
    }

    pub(super) fn render_item_row(
        &self,
        top_spacing: TimelineRowTopSpacing,
        is_last_row: bool,
        content_width: Pixels,
        content: AnyElement,
    ) -> AnyElement {
        let mut row = div().flex().w_full().justify_center();

        row = row.pt(top_spacing.pixels());

        if is_last_row {
            row = row.pb(TIMELINE_END_BOTTOM_SPACING);
        } else {
            row = row.pb(TIMELINE_ITEM_BOTTOM_SPACING);
        }

        row.child(
            v_flex()
                .w(content_width)
                .px(TIMELINE_CONTENT_HORIZONTAL_PADDING)
                .child(content),
        )
        .into_any_element()
    }

    pub(super) fn truncate_for_card(text: &str, max_chars: usize) -> String {
        let mut chars = text.char_indices();

        for _ in 0..max_chars {
            if chars.next().is_none() {
                return text.to_owned();
            }
        }

        let Some((boundary, _)) = chars.next() else {
            return text.to_owned();
        };

        let mut result = String::with_capacity(boundary.saturating_add(16));
        result.push_str(&text[..boundary]);
        result.push('\n');
        result.push_str(&t!("timeline.common.truncated").to_string());
        result
    }
}

fn task_uses_stable_card_shell(
    attachment: TaskAttachmentMode,
    child_thread_id: Option<&str>,
) -> bool {
    attachment == TaskAttachmentMode::Detached || child_thread_id.is_some()
}

#[cfg(test)]
mod tests {
    use super::task_uses_stable_card_shell;
    use pioneer_client::timeline::types::TaskAttachmentMode;

    #[test]
    fn detached_task_card_shell_does_not_depend_on_child_binding() {
        assert!(task_uses_stable_card_shell(
            TaskAttachmentMode::Detached,
            None
        ));
        assert!(task_uses_stable_card_shell(
            TaskAttachmentMode::Detached,
            Some("child")
        ));
        assert!(!task_uses_stable_card_shell(
            TaskAttachmentMode::Attached,
            None
        ));
    }
}

impl crate::screen::TimelineView {
    pub(super) fn toggle_timeline_item_expanded(
        &mut self,
        entry_id: &str,
        window: &mut gpui_kit::Window,
        cx: &mut Context<Self>,
    ) {
        crate::timeline::controller::DesktopTimelineController::dispatch(
            self,
            &crate::timeline::controller::TimelineAction::Expand {
                entry_id: entry_id.to_owned(),
            },
            window,
            cx,
        );
    }
}

impl crate::screen::TimelineView {
    pub(super) fn truncate_for_card(text: &str, max_chars: usize) -> String {
        let mut chars = text.char_indices();

        for _ in 0..max_chars {
            if chars.next().is_none() {
                return text.to_owned();
            }
        }

        let Some((boundary, _)) = chars.next() else {
            return text.to_owned();
        };

        let mut result = String::with_capacity(boundary.saturating_add(16));
        result.push_str(&text[..boundary]);
        result.push('\n');
        result.push_str(&t!("timeline.common.truncated").to_string());
        result
    }
}
