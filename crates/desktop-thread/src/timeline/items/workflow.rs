use crate::timeline::row_view::RowPresentation;
use gpui_kit::component::separator::Separator;
use gpui_kit::component::{ActiveTheme, Icon, IconName, StyledExt, h_flex, v_flex};
use gpui_kit::prelude::*;
use gpui_kit::*;
use pioneer_client::conversation::reducer::TimelineEntry;
use serde_json::Value;
use std::hash::{Hash, Hasher};

fn workflow_step(details: &Value) -> Option<(u64, u64)> {
    let status = details["status"].as_str()?;
    let total = details["total"].as_u64()?;
    let completed = details["completed"].as_u64()?;
    if total == 0 || status == "queued" {
        return None;
    }
    // The run summary counts finished steps, not the current one. A successful
    // early exit has no next step, even when the plan has more steps.
    let step = if status == "succeeded" {
        completed
    } else {
        completed.saturating_add(1)
    };
    (step > 0).then_some((step.min(total), total))
}

impl RowPresentation {
    pub(super) fn render_workflow_card(
        &self,
        entry: &TimelineEntry,
        details: &Value,
        cx: &mut App,
    ) -> AnyElement {
        let status = details["status"].as_str();
        let label = match status {
            Some("queued") => t!("timeline.task.status.queued"),
            Some("running") => t!("timeline.task.status.running"),
            Some("succeeded") => t!("timeline.task.status.completed"),
            Some("failed") => t!("timeline.task.status.failed"),
            Some("blocked") => t!("timeline.task.status.blocked"),
            Some("cancelled") => t!("timeline.task.status.cancelled"),
            Some("pausing") => t!("timeline.workflow.pausing"),
            Some("suspended") => t!("timeline.workflow.suspended"),
            Some("declined") => t!("timeline.workflow.declined"),
            Some("paused") => t!("timeline.workflow.paused"),
            Some("cancelling") => t!("timeline.workflow.cancelling"),
            Some("timed_out") => t!("timeline.workflow.timed_out"),
            Some("tripwire") => t!("timeline.workflow.tripwire"),
            _ if details["archived"] == true => t!("timeline.workflow.archived"),
            _ => t!("timeline.workflow.created"),
        };

        let target = details["workflowId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .zip(
                details["revision"]
                    .as_i64()
                    .filter(|revision| *revision > 0),
            );
        let running = status == Some("running");
        let muted = cx.theme().muted_foreground;
        let status_color = match status {
            Some("failed" | "timed_out") => cx.theme().danger,
            Some("blocked" | "tripwire") => cx.theme().warning,
            _ => cx.theme().foreground,
        };
        let header = h_flex()
            .w_full()
            .items_center()
            .gap_2()
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .child(details["title"].as_str().unwrap_or_default().to_owned()),
            )
            .when(target.is_some(), |header| {
                header.child(
                    Icon::new(IconName::ChevronRight)
                        .size_4()
                        .flex_none()
                        .text_color(muted),
                )
            });

        let summary = v_flex()
            .flex_1()
            .min_w_0()
            .gap_1()
            .child(
                div()
                    .font_semibold()
                    .text_color(status_color)
                    .truncate()
                    .child(label.to_string()),
            )
            .when_some(workflow_step(details), |summary, (step, total)| {
                summary.child(
                    div()
                        .text_xs()
                        .line_height(rems(1.))
                        .text_color(muted)
                        .truncate()
                        .child(
                            t!("timeline.workflow.step", step = step, total = total).to_string(),
                        ),
                )
            });
        let body = h_flex()
            .w_full()
            .items_center()
            .gap_2()
            .py_2()
            .when(running, |body| {
                body.child(
                    div()
                        .size_8()
                        .flex_none()
                        .children(self.running_turn_dino_view(entry.id.clone(), cx)),
                )
            })
            .child(summary)
            .when_some(self.inline_elapsed(), |body, elapsed| {
                body.child(div().flex_none().font_semibold().child(elapsed))
            });
        let card = v_flex()
            .w_full()
            .rounded_2xl()
            .border_1()
            .border_color(cx.theme().border)
            .px_4()
            .py_2p5()
            .gap_2()
            .text_sm()
            .line_height(rems(1.25))
            .text_color(cx.theme().foreground)
            .child(header)
            .child(Separator::horizontal().h_px())
            .child(body);
        let Some((workflow, revision)) = target else {
            return card.into_any_element();
        };
        let workflow = workflow.to_owned();
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        entry.id.hash(&mut hasher);
        card.id(("view-workflow", hasher.finish()))
            .cursor_pointer()
            .hover(|style| style.bg(cx.theme().muted.opacity(0.6)))
            .on_click(self.actions.listener(move |view, _, _, cx| {
                view.open_workflow(workflow.clone(), revision, cx);
            }))
            .into_any_element()
    }
}

#[cfg(test)]
mod tests {
    use super::workflow_step;
    use serde_json::json;

    #[test]
    fn progress_uses_the_same_one_based_step_while_running_and_paused() {
        for status in ["running", "paused"] {
            let card = json!({"status":status, "completed":2, "total":8});
            assert_eq!(workflow_step(&card), Some((3, 8)));
        }
    }

    #[test]
    fn progress_stops_at_the_last_step_or_early_exit() {
        let mut card = json!({"status":"running", "completed":8, "total":8});
        assert_eq!(workflow_step(&card), Some((8, 8)));
        card["status"] = json!("succeeded");
        card["completed"] = json!(3);
        assert_eq!(workflow_step(&card), Some((3, 8)));
    }

    #[test]
    fn progress_requires_a_started_run_and_a_known_total() {
        for card in [
            json!({"kind":"workflow"}),
            json!({"status":"queued", "completed":0, "total":8}),
            json!({"status":"running", "completed":0, "total":0}),
            json!({"status":"running", "completed":0}),
        ] {
            assert_eq!(workflow_step(&card), None);
        }
    }
}
