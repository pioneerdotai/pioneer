use super::layout::TIMELINE_AVATAR_SIZE;
use super::layout::TIMELINE_AVATAR_STICKY_BOTTOM;
use super::layout::TIMELINE_CONTENT_HORIZONTAL_PADDING;
use super::layout::TimelineAvatarSource;
use super::layout::TimelineLayoutIndex;
use super::running_indicator::RunningDinoView;
use crate::screen::TimelineView;
use gpui_kit::component::Sizable as _;
use gpui_kit::component::avatar::Avatar;
use gpui_kit::component::theme::ActiveTheme;
use gpui_kit::prelude::*;
use gpui_kit::*;
use pioneer_client::timeline::types::PIONEER_AGENT_AVATAR_REVISION;
use pioneer_desktop_foundation::{AvatarSurface, pioneer_avatar_slot};
use std::path::Path;
use std::path::PathBuf;
use std::rc::Rc;

#[derive(Clone)]
enum TimelineAvatarVisual {
    Absent,
    HistoricalUser {
        display_name: String,
        cached_path: Option<PathBuf>,
    },
    Agent {
        display_name: String,
        cached_path: Option<PathBuf>,
    },
    Pioneer(PathBuf),
    RunningAgent {
        dino: Option<Entity<RunningDinoView>>,
    },
}

impl TimelineView {
    pub(super) fn prepare_timeline_avatars(
        &mut self,
        layout: Rc<TimelineLayoutIndex>,
        cx: &mut Context<Self>,
    ) {
        let live = layout
            .grouping()
            .avatar_groups()
            .iter()
            .filter(|group| {
                matches!(
                    group.source,
                    TimelineAvatarSource::Agent {
                        shows_running_dino: true,
                        ..
                    }
                )
            })
            .map(|group| group.activity_id.clone())
            .collect();
        self.avatar_activities.borrow_mut().retain(&live);
        let dark = cx.theme().mode.is_dark();
        let avatar_demands = layout
            .grouping()
            .avatar_groups()
            .iter()
            .map(|group| match &group.source {
                TimelineAvatarSource::HistoricalUser {
                    author: Some(author),
                } => {
                    if let Some(execution_author) =
                        super::timeline_agent_execution_author(Some(author))
                    {
                        let revision =
                            timeline_agent_default_avatar_revision(execution_author, dark);
                        (None, revision.map(str::to_owned))
                    } else {
                        let author = self.current_timeline_author_presentation(Some(author));
                        (author.principal_id.zip(author.avatar_revision), None)
                    }
                }
                TimelineAvatarSource::Agent {
                    shows_running_dino: false,
                    author,
                } => {
                    let runtime_revision =
                        super::timeline_cli_runtime_execution_author(author.as_ref())
                            .and_then(|author| author.cli_avatar_revision(dark));
                    let agent_revision = super::timeline_agent_execution_author(author.as_ref())
                        .map_or(Some(PIONEER_AGENT_AVATAR_REVISION), |author| {
                            timeline_agent_default_avatar_revision(author, dark)
                        });
                    let revision = runtime_revision.or(agent_revision);
                    (None, revision.map(str::to_owned))
                }
                _ => (None, None),
            })
            .collect::<Vec<_>>();

        let state = &self.thread_timeline_view_state;
        let viewport_top = layout.viewport_origin(state.viewport_top, state.viewport.size.height);
        let viewport_bottom = viewport_top + self.thread_timeline_view_state.viewport.size.height;
        let groups = layout.grouping().avatar_groups();
        let first_group = groups.partition_point(|group| {
            layout
                .avatar_group_bounds(group)
                .is_some_and(|(_, bottom)| bottom <= viewport_top)
        });
        let mut visible_members = Vec::new();
        let mut visible_agents = Vec::new();
        for (group, (member, agent)) in groups.iter().zip(&avatar_demands).skip(first_group) {
            let Some((top, _)) = layout.avatar_group_bounds(group) else {
                continue;
            };
            if top >= viewport_bottom {
                break;
            }
            if let Some(member) = member {
                visible_members.push(member.clone());
            }
            if let Some(agent) = agent {
                visible_agents.push(agent.clone());
            }
        }
        if visible_agents
            .iter()
            .any(|revision| revision == PIONEER_AGENT_AVATAR_REVISION)
        {
            let scope = self
                .client
                .thread_coordinator_snapshot(&self.thread_id)
                .filter(|c| c.root_thread_id.is_some() || c.is_pioneer_thread());
            self.member_avatar_state.observe_pioneer_avatar(
                scope.as_ref().map(|c| c.workspace_id.as_str()),
                scope.as_ref().and_then(|c| c.root_thread_id.as_deref()),
            );
            if let Some(revision) = self
                .member_avatar_state
                .pioneer_revision(cx.reduce_motion())
            {
                for agent in &mut visible_agents {
                    if agent == PIONEER_AGENT_AVATAR_REVISION {
                        agent.clone_from(&revision);
                    }
                }
            }
        }
        self.sync_timeline_avatar_demand(visible_members, visible_agents, cx);
        for group in groups.iter().skip(first_group) {
            if layout
                .avatar_group_bounds(group)
                .is_some_and(|(top, _)| top >= viewport_bottom)
            {
                break;
            }
            if matches!(
                group.source,
                TimelineAvatarSource::Agent {
                    shows_running_dino: true,
                    ..
                }
            ) {
                self.prepare_running_dino(group.activity_id.clone(), cx);
            }
        }
    }
    pub(super) fn render_timeline_avatar_rail(
        &mut self,
        layout: Rc<TimelineLayoutIndex>,
        content_width: Pixels,
        _rendered_list_width: Pixels,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let dark = cx.theme().mode.is_dark();
        let pioneer = self
            .member_avatar_state
            .pioneer_revision(cx.reduce_motion());
        let pioneer_frame = self.member_avatar_state.pioneer_frame();
        let visuals = Rc::new(
            layout
                .grouping()
                .avatar_groups()
                .iter()
                .map(|group| match &group.source {
                    TimelineAvatarSource::HistoricalUser { author } => {
                        if let Some(author) =
                            super::timeline_agent_execution_author(author.as_ref())
                        {
                            return self.timeline_agent_avatar_visual(
                                Some(author),
                                dark,
                                pioneer.as_deref(),
                            );
                        }
                        let (display_name, cached_path) =
                            self.timeline_author_avatar_parts(author.as_ref());
                        TimelineAvatarVisual::HistoricalUser {
                            display_name,
                            cached_path,
                        }
                    }
                    TimelineAvatarSource::Agent {
                        shows_running_dino: true,
                        ..
                    } => TimelineAvatarVisual::RunningAgent {
                        dino: self.running_turn_dino_view(group.activity_id.clone(), cx),
                    },
                    TimelineAvatarSource::Agent { author, .. } => {
                        let presented = super::timeline_cli_runtime_execution_author(
                            author.as_ref(),
                        )
                        .or_else(|| super::timeline_agent_execution_author(author.as_ref()));
                        self.timeline_agent_avatar_visual(presented, dark, pioneer.as_deref())
                    }
                })
                .collect::<Vec<_>>(),
        );

        let scroller = self.thread_timeline_view_state.scroller.clone();
        canvas(
            move |bounds, window, cx| {
                // Rows are centered by GPUI against the current list bounds. Resolve the
                // avatar rail from those same bounds in prepaint so sidebar/window resizing
                // cannot leave the rail one layout frame behind the message content.
                let content_left = px(((bounds.size.width - content_width).as_f32() / 2.).max(0.))
                    + TIMELINE_CONTENT_HORIZONTAL_PADDING;
                let viewport_top = layout
                    .viewport_origin(scroller.read(cx).logical_scroll_top(), bounds.size.height);
                let viewport_bottom = viewport_top + bounds.size.height;
                let groups = layout.grouping().avatar_groups();
                let first_group = groups.partition_point(|group| {
                    layout
                        .avatar_group_bounds(group)
                        .is_some_and(|(_, bottom)| bottom <= viewport_top)
                });
                let mut avatars = Vec::new();
                for (group, visual) in groups.iter().zip(visuals.iter()).skip(first_group) {
                    let Some((natural_top, group_bottom)) = layout.avatar_group_bounds(group)
                    else {
                        continue;
                    };
                    if natural_top >= viewport_bottom {
                        break;
                    }

                    let group_top = natural_top - viewport_top;
                    let natural_bottom_top = group_bottom - viewport_top - TIMELINE_AVATAR_SIZE;
                    let sticky_bottom_top =
                        bounds.size.height - TIMELINE_AVATAR_STICKY_BOTTOM - TIMELINE_AVATAR_SIZE;
                    let avatar_top = natural_bottom_top.min(sticky_bottom_top).max(group_top);
                    if avatar_top >= bounds.size.height || avatar_top <= -TIMELINE_AVATAR_SIZE {
                        continue;
                    }

                    let mut avatar =
                        render_timeline_avatar(visual, &group.activity_id, pioneer_frame);
                    avatar.prepaint_as_root(
                        bounds.origin + point(content_left, avatar_top),
                        size(
                            AvailableSpace::Definite(TIMELINE_AVATAR_SIZE),
                            AvailableSpace::Definite(TIMELINE_AVATAR_SIZE),
                        ),
                        window,
                        cx,
                    );
                    avatars.push(avatar);
                }

                avatars
            },
            |bounds, mut avatars, window, cx| {
                window.with_content_mask(Some(ContentMask { bounds }), |window| {
                    for avatar in &mut avatars {
                        avatar.paint(window, cx);
                    }
                });
            },
        )
        .absolute()
        .top_0()
        .right_0()
        .bottom_0()
        .left_0()
        .into_any_element()
    }

    fn timeline_author_avatar_parts(
        &self,
        author: Option<&pioneer_client::timeline::types::TurnAuthorSnapshot>,
    ) -> (String, Option<PathBuf>) {
        let author = self.current_timeline_author_presentation(author);
        let cached_path = author.principal_id.as_ref().and_then(|principal_id| {
            let revision = author.avatar_revision.as_deref()?;
            self.member_avatar_state
                .presentation_for_revision(principal_id, revision)
                .and_then(|avatar| avatar.cached_image_path.clone())
        });
        (author.display_name, cached_path)
    }

    fn timeline_agent_avatar_visual(
        &self,
        author: Option<&pioneer_client::timeline::types::TurnAuthorSnapshot>,
        dark: bool,
        pioneer: Option<&str>,
    ) -> TimelineAvatarVisual {
        let (display_name, revision) =
            if let Some(runtime) = super::timeline_cli_runtime_execution_author(author) {
                (
                    runtime.display_name.trim().to_owned(),
                    runtime.cli_avatar_revision(dark),
                )
            } else if let Some(author) =
                author.filter(|a| super::timeline_agent_presentation(Some(a)).is_some())
            {
                let name = author.display_name.trim();
                if name.is_empty() {
                    return TimelineAvatarVisual::Absent;
                }
                (
                    name.to_owned(),
                    timeline_agent_default_avatar_revision(author, dark),
                )
            } else {
                (
                    t!("chat.composer.mode.agent_label").to_string(),
                    Some(PIONEER_AGENT_AVATAR_REVISION),
                )
            };
        if revision == Some(PIONEER_AGENT_AVATAR_REVISION)
            && let Some(revision) = pioneer
            && let Some(path) = self.member_avatar_state.agent_cached_image_path(revision)
        {
            return TimelineAvatarVisual::Pioneer(path.to_owned());
        }
        TimelineAvatarVisual::Agent {
            display_name,
            cached_path: revision
                .and_then(|id| self.member_avatar_state.agent_cached_image_path(id))
                .map(Path::to_path_buf),
        }
    }
}

fn timeline_agent_default_avatar_revision(
    author: &pioneer_client::timeline::types::TurnAuthorSnapshot,
    dark: bool,
) -> Option<&'static str> {
    let agent = super::timeline_agent_presentation(Some(author))?;
    match agent.identity_source_kind {
        pioneer_client::timeline::types::AgentIdentitySourceKind::NativeAgent => {
            Some(PIONEER_AGENT_AVATAR_REVISION)
        }
        pioneer_client::timeline::types::AgentIdentitySourceKind::CliRuntimeInstance => {
            author.cli_avatar_revision(dark)
        }
        pioneer_client::timeline::types::AgentIdentitySourceKind::Ephemeral => None,
    }
}

fn render_timeline_avatar(
    visual: &TimelineAvatarVisual,
    activity_id: &str,
    pioneer_frame: Option<pioneer_client::avatars::PioneerAvatarFrame>,
) -> AnyElement {
    match visual {
        // GPUI keeps animated WebP playback state under the stable group id.
        TimelineAvatarVisual::Pioneer(path) => pioneer_avatar_slot(
            img(path.clone()).id(SharedString::from(activity_id.to_owned())),
            pioneer_frame,
        )
        .size(TIMELINE_AVATAR_SIZE)
        .into_any_element(),
        TimelineAvatarVisual::Absent => div()
            .w(TIMELINE_AVATAR_SIZE)
            .h(TIMELINE_AVATAR_SIZE)
            .into_any_element(),
        TimelineAvatarVisual::HistoricalUser {
            display_name,
            cached_path: Some(path),
        } => AvatarSurface::new(
            Avatar::new()
                .name(display_name.clone())
                .with_size(TIMELINE_AVATAR_SIZE),
        )
        .source(path.clone())
        .into_any_element(),
        // GPUI Component gives custom-size initials a half-size layout box. Use the
        // unconstrained Medium initials layout, then override only the outer box back
        // to the established 32 px timeline size.
        TimelineAvatarVisual::HistoricalUser { display_name, .. } => Avatar::new()
            .name(display_name.clone())
            .size(TIMELINE_AVATAR_SIZE)
            .border_0()
            .into_any_element(),
        TimelineAvatarVisual::Agent {
            display_name: _,
            cached_path: Some(path),
        } => AvatarSurface::agent(path.as_path(), TIMELINE_AVATAR_SIZE).into_any_element(),
        TimelineAvatarVisual::Agent { display_name, .. } => Avatar::new()
            .name(display_name.clone())
            .size(TIMELINE_AVATAR_SIZE)
            .border_0()
            .into_any_element(),
        TimelineAvatarVisual::RunningAgent { dino } => div()
            .w(TIMELINE_AVATAR_SIZE)
            .h(TIMELINE_AVATAR_SIZE)
            .children(dino.clone())
            .into_any_element(),
    }
}
