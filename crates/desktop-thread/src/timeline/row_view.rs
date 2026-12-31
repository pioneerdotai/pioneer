//! Retained row rendering. Screen handles are used only to dispatch user actions.
use super::{
    layout_store::RowMeasurementKey,
    model::{TimelineRow, TimelineRowKind},
    row_registry::TimelineRowSlotView,
    *,
};
use crate::screen::TimelineView;
use gpui_kit::{prelude::*, *};
use pioneer_client::timeline::types::TurnAuthorSnapshot;
use std::{collections::HashMap, path::PathBuf, sync::Arc};

#[derive(Clone)]
pub(super) struct RowActions {
    pub owner: WeakEntity<TimelineView>,
}
impl RowActions {
    pub fn listener<E: 'static>(
        &self,
        action: impl Fn(&mut TimelineView, &E, &mut Window, &mut Context<TimelineView>) + 'static,
    ) -> impl Fn(&E, &mut Window, &mut App) + 'static {
        let owner = self.owner.clone();
        move |event, window, cx| {
            let _ = owner.update(cx, |view, cx| action(view, event, window, cx));
        }
    }
}

#[derive(Clone)]
pub(crate) struct RowPresentation {
    pub(super) actions: RowActions,
    pub(super) thread_id: String,
    pub(super) follows_global_navigation: bool,
    pub(super) principal_id: Option<PrincipalId>,
    pub(super) terminal_height: Pixels,
    pub(super) reasoning_body: SharedString,
    pub(super) reasoning_has_body: bool,
    pub(super) workspace_id: Option<String>,
    author: TimelineAuthorPresentation,
    pub(super) plugin_images: pioneer_desktop_foundation::ImageViews,
    pub(super) catalog_input:
        Option<Arc<pioneer_client::composer::catalog::ComposerCatalogPublication>>,
    principal_capabilities: pioneer_client::authorization::PrincipalPresentationCapabilities,
    thread_capabilities: Option<pioneer_client::authorization::ThreadPresentationCapabilities>,
    artifact_policy: pioneer_client::artifacts::presentation::ArtifactPresentationPolicy,
    artifact_paths: Vec<(
        pioneer_client::artifacts::preview::ArtifactRef,
        Option<PathBuf>,
    )>,
    file_opener: String,
    pub(super) personal: bool,
    pub(super) pending_request_views:
        HashMap<(String, String), Entity<crate::approvals::PendingRequestView>>,
    pub(super) task_review_views:
        HashMap<(String, String), Entity<crate::task_review::TaskReviewActionView>>,
    highlights: HashMap<u64, Entity<super::code_highlighting::MarkdownHighlightController>>,
    dino: Option<Entity<super::running_indicator::RunningDinoView>>,
    spinner: Option<Entity<super::running_indicator::ActivityIndicatorView>>,
    pub(super) detail_spinner: Option<Entity<super::running_indicator::ActivityIndicatorView>>,
    assets: Arc<super::running_indicator::RunningDinoAssetLoader>,
    elapsed: Option<Entity<super::running_indicator::RunningElapsedView>>,
    pub(super) snapshot: Arc<pioneer_client::timeline::presentation::TimelineRowSnapshot>,
    projection: pioneer_client::conversation::ConversationViewState,
    content: super::TimelineItemPresentations,
    terminal: Option<super::terminal_registry::TerminalPresentation>,
    pub(super) html: Vec<Entity<super::html::HtmlView>>,
    pub(super) media_access_pending: bool,
    pub(super) generated_media: Vec<Entity<crate::media_file::ArtifactMedia>>,
    html_client: Arc<pioneer_client::core::ClientCore>,
    html_runtime: PathBuf,
    html_permitted: bool,
    html_artifacts: Vec<pioneer_client::artifacts::ArtifactRef>,
    html_auth_generation: u64,
    pub(super) body_only: bool,
    body: Option<(Entity<WorkItemBodyView>, Pixels)>,
    key: RowMeasurementKey,
    group_author: Option<TurnAuthorSnapshot>,
}
impl RowPresentation {
    fn html_permitted_for(&self, publication: &pioneer_client::artifacts::HtmlPublication) -> bool {
        self.html_permitted
            && self
                .html_artifacts
                .iter()
                .find(|artifact| artifact.artifact_id == publication.artifact.artifact_id)
                .is_none_or(|artifact| {
                    artifact.status == pioneer_client::artifacts::ArtifactStatus::Ready
                        && artifact.version_id == publication.artifact.version_id
                })
    }
    pub(super) fn new(
        slot: Arc<TimelineRowSlotView>,
        key: RowMeasurementKey,
        group_author: Option<TurnAuthorSnapshot>,
        screen: &TimelineView,
        cx: &mut Context<TimelineView>,
    ) -> Self {
        let exact_author = match slot.snapshot().value() {
            TimelineRenderRow::Timeline(row) => row.author.as_ref(),
            _ => None,
        };
        let artifact_policy = screen.active_artifact_presentation_policy();
        let media_access_pending =
            generated_media_refs(slot.snapshot()).next().is_some() && media_access_pending(screen);
        let generated_media = generated_media_refs(slot.snapshot())
            .filter(|artifact| {
                !media_access_pending
                    && artifact_policy.can_open
                    && screen.media_available(&artifact.artifact_id)
            })
            .map(|artifact| {
                if let Some(view) = slot.view.as_ref().and_then(|row| {
                    row.read(cx)
                        .presentation
                        .generated_media
                        .iter()
                        .find(|view| {
                            view.read(cx).matches(
                                &screen.thread_id,
                                artifact,
                                screen.client.authorization_connection_generation(),
                            )
                        })
                        .cloned()
                }) {
                    return view;
                }
                let owner = cx.weak_entity();
                cx.new(|_| {
                    crate::media_file::ArtifactMedia::new(
                        screen.client.clone(),
                        screen.thread_id.clone(),
                        screen.files.runtime_root().as_path().into(),
                        artifact.clone(),
                        crate::media_file::MediaPlacement::Timeline(owner),
                    )
                })
            })
            .collect::<Vec<_>>();
        let artifact_paths = slot
            .snapshot()
            .item()
            .and_then(|item| match &item.item {
                pioneer_client::timeline::types::TurnItem::UserMessage { attachments, .. } => Some(
                    pioneer_client::timeline::labels::parse_user_attachments(attachments)
                        .into_iter()
                        .filter_map(|attachment| attachment.artifact)
                        .map(|artifact| {
                            let path = if artifact_policy.can_open {
                                screen.thread_artifact_preview_path(&artifact, false)
                            } else {
                                None
                            };
                            (artifact, path)
                        })
                        .collect(),
                ),
                _ => None,
            })
            .unwrap_or_default();
        let mut highlights = HashMap::new();
        if let Some(document) = slot
            .snapshot()
            .content()
            .and_then(|c| c.markdown_presentation.as_ref())
        {
            for node in document.code_blocks() {
                let id =
                    super::markdown::markdown_node_interaction_id(&document.document_id, node.id);
                if let Some(entry) = screen.markdown_highlights.borrow().get(&id) {
                    highlights.insert(id, entry.view.clone());
                }
            }
        }
        let reasoning_body = slot
            .snapshot()
            .item()
            .map(|item| match &item.item {
                pioneer_client::timeline::types::TurnItem::Reasoning {
                    summary, content, ..
                } => pioneer_client::timeline::labels::reasoning_text(
                    summary,
                    content,
                    Self::timeline_entry_text(item),
                ),
                _ => String::new(),
            })
            .unwrap_or_default();
        let mut plugin_images = slot
            .view
            .as_ref()
            .map(|row| row.read(cx).presentation.plugin_images.clone())
            .unwrap_or_else(|| {
                pioneer_desktop_foundation::ImageViews::new().placeholder("icons/box.svg")
            });
        let icons = slot
            .snapshot()
            .item()
            .map(|item| match &item.item {
                pioneer_client::timeline::types::TurnItem::UserMessage { attachments, .. } => {
                    pioneer_client::timeline::labels::parse_user_attachments(attachments)
                        .into_iter()
                        .flat_map(|a| a.plugin_icon.into_iter().chain(a.dark_icon))
                        .collect::<Vec<_>>()
                }
                _ => Vec::new(),
            })
            .unwrap_or_default();
        plugin_images.reconcile(icons, cx);
        let (dino, elapsed) = (None, None);
        let presentation = Self {
            actions: RowActions {
                owner: cx.weak_entity(),
            },
            thread_id: screen.thread_id.clone(),
            terminal_height: slot.snapshot().item().filter(|item| matches!(item.item,
                pioneer_client::timeline::types::TurnItem::CommandExecution { .. })).map(|item| {
                    let width = key.content_width - if key.grouping.avatar_group_kind == Some(TimelineAvatarGroupKind::Agent) {
                        layout::TIMELINE_AVATAR_RAIL_WIDTH
                    } else { px(0.) };
                    let text = pioneer_client::timeline::labels::command_execution_terminal_text(
                        &item.item, Self::timeline_entry_text(item), |output| Self::truncate_for_card(output, 24_000));
                    Self::command_body_height(&text, width)
                }).unwrap_or(px(140.)),
            reasoning_has_body: !reasoning_body.trim().is_empty(),
            reasoning_body: reasoning_body.into(),
            principal_id: screen
                .identity_input
                .as_ref()
                .and_then(|p| p.current_auth.as_ref())
                .map(|p| p.principal.id.clone()),
            workspace_id: screen.thread_workspace_id(&screen.thread_id),
            author: screen.current_timeline_author_presentation(exact_author),
            catalog_input: screen.catalog_input.clone(),
            follows_global_navigation: screen.follows_global_navigation(),
            plugin_images,
            principal_capabilities: screen.principal_presentation_capabilities(),
            thread_capabilities: screen.thread_presentation_capabilities(&screen.thread_id),
            artifact_policy,
            artifact_paths,
            file_opener: screen.active_thread_file_opener(cx),
            personal: screen.client.is_pioneer_thread(&screen.thread_id),
            pending_request_views: screen.pending_request_views.iter().filter(|((thread,id),_)| thread == &screen.thread_id && matches!(slot.snapshot().value(), TimelineRenderRow::PendingRequest(row) if &row.request.request_id == id)).map(|(id,view)|(id.clone(),view.clone())).collect(),
            task_review_views: screen.task_review_views.iter().filter(|((thread,id),_)| thread == &screen.thread_id && slot.snapshot().content().and_then(|c|c.tool.as_ref()).and_then(|t|t.task_review.as_ref()).is_some_and(|review| review.items.iter().any(|item| &item.candidate_id == id))).map(|(id,view)|(id.clone(),view.clone())).collect(),
            highlights,
            dino,
            spinner: None,
            detail_spinner: None,
            assets: screen
                .avatar_activities
                .borrow()
                .assets_loader
                .clone(),
            elapsed,
            snapshot: slot.snapshot().clone(),
            projection: slot.projection.clone(),
            content: slot.content.clone(),
            terminal: None,
            html: slot.view.as_ref().map(|row| row.read(cx).presentation.html.clone()).unwrap_or_default(),
            generated_media,
            media_access_pending,
            html_client: screen.client.clone(),
            html_runtime: screen.files.runtime_root().as_path().into(),
            html_permitted: screen.thread_presentation_capabilities(&screen.thread_id).is_some_and(|capability| capability.can_read_artifacts),
            html_artifacts: screen.artifact_input.as_ref().map(|input| input.items.iter().map(|summary| summary.artifact.clone()).collect()).unwrap_or_default(),
            html_auth_generation: screen.client.authorization_connection_generation(),
            body_only: false,
            body: None,
            key,
            group_author,
        };
        for html in &presentation.html {
            if let Some(publication) = presentation
                .snapshot
                .content()
                .and_then(|content| {
                    content
                        .html_publications
                        .iter()
                        .find(|publication| html.read(cx).matches(publication))
                })
                .cloned()
            {
                html.update(cx, |html, cx| {
                    html.synchronize(
                        publication.clone(),
                        presentation.key.clone(),
                        presentation.html_permitted_for(&publication),
                        presentation.artifact_policy.can_share,
                        cx,
                    )
                });
            }
        }
        presentation
    }
    pub(super) fn render(&self, cx: &mut App) -> AnyElement {
        self.render_timeline_row(
            &self.projection,
            &self.content,
            self.snapshot.value(),
            self.key.last,
            self.key.grouping,
            self.group_author.as_ref(),
            self.key.content_width,
            self.key.expanded,
            self.terminal.as_ref().map(|t| t.view.clone()),
            cx,
        )
    }
    fn same_input(&self, other: &Self) -> bool {
        self.key == other.key
            && self.workspace_id == other.workspace_id
            && self.file_opener == other.file_opener
            && self.pending_request_views == other.pending_request_views
            && self.task_review_views == other.task_review_views
            && self.highlights == other.highlights
            && self.artifact_policy == other.artifact_policy
            && self.html_permitted == other.html_permitted
            && self.generated_media == other.generated_media
            && self.html_artifacts == other.html_artifacts
            && self.html_auth_generation == other.html_auth_generation
    }
    pub(super) fn tool_content(
        &self,
    ) -> Option<&pioneer_client::timeline::item_presentation::TimelineToolContent> {
        self.snapshot
            .content()
            .and_then(|content| content.tool.as_ref())
    }
    pub(super) fn current_active_thread_id(&self) -> Option<&str> {
        Some(&self.thread_id)
    }
    pub(super) fn active_task_thread_navigation(&self) -> Option<()> {
        self.key.task_child.then_some(())
    }
    pub(super) fn current_timeline_author_presentation(
        &self,
        _: Option<&TurnAuthorSnapshot>,
    ) -> TimelineAuthorPresentation {
        self.author.clone()
    }
    pub(super) fn principal_presentation_capabilities(
        &self,
    ) -> pioneer_client::authorization::PrincipalPresentationCapabilities {
        self.principal_capabilities
    }
    pub(super) fn thread_presentation_capabilities(
        &self,
        _: &str,
    ) -> Option<pioneer_client::authorization::ThreadPresentationCapabilities> {
        self.thread_capabilities
    }
    pub(super) fn active_artifact_presentation_policy(
        &self,
    ) -> pioneer_client::artifacts::presentation::ArtifactPresentationPolicy {
        self.artifact_policy
    }
    pub(super) fn thread_artifact_preview_path(
        &self,
        artifact: &pioneer_client::artifacts::preview::ArtifactRef,
        _: bool,
    ) -> Option<PathBuf> {
        self.artifact_paths
            .iter()
            .find(|(id, _)| id == artifact)
            .and_then(|(_, path)| path.clone())
    }
    pub(super) fn active_thread_file_opener(&self, _: &App) -> String {
        self.file_opener.clone()
    }
    pub(super) fn timeline_entry_text(
        item: &pioneer_client::conversation::reducer::ItemView,
    ) -> &str {
        pioneer_client::timeline::labels::timeline_entry_text(item)
    }
    pub(super) fn render_code_highlighted_text(&self, id: u64, source: &str) -> AnyElement {
        self.highlights
            .get(&id)
            .map(|v| v.clone().into_any_element())
            .unwrap_or_else(|| {
                StyledText::new(SharedString::new(Arc::<str>::from(source))).into_any_element()
            })
    }
    pub(super) fn running_turn_dino_view(
        &self,
        _: String,
        _: &mut App,
    ) -> Option<Entity<super::running_indicator::RunningDinoView>> {
        self.dino.clone()
    }
}

pub(crate) struct TimelineRowView {
    update: pioneer_observability::updates::RenderBatch,
    update_generation: u64,
    update_visible: bool,
    update_rendered: Option<(u64, u64)>,
    #[cfg(test)]
    renders: usize,
    presentation: RowPresentation,
    visible: bool,
    html_visible: bool,
}
impl TimelineRowView {
    pub(super) fn bind_update(
        &mut self,
        batch: pioneer_observability::updates::RenderBatch,
        generation: u64,
        cx: &mut Context<Self>,
    ) {
        if !batch.covers_row(
            &self.presentation.thread_id,
            generation,
            self.presentation.snapshot.id().as_str(),
            self.presentation.snapshot.revision(),
        ) {
            self.update = Default::default();
            self.update_rendered = None;
            return;
        }
        let expected = batch
            .authorization_generation()
            .unwrap_or(self.presentation.html_auth_generation);
        let client = Arc::downgrade(&self.presentation.html_client);
        batch.require_validity(move || {
            client
                .upgrade()
                .is_some_and(|client| client.authorization_connection_generation() == expected)
        });
        self.update = batch;
        self.update_generation = generation;
        self.update_rendered = None;
        self.update_visible = false;
        let target =
            self.update_target(pioneer_observability::updates::RendererBoundary::HtmlVisibleLayout);
        for html in &self.presentation.html {
            html.update(cx, |html, _| {
                html.bind_update(self.update.clone(), target.clone())
            });
        }
    }
    pub(super) fn set_update_visible(&mut self, visible: bool) {
        self.update_visible = visible;
        if visible {
            self.observe_rendered_update();
        }
    }
    fn record_rendered_update(&mut self, rendered: (u64, u64), window: &Window) {
        let body_visible = (!self.presentation.supports_body() || self.presentation.is_expanded())
            && (!self
                .presentation
                .snapshot
                .content()
                .is_some_and(|content| content.task_timeline)
                || self.presentation.is_expanded());
        if window.is_visible()
            && body_visible
            && self.presentation.actions.owner.upgrade().is_some()
            && self.update.is_pending()
            && rendered
                == (
                    self.update_generation,
                    self.presentation.snapshot.revision(),
                )
        {
            self.update_rendered = Some(rendered);
            if self.update_visible {
                self.observe_rendered_update();
            }
        }
    }
    fn observe_rendered_update(&self) {
        if !self.update.is_pending() {
            return;
        }
        if self.update_rendered
            == Some((
                self.update_generation,
                self.presentation.snapshot.revision(),
            ))
        {
            self.update.observe_row(
                &self.presentation.thread_id,
                self.update_generation,
                self.presentation.snapshot.id().as_str(),
                self.presentation.snapshot.revision(),
                pioneer_observability::updates::RendererBoundary::GpuiRender,
                None,
            );
        }
    }
    fn update_target(
        &self,
        boundary: pioneer_observability::updates::RendererBoundary,
    ) -> pioneer_observability::updates::RenderTarget {
        pioneer_observability::updates::RenderTarget {
            thread: self.presentation.thread_id.clone(),
            generation: self.update_generation,
            row: self.presentation.snapshot.id().as_str().to_owned(),
            revision: self.presentation.snapshot.revision(),
            boundary,
            part: None,
        }
    }

    pub(super) fn new(
        presentation: RowPresentation,
        body_height: Option<Pixels>,
        cx: &mut Context<Self>,
    ) -> Self {
        let mut owner = Self {
            update: Default::default(),
            update_generation: 0,
            update_visible: false,
            update_rendered: None,
            #[cfg(test)]
            renders: 0,
            presentation,
            visible: false,
            html_visible: false,
        };
        owner.prepare_activity(cx);
        owner.prepare_html(cx);
        owner.prepare_body(body_height, cx);
        owner
    }
    fn prepare_html(&mut self, cx: &mut Context<Self>) {
        let publications = self
            .presentation
            .snapshot
            .content()
            .map(|content| content.html_publications.clone())
            .unwrap_or_default();
        let previous = std::mem::take(&mut self.presentation.html);
        for publication in publications {
            let view = if let Some(view) = previous
                .iter()
                .find(|view| view.read(cx).matches(&publication))
                .cloned()
            {
                view.update(cx, |view, cx| {
                    view.synchronize(
                        publication.clone(),
                        self.presentation.key.clone(),
                        self.presentation.html_permitted_for(&publication),
                        self.presentation.artifact_policy.can_share,
                        cx,
                    )
                });
                view
            } else {
                cx.new(|_| {
                    super::html::HtmlView::new(
                        publication.clone(),
                        self.presentation.thread_id.clone(),
                        self.presentation.html_client.clone(),
                        self.presentation.html_runtime.clone(),
                        self.presentation.actions.owner.clone(),
                        self.presentation.key.clone(),
                        self.presentation.html_permitted_for(&publication),
                        self.presentation.artifact_policy.can_share,
                    )
                })
            };
            view.update(cx, |view, cx| {
                view.set_visible(
                    self.html_visible
                        && (!self
                            .presentation
                            .snapshot
                            .content()
                            .is_some_and(|content| content.task_timeline)
                            || self.presentation.is_expanded()),
                    cx,
                )
            });
            self.presentation.html.push(view);
        }
        for view in previous {
            if !self.owns_html(view.entity_id()) {
                view.update(cx, |view, cx| view.set_visible(false, cx));
            }
        }
    }
    pub(super) fn owns_html(&self, entity: EntityId) -> bool {
        self.presentation
            .html
            .iter()
            .any(|view| view.entity_id() == entity)
    }
    fn prepare_body(&mut self, height: Option<Pixels>, cx: &mut Context<Self>) {
        if !self.presentation.supports_body() {
            self.presentation.body = None;
            return;
        }
        let Some(height) = height else {
            return;
        };
        let mut body_input = self.presentation.clone();
        body_input.body_only = true;
        body_input.body = None;
        let view = if let Some((view, _)) = &self.presentation.body {
            view.update(cx, |view, cx| {
                // Position in the list and expansion belong to the row shell.
                // They do not change the intrinsic body or invalidate its render.
                let mut comparable = body_input.clone();
                comparable.key.last = view.presentation.key.last;
                comparable.key.expanded = view.presentation.key.expanded;
                comparable.key.grouping.top_spacing = view.presentation.key.grouping.top_spacing;
                if !view.presentation.same_input(&comparable) {
                    view.presentation = body_input;
                    cx.notify();
                }
            });
            view.clone()
        } else {
            cx.new(|_| WorkItemBodyView {
                #[cfg(test)]
                renders: 0,
                presentation: body_input,
            })
        };
        self.presentation.body = Some((view, height));
    }
    pub(super) fn synchronize(
        &mut self,
        mut presentation: RowPresentation,
        body_height: Option<Pixels>,
        cx: &mut Context<Self>,
    ) {
        if self.presentation.same_input(&presentation) {
            return;
        }
        presentation.html = std::mem::take(&mut self.presentation.html);
        presentation.body = self.presentation.body.take();
        presentation.terminal = self.presentation.terminal.take();
        if self.presentation.activity_input() == presentation.activity_input() {
            presentation.dino = self.presentation.dino.take();
            presentation.elapsed = self.presentation.elapsed.take();
            presentation.spinner = self.presentation.spinner.take();
        }
        if presentation.snapshot.item().and_then(|i| i.work_detail()) == Some("loading") {
            presentation.detail_spinner = self.presentation.detail_spinner.take();
        }
        self.presentation = presentation;
        self.prepare_html(cx);
        self.prepare_activity(cx);
        self.prepare_body(body_height, cx);
        cx.notify();
    }
}
impl Render for TimelineRowView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        #[cfg(test)]
        {
            self.renders += 1;
        }
        if let Some(item) = self.presentation.snapshot.item() {
            use pioneer_client::timeline::types::TurnItem;
            let content = match &item.item {
                TurnItem::AgentMessage { text, .. } => !text.is_empty(),
                TurnItem::Reasoning {
                    summary, content, ..
                } => {
                    self.presentation.is_expanded() && (!summary.is_empty() || !content.is_empty())
                }
                _ => false,
            };
            if content {
                pioneer_observability::turn_startup::presented(&item.turn_id);
            }
        }
        let element = self.presentation.render(cx);
        let owner_visible =
            self.update.is_pending() && self.presentation.actions.owner.upgrade().is_some();
        let body_visible = (!self.presentation.supports_body() || self.presentation.is_expanded())
            && (!self
                .presentation
                .snapshot
                .content()
                .is_some_and(|content| content.task_timeline)
                || self.presentation.is_expanded());
        if window.is_visible() && owner_visible && body_visible {
            let owner = cx.weak_entity();
            let rendered = (
                self.update_generation,
                self.presentation.snapshot.revision(),
            );
            // Render only describes the row. Commit its observation after this
            // pass, while rejecting a rebind or replacement before delivery.
            window.defer(cx, move |window, cx| {
                let _ = owner.update(cx, |view, _| {
                    view.record_rendered_update(rendered, window);
                });
            });
        }
        element
    }
}

impl RowPresentation {
    pub(super) fn html_body(&self) -> Vec<AnyElement> {
        if !self.html.is_empty() {
            return self
                .html
                .iter()
                .cloned()
                .map(IntoElement::into_any_element)
                .collect();
        }
        self.snapshot
            .content()
            .into_iter()
            .flat_map(|content| &content.html_publications)
            .map(|_| {
                div()
                    .w_full()
                    .child(t!("timeline.html.loading"))
                    .into_any_element()
            })
            .collect()
    }
    pub(super) fn is_expanded(&self) -> bool {
        self.key.expanded
    }
    pub(super) fn supports_body(&self) -> bool {
        use pioneer_client::timeline::types::TurnItem;
        self.snapshot.item().is_some_and(|item| {
            matches!(
                item.item,
                TurnItem::Reasoning { .. }
                    | TurnItem::CommandExecution { .. }
                    | TurnItem::FileChange { .. }
                    | TurnItem::DynamicToolCall { .. }
                    | TurnItem::WebSearch { .. }
                    | TurnItem::WebFetch { .. }
                    | TurnItem::Download { .. }
            )
        })
    }
    pub(super) fn body_width(&self) -> Pixels {
        (self.key.content_width
            - if self.key.grouping.avatar_group_kind == Some(TimelineAvatarGroupKind::Agent) {
                layout::TIMELINE_AVATAR_RAIL_WIDTH
            } else {
                px(0.)
            }
            - 2. * layout::TIMELINE_CONTENT_HORIZONTAL_PADDING)
            .max(px(1.))
    }
    pub(super) fn body_element(&self) -> Option<AnyElement> {
        self.body
            .as_ref()
            .filter(|_| !self.body_only)
            .map(|(view, _)| view.clone().into_any_element())
    }

    pub(super) fn render_body(&self, cx: &mut App) -> AnyElement {
        let width = self.key.content_width
            - if self.key.grouping.avatar_group_kind == Some(TimelineAvatarGroupKind::Agent) {
                layout::TIMELINE_AVATAR_RAIL_WIDTH
            } else {
                px(0.)
            };
        self.render_timeline_row_body(
            &self.projection,
            &self.content,
            self.snapshot.value(),
            self.key.last,
            self.key.grouping.top_spacing,
            width,
            self.key.expanded,
            self.terminal.as_ref().map(|t| t.view.clone()),
            cx,
        )
    }
    pub(super) fn body_measurement(
        &self,
        cx: &mut App,
    ) -> Option<(
        pioneer_client::timeline::presentation::RowId,
        Pixels,
        AnyElement,
    )> {
        if !self.supports_body() {
            return None;
        }
        let mut body = self.clone();
        body.body_only = true;
        body.body = None;
        Some((
            self.snapshot.id().clone(),
            self.body_width(),
            body.render_body(cx),
        ))
    }
}
struct WorkItemBodyView {
    #[cfg(test)]
    renders: usize,
    presentation: RowPresentation,
}
impl Render for WorkItemBodyView {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        #[cfg(test)]
        {
            self.renders += 1;
        }
        self.presentation.render_body(cx)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RowActivityInput {
    started_at: Option<i64>,
    media_placeholder: bool,
    dino: bool,
    placement: super::running_indicator::ElapsedPlacement,
    spinner: Option<super::running_indicator::ActivitySpinnerKind>,
}
impl RowActivityInput {
    fn for_row(
        snapshot: &pioneer_client::timeline::presentation::TimelineRowSnapshot,
        task_child: bool,
    ) -> Self {
        use super::running_indicator::ActivitySpinnerKind as Source;
        use super::running_indicator::ElapsedPlacement;
        use pioneer_client::timeline::types::TurnItem;
        let mut activity = RowActivityInput {
            started_at: None,
            media_placeholder: task_child && snapshot.is_running_media(),
            dino: false,
            placement: ElapsedPlacement::Inline,
            spinner: None,
        };
        if activity.media_placeholder {
            return activity;
        }
        match snapshot.value() {
            TimelineRenderRow::Timeline(TimelineRow {
                kind: TimelineRowKind::RunningTurn(turn),
                ..
            }) => {
                activity.started_at = turn.started_at_unix_ms;
                activity.dino = !task_child;
                activity.placement = ElapsedPlacement::Running {
                    show_dino: activity.dino,
                };
            }
            _ => {
                if let Some(item) = snapshot.item().filter(|i| {
                    i.status == pioneer_client::conversation::TimelineEntryStatus::Running
                }) {
                    activity.started_at = item.started_at_unix_ms;
                    activity.spinner = match &item.item {
                        TurnItem::Reasoning { .. } => Some(Source::Reasoning),
                        TurnItem::CommandExecution { .. } => Some(Source::Command),
                        TurnItem::FileChange { .. } => Some(Source::FileChange),
                        TurnItem::DynamicToolCall { .. } => Some(Source::DynamicTool),
                        TurnItem::WebSearch { .. } => Some(Source::WebSearch),
                        TurnItem::WebFetch { .. } => Some(Source::WebFetch),
                        TurnItem::Download { .. } => Some(Source::Download),
                        TurnItem::SystemEvent {
                            code: Some(code),
                            details: Some(details),
                            ..
                        } if code == "workflow_run" && details["status"] == "running" => {
                            activity.dino = true;
                            // The run timestamp is stable across progress updates and reloads.
                            activity.started_at = details["createdAt"]
                                .as_i64()
                                .filter(|time| *time > 0)
                                .or(item.started_at_unix_ms);
                            None
                        }
                        TurnItem::Task { item: task } => {
                            activity.dino = true;
                            activity.started_at = task
                                .started_at
                                .map(|time| time.saturating_mul(1_000))
                                .or(item.started_at_unix_ms)
                                .or(Some(task.created_at.saturating_mul(1_000)));
                            activity.placement = ElapsedPlacement::Running { show_dino: true };
                            None
                        }
                        _ => {
                            activity.started_at = None;
                            None
                        }
                    };
                }
            }
        }
        activity
    }
}
impl RowPresentation {
    fn activity_input(&self) -> RowActivityInput {
        RowActivityInput::for_row(&self.snapshot, self.key.task_child)
    }
    pub(super) fn shows_generation_placeholder(&self) -> bool {
        self.activity_input().media_placeholder
    }
    pub(super) fn audio_frame(&self) -> Div {
        let width = layout::media_placeholder_size(self.key.content_width, self.body_width()).width;
        div().w(width).h(px(72.)).rounded_2xl().flex_none()
    }
    pub(super) fn media_placeholder_frame(&self) -> Div {
        let size = layout::media_placeholder_size(self.key.content_width, self.body_width());
        div().w(size.width).h(size.height).flex_none().rounded_2xl()
    }
    pub(super) fn spinner_element(
        &self,
        _: super::running_indicator::ActivitySpinnerKind,
    ) -> AnyElement {
        if !self.body_only {
            if let Some(spinner) = &self.spinner {
                return spinner.clone().into_any_element();
            }
        }
        div().size_4().into_any_element()
    }
    pub(super) fn inline_elapsed(&self) -> Option<AnyElement> {
        if self.body_only || self.activity_input().started_at.is_none() {
            return None;
        }
        Some(
            self.elapsed
                .as_ref()
                .map(|v| v.clone().into_any_element())
                .unwrap_or_else(|| div().flex_shrink_0().into_any_element()),
        )
    }
}
impl TimelineRowView {
    fn prepare_activity(&mut self, cx: &mut Context<Self>) {
        use super::running_indicator::{
            ActivityIndicatorView, RunningDinoView, RunningElapsedView,
        };
        let input = self.presentation.activity_input();
        if self
            .presentation
            .snapshot
            .item()
            .and_then(|i| i.work_detail())
            == Some("loading")
            && self.presentation.detail_spinner.is_none()
        {
            let source = input
                .spinner
                .unwrap_or(super::running_indicator::ActivitySpinnerKind::DynamicTool);
            self.presentation.detail_spinner = Some(cx.new(|_| ActivityIndicatorView::new(source)));
        }
        if input.dino && self.presentation.dino.is_none() {
            self.presentation.dino =
                Some(cx.new(|_| RunningDinoView::new(self.presentation.assets.clone(), false)));
        }
        if let Some(start) = input
            .started_at
            .filter(|_| self.presentation.elapsed.is_none())
        {
            self.presentation.elapsed =
                Some(cx.new(|_| RunningElapsedView::new(start, input.placement)));
        }
        if let Some(source) = input
            .spinner
            .filter(|_| self.presentation.spinner.is_none())
        {
            self.presentation.spinner = Some(cx.new(|_| ActivityIndicatorView::new(source)));
        }
        self.set_visible(self.visible, cx);
    }
    fn set_terminal(
        &mut self,
        terminal: Option<super::terminal_registry::TerminalPresentation>,
        cx: &mut Context<Self>,
    ) {
        let changed = self
            .presentation
            .terminal
            .as_ref()
            .map(|t| t.view.entity_id())
            != terminal.as_ref().map(|t| t.view.entity_id());
        self.presentation.terminal = terminal.clone();
        // The measured body has its own presentation. Release its reference too.
        if let Some((body, _)) = &self.presentation.body {
            body.update(cx, |body, cx| {
                body.presentation.terminal = terminal;
                if changed {
                    cx.notify();
                }
            });
        }
        if changed {
            cx.notify();
        }
    }
    pub(super) fn prepare_nearby_html(
        &self,
        row_origin: Point<Pixels>,
        viewport: Bounds<Pixels>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        // Match the message body: px_6 on both sides, plus the existing avatar rail.
        let width = (self.presentation.key.content_width
            - window.rem_size() * 3.
            - if self.presentation.key.grouping.avatar_group_kind
                == Some(TimelineAvatarGroupKind::Agent)
            {
                layout::TIMELINE_AVATAR_RAIL_WIDTH
            } else {
                px(0.)
            })
        .max(px(1.));
        for (index, html) in self.presentation.html.iter().enumerate() {
            html.update(cx, |html, cx| {
                html.prepare_nearby(width, row_origin, viewport, index == 0, window, cx)
            });
        }
    }
    pub(super) fn set_html_visible(&mut self, visible: bool, cx: &mut Context<Self>) {
        self.html_visible = visible;
        for view in &self.presentation.html {
            view.update(cx, |view, cx| {
                view.set_visible(
                    visible
                        && (!self
                            .presentation
                            .snapshot
                            .content()
                            .is_some_and(|content| content.task_timeline)
                            || self.presentation.is_expanded()),
                    cx,
                )
            });
        }
    }
    pub(super) fn set_visible(&mut self, visible: bool, cx: &mut Context<Self>) {
        self.visible = visible;
        for media in &self.presentation.generated_media {
            media.update(cx, |media, cx| media.set_visible(visible, cx));
        }
        if let Some(view) = &self.presentation.dino {
            view.update(cx, |view, cx| view.set_visible(visible, cx));
        }
        if let Some(view) = &self.presentation.elapsed {
            view.update(cx, |view, cx| view.set_visible(visible, cx));
        }
        if let Some(view) = &self.presentation.detail_spinner {
            view.update(cx, |view, cx| view.set_visible(visible, cx));
        }
        if let Some(view) = &self.presentation.spinner {
            view.update(cx, |view, cx| view.set_visible(visible, cx));
        }
    }
}

impl TimelineView {
    pub(crate) fn set_row_html_visible(
        &self,
        visible: &std::collections::HashSet<String>,
        cx: &mut Context<Self>,
    ) {
        let slots = self.row_registry.slots();
        let painted = self
            .thread_timeline_view_state
            .prepared
            .as_ref()
            .map(|prepared| prepared.slots.as_slice())
            .unwrap_or_default();
        let mut seen = std::collections::HashSet::new();
        for slot in slots.iter().chain(painted) {
            if let Some(view) = &slot.view {
                if !seen.insert(view.entity_id()) {
                    continue;
                }
                let current = self
                    .row_registry
                    .get(slot.snapshot().id())
                    .is_some_and(|next| next.view.as_ref() == Some(view));
                let shown = current && visible.contains(slot.snapshot().id().as_str());
                if view.read(cx).html_visible != shown {
                    view.update(cx, |view, cx| view.set_html_visible(shown, cx));
                }
            }
        }
    }
    pub(crate) fn set_row_activities_visible(
        &self,
        visible: &std::collections::HashSet<String>,
        cx: &mut Context<Self>,
    ) {
        for slot in self.row_registry.slots() {
            if let Some(view) = &slot.view {
                let shown = visible.contains(slot.snapshot().id().as_str());
                if view.read(cx).visible != shown {
                    view.update(cx, |view, cx| view.set_visible(shown, cx));
                }
            }
        }
    }

    pub(crate) fn set_row_terminals_visible(
        &self,
        visible: &std::collections::HashSet<String>,
        cx: &mut Context<Self>,
    ) {
        // Data and geometry remain retained; terminal emulators belong only to
        // the visible rows, not every work item loaded while scrolling history.
        let slots = self.row_registry.slots();
        let terminal_rows = slots
            .iter()
            .filter(|slot| {
                visible.contains(slot.snapshot().id().as_str())
                    && slot
                        .view
                        .as_ref()
                        .is_some_and(|view| view.read(cx).presentation.key.expanded)
            })
            .map(|slot| slot.snapshot().id().as_str())
            .collect::<std::collections::HashSet<_>>();
        self.thread_timeline_terminal_item
            .borrow_mut()
            .retain(|id| terminal_rows.contains(id));
        for slot in &slots {
            if let Some(view) = &slot.view {
                if !terminal_rows.contains(slot.snapshot().id().as_str())
                    && view.read(cx).presentation.terminal.is_none()
                {
                    continue;
                }
                let terminal = if terminal_rows.contains(slot.snapshot().id().as_str()) {
                    slot.snapshot()
                        .item()
                        .filter(|item| {
                            matches!(
                                item.item,
                                pioneer_client::timeline::types::TurnItem::CommandExecution { .. }
                            )
                        })
                        .map(|item| {
                            let entry = &slot.projection.timeline[0];
                            let previous = view.read(cx).presentation.terminal.clone();
                            let width = view.read(cx).presentation.key.content_width;
                            let batch = view.read(cx).update.clone();
                            if batch.is_pending() {
                                let target = view.read(cx).update_target(
                                    pioneer_observability::updates::RendererBoundary::TerminalReader);
                                batch.with_target(target, || self.prepare_command_terminal(
                                    entry, item, width, previous.as_ref(), cx))
                            } else {
                                self.prepare_command_terminal(entry, item, width, previous.as_ref(), cx)
                            }
                        })
                } else {
                    None
                };
                view.update(cx, |view, cx| {
                    view.set_terminal(terminal, cx);
                });
            }
        }
    }
}

impl TimelineRowView {
    pub(super) fn matches_activity(
        &self,
        snapshot: &pioneer_client::timeline::presentation::TimelineRowSnapshot,
    ) -> bool {
        self.presentation.activity_input()
            == RowActivityInput::for_row(snapshot, self.presentation.key.task_child)
    }
    pub(super) fn matches_input(&self, key: &RowMeasurementKey) -> bool {
        &self.presentation.key == key
    }
}
fn generated_media_refs(
    row: &pioneer_client::timeline::presentation::TimelineRowSnapshot,
) -> impl Iterator<Item = &pioneer_client::artifacts::ArtifactRef> {
    use pioneer_client::timeline::item_presentation::{TimelineAttachmentKind, TimelineItemKind};
    row.content()
        .filter(|row| matches!(row.kind, TimelineItemKind::AgentMessage))
        .into_iter()
        .flat_map(|row| &row.attachments)
        .filter(|part| {
            matches!(
                part.kind,
                TimelineAttachmentKind::Image
                    | TimelineAttachmentKind::Video
                    | TimelineAttachmentKind::Audio
            )
        })
        .filter_map(|part| part.artifact.as_ref())
}

fn media_access_pending(screen: &TimelineView) -> bool {
    use pioneer_client::threads::capabilities::ThreadCapabilityRequestState as State;
    // The first timeline page and the capability response can arrive before
    // the thread record required by begin_artifact_action.
    screen
        .client
        .thread_coordinator_snapshot(&screen.thread_id)
        .is_none_or(|coordinator| coordinator.thread().is_none())
        || screen.thread_capability_input.as_ref().is_none_or(|input| {
            matches!(
                input.request,
                State::Idle | State::Loading | State::Cancelled
            )
        })
        || matches!(
        screen
            .active_artifact_presentation_policy()
            .read_block_reason,
        Some(
            pioneer_client::artifacts::presentation::ArtifactPresentationBlockReason::Disconnected
        )
    )
}

pub(super) fn row_dependency_revision(
    screen: &TimelineView,
    row: &pioneer_client::timeline::presentation::TimelineRowSnapshot,
    cx: &App,
) -> u64 {
    use pioneer_client::timeline::types::TurnItem;
    use std::hash::{Hash, Hasher};
    fn ptr<T>(value: &Option<Arc<T>>) -> usize {
        value.as_ref().map_or(0, |p| Arc::as_ptr(p) as usize)
    }
    let mut hash = std::collections::hash_map::DefaultHasher::new();
    match row.item().map(|item| &item.item) {
        Some(TurnItem::UserMessage { attachments, .. }) => {
            ptr(&screen.identity_input).hash(&mut hash);
            ptr(&screen.thread_member_input).hash(&mut hash);
            if attachments.iter().any(|attachment| {
                matches!(
                    attachment,
                    pioneer_client::timeline::types::UserMessageAttachment::Artifact { .. }
                )
            }) {
                ptr(&screen.artifact_input).hash(&mut hash);
            }
            ptr(&screen.thread_capability_input).hash(&mut hash);
            screen
                .active_artifact_presentation_policy()
                .can_open
                .hash(&mut hash);
        }
        Some(TurnItem::DynamicToolCall { .. }) => {
            ptr(&screen.identity_input).hash(&mut hash);
            ptr(&screen.thread_capability_input).hash(&mut hash);
            ptr(&screen.catalog_input).hash(&mut hash);
        }
        _ => {}
    }
    // Download progress publishes new snapshots too. Only changes that
    // affect access or the pinned file should invalidate a media layout.
    for artifact in generated_media_refs(row) {
        screen
            .active_artifact_presentation_policy()
            .can_open
            .hash(&mut hash);
        media_access_pending(screen).hash(&mut hash);
        screen
            .media_available(&artifact.artifact_id)
            .hash(&mut hash);
        screen
            .client
            .authorization_connection_generation()
            .hash(&mut hash);
    }
    if row
        .content()
        .is_some_and(|content| !content.html_publications.is_empty())
    {
        ptr(&screen.artifact_input).hash(&mut hash);
        ptr(&screen.thread_capability_input).hash(&mut hash);
        screen
            .active_artifact_presentation_policy()
            .can_share
            .hash(&mut hash);
        screen
            .client
            .authorization_connection_generation()
            .hash(&mut hash);
    }
    if row
        .content()
        .is_some_and(|c| c.markdown_presentation.is_some())
    {
        screen.active_thread_file_opener(cx).hash(&mut hash);
    }
    if let TimelineRenderRow::PendingRequest(row) = row.value() {
        screen
            .pending_request_views
            .get(&(screen.thread_id.clone(), row.request.request_id.clone()))
            .map(|v| v.entity_id())
            .hash(&mut hash);
    }
    if let Some(review) = row
        .content()
        .and_then(|c| c.tool.as_ref())
        .and_then(|t| t.task_review.as_ref())
    {
        for item in &review.items {
            screen
                .task_review_views
                .get(&(screen.thread_id.clone(), item.candidate_id.clone()))
                .map(|v| v.entity_id())
                .hash(&mut hash);
        }
    }
    hash.finish()
}

#[cfg(test)]
impl TimelineRowView {
    pub(crate) fn terminal_for_test(&self) -> Option<Entity<terminal::TerminalView>> {
        self.presentation
            .terminal
            .as_ref()
            .map(|terminal| terminal.view.clone())
    }
    pub(crate) fn render_counts(&self, cx: &App) -> (usize, usize) {
        (
            self.renders,
            self.presentation
                .body
                .as_ref()
                .map_or(0, |(view, _)| view.read(cx).renders),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        test_support::*,
        thread::{ThreadView, ThreadViewConfig},
    };
    use core::prelude::v1::test;
    use gpui_kit::component::Root;
    use pioneer_client::{
        core::{ClientCore, ClientScope},
        timeline::semantic::{TopLevelPageMergeMode, WorkPageMergeMode},
    };

    #[gpui_kit::test]
    fn artifact_publication_invalidates_only_artifact_consumers(cx: &mut TestAppContext) {
        use pioneer_client::{
            artifacts::{ArtifactRef, HtmlPublication, store::ArtifactPublication},
            timeline::types::UserMessageAttachment,
        };
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        install_thread_timeline(&client, "a", "initial");
        let artifact: ArtifactRef = serde_json::from_value(serde_json::json!({
            "artifact_id":"document","version_id":"version","display_name":"Document",
            "kind":"file","mime_type":"text/html","size_bytes":10,
            "sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "status":"ready"
        }))
        .unwrap();
        let non_artifacts: Vec<UserMessageAttachment> = serde_json::from_value(serde_json::json!([
            {"type":"localFile","path":""},
            {"type":"skill","capability":{"skillId":"SSSSSSSSSSSSSSSSSSSSS","label":"Skill",
                "slug":"skill","sourceKind":"user"}},
            {"type":"mcpTool","capability":{"id":"tool","label":"Tool","serverName":"server",
                "rawToolName":"tool","scopeKind":"workspace"}}
        ]))
        .unwrap();
        let mut blocks = [
            ("plain", Vec::new()),
            ("non-artifact", non_artifacts),
            ("artifact", vec![UserMessageAttachment::Artifact { artifact: artifact.clone() }]),
        ].into_iter().enumerate().map(|(index, (id, attachments))| {
            serde_json::json!({"workspaceId":"workspace","threadId":"a","blockId":id,
                "turnId":id,"sortKey":index.to_string(),
                "kind":{"kind":"user_message","text":id,"mode":"Message","attachments":attachments}})
        }).collect::<Vec<_>>();
        blocks.push(
            serde_json::json!({"workspaceId":"workspace","threadId":"a","blockId":"html",
            "turnId":"html","sortKey":"3","kind":{"kind":"assistant_message","itemId":"html",
                "text":"Document","htmlPublications":[HtmlPublication {
                    workspace_id: "workspace".into(), thread_id: "a".into(), turn_id: "html".into(),
                    call_id: "html-call".into(), title: "Document".into(), artifact,
                }]}}),
        );
        blocks.push(serde_json::json!({
            "workspaceId":"workspace","threadId":"a","blockId":"generated",
            "turnId":"generated","sortKey":"4","kind":{"kind":"assistant_message",
            "itemId":"generated","text":"kite.jpg","outputs":[{
                "artifact_id":"kite","version_id":"pin","display_name":"kite.jpg",
                "kind":"generated_image","mime_type":"image/jpeg","size_bytes":10,
                "sha256":"a".repeat(64),"status":"ready"
            }]}
        }));
        client.apply_thread_timeline_page(
            serde_json::from_value(serde_json::json!({
                "workspaceId":"workspace","threadId":"a","projectionVersion":1,"blocks":blocks,
                "page":{"hasMoreBefore":false,"hasMoreAfter":false}
            }))
            .unwrap(),
            TopLevelPageMergeMode::Reset,
        );
        let (registrar, deliver) = binding_router(client.clone());
        let (root, cx) = cx.add_window_view(|window, cx| {
            Root::new(
                ThreadView::new(
                    ThreadViewConfig::new(
                        client.clone(),
                        "a".into(),
                        registrar,
                        Arc::new(ThreadPorts),
                        Arc::new(ThreadPorts),
                        Arc::new(ThreadPorts),
                    ),
                    window,
                    cx,
                ),
                window,
                cx,
            )
        });
        deliver();
        cx.run_until_parked();
        for _ in 0..4 {
            cx.update(|window, cx| window.draw(cx).clear(cx));
            cx.run_until_parked();
        }
        let thread = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<ThreadView>().unwrap()
        });
        let timeline = thread.read_with(cx, |view, _| view.timeline_for_test());
        timeline.update(cx, |view, cx| {
            let prepared = view.thread_timeline_view_state.prepared.clone().unwrap();
            assert_eq!(prepared.slots.len(), 5);
            assert!(view.artifact_input.is_none());
            for (slot, (key, _)) in prepared.slots.iter().zip(&prepared.row_inputs) {
                assert_eq!(
                    key.dependencies_revision,
                    row_dependency_revision(view, slot.snapshot(), cx)
                );
                assert!(view.layout_store.height(key).is_some());
                assert!(slot.view.as_ref().unwrap().read(cx).matches_input(key));
            }
            let publication = Arc::new(ArtifactPublication {
                thread_id: "a".into(),
                workspace_id: "workspace".into(),
                revision: 1,
                generation: 1,
                items: Vec::new(),
                request: Default::default(),
                downloads: Vec::new(),
                actions: Vec::new(),
                previews: Vec::new(),
            });
            // Keep both allocations alive, including across the no-op and removal.
            let replacement = Arc::new((*publication).clone());
            let mut previous = prepared
                .row_inputs
                .iter()
                .map(|(key, _)| key.clone())
                .collect::<Vec<_>>();
            for (input, changed, present) in [
                (Some(publication.clone()), true, true),
                (Some(publication.clone()), false, true),
                (Some(replacement.clone()), true, true),
                (None, true, false),
            ] {
                view.artifact_input = input;
                for (index, (slot, (key, _))) in
                    prepared.slots.iter().zip(&prepared.row_inputs).enumerate()
                {
                    let depends = matches!(key.id.as_str(), "artifact" | "html");
                    let next = RowMeasurementKey {
                        dependencies_revision: row_dependency_revision(view, slot.snapshot(), cx),
                        ..key.clone()
                    };
                    assert_eq!(
                        next != previous[index],
                        depends && changed,
                        "{}",
                        key.id.as_str()
                    );
                    assert_eq!(next == *key, !depends || !present, "{}", key.id.as_str());
                    // These are the actual shared-key consumers: a cache hit skips
                    // measurement, and matches_input skips rebuilding RowPresentation.
                    assert_eq!(
                        view.layout_store.height(&next).is_some(),
                        !depends || !present
                    );
                    assert_eq!(
                        slot.view.as_ref().unwrap().read(cx).matches_input(&next),
                        !depends || !present
                    );
                    previous[index] = next;
                }
            }
            // Change the real authorization generation while holding all screen
            // publications fixed, isolating the independent artifact fence.
            let generation = client.authorization_connection_generation();
            client.begin_authorization_epoch(Some(("replacement".into(), 1)));
            assert_ne!(generation, client.authorization_connection_generation());
            for (slot, (key, _)) in prepared.slots.iter().zip(&prepared.row_inputs) {
                let next = RowMeasurementKey {
                    dependencies_revision: row_dependency_revision(view, slot.snapshot(), cx),
                    ..key.clone()
                };
                let consumes_output = matches!(key.id.as_str(), "html" | "generated");
                assert_eq!(next != *key, consumes_output);
                assert_eq!(view.layout_store.height(&next).is_none(), consumes_output);
                assert_eq!(
                    !slot.view.as_ref().unwrap().read(cx).matches_input(&next),
                    consumes_output
                );
            }
        });
    }

    #[gpui_kit::test]
    fn repeated_measurement_releases_html_child_after_retirement(cx: &mut TestAppContext) {
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        install_thread_timeline(&client, "a", "initial");
        // Pending HTML still has a retained view and is included in the row's
        // element tree, but cannot start downloads or mount a native WebView.
        client.apply_thread_timeline_page(
            serde_json::from_value(serde_json::json!({
                "workspaceId":"workspace","threadId":"a","projectionVersion":2,
                "blocks":[{"workspaceId":"workspace","threadId":"a","blockId":"html",
                    "turnId":"turn","sortKey":"1","kind":{"kind":"assistant_message",
                        "itemId":"html","text":"Document","htmlPublications":[{
                            "workspaceId":"workspace","threadId":"a","turnId":"turn",
                            "callId":"html-call","title":"Document","artifact":{
                                "artifact_id":"document","version_id":"version","display_name":"Document",
                                "kind":"file","mime_type":"text/html","size_bytes":10,
                                "sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                "status":"pending"
                            }
                        }]}}],
                "page":{"hasMoreBefore":false,"hasMoreAfter":false}
            }))
            .unwrap(),
            TopLevelPageMergeMode::Reset,
        );
        let (registrar, deliver) = binding_router(client.clone());
        let (root, cx) = cx.add_window_view(|window, cx| {
            Root::new(
                ThreadView::new(
                    ThreadViewConfig::new(
                        client.clone(),
                        "a".into(),
                        registrar,
                        Arc::new(ThreadPorts),
                        Arc::new(ThreadPorts),
                        Arc::new(ThreadPorts),
                    ),
                    window,
                    cx,
                ),
                window,
                cx,
            )
        });
        deliver();
        cx.run_until_parked();
        let thread = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<ThreadView>().unwrap()
        });
        let timeline = thread.read_with(cx, |view, _| view.timeline_for_test());
        // Mount the list to obtain its pane width, then measure and commit the
        // initial publication before capturing the child created at commit.
        cx.update(|window, cx| window.draw(cx).clear(cx));
        cx.run_until_parked();
        cx.update(|window, cx| {
            timeline.update(cx, |view, cx| {
                let bounds = view.thread_timeline_view_state.viewport;
                super::super::controller::DesktopTimelineController::viewport(
                    view, bounds, window, cx,
                );
                cx.notify();
            });
            window.draw(cx).clear(cx);
        });
        cx.run_until_parked();
        let (id, child) = timeline.read_with(cx, |view, cx| {
            let prepared = view.thread_timeline_view_state.prepared.as_ref().unwrap();
            let slot = prepared
                .slots
                .iter()
                .find(|slot| slot.snapshot().id().as_str() == "html")
                .unwrap();
            let row = slot.view.as_ref().unwrap().read(cx);
            assert_eq!(row.presentation.html.len(), 1);
            (
                slot.snapshot().id().clone(),
                row.presentation.html[0].downgrade(),
            )
        });
        for _ in 0..2 {
            cx.update(|window, cx| {
                timeline.update(cx, |view, cx| {
                    // Reconciliation runs in update with the existing HTML
                    // child, so this must exercise measurement, not a cache hit.
                    view.layout_store.invalidate_row(&id);
                    view.reconcile_timeline(window, cx);
                    assert!(view.measurement_coordinator.draw.is_some());
                    cx.notify();
                });
                window.draw(cx).clear(cx);
            });
            cx.run_until_parked();
            timeline.read_with(cx, |view, _| {
                assert!(view.measurement_coordinator.draw.is_none());
            });
        }
        assert!(child.upgrade().is_some());
        timeline.update(cx, |view, cx| view.retire_timeline_rows(cx));
        drop(timeline);
        drop(thread);
        drop(root);
        drop(deliver);
        drop(client);
        // Dispose retained frame owners as well as the row registry. Only a
        // leaked temporary measurement element could keep this child alive.
        cx.update(|window, _| window.remove_window());
        cx.run_until_parked();
        assert!(
            child.upgrade().is_none(),
            "measurement retained the retired HTML child"
        );
    }

    fn publish_work(client: &Arc<ClientCore>, revision: i64, extra: bool) {
        let work = serde_json::json!({"turnId":"turn","presentation":"expanded_terminal_no_final","state":"completed",
            "workCount":7,"visibleWorkCount":7,"hiddenWorkCount":0,"hasMoreBefore":false,"hasMoreAfter":false});
        let mut blocks = vec![
            serde_json::json!({"workspaceId":"workspace","threadId":"a","blockId":"work-block",
            "turnId":"turn","sortKey":"1","kind":{"kind":"turn_work","work":work}}),
        ];
        if extra {
            blocks.push(serde_json::json!({"workspaceId":"workspace","threadId":"a","blockId":"extra",
            "turnId":"next","sortKey":"2","kind":{"kind":"user_message","text":"An unrelated message","mode":"Message"}}));
        }
        client.apply_thread_timeline_page(
            serde_json::from_value(serde_json::json!({
            "workspaceId":"workspace","threadId":"a","projectionVersion":1,"blocks":blocks,
            "page":{"hasMoreBefore":false,"hasMoreAfter":false}}))
            .unwrap(),
            TopLevelPageMergeMode::Reset,
        );
        let kinds = [
            ("reasoning", "reasoning"),
            ("commandExecution", "command_execution"),
            ("fileChange", "file_change"),
            ("dynamicToolCall", "dynamic_tool_call"),
            ("webSearch", "web_search"),
            ("webFetch", "web_fetch"),
            ("download", "download"),
        ];
        let items = kinds.into_iter().enumerate().map(|(index,(kind,item_type))| {
            let mut item = serde_json::json!({"type":kind,"id":kind,"toolName":"synthetic","arguments":{"query":"query","url":"https://example.test"},
                "status":"in_progress","command":["synthetic"],"summary":["Thinking about a synthetic example"],"content":["Reasoning body"],
                "outputPolicy":{"llm":{"mode":"summary_only"},"llmRetention":{"mode":"do_not_retain"},
                    "timeline":{"mode":"full","max_bytes":24000},"storage":{"mode":"none"},"recovery":{"mode":"none"},"deltas":{"mode":"disabled"}},
                "display":{"kind":"shell","stdout":"Synthetic body text","truncated":false},"storage":{"kind":"none"}});
            if kind == "webSearch" { item["results"] = serde_json::json!([{ "rank":1,"source":"synthetic","title":"Example result","url":"https://example.test","snippet":"Result description"}]); }
            let changed = kind == "dynamicToolCall" && revision >= 3;
            if changed { item["display"]["stdout"] = serde_json::json!("Changed body"); }
            if changed && revision >= 4 { item["status"] = serde_json::json!("completed"); }
            serde_json::json!({"workItemId":kind,"itemId":kind,"turnId":"turn","orderKey":format!("{index:03}"),
                "sourceSequence":if changed {revision} else {1},"sourceUpdatedAtUnixMicros":if changed {revision} else {1},
                "itemType":item_type,"status":if changed && revision >= 4 {"completed"} else {"running"},"item":item})
        }).collect::<Vec<_>>();
        client.apply_turn_work_page(serde_json::from_value(serde_json::json!({
            "workspaceId":"workspace","threadId":"a","turnId":"turn","projectionVersion":1,
            "sourceHighWatermark":revision,"projectionUpdatedAtUnixMicros":revision,"work":work,"items":items,
            "page":{"hasMoreBefore":false,"hasMoreAfter":false}})).unwrap(),WorkPageMergeMode::Reset);
        client.set_thread_turn_work_expanded("a", "turn", true);
        let _flush = client.subscribe(
            ClientScope::Timeline {
                thread_id: "a".into(),
            },
            std::num::NonZeroUsize::new(8).unwrap(),
        );
    }

    fn publish_turn_work(
        client: &Arc<ClientCore>,
        mode: &str,
        presentation: &str,
        state: &str,
        revision: i64,
    ) {
        let count = if presentation == "expanded_live" {
            0
        } else {
            1
        };
        let mut blocks = vec![
            serde_json::json!({"workspaceId":"workspace","threadId":"a","blockId":"turn:turn:user",
                "turnId":"turn","sortKey":"1","kind":{"kind":"user_message","text":"prompt","mode":mode}}),
            serde_json::json!({"workspaceId":"workspace","threadId":"a","blockId":"turn:turn:work",
            "turnId":"turn","sortKey":"2","kind":{"kind":"turn_work","work":{
                "turnId":"turn","presentation":presentation,"state":state,
                "startedAtUnixMs":100,"elapsedMs":5000,
                "workCount":count,"visibleWorkCount":count,"hiddenWorkCount":0,
                "hasMoreBefore":false,"hasMoreAfter":false
            }}}),
        ];
        if presentation == "collapsed_after_final" && matches!(state, "running" | "completed") {
            blocks.push(serde_json::json!({
                "workspaceId":"workspace","threadId":"a","blockId":"turn:turn:answer",
                "turnId":"turn","sortKey":"3","kind":{"kind":"assistant_message","itemId":"answer",
                    "text":if state == "running" { "" } else { "Done" }, "status":state}
            }));
        }
        assert!(client.apply_thread_timeline_page(
            serde_json::from_value(serde_json::json!({
                "workspaceId":"workspace","threadId":"a","projectionVersion":revision,"blocks":blocks,
                "page":{"hasMoreBefore":false,"hasMoreAfter":false}
            })).unwrap(),
            TopLevelPageMergeMode::Reset,
        ));
        // This test client has no presentation worker. A subscription materializes
        // the new revision synchronously before the binding router delivers it.
        let _flush = client.subscribe(
            ClientScope::Timeline {
                thread_id: "a".into(),
            },
            std::num::NonZeroUsize::new(8).unwrap(),
        );
    }

    #[test]
    fn only_active_child_media_turns_replace_the_elapsed_indicator() {
        for (mode, state, presentation, placeholder) in [
            ("Image", "starting", "expanded_live", true),
            ("Video", "running", "expanded_live", true),
            ("Speech", "running", "expanded_live", true),
            ("Speech", "starting", "collapsed_after_final", true),
            ("Speech", "completed", "collapsed_after_final", false),
            ("Video", "stalled", "expanded_live", false),
            ("Agent", "running", "expanded_live", false),
            ("Chat", "running", "expanded_live", false),
            ("Image", "starting", "collapsed_after_final", true),
            ("Image", "running", "collapsed_after_final", true),
            ("Video", "running", "collapsed_after_final", true),
            ("Video", "completed", "collapsed_after_final", false),
            ("Video", "stalled", "collapsed_after_final", false),
            (
                "Video",
                "waiting_for_approval",
                "collapsed_after_final",
                false,
            ),
            ("Image", "failed", "expanded_terminal_no_final", false),
            ("Agent", "running", "collapsed_after_final", false),
        ] {
            let client = Arc::new(ClientCore::new());
            install_thread_timeline(&client, "a", "message");
            publish_turn_work(&client, mode, presentation, state, 2);
            let scope = ClientScope::Timeline {
                thread_id: "a".into(),
            };
            let snapshot = client
                .snapshot(&scope)
                .unwrap()
                .snapshot()
                .payload::<pioneer_client::timeline::presentation::TimelineSnapshot>()
                .unwrap();
            let live = presentation == "expanded_live";
            if presentation == "collapsed_after_final" && matches!(state, "running" | "completed") {
                assert_eq!(
                    snapshot.rows().len(),
                    if placeholder { 2 } else { 3 },
                    "{mode} {state}"
                );
            }
            let row = snapshot
                .rows()
                .iter()
                .find(|row| match row.value() {
                    TimelineRenderRow::Timeline(TimelineRow {
                        kind: TimelineRowKind::RunningTurn(_),
                        ..
                    }) => live,
                    TimelineRenderRow::Timeline(TimelineRow {
                        kind: TimelineRowKind::TurnWorkToggle(group),
                        ..
                    }) => !live && group.elapsed_ms == Some(5000),
                    _ => false,
                })
                .expect("expected work indicator");
            let child = RowActivityInput::for_row(row, true);
            assert_eq!(row.is_running_speech(), mode == "Speech" && placeholder);
            assert_eq!(
                child.media_placeholder, placeholder,
                "{mode} {state} {presentation}"
            );
            assert_eq!(child.started_at, (live && !placeholder).then_some(100));
            let parent = RowActivityInput::for_row(row, false);
            assert!(!parent.media_placeholder);
            assert_eq!(parent.started_at, live.then_some(100));
        }
    }

    #[gpui_kit::test]
    fn opening_a_video_child_mid_generation_shows_the_placeholder_until_completion(
        cx: &mut TestAppContext,
    ) {
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        client.upsert_thread(serde_json::from_value(serde_json::json!({
            "created_at":1,"id":"a","mode":"Video","model":"synthetic-model",
            "model_provider":"synthetic-provider","origin_kind":"task_run","preview":"",
            "sidebar_visibility":"hidden","status":"Active","turns":[],"updated_at":2,"workspace_id":"workspace"
        })).unwrap());
        publish_turn_work(&client, "Video", "collapsed_after_final", "running", 1);
        let (registrar, deliver) = binding_router(client.clone());
        let mut timeline = None;
        let (_, cx) = cx.add_window_view(|window, cx| {
            let thread = ThreadView::new(
                ThreadViewConfig::new(
                    client.clone(),
                    "a".into(),
                    registrar,
                    Arc::new(ThreadPorts),
                    Arc::new(ThreadPorts),
                    Arc::new(ThreadPorts),
                ),
                window,
                cx,
            );
            timeline = Some(thread.read(cx).timeline_for_test());
            Root::new(cx.new(|_| NarrowThread(thread)), window, cx)
        });
        let draw = |cx: &mut VisualTestContext| {
            deliver();
            // Row measurement commits on a deferred frame before the list paints.
            for _ in 0..4 {
                cx.run_until_parked();
                cx.update(|window, cx| window.draw(cx).clear(cx));
            }
        };
        draw(cx);
        let bounds = cx
            .debug_bounds("media-generation-placeholder")
            .expect("running video");
        assert_eq!(bounds.size, size(px(324.), px(243.)));
        assert!(cx.debug_bounds("turn-work-group-toggle").is_none());
        timeline.unwrap().read_with(cx, |view, _| {
            let prepared = view.thread_timeline_view_state.prepared.as_ref().unwrap();
            let index = &prepared.layout_index;
            let group = index.grouping().avatar_groups().last().unwrap();
            let (top, bottom) = index.avatar_group_bounds(group).unwrap();
            assert_eq!(group.first_row_index, group.last_row_index);
            assert_eq!(
                bottom - top,
                layout::TIMELINE_AVATAR_SIZE
                    + TimelineRowTopSpacing::Standard.pixels()
                    + bounds.size.height,
                "the avatar must end at the skeleton's bottom edge"
            );
        });

        publish_turn_work(&client, "Video", "collapsed_after_final", "completed", 2);
        draw(cx);
        assert!(cx.debug_bounds("media-generation-placeholder").is_none());
        assert!(cx.debug_bounds("turn-work-group-toggle").is_some());
    }

    #[test]
    fn activity_source_survives_content_updates_but_ends_with_semantic_completion() {
        let client = Arc::new(ClientCore::new());
        install_thread_timeline(&client, "a", "message");
        let snapshot = || {
            client
                .snapshot(&ClientScope::Timeline {
                    thread_id: "a".into(),
                })
                .unwrap()
                .snapshot()
                .payload::<pioneer_client::timeline::presentation::TimelineSnapshot>()
                .unwrap()
        };
        publish_work(&client, 1, false);
        let first = snapshot();
        let first = first
            .rows()
            .iter()
            .find(|row| row.id().as_str() == "dynamicToolCall")
            .unwrap();
        let input = RowActivityInput::for_row(first, false);
        assert!(input.spinner.is_some());
        publish_work(&client, 3, false);
        let changed = snapshot();
        let changed = changed
            .rows()
            .iter()
            .find(|row| row.id().as_str() == "dynamicToolCall")
            .unwrap();
        assert_ne!(first.content_revision(), changed.content_revision());
        assert_eq!(input, RowActivityInput::for_row(changed, false));
        publish_work(&client, 4, false);
        let completed = snapshot();
        let completed = completed
            .rows()
            .iter()
            .find(|row| row.id().as_str() == "dynamicToolCall")
            .unwrap();
        assert!(
            RowActivityInput::for_row(completed, false)
                .spinner
                .is_none()
        );
    }
    // GPUI Kit registers component state by window ID for the lifetime of Root.
    // Replacing Root drops that registration, so swap only the content beneath it.
    struct MeasurementHost(AnyView);
    impl Render for MeasurementHost {
        fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
            self.0.clone()
        }
    }
    fn measurement_window<V: Render>(
        cx: &mut TestAppContext,
        build: impl FnOnce(&mut Window, &mut App) -> Entity<V>,
    ) -> (Entity<MeasurementHost>, &mut VisualTestContext) {
        let (root, cx) = cx.add_window_view(|window, cx| {
            let view = build(window, cx);
            Root::new(cx.new(|_| MeasurementHost(view.into())), window, cx)
        });
        let host = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<MeasurementHost>().unwrap()
        });
        (host, cx)
    }
    fn show_view<V: Render>(
        host: &Entity<MeasurementHost>,
        view: Entity<V>,
        cx: &mut VisualTestContext,
    ) {
        host.update(cx, |host, cx| {
            host.0 = view.into();
            cx.notify();
        });
    }
    struct RowHost {
        row: Entity<TimelineRowView>,
        width: Pixels,
    }
    impl Render for RowHost {
        fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
            div().w(self.width).child(self.row.clone())
        }
    }
    struct MeasurementProbe {
        element: std::rc::Rc<std::cell::RefCell<Option<AnyElement>>>,
        width: AvailableSpace,
        result: std::rc::Rc<std::cell::Cell<Size<Pixels>>>,
    }
    impl Render for MeasurementProbe {
        fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
            let element = self.element.clone();
            let width = self.width;
            let result = self.result.clone();
            canvas(
                move |_, window, cx| {
                    if let Some(mut element) = element.borrow_mut().take() {
                        result.set(element.layout_as_root(
                            size(width, AvailableSpace::MaxContent),
                            window,
                            cx,
                        ));
                    }
                },
                |_, _, _, _| (),
            )
            .size_full()
        }
    }
    fn measure(
        host: &Entity<MeasurementHost>,
        element: AnyElement,
        width: Pixels,
        cx: &mut VisualTestContext,
    ) -> Size<Pixels> {
        measure_space(host, element, AvailableSpace::Definite(width), cx)
    }
    fn measure_space(
        host: &Entity<MeasurementHost>,
        element: AnyElement,
        width: AvailableSpace,
        cx: &mut VisualTestContext,
    ) -> Size<Pixels> {
        let result = std::rc::Rc::new(std::cell::Cell::new(Size::default()));
        let probe = cx.new(|_| MeasurementProbe {
            element: std::rc::Rc::new(std::cell::RefCell::new(Some(element))),
            width,
            result: result.clone(),
        });
        show_view(host, probe, cx);
        cx.update(|window, cx| window.draw(cx).clear(cx));
        cx.run_until_parked();
        result.get()
    }
    #[gpui_kit::test]
    fn elapsed_uses_intrinsic_width_and_keeps_long_labels_on_one_line(cx: &mut TestAppContext) {
        use super::super::running_indicator::{ElapsedPlacement, RunningElapsedView};
        cx.update(gpui_kit::init);
        let (host, cx) = measurement_window(cx, |_, cx| cx.new(|_| Empty));
        for placement in [
            ElapsedPlacement::Inline,
            ElapsedPlacement::Running { show_dino: true },
            ElapsedPlacement::Running { show_dino: false },
        ] {
            let elapsed = cx.new(|_| {
                RunningElapsedView::new(
                    pioneer_client::timeline::labels::now_unix_ms() - 1_234_567 * 3_600_000,
                    placement,
                )
            });
            elapsed.update(cx, |view, cx| view.set_visible(true, cx));
            // Use the same header container for both measurements, including
            // the running label's existing bottom margin.
            let intrinsic = measure_space(
                &host,
                gpui_kit::component::h_flex()
                    .child(elapsed.clone())
                    .into_any_element(),
                AvailableSpace::MaxContent,
                cx,
            );
            assert!(
                intrinsic.width > px(70.),
                "long elapsed must grow to fit its text: {intrinsic:?}"
            );
            let narrow = measure(
                &host,
                gpui_kit::component::h_flex()
                    .child(elapsed.clone())
                    .into_any_element(),
                px(70.),
                cx,
            );
            assert_eq!(
                narrow.height, intrinsic.height,
                "elapsed must not wrap in a narrow header"
            );
            elapsed.update(cx, |view, cx| view.set_visible(false, cx));
        }
    }
    struct Empty;
    impl Render for Empty {
        fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
            div()
        }
    }
    struct NarrowThread(Entity<ThreadView>);
    impl Render for NarrowThread {
        fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
            div().w(px(480.)).h_full().child(self.0.clone())
        }
    }
    #[gpui_kit::test]
    fn first_row_paint_uses_pane_width_instead_of_window_width(cx: &mut TestAppContext) {
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        install_thread_timeline(&client, "a", "A message in a narrow pane");
        let (registrar, deliver) = binding_router(client.clone());
        let mut timeline = None;
        let (_, cx) = cx.add_window_view(|window, cx| {
            let thread = ThreadView::new(
                ThreadViewConfig::new(
                    client.clone(),
                    "a".into(),
                    registrar,
                    Arc::new(ThreadPorts),
                    Arc::new(ThreadPorts),
                    Arc::new(ThreadPorts),
                ),
                window,
                cx,
            );
            timeline = Some(thread.read(cx).timeline_for_test());
            Root::new(cx.new(|_| NarrowThread(thread)), window, cx)
        });
        deliver();
        cx.run_until_parked();
        let timeline = timeline.unwrap();
        let mut painted = false;
        for _ in 0..6 {
            cx.update(|window, cx| window.draw(cx).clear(cx));
            cx.run_until_parked();
            timeline.read_with(cx, |view, cx| {
                if let Some(prepared) = &view.thread_timeline_view_state.prepared {
                    for slot in &prepared.slots {
                        if let Some(owner) = &slot.view {
                            if owner.read(cx).render_counts(cx).0 > 0 {
                                painted = true;
                                assert_eq!(prepared.list_width, px(480.));
                                assert_eq!(owner.read(cx).presentation.key.content_width, px(480.));
                            }
                        }
                    }
                }
            });
        }
        assert!(painted, "the actual retained message must paint");
        // Reuse the actual retained row and renderer; a callback-shaped unit
        // test alone cannot establish that GPUI production rendering emits it.
        let _lock = crate::test_support::UPDATE_OBSERVATION_LOCK.lock().unwrap();
        let old = pioneer_observability::telemetry_enabled();
        pioneer_observability::set_telemetry_enabled(true);
        let (stale, row, generation, target) = cx.update(|_, cx| {
            timeline.update(cx, |view, cx| {
                use pioneer_observability::updates::{
                    RenderBatch, RenderTarget, RendererBoundary, UpdateContext,
                };
                let prepared = view.thread_timeline_view_state.prepared.as_ref().unwrap();
                let slot = &prepared.slots[0];
                let generation = prepared.model.snapshot.as_ref().unwrap().generation();
                let target = RenderTarget {
                    thread: view.thread_id.clone(),
                    generation,
                    row: slot.snapshot().id().as_str().to_owned(),
                    revision: slot.snapshot().revision(),
                    boundary: RendererBoundary::GpuiRender,
                    part: None,
                };
                let mut newer = target.clone();
                newer.revision += 1;
                let batch = RenderBatch::new(UpdateContext::source(None), [newer]);
                let row = slot.view.as_ref().unwrap().clone();
                row.update(cx, |row, cx| {
                    row.bind_update(batch.clone(), generation, cx);
                    row.set_update_visible(true);
                    cx.notify();
                });
                (batch, row, generation, target)
            })
        });
        cx.update(|window, cx| window.draw(cx).clear(cx));
        cx.run_until_parked();
        assert!(
            stale.is_pending(),
            "painting the old snapshot cannot confirm a newer revision"
        );
        stale.retire(false);
        let batch = cx.update(|_, cx| {
            use pioneer_observability::updates::{RenderBatch, UpdateContext};
            let batch = RenderBatch::new(UpdateContext::source(None), [target.clone()]);
            row.update(cx, |row, cx| {
                row.bind_update(batch.clone(), generation, cx);
                row.set_update_visible(true);
                cx.notify();
            });
            batch
        });
        cx.update(|window, cx| window.draw(cx).clear(cx));
        cx.run_until_parked();
        assert!(
            !batch.observe(
                &target,
                pioneer_observability::updates::RendererBoundary::GpuiRender
            ),
            "the actual row render must have consumed this exact target already"
        );
        pioneer_observability::set_telemetry_enabled(old);
    }
    #[gpui_kit::test]
    fn large_work_history_retains_only_visible_expanded_terminals(cx: &mut TestAppContext) {
        const COMMANDS: usize = 128;
        cx.background_executor.allow_parking();
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        install_thread_timeline(&client, "a", "message");
        let output = "history line\n".repeat(1500);
        let work = serde_json::json!({"turnId":"turn","presentation":"expanded_terminal_no_final",
            "state":"completed","workCount":COMMANDS,"visibleWorkCount":COMMANDS,"hiddenWorkCount":0,
            "hasMoreBefore":false,"hasMoreAfter":false});
        client.apply_thread_timeline_page(
            serde_json::from_value(serde_json::json!({
                "workspaceId":"workspace","threadId":"a","projectionVersion":1,
                "blocks":[{"workspaceId":"workspace","threadId":"a","blockId":"work-block",
                    "turnId":"turn","sortKey":"1","kind":{"kind":"turn_work","work":work}}],
                "page":{"hasMoreBefore":false,"hasMoreAfter":false}
            }))
            .unwrap(),
            TopLevelPageMergeMode::Reset,
        );
        let items = (0..COMMANDS).map(|index| {
            let id = format!("command-{index:03}");
            serde_json::json!({"workItemId":id,"itemId":id,"turnId":"turn","orderKey":format!("{index:03}"),
                "sourceSequence":1,"sourceUpdatedAtUnixMicros":1,"itemType":"command_execution","status":"completed",
                "item":{"type":"commandExecution","id":id,"toolName":"synthetic","arguments":{},
                    "status":"completed","command":["synthetic"],
                    "outputPolicy":{"llm":{"mode":"summary_only"},"llmRetention":{"mode":"do_not_retain"},
                        "timeline":{"mode":"full","max_bytes":24000},"storage":{"mode":"none"},
                        "recovery":{"mode":"none"},"deltas":{"mode":"disabled"}},
                    "display":{"kind":"shell","stdout":output,"truncated":false},"storage":{"kind":"none"}}})
        }).collect::<Vec<_>>();
        client.apply_turn_work_page(
            serde_json::from_value(serde_json::json!({
                "workspaceId":"workspace","threadId":"a","turnId":"turn","projectionVersion":1,
                "sourceHighWatermark":1,"projectionUpdatedAtUnixMicros":1,"work":work,"items":items,
                "page":{"hasMoreBefore":false,"hasMoreAfter":false}
            }))
            .unwrap(),
            WorkPageMergeMode::Reset,
        );
        client.set_thread_turn_work_expanded("a", "turn", true);
        let (registrar, deliver) = binding_router(client.clone());
        let (root, cx) = cx.add_window_view(|window, cx| {
            Root::new(
                ThreadView::new(
                    ThreadViewConfig::new(
                        client.clone(),
                        "a".into(),
                        registrar,
                        Arc::new(ThreadPorts),
                        Arc::new(ThreadPorts),
                        Arc::new(ThreadPorts),
                    ),
                    window,
                    cx,
                ),
                window,
                cx,
            )
        });
        deliver();
        cx.run_until_parked();
        for _ in 0..4 {
            cx.update(|window, cx| window.draw(cx).clear(cx));
            cx.run_until_parked();
        }
        let thread = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<ThreadView>().unwrap()
        });
        let timeline = thread.read_with(cx, |view, _| view.timeline_for_test());
        let terminals = |cx: &gpui_kit::VisualTestContext| {
            timeline.read_with(cx, |view, cx| {
                view.row_registry
                    .slots()
                    .iter()
                    .filter_map(|slot| slot.terminal_for_test(cx))
                    .map(|terminal| terminal.downgrade())
                    .collect::<Vec<_>>()
            })
        };
        timeline.read_with(cx, |view, _| {
            assert_eq!(
                view.row_registry
                    .slots()
                    .iter()
                    .filter(|s| s.snapshot().item().is_some())
                    .count(),
                COMMANDS
            );
        });
        assert!(
            terminals(cx).is_empty(),
            "collapsed history must not allocate terminal grids"
        );
        // Simulate the viewport advancing through the entire loaded history. All
        // commands remain expanded, as when returning to previously opened rows.
        let mut previous: Vec<gpui_kit::WeakEntity<terminal::TerminalView>> = Vec::new();
        for index in 0..COMMANDS {
            let id = format!("command-{index:03}");
            cx.update(|window, cx| {
                timeline.update(cx, |view, cx| {
                    super::super::controller::DesktopTimelineController::expand(
                        view, &id, window, cx,
                    );
                })
            });
            for _ in 0..2 {
                cx.update(|window, cx| window.draw(cx).clear(cx));
                cx.run_until_parked();
            }
            timeline.update(cx, |view, cx| {
                view.set_row_terminals_visible(&[id].into_iter().collect(), cx)
            });
            cx.run_until_parked();
            assert!(
                previous.iter().all(|terminal| terminal.upgrade().is_none()),
                "offscreen terminal survived"
            );
            previous = terminals(cx);
            assert_eq!(
                previous.len(),
                1,
                "terminal count must follow viewport, not loaded history"
            );
        }
        // Re-enter the first command: its full source still exists and can be replayed.
        timeline.update(cx, |view, cx| {
            view.set_row_terminals_visible(&["command-000".to_owned()].into_iter().collect(), cx)
        });
        cx.run_until_parked();
        assert!(previous.iter().all(|terminal| terminal.upgrade().is_none()));
        previous = terminals(cx);
        assert_eq!(previous.len(), 1);
        timeline.read_with(cx, |view, cx| {
            let slot = view
                .row_registry
                .slots()
                .into_iter()
                .find(|s| s.snapshot().id().as_str() == "command-000")
                .unwrap();
            let item = slot.snapshot().item().unwrap();
            assert_eq!(
                serde_json::to_value(&item.item).unwrap()["display"]["stdout"],
                output
            );
            let terminal = slot.terminal_for_test(cx).unwrap();
            assert!(
                terminal.read(cx).dimensions().1 >= 1500,
                "full output grid is preserved when reopened"
            );
        });
        cx.update(|window, cx| {
            timeline.update(cx, |view, cx| {
                super::super::controller::DesktopTimelineController::expand(
                    view,
                    "command-000",
                    window,
                    cx,
                );
            })
        });
        for _ in 0..2 {
            cx.update(|window, cx| window.draw(cx).clear(cx));
            cx.run_until_parked();
        }
        timeline.update(cx, |view, cx| {
            view.set_row_terminals_visible(&["command-000".to_owned()].into_iter().collect(), cx)
        });
        cx.run_until_parked();
        assert!(
            previous.iter().all(|terminal| terminal.upgrade().is_none()),
            "collapsing a visible command must release its grid"
        );
        assert!(terminals(cx).is_empty());
        timeline.update(cx, |view, cx| {
            view.set_row_terminals_visible(&["command-127".to_owned()].into_iter().collect(), cx)
        });
        previous = terminals(cx);
        assert_eq!(previous.len(), 1);
        cx.update(|window, cx| thread.update(cx, |view, cx| view.set_visible(false, window, cx)));
        cx.run_until_parked();
        assert!(previous.iter().all(|terminal| terminal.upgrade().is_none()));
        assert!(terminals(cx).is_empty());
    }

    #[gpui_kit::test]
    fn command_terminals_are_released_when_thread_is_hidden(cx: &mut TestAppContext) {
        cx.background_executor.allow_parking();
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        install_thread_timeline(&client, "a", "message");
        publish_work(&client, 1, false);
        let (registrar, deliver) = binding_router(client.clone());
        let (root, cx) = cx.add_window_view(|window, cx| {
            Root::new(
                ThreadView::new(
                    ThreadViewConfig::new(
                        client.clone(),
                        "a".into(),
                        registrar,
                        Arc::new(ThreadPorts),
                        Arc::new(ThreadPorts),
                        Arc::new(ThreadPorts),
                    ),
                    window,
                    cx,
                ),
                window,
                cx,
            )
        });
        deliver();
        cx.run_until_parked();
        for _ in 0..4 {
            cx.update(|window, cx| window.draw(cx).clear(cx));
            cx.run_until_parked();
        }
        let thread = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<ThreadView>().unwrap()
        });
        let timeline = thread.read_with(cx, |view, _| view.timeline_for_test());
        cx.update(|window, cx| {
            timeline.update(cx, |view, cx| {
                super::super::controller::DesktopTimelineController::dispatch(
                    view,
                    &super::super::controller::TimelineAction::Expand {
                        entry_id: "commandExecution".into(),
                    },
                    window,
                    cx,
                );
            })
        });
        for _ in 0..3 {
            cx.update(|window, cx| window.draw(cx).clear(cx));
            cx.run_until_parked();
        }
        timeline.update(cx, |view, cx| {
            view.set_row_terminals_visible(
                &["commandExecution".to_owned()].into_iter().collect(),
                cx,
            )
        });
        let terminals = timeline.read_with(cx, |view, cx| {
            view.row_registry
                .slots()
                .iter()
                .filter_map(|slot| {
                    slot.view.as_ref().and_then(|row| {
                        row.read(cx)
                            .presentation
                            .terminal
                            .as_ref()
                            .map(|t| t.view.downgrade())
                    })
                })
                .collect::<Vec<_>>()
        });
        assert!(
            !terminals.is_empty(),
            "fixture must create a command terminal"
        );
        cx.update(|window, cx| thread.update(cx, |view, cx| view.set_visible(false, window, cx)));
        cx.run_until_parked();
        for terminal in terminals {
            assert!(
                terminal.upgrade().is_none(),
                "hidden thread retains the terminal through its row or body"
            );
        }
    }

    #[gpui_kit::test]
    fn row_owners_survive_insert_and_resize_and_drop_with_thread(cx: &mut TestAppContext) {
        cx.background_executor.allow_parking();
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        install_thread_timeline(&client, "a", "message");
        publish_work(&client, 1, false);
        let (registrar, deliver) = binding_router(client.clone());
        let (root, cx) = cx.add_window_view(|window, cx| {
            Root::new(
                ThreadView::new(
                    ThreadViewConfig::new(
                        client.clone(),
                        "a".into(),
                        registrar,
                        Arc::new(ThreadPorts),
                        Arc::new(ThreadPorts),
                        Arc::new(ThreadPorts),
                    ),
                    window,
                    cx,
                ),
                window,
                cx,
            )
        });
        deliver();
        cx.run_until_parked();
        for _ in 0..4 {
            cx.update(|window, cx| window.draw(cx).clear(cx));
            cx.run_until_parked();
        }
        let thread = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<ThreadView>().unwrap()
        });
        let timeline = thread.read_with(cx, |view, _| view.timeline_for_test());
        let before = timeline.read_with(cx, |view, cx| {
            view.row_registry
                .slots()
                .iter()
                .map(|slot| {
                    let owner = slot.view.as_ref().unwrap();
                    (
                        slot.snapshot().id().clone(),
                        owner.entity_id(),
                        owner.downgrade(),
                        owner.read(cx).render_counts(cx),
                    )
                })
                .collect::<Vec<_>>()
        });
        publish_work(&client, 2, true);
        deliver();
        cx.run_until_parked();
        for _ in 0..4 {
            cx.update(|window, cx| window.draw(cx).clear(cx));
            cx.run_until_parked();
        }
        timeline.read_with(cx, |view, cx| {
            for (id, identity, _, counts) in &before {
                let owner = view.row_registry.get(id).unwrap().view.as_ref().unwrap();
                assert_eq!(owner.entity_id(), *identity, "insertion replaced {id:?}");
                assert_eq!(
                    owner.read(cx).render_counts(cx).1,
                    counts.1,
                    "insertion rebuilt unchanged body {id:?}"
                );
            }
        });
        for width in [420., 960., 650., 420.] {
            cx.simulate_resize(size(px(width), px(700.)));
            for _ in 0..5 {
                cx.update(|window, cx| window.draw(cx).clear(cx));
                cx.run_until_parked();
            }
            timeline.read_with(cx, |view, cx| {
                let prepared = view.thread_timeline_view_state.prepared.as_ref().unwrap();
                assert_eq!(
                    prepared.list_width,
                    view.thread_timeline_view_state
                        .viewport
                        .size
                        .width
                        .max(px(280.))
                );
                for slot in &prepared.slots {
                    assert_eq!(
                        slot.view
                            .as_ref()
                            .unwrap()
                            .read(cx)
                            .presentation
                            .key
                            .content_width,
                        prepared.content_width
                    );
                }
                for (id, identity, _, _) in &before {
                    assert_eq!(
                        view.row_registry
                            .get(id)
                            .unwrap()
                            .view
                            .as_ref()
                            .unwrap()
                            .entity_id(),
                        *identity
                    );
                }
            });
        }
        timeline.update(cx, |view, cx| view.retire_timeline_rows(cx));
        cx.run_until_parked();
        for (_, _, weak, _) in before {
            assert!(
                weak.upgrade().is_none(),
                "row must not retain its parent through a cycle"
            );
        }
    }
    #[gpui_kit::test]
    fn all_work_families_keep_inline_geometry_and_retained_identity_without_scene_cache(
        cx: &mut TestAppContext,
    ) {
        cx.background_executor.allow_parking();
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        install_thread_timeline(&client, "a", "message");
        publish_work(&client, 1, false);
        let (registrar, deliver) = binding_router(client.clone());
        let (host, cx) = measurement_window(cx, |window, cx| {
            ThreadView::new(
                ThreadViewConfig::new(
                    client.clone(),
                    "a".into(),
                    registrar,
                    Arc::new(ThreadPorts),
                    Arc::new(ThreadPorts),
                    Arc::new(ThreadPorts),
                ),
                window,
                cx,
            )
        });
        deliver();
        cx.run_until_parked();
        for _ in 0..4 {
            cx.update(|window, cx| window.draw(cx).clear(cx));
            cx.run_until_parked();
        }
        let thread = host.read_with(cx, |host, _| {
            host.0.clone().downcast::<ThreadView>().unwrap()
        });
        let timeline = thread.read_with(cx, |view, _| view.timeline_for_test());
        let slots = timeline.read_with(cx, |view, _| view.row_registry.slots());
        let rows = slots
            .iter()
            .filter_map(|s| s.view.clone())
            .filter(|v| v.read_with(cx, |v, _| v.presentation.supports_body()))
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 7, "every work item must have a retained owner");
        for row in rows {
            for width in [px(320.), px(600.), px(760.)] {
                // Measure the unchanged inline presentation and the retained version at
                // the same actual width. Retained bodies must not invent geometry.
                let mut input = row.read_with(cx, |view, _| view.presentation.clone());
                input.key.content_width = width;
                input.key.expanded = true;
                input.body = None;
                let (_, body_width, body) = cx.update(|_, cx| input.body_measurement(cx).unwrap());
                let height = measure(&host, body, body_width, cx).height;
                assert!(
                    height > px(0.),
                    "nonempty body must reserve height: {:?}",
                    input.snapshot.id()
                );
                let natural_element = cx.update(|_, cx| input.render(cx));
                let natural = measure(&host, natural_element, width, cx);
                row.update(cx, |view, cx| view.synchronize(input, Some(height), cx));
                let retained_input = row.read_with(cx, |view, _| view.presentation.clone());
                let retained_element = cx.update(|_, cx| retained_input.render(cx));
                let retained = measure(&host, retained_element, width, cx);
                assert!(
                    (natural.height - retained.height).abs() < px(1.),
                    "at {width:?}: natural {natural:?}, retained {retained:?}"
                );
                assert_eq!(natural.width, retained.width);
                row.update(cx, |view, cx| view.set_visible(true, cx));
                let row_host = cx.new(|_| RowHost {
                    row: row.clone(),
                    width,
                });
                show_view(&host, row_host, cx);
                cx.run_until_parked();
                cx.update(|window, cx| window.draw(cx).clear(cx));
                cx.run_until_parked();
                let retained_body = row.read_with(cx, |v, _| {
                    v.presentation.body.as_ref().unwrap().0.entity_id()
                });
                let prepared_snapshot = row.read_with(cx, |v, _| v.presentation.snapshot.clone());
                // The retained indicator owns Spinner's frame request. Fast
                // can redraw that child while reusing its row and body.
                let spinner = row.read_with(cx, |v, _| {
                    v.presentation
                        .spinner
                        .clone()
                        .expect("running work spinner")
                });
                let before = spinner.read_with(cx, |v, _| v.renders);
                let callbacks = cx.update(|window, cx| window.simulate_next_frame(cx));
                assert!(callbacks > 0, "stock Spinner must schedule a frame");
                cx.update(|window, cx| window.draw(cx).clear(cx));
                cx.run_until_parked();
                let after = spinner.read_with(cx, |v, _| v.renders);
                assert!(after > before, "Spinner must render its frame at {width:?}");
                row.read_with(cx, |v, _| {
                    assert_eq!(
                        v.presentation.body.as_ref().unwrap().0.entity_id(),
                        retained_body
                    );
                    assert!(
                        Arc::ptr_eq(&v.presentation.snapshot, &prepared_snapshot),
                        "animation cannot reprepare semantic input"
                    );
                });
                row.update(cx, |v, cx| v.set_visible(false, cx));
                cx.update(|window, cx| window.draw(cx).clear(cx));
                cx.run_until_parked();
                cx.update(|window, cx| {
                    window.simulate_next_frame(cx);
                    window.draw(cx).clear(cx);
                });
                cx.run_until_parked();
                assert_eq!(
                    cx.update(|window, cx| window.simulate_next_frame(cx)),
                    0,
                    "no successor after suspension"
                );
            }
        }
    }
}
