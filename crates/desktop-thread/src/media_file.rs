//! Version-pinned media tiles and file viewer content.
use crate::audio_player::{AudioPlayer, Clip};
use crate::screen::{ThreadScreenEvent, TimelineView};
use crate::video_player::{PlayerEvent, VideoPlayer};
use gpui_kit::{
    component::{
        IconName,
        button::{Button, ButtonVariants},
        theme::ActiveTheme,
    },
    prelude::*,
    *,
};
use pioneer_client::{
    artifacts::{
        ArtifactKind, ArtifactRef,
        workflow::{ArtifactActionIdentity, ArtifactActionKind},
    },
    composer::attachments::{
        ComposerAttachment, ComposerAttachmentKind, ComposerAttachmentUploadState,
    },
    core::{ClientCore, ClientTransitionOutcome},
};
use std::{path::PathBuf, sync::Arc};

#[derive(Clone)]
pub(crate) enum MediaPreview {
    Local(PathBuf),
    Artifact {
        artifact: ArtifactRef,
        verified_path: Option<PathBuf>,
    },
}

impl MediaPreview {
    pub(crate) fn for_attachment(attachment: &ComposerAttachment) -> Option<Self> {
        if attachment.kind != ComposerAttachmentKind::Image {
            return None;
        }
        if attachment.path.starts_with("artifact://") {
            let ComposerAttachmentUploadState::Uploaded { artifact } = &attachment.upload_state
            else {
                return None;
            };
            return Some(Self::Artifact {
                artifact: artifact.clone(),
                verified_path: None,
            });
        }
        Some(Self::Local(attachment.path.clone().into()))
    }
}

/// A viewer-local channel. Dropping the shell's subscription disconnects a
/// retiring WebView even if GPUI retains its last frame for another draw.
#[derive(Default)]
pub struct FileViewerControls {
    pub close_label: String,
    pub embedded_close: bool,
}

pub struct CloseFileViewer;
impl EventEmitter<CloseFileViewer> for FileViewerControls {}

pub fn media_icon_button(button: Button, cx: &App) -> Div {
    div().rounded_full().shadow_md().child(
        button
            .primary()
            .rounded_full()
            .bg(cx.theme().foreground)
            .text_color(cx.theme().background),
    )
}

impl TimelineView {
    pub(crate) fn preview_media(&mut self, media: MediaPreview, cx: &mut Context<Self>) {
        if !self.thread_timeline_view_state.visible {
            return;
        }
        let controls = cx.new(|_| FileViewerControls::default());
        let content: AnyView = match media {
            MediaPreview::Local(path) => cx.new(|_| LocalImage(path)).into(),
            MediaPreview::Artifact {
                artifact,
                verified_path,
            } => {
                if !self.can_preview_artifact(&artifact.artifact_id) {
                    return;
                }
                self.previewed_artifact_id = Some(artifact.artifact_id.clone());
                if let Some(path) = verified_path {
                    cx.new(|_| LocalImage(path)).into()
                } else {
                    cx.new(|cx| {
                        let mut media = ArtifactMedia::new(
                            self.client.clone(),
                            self.thread_id.clone(),
                            self.files.runtime_root().into_path_buf(),
                            artifact,
                            MediaPlacement::Viewer(controls.clone()),
                        );
                        media.set_visible(true, cx);
                        media
                    })
                    .into()
                }
            }
        };
        cx.emit(ThreadScreenEvent::OpenFileViewer(content, controls));
    }
}

struct LocalImage(PathBuf);

impl Render for LocalImage {
    fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        full_image(self.0.clone())
    }
}

fn full_image(source: impl Into<ImageSource>) -> AnyElement {
    // Keep the image's intrinsic aspect ratio out of the viewer's layout.
    // Contain then fits the original into the actual viewport on every resize.
    img(source)
        .debug_selector(|| "file-viewer-image".into())
        .absolute()
        .inset_0()
        .size_full()
        .object_fit(ObjectFit::Contain)
        .with_fallback(|| {
            div()
                .size_full()
                .flex()
                .items_center()
                .justify_center()
                .child(crate::artifacts::artifact_error("local_copy_invalid"))
                .into_any_element()
        })
        .into_any_element()
}

pub(crate) enum MediaPlacement {
    Timeline(WeakEntity<TimelineView>),
    Viewer(Entity<FileViewerControls>),
}

pub(crate) struct ArtifactMedia {
    placement: MediaPlacement,
    client: Arc<ClientCore>,
    thread: String,
    runtime: PathBuf,
    artifact: ArtifactRef,
    generation: u64,
    action: Option<ArtifactActionIdentity>,
    download: Option<Task<()>>,
    path: Option<PathBuf>,
    video_file: Option<std::fs::File>,
    audio: Option<Entity<AudioPlayer>>,
    player: Option<VideoPlayer>,
    player_events: Option<Task<()>>,
    error: Option<String>,
}

impl ArtifactMedia {
    pub(crate) fn new(
        client: Arc<ClientCore>,
        thread: String,
        runtime: PathBuf,
        artifact: ArtifactRef,
        placement: MediaPlacement,
    ) -> Self {
        let generation = client.authorization_connection_generation();
        Self {
            placement,
            client,
            thread,
            runtime,
            artifact,
            generation,
            action: None,
            download: None,
            path: None,
            video_file: None,
            audio: None,
            player: None,
            player_events: None,
            error: None,
        }
    }
    pub(crate) fn matches(&self, thread: &str, artifact: &ArtifactRef, generation: u64) -> bool {
        self.thread == thread
            && self.generation == generation
            && self.artifact.artifact_id == artifact.artifact_id
            && self.artifact.version_id == artifact.version_id
            && self.artifact.kind == artifact.kind
            && self.artifact.mime_type == artifact.mime_type
            && self.artifact.sha256 == artifact.sha256
            && self.artifact.size_bytes == artifact.size_bytes
    }

    pub(crate) fn is_audio(&self) -> bool {
        self.artifact.kind == ArtifactKind::Audio
    }
    pub(crate) fn is_video(&self) -> bool {
        self.artifact.kind == ArtifactKind::Video
    }

    // Measuring a row also renders its image. Only a visible tile or an
    // explicitly opened preview may acquire an action for this exact version.
    pub(crate) fn set_visible(&mut self, visible: bool, cx: &mut Context<Self>) {
        if self.is_video() && matches!(&self.placement, MediaPlacement::Timeline(_)) {
            // Only opening a clip may start a potentially large transfer.
            return;
        }
        if !visible {
            if let Some(audio) = self.audio.take() {
                audio.update(cx, |player, _| player.pause());
                self.path = None;
            }
            self.cancel();
            if self.error.as_deref() == Some("cancelled") {
                self.error = None;
            }
        } else if self.path.is_none() && self.download.is_none() && self.error.is_none() {
            self.load(cx);
        }
    }

    fn cancel(&mut self) {
        self.download = None;
        if let Some(id) = self.action.take() {
            self.client.cancel_artifact_action(&id);
        }
    }

    fn open_video(
        &mut self,
        file: std::fs::File,
        controls: Entity<FileViewerControls>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> wry::Result<()> {
        let mime = if self.artifact.mime_type.as_deref() == Some("video/webm") {
            "video/webm"
        } else {
            "video/mp4"
        };
        let label = controls.read(cx).close_label.clone();
        crate::audio_player::interrupt(cx);
        let (player, events) = VideoPlayer::new(file, mime, &label, window, cx)?;
        self.player = Some(player);
        self.listen_to_player(controls, events, cx);
        Ok(())
    }

    fn listen_to_player(
        &mut self,
        controls: Entity<FileViewerControls>,
        mut events: tokio::sync::mpsc::Receiver<PlayerEvent>,
        cx: &mut Context<Self>,
    ) {
        self.player_events = Some(cx.spawn(async move |view, cx| {
            // Only the local player page has a deadline, never the video download.
            let first = tokio::select! {
                event = events.recv() => event,
                _ = cx.background_executor().timer(std::time::Duration::from_secs(10)) => None,
            };
            if first == Some(PlayerEvent::Ready) {
                controls.update(cx, |controls, cx| {
                    controls.embedded_close = true;
                    cx.notify();
                });
                while let Some(event) = events.recv().await {
                    if event == PlayerEvent::Close {
                        controls.update(cx, |_, cx| cx.emit(CloseFileViewer));
                        return;
                    }
                }
            }
            let _ = view.update(cx, |view, cx| {
                view.video_failed(&controls, cx);
                cx.notify();
            });
        }));
    }

    fn video_failed(&mut self, controls: &Entity<FileViewerControls>, cx: &mut App) {
        self.player_events = None;
        self.player = None;
        self.path = None;
        self.error = Some("viewer_failed".into());
        if controls.read(cx).embedded_close {
            controls.update(cx, |controls, cx| {
                controls.embedded_close = false;
                cx.notify();
            });
        }
    }

    fn load(&mut self, cx: &mut Context<Self>) {
        let client = self.client.clone();
        if client.authorization_connection_generation() != self.generation {
            self.error = Some("artifact_revoked_or_unavailable".into());
            cx.notify();
            return;
        }
        let artifact = self.artifact.clone();
        let mut changes = client.watch_publications();
        let outcome = client
            .begin_artifact_action(
                self.thread.clone(),
                artifact.artifact_id.clone(),
                artifact.version_id.clone(),
                ArtifactActionKind::Share,
            )
            .outcome();
        if outcome == ClientTransitionOutcome::Noop {
            // Another view or the sidebar owns this action. Never claim or
            // cancel its result. The file cache will reuse its verified bytes.
            let thread = self.thread.clone();
            self.download = Some(cx.spawn(async move |view, cx| {
                while client.artifact_snapshot(&thread).is_some_and(|p| {
                    p.actions.iter().any(|a| {
                        a.identity.artifact_id == artifact.artifact_id
                            && a.identity.version_id == artifact.version_id
                            && a.state.is_active()
                    })
                }) {
                    if changes.changed().await.is_err() {
                        return;
                    }
                }
                let _ = view.update(cx, |view, cx| {
                    view.download = None;
                    view.load(cx);
                });
            }));
            return;
        }
        let identity = client.artifact_snapshot(&self.thread).and_then(|p| {
            p.actions
                .iter()
                .find(|a| {
                    outcome == ClientTransitionOutcome::Changed
                        && a.identity.artifact_id == artifact.artifact_id
                        && a.identity.version_id == artifact.version_id
                        && a.action == ArtifactActionKind::Share
                })
                .map(|a| a.identity.clone())
        });
        let Some(identity) = identity else {
            self.error = Some("artifact_revoked_or_unavailable".into());
            cx.notify();
            return;
        };
        self.action = Some(identity.clone());
        let runtime = self.runtime.clone();
        self.download = Some(cx.spawn(async move |view, cx| {
            let worker = client.clone();
            let operation = identity.clone();
            let video = artifact.kind == ArtifactKind::Video;
            let audio = artifact.kind == ArtifactKind::Audio;
            let downloaded = cx
                .background_spawn(async move {
                    let (_, result) = worker
                        .download_artifact_action(
                            &operation,
                            format!(
                                "{}-{}",
                                if video {
                                    "video"
                                } else if audio {
                                    "audio"
                                } else {
                                    "image"
                                },
                                operation.generation
                            ),
                            runtime,
                        )
                        .map_err(|error| error.code().to_owned())?;
                    if result.artifact_id != artifact.artifact_id
                        || Some(&result.version_id) != artifact.version_id.as_ref()
                        || Some(&result.sha256) != artifact.sha256.as_ref()
                        || Some(result.size_bytes) != artifact.size_bytes
                        || result.size_bytes
                            > (if video {
                                128
                            } else if audio {
                                32
                            } else {
                                24
                            }) * 1024
                                * 1024
                    {
                        return Err("integrity_failed".to_string());
                    }
                    let path = result.local_path.as_path().to_owned();
                    let file = if video {
                        Some(
                            std::fs::File::open(&path)
                                .map_err(|_| "local_copy_invalid".to_owned())?,
                        )
                    } else {
                        None
                    };
                    let clip = if audio {
                        Some(
                            std::fs::File::open(&path)
                                .map_err(|_| "local_copy_invalid".to_owned())
                                .and_then(|f| {
                                    Clip::decode(f).map_err(|_| "viewer_failed".to_owned())
                                })?,
                        )
                    } else {
                        None
                    };
                    Ok((path, file, clip))
                })
                .await;
            let _ = view.update(cx, |view, cx| {
                if view.action.as_ref() != Some(&identity) {
                    return;
                }
                match downloaded {
                    Ok((path, file, clip))
                        if client.claim_artifact_presentation(&identity)
                            && client.complete_artifact_presentation(&identity, None) =>
                    {
                        view.audio = clip.map(|clip| cx.new(|_| AudioPlayer::new(clip)));
                        view.video_file = file;
                        view.path = Some(path);
                    }
                    Ok(_) => view.error = Some("cancelled".into()),
                    Err(code) => {
                        if client.claim_artifact_presentation(&identity) {
                            client.complete_artifact_presentation(&identity, Some(code.clone()));
                        } else {
                            client.fail_artifact_preparation(&identity, code.clone());
                        }
                        view.error = Some(code);
                    }
                }
                view.action = None;
                view.download = None;
                cx.notify();
            });
        }));
    }
}

impl Drop for ArtifactMedia {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl Render for ArtifactMedia {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let container = div()
            .id("artifact-image")
            .w_full()
            .overflow_hidden()
            .flex()
            .items_center();
        let container = match &self.placement {
            MediaPlacement::Timeline(owner) => {
                if self.is_audio() {
                    if let Some(audio) = &self.audio {
                        return container.h_full().child(audio.clone()).into_any_element();
                    }
                    container.h_full()
                } else if self.is_video() {
                    let owner = owner.clone();
                    let artifact = self.artifact.clone();
                    let generation = self.generation;
                    let play = move |_: &ClickEvent, _: &mut Window, cx: &mut App| {
                        cx.stop_propagation();
                        let _ = owner.update(cx, |screen, cx| {
                            if screen.client.authorization_connection_generation() == generation {
                                screen.preview_media(
                                    MediaPreview::Artifact {
                                        artifact: artifact.clone(),
                                        verified_path: None,
                                    },
                                    cx,
                                );
                            }
                        });
                    };
                    return container
                        .h_full()
                        .justify_center()
                        .cursor_pointer()
                        .child(media_icon_button(
                            Button::new("timeline-video-play")
                                .debug_selector(|| "timeline-video-play".into())
                                .icon(IconName::Play)
                                .accessibility_label(t!("chat.video.play").to_string())
                                .on_click(play.clone()),
                            cx,
                        ))
                        .on_click(play)
                        .into_any_element();
                } else {
                    let height = px(360.);
                    let tile = container.max_w(px(560.)).h(height);
                    if let Some(path) = self.path.clone() {
                        let owner = owner.clone();
                        let artifact = self.artifact.clone();
                        let generation = self.generation;
                        // Auto width keeps the visible image at the start of the message.
                        return tile
                            .justify_start()
                            .child(
                                img(path.clone())
                                    .id("generated-image-preview")
                                    .h(height)
                                    .min_w_0()
                                    .max_w(relative(1.))
                                    .rounded_2xl()
                                    .object_fit(ObjectFit::Contain)
                                    .cursor_pointer()
                                    .on_click(move |_, _, cx| {
                                        cx.stop_propagation();
                                        let _ = owner.update(cx, |screen, cx| {
                                            if screen.client.authorization_connection_generation()
                                                == generation
                                            {
                                                screen.preview_media(
                                                    MediaPreview::Artifact {
                                                        artifact: artifact.clone(),
                                                        verified_path: Some(path.clone()),
                                                    },
                                                    cx,
                                                );
                                            }
                                        });
                                    }),
                            )
                            .into_any_element();
                    }
                    tile
                }
            }
            MediaPlacement::Viewer(controls) => {
                if self.is_video() {
                    let controls = controls.clone();
                    if let Some(file) = self.video_file.take()
                        && self.open_video(file, controls.clone(), window, cx).is_err()
                    {
                        self.video_failed(&controls, cx);
                    }
                    if let Some(player) = &mut self.player
                        && controls.read(cx).embedded_close
                    {
                        match player.surface(&controls.read(cx).close_label, cx) {
                            Ok(surface) => return surface.into_any_element(),
                            Err(_) => self.video_failed(&controls, cx),
                        }
                    }
                } else if let Some(path) = self.path.clone() {
                    return full_image(path);
                }
                container.h_full()
            }
        };
        let container = container.justify_center();
        if let Some(code) = &self.error {
            container
                .cursor_pointer()
                .child(crate::artifacts::artifact_error(code))
                .on_click(cx.listener(|view, _, _, cx| {
                    view.error = None;
                    view.load(cx);
                    cx.notify();
                }))
                .into_any_element()
        } else {
            container
                .child(t!("artifacts.loading").to_string())
                .into_any_element()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::prelude::v1::test;
    use gpui_kit::component::Root;

    struct PreviewLayout {
        viewport: Size<Pixels>,
        image: Arc<RenderImage>,
    }

    impl Render for PreviewLayout {
        fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
            div().size_full().child(
                div()
                    .relative()
                    .debug_selector(|| "preview-viewport".into())
                    .w(self.viewport.width)
                    .h(self.viewport.height)
                    .overflow_hidden()
                    .child(full_image(ImageSource::Render(self.image.clone()))),
            )
        }
    }

    #[gpui_kit::test]
    fn image_layout_stays_inside_the_viewer_on_resize(cx: &mut TestAppContext) {
        cx.update(gpui_kit::init);
        let (preview, cx) = cx.add_window_view(|_, _| PreviewLayout {
            viewport: size(px(420.), px(240.)),
            image: Arc::new(RenderImage::new(vec![image::Frame::new(
                image::RgbaImage::new(64, 64),
            )])),
        });
        for viewport in [size(px(420.), px(240.)), size(px(200.), px(320.))] {
            preview.update(cx, |view, cx| {
                view.viewport = viewport;
                cx.notify();
            });
            cx.run_until_parked();
            let bounds = cx.debug_bounds("preview-viewport").unwrap();
            assert_eq!(bounds.size, viewport);
            assert_eq!(cx.debug_bounds("file-viewer-image").unwrap(), bounds);
        }
    }

    fn image_artifact() -> ArtifactRef {
        serde_json::from_value(serde_json::json!({
            "artifact_id":"kite","version_id":"v1","display_name":"kite.png",
            "kind":"generated_image","mime_type":"image/png","size_bytes":10,
            "sha256":"a".repeat(64),"status":"ready"
        }))
        .unwrap()
    }

    #[gpui_kit::test]
    fn disconnecting_before_or_after_player_ready_leaves_a_retryable_viewer(
        cx: &mut TestAppContext,
    ) {
        for ready in [false, true] {
            let controls = cx.new(|_| FileViewerControls::default());
            let (sender, events) = tokio::sync::mpsc::channel(2);
            let media = cx.new(|cx| {
                let mut artifact = image_artifact();
                artifact.kind = ArtifactKind::Video;
                artifact.mime_type = Some("video/mp4".into());
                artifact.display_name = "kite.mp4".into();
                let mut media = ArtifactMedia::new(
                    Arc::new(ClientCore::new()),
                    "parent".into(),
                    PathBuf::new(),
                    artifact,
                    MediaPlacement::Viewer(controls.clone()),
                );
                media.path = Some("kite.mp4".into());
                media.listen_to_player(controls.clone(), events, cx);
                media
            });
            if ready {
                sender.try_send(PlayerEvent::Ready).unwrap();
                cx.run_until_parked();
                assert!(controls.read_with(cx, |state, _| state.embedded_close));
            }
            drop(sender);
            cx.run_until_parked();
            assert!(!controls.read_with(cx, |state, _| state.embedded_close));
            media.read_with(cx, |media, _| {
                assert_eq!(media.error.as_deref(), Some("viewer_failed"));
                assert!(media.path.is_none() && media.player_events.is_none());
            });
        }
    }

    #[test]
    fn composer_preview_distinguishes_files_from_versioned_images() {
        use pioneer_client::composer::attachments::{
            composer_attachment_from_artifact, composer_attachment_from_path,
        };
        let path = PathBuf::from("kite.png");
        let local = composer_attachment_from_path(&path).unwrap();
        assert!(
            matches!(MediaPreview::for_attachment(&local), Some(MediaPreview::Local(p)) if p == path)
        );
        let text = composer_attachment_from_path(std::path::Path::new("notes.txt")).unwrap();
        assert!(MediaPreview::for_attachment(&text).is_none());

        let artifact = image_artifact();
        let remote = composer_attachment_from_artifact(artifact.clone()).unwrap();
        assert!(matches!(
            MediaPreview::for_attachment(&remote),
            Some(MediaPreview::Artifact { artifact: pinned, verified_path: None }) if pinned == artifact
        ));
    }

    #[gpui_kit::test]
    fn measuring_a_tile_does_not_try_to_download_or_latch_an_error(cx: &mut TestAppContext) {
        cx.update(gpui_kit::init);
        let client = Arc::new(ClientCore::new());
        let artifact = image_artifact();
        let (registrar, _) = crate::test_support::binding_router(client.clone());
        let binding = crate::binding::ThreadBindings::new(registrar, "parent", vec![]);
        let (root, cx) = cx.add_window_view(|window, cx| {
            let ports = Arc::new(crate::test_support::ThreadPorts);
            let screen = TimelineView::new(
                client.clone(),
                "parent".into(),
                binding,
                ports.clone(),
                ports,
                1,
                window,
                cx,
            );
            let tile = cx.new(|_| {
                ArtifactMedia::new(
                    client.clone(),
                    "parent".into(),
                    PathBuf::new(),
                    artifact.clone(),
                    MediaPlacement::Timeline(screen.downgrade()),
                )
            });
            Root::new(tile, window, cx)
        });
        cx.update(|window, cx| window.draw(cx).clear(cx));
        let tile = root.read_with(cx, |root, _| {
            root.view().clone().downcast::<ArtifactMedia>().unwrap()
        });
        tile.read_with(cx, |tile, _| {
            assert!(tile.error.is_none() && tile.download.is_none() && tile.action.is_none());
            let mut renamed = artifact.clone();
            renamed.display_name = "renamed.jpg".into();
            assert!(tile.matches("parent", &renamed, tile.generation));
            assert!(!tile.matches("child", &renamed, tile.generation));
            renamed.version_id = Some("v2".into());
            assert!(!tile.matches("parent", &renamed, tile.generation));
        });
    }
}
