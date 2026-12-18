use super::{OperationContext, TurnTaskCompletion};
use anyhow::{Context, ensure};
use pioneer_protocol::{ArtifactKind, ModelPurpose, UserInput};
use pioneer_provider::{ImageGenerationRequest, Provider, VideoGenerationRequest};
use std::sync::Arc;

fn request_parts(
    workspace: &str,
    input: &[UserInput],
    resolved: &[crate::ResolvedArtifactInput],
) -> anyhow::Result<(String, Vec<pioneer_provider::MessageAttachment>)> {
    let mut text = Vec::new();
    let mut images = Vec::new();
    for part in input {
        match part {
            UserInput::Text { text: value, .. } => text.push(value.as_str()),
            UserInput::SpeechVoice { .. } => {}
            UserInput::Artifact {
                artifact_id,
                version_id: Some(version),
            } => {
                let source = resolved
                    .iter()
                    .find(|source| {
                        source.artifact_id == *artifact_id
                            && source.version_id.as_ref() == Some(version)
                    })
                    .context("Source image version is unavailable")?;
                ensure!(
                    source.content_type == pioneer_provider::InputContentType::Image,
                    "Only image attachments are supported in media generation"
                );
                ensure!(
                    source
                        .attachment
                        .artifact
                        .as_ref()
                        .is_some_and(|artifact| artifact.workspace_id == workspace
                            && artifact.artifact_id == *artifact_id
                            && artifact.artifact_version_id.as_ref() == Some(version)),
                    "Source image does not match the selected artifact version"
                );
                images.push(source.attachment.clone());
            }
            _ => anyhow::bail!("Upload source images before sending"),
        }
    }
    let prompt = text.join("\n").trim().to_owned();
    Ok((prompt, images))
}

pub(crate) async fn execute(
    context: OperationContext,
    purpose: ModelPurpose,
    provider: Arc<dyn Provider>,
    input: Vec<UserInput>,
    resolved: Vec<crate::ResolvedArtifactInput>,
) -> TurnTaskCompletion {
    let work = async {
        let (prompt, images) = request_parts(&context.key.workspace_id, &input, &resolved)?;
        let image_count = images.len();
        let provider = provider.as_ref();
        let model = async {
            provider
                .list_models_for_selection(purpose)
                .await?
                .into_iter()
                .find(|m| m.id == context.model)
                .context("Choose an available API model for this generation mode")
        };
        let mut voices = input.iter().filter_map(|part| match part {
            UserInput::SpeechVoice { voice } => Some(voice.as_str()),
            _ => None,
        });
        let voice = voices.next();
        ensure!(
            voices.next().is_none() && (voice.is_none() || purpose == ModelPurpose::Speech),
            "Invalid voice selection"
        );
        let (name, kind, bytes, mime, extension) = if purpose == ModelPurpose::Speech {
            ensure!(images.is_empty(), "Speech only accepts text");
            let request =
                pioneer_provider::SpeechGenerationRequest::prepare(model.await?, prompt, voice)?;
            let speech = crate::chat::observe_operation(
                provider,
                &context.model,
                provider.speech_usage_profile(),
                &context.key,
                &context.events,
                provider.generate_speech(request),
                |_| None,
            )
            .await?;
            (
                "speech",
                ArtifactKind::Audio,
                speech.bytes,
                speech.mime,
                speech.extension,
            )
        } else if purpose == ModelPurpose::Video {
            let submit = async {
                let request =
                    VideoGenerationRequest::prepare(provider.name(), model.await?, prompt, images)
                        .await?;
                provider.generate_video(request).await
            };
            let generation = context.generation(provider, submit, |handle| async move {
                provider.poll_video_generation(&handle).await
            });
            let video = crate::chat::observe_operation(
                provider,
                &context.model,
                provider.video_usage_profile(image_count),
                &context.key,
                &context.events,
                generation,
                |response| response.usage.as_ref(),
            )
            .await?;
            (
                "video",
                ArtifactKind::Video,
                video.bytes,
                video.mime,
                video.extension,
            )
        } else {
            let submit = async {
                let request =
                    ImageGenerationRequest::prepare(provider.name(), model.await?, prompt, images)
                        .await?;
                provider.generate_image(request).await
            };
            let generation = context.generation(provider, submit, |handle| async move {
                provider.poll_image_generation(&handle).await
            });
            let image = crate::chat::observe_operation(
                provider,
                &context.model,
                provider.image_usage_profile(image_count),
                &context.key,
                &context.events,
                generation,
                |response| response.usage.as_ref(),
            )
            .await?;
            (
                "image",
                ArtifactKind::GeneratedImage,
                image.bytes,
                image.mime,
                image.extension,
            )
        };
        let output = context
            .outputs
            .store(
                &context.key,
                super::TurnOutputBytes {
                    display_name: format!("{name}-{}.{extension}", context.key.turn_id),
                    kind,
                    mime: mime.into(),
                    bytes,
                },
                context.cancellation.clone(),
            )
            .await?;
        Ok(super::AssistantResponse::output(&context.key, output))
    };
    context.run(provider.as_ref(), work).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use pioneer_provider::{AttachmentArtifactContext, InputContentType, MessageAttachment};

    fn reference(id: &str) -> UserInput {
        UserInput::Artifact {
            artifact_id: id.into(),
            version_id: Some("v1".into()),
        }
    }

    fn uploaded(id: &str) -> crate::ResolvedArtifactInput {
        let mut attachment = MessageAttachment::from_path(id, "image/png");
        attachment.artifact = Some(AttachmentArtifactContext {
            workspace_id: "workspace".into(),
            artifact_id: id.into(),
            artifact_version_id: Some("v1".into()),
        });
        crate::ResolvedArtifactInput {
            artifact_id: id.into(),
            version_id: Some("v1".into()),
            content_type: InputContentType::Image,
            attachment,
        }
    }

    #[test]
    fn preserves_input_order_and_does_not_insert_text_for_image_only_requests() {
        let resolved = [uploaded("second"), uploaded("first")];
        let parts = [reference("first"), reference("second")];
        let (text, images) = request_parts("workspace", &parts, &resolved).unwrap();
        assert!(text.is_empty());
        assert_eq!(
            images,
            vec![
                resolved[1].attachment.clone(),
                resolved[0].attachment.clone()
            ]
        );
        assert!(request_parts("another", &parts, &resolved).is_err());
    }

    #[test]
    fn rejects_unresolved_non_image_and_mismatched_versions() {
        let parts = [reference("first")];
        assert!(request_parts("workspace", &parts, &[]).is_err());
        let mut source = uploaded("first");
        source.content_type = InputContentType::File;
        assert!(request_parts("workspace", &parts, std::slice::from_ref(&source)).is_err());
        source.content_type = InputContentType::Image;
        source.version_id = Some("v2".into());
        assert!(request_parts("workspace", &parts, &[source]).is_err());
    }
}
