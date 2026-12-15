use super::{OperationContext, TurnTaskCompletion};
use anyhow::{Context, ensure};
use pioneer_protocol::{ArtifactKind, ModelPurpose, UserInput};
use pioneer_provider::{ImageGenerationRequest, Provider};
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
                    "Only image attachments are supported in Image mode"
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
    provider: Arc<dyn Provider>,
    input: Vec<UserInput>,
    resolved: Vec<crate::ResolvedArtifactInput>,
) -> TurnTaskCompletion {
    let work = async {
        let (prompt, images) = request_parts(&context.key.workspace_id, &input, &resolved)?;
        let image_count = images.len();
        let provider = provider.as_ref();
        let submit = async {
            // Recheck current model availability under this connection.
            let models = provider
                .list_models_for_selection(ModelPurpose::Image)
                .await?;
            let model = models
                .into_iter()
                .find(|m| m.id == context.model)
                .context("Choose an API model that advertises image generation")?;
            let request =
                ImageGenerationRequest::prepare(provider.name(), model, prompt, images).await?;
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
        let output = context
            .outputs
            .store(
                &context.key,
                super::TurnOutputBytes {
                    display_name: format!("image-{}.{}", context.key.turn_id, image.extension),
                    kind: ArtifactKind::GeneratedImage,
                    mime: image.mime.into(),
                    bytes: image.bytes,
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
