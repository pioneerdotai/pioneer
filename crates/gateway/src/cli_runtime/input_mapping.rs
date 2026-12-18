use anyhow::{Context, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use pioneer_agent::ResolvedArtifactInput;
use pioneer_cli_agent_runtime::acp::{AcpCapabilities, text};
use pioneer_cli_agent_runtime::input::{
    CLIRuntimeAttachmentKind, CLIRuntimeFileReferenceLocation, CLIRuntimeInputMappingError,
    CLIRuntimeInputMappingRequest, CLIRuntimeInputSource, CLIRuntimeTurnInputItem,
    CLIRuntimeTurnInputMapping, map_cli_runtime_turn_input_for_runtime, render_file_reference_text,
};
use pioneer_protocol::UserInput;
use pioneer_provider::{AttachmentDataSource, InputContentType};
use serde_json::{Value, json};

const MAX_ACP_ATTACHMENT_BYTES: u64 = 512 * 1024;

type CLIRuntimeInputMappingResult = Result<CLIRuntimeTurnInputMapping, CLIRuntimeInputMappingError>;

pub(crate) fn map_codex_turn_input_from_pioneer(
    input: &[UserInput],
    resolved_artifacts: &[ResolvedArtifactInput],
) -> CLIRuntimeInputMappingResult {
    map_cli_runtime_turn_input_from_pioneer_for_runtime(input, resolved_artifacts, "Codex")
}

pub(crate) fn map_claude_turn_input_from_pioneer(
    input: &[UserInput],
    resolved_artifacts: &[ResolvedArtifactInput],
) -> CLIRuntimeInputMappingResult {
    map_cli_runtime_turn_input_from_pioneer_for_runtime(input, resolved_artifacts, "Claude")
}

pub(crate) fn map_opencode_turn_input_from_pioneer(
    input: &[UserInput],
    resolved_artifacts: &[ResolvedArtifactInput],
) -> CLIRuntimeInputMappingResult {
    map_cli_runtime_turn_input_from_pioneer_for_runtime(input, resolved_artifacts, "OpenCode")
}

fn map_cli_runtime_turn_input_from_pioneer_for_runtime(
    input: &[UserInput],
    resolved_artifacts: &[ResolvedArtifactInput],
    runtime_label: &str,
) -> CLIRuntimeInputMappingResult {
    map_cli_runtime_turn_input_for_runtime(
        CLIRuntimeInputMappingRequest {
            inputs: input
                .iter()
                .map(|input| cli_runtime_input_source_from_pioneer(input, resolved_artifacts))
                .collect(),
        },
        runtime_label,
    )
}

fn cli_runtime_input_source_from_pioneer(
    input: &UserInput,
    resolved_artifacts: &[ResolvedArtifactInput],
) -> CLIRuntimeInputSource {
    match input {
        UserInput::Text { text, .. } => CLIRuntimeInputSource::Text { text: text.clone() },
        UserInput::Image { url } => CLIRuntimeInputSource::ImageUrl { url: url.clone() },
        UserInput::LocalImage { path } => CLIRuntimeInputSource::LocalImage { path: path.clone() },
        UserInput::File { url } | UserInput::Audio { url } | UserInput::Video { url } => {
            CLIRuntimeInputSource::FileReference {
                location: CLIRuntimeFileReferenceLocation::Url(url.clone()),
                name: None,
                mime_type: None,
                size_bytes: None,
                sha256: None,
            }
        }
        UserInput::LocalFile { path }
        | UserInput::LocalAudio { path }
        | UserInput::LocalVideo { path } => CLIRuntimeInputSource::FileReference {
            location: CLIRuntimeFileReferenceLocation::Path(path.clone()),
            name: file_name_from_path(path),
            mime_type: None,
            size_bytes: None,
            sha256: None,
        },
        UserInput::Artifact {
            artifact_id,
            version_id,
        } => resolved_artifacts
            .iter()
            .find(|candidate| {
                candidate.artifact_id == *artifact_id
                    && version_id.as_deref().is_none_or(|version_id| {
                        candidate.version_id.as_deref() == Some(version_id)
                    })
            })
            .map(resolved_artifact_input_source)
            .unwrap_or_else(|| CLIRuntimeInputSource::FileReference {
                location: CLIRuntimeFileReferenceLocation::Reference(format!(
                    "artifact://{}{}",
                    artifact_id,
                    version_id
                        .as_ref()
                        .map(|version_id| format!("#{version_id}"))
                        .unwrap_or_default()
                )),
                name: None,
                mime_type: None,
                size_bytes: None,
                sha256: None,
            }),
        UserInput::AppContext { attachment } => CLIRuntimeInputSource::Text {
            text: attachment.user_content(),
        },
        UserInput::SpeechVoice { .. } | UserInput::Mention { .. } => {
            unreachable!("CLI runtime mentions must be rejected before input mapping")
        }
    }
}

fn resolved_artifact_input_source(resolved: &ResolvedArtifactInput) -> CLIRuntimeInputSource {
    let location = resolved_artifact_location(resolved);
    if resolved.content_type == InputContentType::Image {
        match location {
            CLIRuntimeFileReferenceLocation::Path(path) => {
                return CLIRuntimeInputSource::LocalImage { path };
            }
            CLIRuntimeFileReferenceLocation::Url(url) => {
                return CLIRuntimeInputSource::ImageUrl { url };
            }
            CLIRuntimeFileReferenceLocation::Reference(_) => {}
        }
    }
    CLIRuntimeInputSource::FileReference {
        location,
        name: resolved.attachment.name.clone(),
        mime_type: Some(resolved.attachment.mime_type.clone()),
        size_bytes: resolved.attachment.size_bytes,
        sha256: resolved.attachment.sha256.clone(),
    }
}

fn resolved_artifact_location(resolved: &ResolvedArtifactInput) -> CLIRuntimeFileReferenceLocation {
    match &resolved.attachment.source {
        AttachmentDataSource::Path { path } => CLIRuntimeFileReferenceLocation::Path(path.clone()),
        AttachmentDataSource::Url { url } => CLIRuntimeFileReferenceLocation::Url(url.clone()),
        AttachmentDataSource::Reference { reference } => {
            CLIRuntimeFileReferenceLocation::Reference(reference.clone())
        }
        AttachmentDataSource::Bytes { .. } => CLIRuntimeFileReferenceLocation::Reference(format!(
            "artifact://{}",
            resolved.artifact_id
        )),
    }
}

fn file_name_from_path(path: &str) -> Option<String> {
    std::path::Path::new(path)
        .file_name()
        .and_then(|value| value.to_str())
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;
    use pioneer_provider::MessageAttachment;

    fn resolved_artifact(
        artifact_id: &str,
        version_id: Option<&str>,
        content_type: InputContentType,
        path: &str,
    ) -> ResolvedArtifactInput {
        let mut attachment = MessageAttachment::from_path(path, "application/octet-stream");
        attachment.name = Some("attachment.bin".to_owned());
        attachment.size_bytes = Some(10);
        attachment.sha256 = Some("a".repeat(64));

        ResolvedArtifactInput {
            artifact_id: artifact_id.to_owned(),
            version_id: version_id.map(str::to_owned),
            content_type,
            attachment,
        }
    }

    #[test]
    fn cli_runtime_text_input_maps_from_pioneer_user_input() {
        let mapping = map_codex_turn_input_from_pioneer(
            &[UserInput::Text {
                text: "hello".to_owned(),
                text_elements: Vec::new(),
            }],
            &[],
        )
        .expect("text input should map");

        assert!(mapping.diagnostics.is_empty());
        assert_eq!(
            mapping.input,
            vec![
                pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputItem::Text {
                    text: "hello".to_owned(),
                }
            ]
        );
    }

    #[test]
    fn cli_runtime_local_image_maps_from_pioneer_user_input() {
        let mapping = map_codex_turn_input_from_pioneer(
            &[UserInput::LocalImage {
                path: "/tmp/screenshot.png".to_owned(),
            }],
            &[],
        )
        .expect("image input should map");

        assert_eq!(
            mapping.input,
            vec![
                pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputItem::LocalImage {
                    path: "/tmp/screenshot.png".to_owned(),
                }
            ]
        );
    }

    #[test]
    fn codex_local_file_maps_from_pioneer_user_input_as_text_reference() {
        let mapping = map_codex_turn_input_from_pioneer(
            &[UserInput::LocalFile {
                path: "/tmp/report.pdf".to_owned(),
            }],
            &[],
        )
        .expect("file input should map");

        let pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputItem::Text { text } =
            &mapping.input[0]
        else {
            panic!("file should map as text reference");
        };
        assert!(text.contains("Attached file available to Codex."));
        assert!(text.contains("Name: report.pdf"));
        assert!(text.contains("Path: /tmp/report.pdf"));
    }

    #[test]
    fn cli_runtime_image_artifact_maps_to_materialized_local_image() {
        let mapping = map_codex_turn_input_from_pioneer(
            &[UserInput::Artifact {
                artifact_id: "art_img".to_owned(),
                version_id: None,
            }],
            &[resolved_artifact(
                "art_img",
                Some("ver_img"),
                InputContentType::Image,
                "/tmp/materialized/screenshot.png",
            )],
        )
        .expect("image artifact should map");

        assert_eq!(
            mapping.input,
            vec![
                pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputItem::LocalImage {
                    path: "/tmp/materialized/screenshot.png".to_owned(),
                }
            ]
        );
    }

    #[tokio::test]
    async fn ordinary_acp_attachments_keep_their_kind_through_saved_input() {
        let mapping = map_acp_turn_input_from_pioneer(
            &[
                UserInput::File {
                    url: "https://example.invalid/report.pdf?revision=2".into(),
                },
                UserInput::Audio {
                    url: "data:audio/wav;base64,UklGRg==".into(),
                },
                UserInput::Video {
                    url: "https://example.invalid/clip.webm".into(),
                },
                UserInput::LocalFile {
                    path: "/tmp/pioneer-missing-file.pdf".into(),
                },
                UserInput::Audio {
                    url: "file:///tmp/pioneer-missing-audio.wav".into(),
                },
                UserInput::File {
                    url: "data:application/pdf;base64,JVBERg==".into(),
                },
            ],
            &[],
        )
        .unwrap();
        let saved = pioneer_crud::serialize_cli_runtime_json(&mapping).unwrap();
        let restored: Value = serde_json::from_str(&saved).unwrap();
        let mut input = restored["input"].as_array().unwrap().clone();
        assert_eq!(
            input[1],
            json!({
                "type":"fileReference", "kind":"audio",
                "location":{"url":"data:audio/wav;base64,UklGRg=="}
            })
        );
        assert_eq!(
            input[3]["location"]["path"],
            "/tmp/pioneer-missing-file.pdf"
        );
        input.push(json!({"type":"text","text":"Previously saved attachment description"}));

        let mut prompt = Vec::new();
        append_acp_prompt_content(
            &AcpCapabilities {
                audio: true,
                embedded_context: true,
                ..Default::default()
            },
            &Value::Array(input),
            &mut prompt,
        )
        .await
        .unwrap();
        assert_eq!(
            prompt[0],
            json!({
                "type":"resource_link","mimeType":"application/pdf","name":"report.pdf",
                "uri":"https://example.invalid/report.pdf?revision=2"
            })
        );
        assert_eq!(
            prompt[1],
            json!({"type":"audio","mimeType":"audio/wav","data":"UklGRg=="})
        );
        assert_eq!(prompt[2]["type"], "resource_link");
        assert_eq!(
            prompt[3],
            text("User-provided file path: \"/tmp/pioneer-missing-file.pdf\"")
        );
        assert_eq!(
            prompt[4],
            text("User-provided audio path: \"file:///tmp/pioneer-missing-audio.wav\"")
        );
        assert_eq!(prompt[5]["resource"]["mimeType"], "application/pdf");
        assert_eq!(prompt[5]["resource"]["blob"], "JVBERg==");
        assert_eq!(prompt[6], text("Previously saved attachment description"));
    }

    #[tokio::test]
    async fn acp_inline_audio_requires_audio_capability_and_shares_the_byte_budget() {
        let denied = map_acp_turn_input_from_pioneer(
            &[UserInput::Audio {
                url: "data:audio/wav;base64,UklGRg==".into(),
            }],
            &[],
        )
        .unwrap();
        let mut prompt = Vec::new();
        let error = append_acp_prompt_content(
            &AcpCapabilities {
                embedded_context: true,
                ..Default::default()
            },
            &serde_json::to_value(denied.input).unwrap(),
            &mut prompt,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("does not accept inline audio"));
        assert!(prompt.is_empty());

        let almost_full = BASE64.encode(vec![0_u8; MAX_ACP_ATTACHMENT_BYTES as usize - 1]);
        let over_budget = map_acp_turn_input_from_pioneer(
            &[
                UserInput::Audio {
                    url: format!("data:audio/wav;base64,{almost_full}"),
                },
                UserInput::Image {
                    url: "data:image/png;base64,AAE=".into(),
                },
            ],
            &[],
        )
        .unwrap();
        let error = append_acp_prompt_content(
            &AcpCapabilities {
                audio: true,
                image: true,
                ..Default::default()
            },
            &serde_json::to_value(over_budget.input).unwrap(),
            &mut prompt,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("exceed the prompt budget"));
        assert_eq!(prompt.len(), 1);
        assert_eq!(prompt[0]["type"], "audio");
    }

    #[tokio::test]
    async fn acp_preserves_each_resolved_version_through_saved_provider_input() {
        use sha2::{Digest, Sha256};

        let directory = tempfile::tempdir().unwrap();
        let inputs = [
            UserInput::Artifact {
                artifact_id: "A".into(),
                version_id: Some("v1".into()),
            },
            UserInput::Text {
                text: "then".into(),
                text_elements: Vec::new(),
            },
            UserInput::Artifact {
                artifact_id: "A".into(),
                version_id: None,
            },
        ];
        let resolved = [("v1", "first"), ("v2", "second")].map(|(version, content)| {
            let path = directory.path().join(version);
            std::fs::write(&path, content.as_bytes()).unwrap();
            let mut artifact = resolved_artifact(
                "A",
                Some(version),
                InputContentType::File,
                path.to_str().unwrap(),
            );
            artifact.attachment.mime_type = "text/plain".into();
            artifact.attachment.size_bytes = Some(content.len() as u64);
            artifact.attachment.sha256 = Some(hex::encode(Sha256::digest(content.as_bytes())));
            artifact
        });
        let mapping = map_acp_turn_input_from_pioneer(&inputs, &resolved).unwrap();
        let saved = pioneer_crud::serialize_cli_runtime_json(&mapping).unwrap();
        let restored: Value = serde_json::from_str(&saved).unwrap();
        let mut prompt = Vec::new();
        append_acp_prompt_content(
            &AcpCapabilities {
                embedded_context: true,
                ..Default::default()
            },
            &restored["input"],
            &mut prompt,
        )
        .await
        .unwrap();
        assert_eq!(prompt.len(), 3);
        assert_eq!(prompt[0]["resource"]["text"], "first");
        assert_eq!(prompt[1], json!({"type":"text","text":"then"}));
        assert_eq!(prompt[2]["resource"]["text"], "second");
    }

    #[test]
    fn acp_rejects_missing_mismatched_and_extra_artifact_descriptors() {
        let inputs = [UserInput::Artifact {
            artifact_id: "A".into(),
            version_id: Some("v1".into()),
        }];
        let first = resolved_artifact("A", Some("v1"), InputContentType::File, "/tmp/v1");
        let second = resolved_artifact("A", Some("v2"), InputContentType::File, "/tmp/v2");
        assert!(map_acp_turn_input_from_pioneer(&inputs, &[]).is_err());
        assert!(map_acp_turn_input_from_pioneer(&inputs, std::slice::from_ref(&second)).is_err());
        assert!(map_acp_turn_input_from_pioneer(&inputs, &[first, second]).is_err());
    }

    #[test]
    fn codex_file_artifact_maps_to_materialized_file_reference() {
        let mapping = map_codex_turn_input_from_pioneer(
            &[UserInput::Artifact {
                artifact_id: "art_file".to_owned(),
                version_id: Some("ver_file".to_owned()),
            }],
            &[resolved_artifact(
                "art_file",
                Some("ver_file"),
                InputContentType::File,
                "/tmp/materialized/report.pdf",
            )],
        )
        .expect("file artifact should map");

        let pioneer_cli_agent_runtime::input::CLIRuntimeTurnInputItem::Text { text } =
            &mapping.input[0]
        else {
            panic!("file artifact should map as text reference");
        };
        assert!(text.contains("Attached file available to Codex."));
        assert!(text.contains("Name: attachment.bin"));
        assert!(text.contains("Path: /tmp/materialized/report.pdf"));
    }
}

pub(crate) fn map_acp_turn_input_from_pioneer(
    inputs: &[UserInput],
    resolved: &[ResolvedArtifactInput],
) -> anyhow::Result<CLIRuntimeTurnInputMapping> {
    let mut mapping = CLIRuntimeTurnInputMapping {
        input: Vec::new(),
        diagnostics: Vec::new(),
    };
    // The resolver emits one descriptor per artifact input in order. An
    // unversioned input consumes its own result, even when an earlier input
    // refers to a different version of the same artifact.
    let mut artifacts = resolved.iter();
    for (index, item) in inputs.iter().enumerate() {
        if let UserInput::Artifact {
            artifact_id,
            version_id,
        } = item
        {
            let artifact = artifacts
                .next()
                .with_context(|| format!("missing resolved artifact for ACP input {index}"))?;
            ensure!(
                artifact.artifact_id == *artifact_id
                    && version_id.as_deref().is_none_or(|version_id| {
                        artifact.version_id.as_deref() == Some(version_id)
                    }),
                "resolved artifact does not match ACP input {index}"
            );
            mapping.input.push(CLIRuntimeTurnInputItem::Artifact {
                location: resolved_artifact_location(artifact),
                name: artifact.attachment.name.clone(),
                mime_type: Some(artifact.attachment.mime_type.clone()),
                size_bytes: artifact.attachment.size_bytes,
                sha256: artifact.attachment.sha256.clone(),
            });
            continue;
        }
        if let Some(reference) = acp_attachment_reference(item) {
            mapping.input.push(reference);
            continue;
        }
        let legacy = map_cli_runtime_turn_input_from_pioneer_for_runtime(
            std::slice::from_ref(item),
            &[],
            "ACP agent",
        )?;
        mapping.input.extend(legacy.input);
        mapping
            .diagnostics
            .extend(legacy.diagnostics.into_iter().map(|mut diagnostic| {
                diagnostic.input_index = Some(index);
                diagnostic
            }));
    }
    ensure!(
        artifacts.next().is_none(),
        "resolved artifacts exceed the number of ACP artifact inputs"
    );
    Ok(mapping)
}

fn acp_attachment_reference(input: &UserInput) -> Option<CLIRuntimeTurnInputItem> {
    use CLIRuntimeAttachmentKind::{Audio, File, Video};
    use CLIRuntimeFileReferenceLocation::{Path, Url};

    let (kind, location) = match input {
        UserInput::File { url } => (File, Url(url.clone())),
        UserInput::Audio { url } => (Audio, Url(url.clone())),
        UserInput::Video { url } => (Video, Url(url.clone())),
        UserInput::LocalFile { path } => (File, Path(path.clone())),
        UserInput::LocalAudio { path } => (Audio, Path(path.clone())),
        UserInput::LocalVideo { path } => (Video, Path(path.clone())),
        _ => return None,
    };
    Some(CLIRuntimeTurnInputItem::FileReference { kind, location })
}

pub(super) async fn append_acp_prompt_content(
    capabilities: &AcpCapabilities,
    input: &Value,
    prompt: &mut Vec<Value>,
) -> anyhow::Result<()> {
    use CLIRuntimeTurnInputItem as Item;
    let mut remaining = MAX_ACP_ATTACHMENT_BYTES;
    for item in serde_json::from_value::<Vec<Item>>(input.clone())? {
        match item {
            Item::Text { text: value } => prompt.push(text(value)),
            Item::Skill { name, path } => prompt.push(text(format!(
                "Explicitly selected Pioneer skill {}. Read the exact SKILL.md at {} before proceeding. Resolve relative resources from its directory.",
                json!(name), json!(path)
            ))),
            Item::Image { url } => prompt.push(acp_attachment_url(
                capabilities, CLIRuntimeAttachmentKind::Image, &url, &mut remaining,
            )?),
            Item::LocalImage { path } => prompt.push(acp_local_attachment(CLIRuntimeAttachmentKind::Image, &path)),
            Item::FileReference { kind, location } => match location {
                CLIRuntimeFileReferenceLocation::Path(path) | CLIRuntimeFileReferenceLocation::Reference(path) =>
                    prompt.push(acp_local_attachment(kind, &path)),
                CLIRuntimeFileReferenceLocation::Url(url) =>
                    prompt.push(acp_attachment_url(capabilities, kind, &url, &mut remaining)?),
            },
            Item::Artifact { location, name, mime_type, size_bytes, sha256 } => {
                match (&location, mime_type.as_deref(), size_bytes, sha256.as_deref()) {
                    (CLIRuntimeFileReferenceLocation::Path(path), Some(mime), Some(size), Some(digest))
                        if (image_mime(mime) && capabilities.image)
                            || (mime.starts_with("audio/") && capabilities.audio)
                            || capabilities.embedded_context =>
                    {
                        anyhow::ensure!(size <= remaining, "ACP attachments exceed the prompt budget");
                        let bytes = read_acp_artifact(path, size, digest).await?;
                        remaining -= size;
                        let block = if image_mime(mime) && capabilities.image {
                            json!({"type":"image","mimeType":mime,"data":BASE64.encode(&bytes)})
                        } else if mime.starts_with("audio/") && capabilities.audio {
                            json!({"type":"audio","mimeType":mime,"data":BASE64.encode(&bytes)})
                        } else {
                            acp_embedded_resource(digest, mime, &bytes)
                        };
                        prompt.push(block);
                    }
                    (CLIRuntimeFileReferenceLocation::Url(url), ..)
                        if acp_inline_data(url).is_some() =>
                    {
                        prompt.push(acp_attachment_url(
                            capabilities, CLIRuntimeAttachmentKind::File, url, &mut remaining,
                        )?);
                    }
                    (CLIRuntimeFileReferenceLocation::Url(url), ..)
                        if url::Url::parse(url).as_ref().is_ok_and(is_acp_remote_attachment_uri) =>
                    {
                        prompt.push(json!({"type":"resource_link","uri":url,"name":name.as_deref().unwrap_or("Attachment"),"mimeType":mime_type}));
                    }
                    _ => prompt.push(text(render_file_reference_text("ACP agent", location, name, mime_type, size_bytes, sha256))),
                }
            }
        }
    }
    Ok(())
}

fn acp_local_attachment(kind: CLIRuntimeAttachmentKind, path: &str) -> Value {
    let kind = match kind {
        CLIRuntimeAttachmentKind::File => "file",
        CLIRuntimeAttachmentKind::Image => "image",
        CLIRuntimeAttachmentKind::Audio => "audio",
        CLIRuntimeAttachmentKind::Video => "video",
    };
    text(format!("User-provided {kind} path: {}", json!(path)))
}

fn acp_attachment_url(
    capabilities: &AcpCapabilities,
    kind: CLIRuntimeAttachmentKind,
    url: &str,
    remaining: &mut u64,
) -> anyhow::Result<Value> {
    if let Some(data) = acp_inline_data(url) {
        return acp_data_attachment(capabilities, kind, data, remaining);
    }

    let uri = url::Url::parse(url).context("Invalid ACP attachment URL")?;
    if uri.scheme() == "file" {
        // The agent can interpret this path under its own workspace policy.
        // A direct attachment never gives the Gateway permission to read it.
        return Ok(acp_local_attachment(kind, url));
    }
    ensure!(
        is_acp_remote_attachment_uri(&uri),
        "Unsupported ACP attachment URL"
    );
    let name = uri
        .path_segments()
        .and_then(|mut segments| segments.next_back())
        .filter(|name| !name.is_empty())
        .unwrap_or("Attachment");
    let mut link = json!({"type":"resource_link","name":name,"uri":uri.as_str()});
    if let Some(mime) = mime_guess::from_path(uri.path()).first_raw()
        && acp_attachment_mime_matches(kind, mime)
    {
        link["mimeType"] = json!(mime);
    }
    Ok(link)
}

fn acp_attachment_mime_matches(kind: CLIRuntimeAttachmentKind, mime: &str) -> bool {
    match kind {
        CLIRuntimeAttachmentKind::File => true,
        CLIRuntimeAttachmentKind::Image => mime.starts_with("image/"),
        CLIRuntimeAttachmentKind::Audio => mime.starts_with("audio/"),
        CLIRuntimeAttachmentKind::Video => mime.starts_with("video/"),
    }
}

fn acp_data_attachment(
    capabilities: &AcpCapabilities,
    kind: CLIRuntimeAttachmentKind,
    data: &str,
    remaining: &mut u64,
) -> anyhow::Result<Value> {
    use sha2::{Digest, Sha256};
    let (header, encoded) = data
        .split_once(',')
        .context("Invalid ACP attachment data URI")?;
    ensure!(header.len() <= 255, "Invalid ACP attachment MIME type");
    let (media_type, _) = header
        .rsplit_once(';')
        .filter(|(_, encoding)| encoding.eq_ignore_ascii_case("base64"))
        .context("ACP inline attachments require a base64 data URI")?;
    let mime = media_type
        .split(';')
        .next()
        .filter(|mime| !mime.is_empty())
        .unwrap_or("text/plain")
        .to_ascii_lowercase();
    let (type_name, subtype) = mime
        .split_once('/')
        .context("Invalid ACP attachment MIME type")?;
    let valid_token = |value: &str| {
        !value.is_empty()
            && value
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"!#$&-^_.+".contains(&c))
    };
    ensure!(
        valid_token(type_name) && valid_token(subtype),
        "Invalid ACP attachment MIME type"
    );
    ensure!(
        acp_attachment_mime_matches(kind, &mime),
        "ACP attachment MIME type does not match its input kind"
    );

    match type_name {
        "image" => ensure!(
            capabilities.image && image_mime(&mime),
            "ACP agent does not accept this inline image format"
        ),
        "audio" => ensure!(capabilities.audio, "ACP agent does not accept inline audio"),
        _ => ensure!(
            capabilities.embedded_context,
            "ACP agent does not accept embedded attachments"
        ),
    }

    ensure!(
        encoded.len() as u64 <= remaining.div_ceil(3) * 4,
        "ACP attachments exceed the prompt budget"
    );
    let bytes = BASE64
        .decode(encoded)
        .context("Invalid ACP attachment base64 data")?;
    *remaining = remaining
        .checked_sub(bytes.len() as u64)
        .context("ACP attachments exceed the prompt budget")?;

    Ok(match type_name {
        "image" | "audio" => json!({"type":type_name,"mimeType":mime,"data":encoded}),
        _ => acp_embedded_resource(&hex::encode(Sha256::digest(&bytes)), &mime, &bytes),
    })
}

fn acp_embedded_resource(digest: &str, mime: &str, bytes: &[u8]) -> Value {
    let uri = format!("pioneer://attachment/{digest}");
    let resource = match std::str::from_utf8(bytes) {
        Ok(text) if mime.starts_with("text/") => json!({"uri":uri,"mimeType":mime,"text":text}),
        _ => json!({"uri":uri,"mimeType":mime,"blob":BASE64.encode(bytes)}),
    };
    json!({"type":"resource","resource":resource})
}

fn image_mime(mime: &str) -> bool {
    matches!(
        mime,
        "image/png" | "image/jpeg" | "image/gif" | "image/webp"
    )
}

fn is_acp_remote_attachment_uri(uri: &url::Url) -> bool {
    matches!(uri.scheme(), "http" | "https")
        && uri.host_str().is_some()
        && uri.username().is_empty()
        && uri.password().is_none()
}

fn acp_inline_data(url: &str) -> Option<&str> {
    let (scheme, data) = url.split_once(':')?;
    scheme
        .trim_ascii()
        .eq_ignore_ascii_case("data")
        .then_some(data)
}

async fn read_acp_artifact(path: &str, size: u64, hash: &str) -> anyhow::Result<Vec<u8>> {
    use sha2::{Digest, Sha256};
    use tokio::io::AsyncReadExt;
    let path = std::path::Path::new(path);
    anyhow::ensure!(path.is_absolute(), "ACP attachment path is not absolute");
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    let file = options.open(path).await?;
    let metadata = file.metadata().await?;
    anyhow::ensure!(
        metadata.is_file() && metadata.len() == size,
        "ACP attachment no longer matches its descriptor"
    );
    let mut bytes = Vec::new();
    file.take(size + 1).read_to_end(&mut bytes).await?;
    anyhow::ensure!(
        bytes.len() as u64 == size
            && hex::encode(Sha256::digest(&bytes)).eq_ignore_ascii_case(hash),
        "ACP attachment no longer matches its resolved content"
    );
    Ok(bytes)
}
