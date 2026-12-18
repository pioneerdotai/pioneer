//! Operation-scoped video discovery and codecs. Only a public job identifier
//! survives a restart. Signed download links stay inside the adapter.
use crate::{
    GenerationResult, ProviderOperationHandle, ProviderTimeoutPolicy, TokenUsage,
    image_generation::ImageReference,
};
use anyhow::{Context, Result, bail, ensure};
use pioneer_protocol::ProviderModelInfo;
use serde_json::{Value, json};

use crate::media::MAX_VIDEO_BYTES;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct VideoFacts {
    pub input: Vec<String>,
    pub first_frame: bool,
    pub min_input_images: Option<u64>,
    pub max_input_images: Option<u64>,
    pub deprecated: bool,
    pub source: String,
}

impl VideoFacts {
    pub fn new(source: &str, images: bool) -> Self {
        let mut input = vec!["text".into()];
        if images {
            input.push("image".into());
        }
        Self {
            input,
            first_frame: images,
            min_input_images: None,
            max_input_images: None,
            deprecated: false,
            source: source.into(),
        }
    }
}

fn has(list: &Value, name: &str) -> bool {
    list.as_array()
        .is_some_and(|a| a.iter().any(|v| v == name || v["type"] == name))
}

fn eligible(row: &Value) -> bool {
    row["active"] != false
        && row["available"] != false
        && row["supports_video_generation"] != false
        && row["video_generation"] != false
        && !matches!(
            row["status"].as_str(),
            Some("inactive" | "unavailable" | "disabled" | "retired" | "deleted" | "removed")
        )
        && !row["required_input_modalities"]
            .as_array()
            .is_some_and(|m| {
                m.iter().any(|v| {
                    !matches!(
                        v.as_str().or_else(|| v["type"].as_str()),
                        Some("text" | "image")
                    )
                })
            })
        && (row["supported_tasks"].as_array().is_none_or(Vec::is_empty)
            || has(&row["supported_tasks"], "generate"))
}

pub(crate) fn router_model(row: &Value) -> Option<(String, VideoFacts)> {
    let id = row["id"].as_str()?.trim();
    if id.is_empty()
        || !eligible(row)
        || !has(&row["output_modalities"], "video")
        || !has(&row["input_modalities"], "text")
    {
        return None;
    }
    let images = has(&row["input_modalities"], "image");
    let mut facts = VideoFacts::new("", images);
    facts.first_frame = images
        && (has(&row["supported_frame_images"], "first_frame")
            || row["input_modalities"].as_array()?.iter().any(|v| {
                v["type"] == "image" && has(&v["supported_inputs"]["role"]["values"], "first_frame")
            }));
    let (min, max, _) = crate::media::reference_limits(row);
    facts.min_input_images = min;
    if has(&row["required_input_modalities"], "image") {
        if !images {
            return None;
        }
        facts.min_input_images = Some(facts.min_input_images.unwrap_or(0).max(1));
    }
    facts.max_input_images = max;
    facts.deprecated = row["deprecated"] == true || row["status"] == "deprecated";
    Some((id.into(), facts))
}

pub(crate) fn vercel_model(row: &Value) -> Option<(String, VideoFacts)> {
    let id = row["id"].as_str()?.trim();
    if id.is_empty()
        || !eligible(row)
        || row["type"] != "video"
        || !has(&row["supported_specifications"], "v4")
        || !has(&row["modalities"]["output"], "video")
    {
        return None;
    }
    let info = &row["video_capabilities"];
    let operations = &info["supported_operations"];
    let text = has(operations, "text-to-video");
    let limits = &info["input_limits"]["image"];
    let inline =
        limits["supported_sources"].is_null() || has(&limits["supported_sources"], "base64");
    let frame = inline && has(operations, "image-to-video");
    let references = inline && has(operations, "reference-to-video");
    if !text && !frame && !references {
        return None;
    }
    let mut facts = VideoFacts::new("", frame || references);
    facts.first_frame = frame;
    facts.min_input_images = Some(u64::from(!text));
    facts.max_input_images = if references {
        limits["max_count"].as_u64()
    } else {
        Some(u64::from(frame))
    };
    Some((id.into(), facts))
}

pub(crate) fn supported(
    model: &mut ProviderModelInfo,
    catalog: Option<&crate::catalog::ModelCatalog>,
    provider: &str,
) -> bool {
    if model.id.trim().is_empty() || model.active == Some(false) {
        return false;
    }
    let indexed = catalog.and_then(|c| c.video_facts(provider, &model.id));
    let caps = &mut model.capabilities;
    match caps.output_modalities.as_ref().filter(|v| !v.is_empty()) {
        Some(output) if !output.iter().any(|v| v.eq_ignore_ascii_case("video")) => return false,
        None if indexed.is_none() => return false,
        _ => {}
    }
    caps.output_modalities = Some(vec!["video".into()]);
    if let Some(facts) = indexed {
        if caps.input_modalities.as_ref().is_none_or(Vec::is_empty) {
            caps.input_modalities = Some(facts.input.clone());
        }
        caps.video_first_frame.get_or_insert(facts.first_frame);
        caps.min_input_images = caps.min_input_images.or(facts.min_input_images);
        caps.max_input_images = caps
            .max_input_images
            .into_iter()
            .chain(facts.max_input_images)
            .min();
        if facts.deprecated && model.lifecycle_status.is_none() {
            model.lifecycle_status = Some("deprecated".into());
        }
    }
    caps.accepts_image_prompt()
        && (caps.min_input_images.unwrap_or(0) == 0 || caps.accepts_image_references())
        && caps
            .min_input_images
            .zip(caps.max_input_images)
            .is_none_or(|(min, max)| min <= max)
}

pub struct VideoGenerationRequest {
    pub model: ProviderModelInfo,
    pub prompt: String,
    pub images: Vec<ImageReference>,
}

impl VideoGenerationRequest {
    pub async fn prepare(
        provider: &str,
        model: ProviderModelInfo,
        prompt: String,
        images: Vec<crate::MessageAttachment>,
    ) -> Result<Self> {
        ensure!(!prompt.trim().is_empty(), "Describe the video to generate.");
        model
            .capabilities
            .validate_image_inputs(true, images.len())
            .map_err(anyhow::Error::msg)?;
        let images = crate::attachments::image_references(provider.to_owned(), images).await?;
        Ok(Self {
            model,
            prompt,
            images,
        })
    }

    pub(crate) fn openai_form(self, deployment: Option<&str>) -> Result<reqwest::multipart::Form> {
        use base64::Engine as _;
        let model = deployment
            .filter(|name| !name.trim().is_empty())
            .unwrap_or(&self.model.id);
        let mut form = reqwest::multipart::Form::new()
            .text("model", model.to_owned())
            .text("prompt", self.prompt);
        ensure!(
            self.images.len() <= 1,
            "This API supports one starting frame"
        );
        if let Some(image) = self.images.first() {
            let bytes = base64::engine::general_purpose::STANDARD.decode(&image.data)?;
            let name = match image.mime.as_str() {
                "image/png" => "frame.png",
                "image/jpeg" => "frame.jpg",
                "image/webp" => "frame.webp",
                _ => bail!("Unsupported frame format"),
            };
            let part = reqwest::multipart::Part::bytes(bytes)
                .file_name(name)
                .mime_str(&image.mime)?;
            form = form.part("input_reference", part);
        }
        Ok(form)
    }

    pub(crate) fn router_payload(&self) -> Value {
        let mut body = json!({"model":self.model.id,"prompt":self.prompt});
        let mut references: Vec<_> = self
            .images
            .iter()
            .map(|image| json!({"type":"image_url","image_url":{"url":image.data_url()}}))
            .collect();
        // Some providers ignore references when frame anchors are also present.
        if references.len() == 1 && self.model.capabilities.video_first_frame == Some(true) {
            references[0]["frame_type"] = json!("first_frame");
            body["frame_images"] = Value::Array(references);
        } else if !references.is_empty() {
            body["input_references"] = Value::Array(references);
        }
        body
    }
}

pub struct VideoGenerationResponse {
    pub bytes: Vec<u8>,
    pub mime: &'static str,
    pub extension: &'static str,
    pub usage: Option<TokenUsage>,
}

pub(crate) type Job = GenerationResult<VideoGenerationResponse>;

pub(crate) async fn json_response(
    request: reqwest::RequestBuilder,
    policy: ProviderTimeoutPolicy,
    provider: &str,
) -> Result<Value> {
    let response = crate::http::non_stream_request(request, policy)
        .send()
        .await?;
    if !response.status().is_success() {
        return Err(crate::http::provider_api_error(response, provider).await);
    }
    crate::http::read_response_json_bounded(response, Default::default(), "video_generation").await
}

pub(crate) fn model_info(raw: &Value, id: &str, provider: &str) -> Option<ProviderModelInfo> {
    if id.trim().is_empty() || !eligible(raw) {
        return None;
    }
    let mut model = crate::media::model_info(raw, id, provider);
    let mut input = crate::media::modalities(raw, "input");
    let output = crate::media::modalities(raw, "output");
    let (min, max, multiple) = crate::media::reference_limits(raw);
    if input.is_empty() && (multiple || min.is_some() || max.is_some()) {
        input.push("text".into());
        if max != Some(0) {
            input.push("image".into());
        }
    }
    model.capabilities.input_modalities = (!input.is_empty()).then_some(input);
    model.capabilities.output_modalities = (!output.is_empty()).then_some(output);
    model.capabilities.min_input_images = min;
    model.capabilities.max_input_images = max;
    Some(model)
}

pub(crate) async fn list(
    request: reqwest::RequestBuilder,
    policy: ProviderTimeoutPolicy,
    provider: &str,
    router: bool,
) -> Result<Vec<ProviderModelInfo>> {
    let data = json_response(request, policy, provider).await?;
    let rows = data["data"]
        .as_array()
        .or_else(|| data.as_array())
        .or_else(|| data["models"].as_array())
        .context("Invalid video model list")?;
    Ok(rows
        .iter()
        .filter_map(|raw| {
            let id = raw["id"].as_str()?.trim();
            let mut model = model_info(raw, id, provider)?;
            if router {
                let (_, facts) = router_model(raw)?;
                model.capabilities.input_modalities = Some(facts.input);
                model.capabilities.output_modalities = Some(vec!["video".into()]);
                model.capabilities.min_input_images = facts.min_input_images;
                model.capabilities.max_input_images = facts.max_input_images;
                model.capabilities.video_first_frame = Some(facts.first_frame);
            } else {
                // Both the multipart and xAI adapters send a single image as the opening frame.
                model.capabilities.video_first_frame = Some(true);
                let routes = &raw["supported_endpoints"];
                let route = routes.as_array().is_some_and(|r| {
                    r.iter().any(|v| {
                        v.as_str().is_some_and(|path| {
                            path.ends_with("/videos") || path.ends_with("/videos/generations")
                        })
                    })
                });
                if routes.as_array().is_some_and(|r| !r.is_empty()) && !route {
                    return None;
                }
                if route
                    || raw["supports_video_generation"] == true
                    || raw["mode"] == "video_generation"
                    || raw["type"] == "video"
                {
                    model
                        .capabilities
                        .output_modalities
                        .get_or_insert_with(|| vec!["video".into()]);
                }
            }
            Some(model)
        })
        .collect())
}

pub(crate) fn segment(id: &str) -> Result<&str> {
    ensure!(
        !id.is_empty()
            && !matches!(id, "." | "..")
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')),
        "Invalid video resource identifier"
    );
    Ok(id)
}

pub(crate) fn pending(id: &str, progress: &Value) -> Result<Job> {
    let mut handle = ProviderOperationHandle::new(id)?;
    handle.progress_percent = progress
        .as_f64()
        .filter(|value| (0.0..=100.0).contains(value))
        .map(|v| v as u8);
    handle.retry_after = std::time::Duration::from_secs(5);
    Ok(GenerationResult::Pending(handle))
}

pub(crate) async fn video_job(
    data: Value,
    expected: Option<&str>,
    content: impl FnOnce(&str) -> reqwest::RequestBuilder,
    policy: ProviderTimeoutPolicy,
    provider: &str,
) -> Result<Job> {
    let id = segment(data["id"].as_str().context("Video job ID missing")?)?;
    ensure!(
        expected.is_none_or(|expected| expected == id),
        "Unexpected video job ID"
    );
    match data["status"].as_str() {
        Some("queued" | "pending" | "in_progress" | "processing") => pending(id, &data["progress"]),
        Some("completed") => with_usage(
            download(content(id), policy, provider).await?,
            provider,
            &data,
        ),
        Some("failed" | "cancelled" | "canceled" | "expired") => {
            bail!("Video job {id} ended with status {}", data["status"])
        }
        _ => bail!("Unrecognized video generation status"),
    }
}

pub(crate) fn with_usage(mut result: Job, provider: &str, data: &Value) -> Result<Job> {
    if let GenerationResult::Completed(video) = &mut result {
        video.usage = crate::media::usage(provider, "video_generation", data);
    }
    Ok(result)
}

pub(crate) async fn download(
    request: reqwest::RequestBuilder,
    policy: ProviderTimeoutPolicy,
    provider: &str,
) -> Result<Job> {
    let response = crate::http::non_stream_request(request, policy)
        .send()
        .await?;
    if !response.status().is_success() {
        return Err(crate::http::provider_api_error(response, provider).await);
    }
    let bytes =
        crate::http::read_response_bytes_bounded(response, MAX_VIDEO_BYTES, "generated_video")
            .await?;
    complete(bytes)
}

pub(crate) async fn signed_download(provider: &str, url: &str) -> Result<Job> {
    let bytes = crate::media::download_media(provider, url, crate::media::MediaKind::Video)
        .await
        .map_err(|_| anyhow::anyhow!("Could not download generated video"))?;
    complete(bytes)
}

fn complete(bytes: Vec<u8>) -> Result<Job> {
    let mp4 = bytes.len() >= 16
        && &bytes[4..8] == b"ftyp"
        && (16..=bytes.len())
            .contains(&(u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize))
        && !matches!(
            &bytes[8..12],
            b"avif" | b"avis" | b"heic" | b"heix" | b"mif1" | b"msf1"
        );
    let (mime, extension) = if mp4 {
        ("video/mp4", "mp4")
    } else if bytes.starts_with(&[0x1a, 0x45, 0xdf, 0xa3])
        && bytes.windows(4).take(256).any(|v| v == b"webm")
    {
        ("video/webm", "webm")
    } else {
        bail!("Expected an MP4 or WebM video from the provider")
    };
    Ok(GenerationResult::Completed(VideoGenerationResponse {
        bytes,
        mime,
        extension,
        usage: None,
    }))
}

pub(crate) fn inline_video(data: &str) -> Result<Job> {
    use base64::Engine as _;
    ensure!(
        data.len() <= MAX_VIDEO_BYTES.div_ceil(3) * 4,
        "Video exceeds the download limit"
    );
    let bytes = base64::engine::general_purpose::STANDARD.decode(data)?;
    ensure!(
        bytes.len() <= MAX_VIDEO_BYTES,
        "Video exceeds the download limit"
    );
    complete(bytes)
}

pub(crate) async fn interaction(
    request: reqwest::RequestBuilder,
    policy: ProviderTimeoutPolicy,
    provider: &str,
    expected: Option<&str>,
) -> Result<Job> {
    let response = crate::http::non_stream_request(request, policy)
        .send()
        .await?;
    if !response.status().is_success() {
        return Err(crate::http::provider_api_error(response, provider).await);
    }
    let limits = crate::ProviderResponseLimits {
        max_transport_bytes: MAX_VIDEO_BYTES * 4 / 3 + 1024 * 1024,
        ..Default::default()
    };
    let data: Value =
        crate::http::read_response_json_bounded(response, limits, "video_interaction").await?;
    let id = segment(data["id"].as_str().context("Missing interaction ID")?)?;
    ensure!(
        expected.is_none_or(|v| v == id),
        "Unexpected video interaction ID"
    );
    match data["status"].as_str() {
        Some("in_progress" | "queued" | "pending") => pending(id, &data["progress"]),
        Some("completed") => {
            let video = data["steps"]
                .as_array()
                .into_iter()
                .flatten()
                .rev()
                .filter(|step| step["type"] == "model_output")
                .flat_map(|step| step["content"].as_array().into_iter().flatten())
                .find(|part| part["type"] == "video")
                .context("No video in the model output")?;
            with_usage(
                inline_video(video["data"].as_str().context("Missing video data")?)?,
                provider,
                &data,
            )
        }
        _ => bail!("Video interaction did not complete"),
    }
}

pub(crate) async fn video_stream(
    mut response: reqwest::Response,
    provider: &str,
    policy: ProviderTimeoutPolicy,
) -> Result<Job> {
    let mut decoder = crate::tools::stream::IncrementalSseDecoder::default();
    let mut received = 0usize;
    while let Some(chunk) = tokio::time::timeout(policy.inter_chunk_idle_timeout, response.chunk())
        .await
        .context("Timed out while receiving video")??
    {
        received = received.saturating_add(chunk.len());
        ensure!(
            received <= MAX_VIDEO_BYTES * 4 / 3 + 1024 * 1024,
            "Video response exceeds size limit"
        );
        for event in decoder.push(&chunk)? {
            if event.data.trim().is_empty() {
                continue;
            }
            let data: Value = serde_json::from_str(&event.data)?;
            if data["type"] == "error" {
                bail!("Video generation failed")
            }
            if data["type"] != "result" {
                continue;
            }
            let video = &data["videos"][0];
            let result = match video["type"].as_str() {
                Some("url") => {
                    signed_download(
                        provider,
                        video["url"].as_str().context("Missing video URL")?,
                    )
                    .await
                }
                Some("base64") => {
                    inline_video(video["data"].as_str().context("Missing video data")?)
                }
                _ => bail!("Unsupported video response"),
            }?;
            return with_usage(result, provider, &data);
        }
    }
    bail!("Video stream ended before the result")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Provider;

    fn sample() -> Value {
        json!({"id":"test/new","input_modalities":[{"type":"text"},{"type":"image"}],
          "output_modalities":[{"type":"video"}],"supported_frame_images":["first_frame"],
          "required_input_modalities":["text"],"supported_tasks":["generate","edit"]})
    }

    #[test]
    fn discovery_requires_a_reachable_generation_operation() {
        let mut row = sample();
        assert!(router_model(&row).unwrap().1.first_frame);
        for (key, invalid) in [
            ("required_input_modalities", json!(["audio"])),
            ("required_input_modalities", json!(["text", "video"])),
            ("supported_tasks", json!(["edit"])),
            ("output_modalities", json!(["text"])),
            ("active", json!(false)),
        ] {
            let mut invalid_row = row.clone();
            invalid_row[key] = invalid;
            assert!(router_model(&invalid_row).is_none(), "{key}");
        }
        row["required_input_modalities"] = json!(["text", "image"]);
        assert_eq!(router_model(&row).unwrap().1.min_input_images, Some(1));
        let mut reader = model_info(
            &json!({"input_modalities":["text","video"],"output_modalities":["text"]}),
            "reader",
            "fixture",
        )
        .unwrap();
        assert!(!supported(&mut reader, None, "fixture"));
        for invalid in [
            "",
            "..",
            "/another",
            "sample?url=foo",
            "https://example.org/",
        ] {
            assert!(segment(invalid).is_err());
        }
    }

    #[test]
    fn video_discovery_does_not_apply_image_output_rules() {
        let raw = json!({
            "type":"image-to-video",
            "input_modalities":["text","image"],
            "output_modalities":["video"],
            "supports_image_generation":false,
            "supported_parameters":{"output_format":{"values":["mp4"]},"input_references":{"min":1,"max":3}}
        });
        let mut model = model_info(&raw, "film", "fixture").unwrap();
        assert!(supported(&mut model, None, "fixture"));
        assert!(model.capabilities.validate_image_inputs(true, 0).is_err());
        assert!(model.capabilities.validate_image_inputs(true, 2).is_ok());
        assert!(model.capabilities.validate_image_inputs(true, 4).is_err());
        let mut unknown = model_info(
            &json!({"input_modalities":["text","image"]}),
            "unknown",
            "fixture",
        )
        .unwrap();
        assert!(!supported(&mut unknown, None, "fixture"));
    }

    #[test]
    fn vercel_distinguishes_reference_photos_from_initial_frames() {
        let mut raw = json!({
            "id":"film","type":"video","supported_specifications":["v4"],
            "modalities":{"output":["video"]},
            "video_capabilities":{"supported_operations":["reference-to-video"],
                "input_limits":{"image":{"max_count":3, "supported_sources":["base64"]}}}
        });
        let (_, facts) = vercel_model(&raw).unwrap();
        assert!(!facts.first_frame);
        assert_eq!(
            (facts.min_input_images, facts.max_input_images),
            (Some(1), Some(3))
        );
        raw["video_capabilities"]["supported_operations"] =
            json!(["image-to-video", "text-to-video"]);
        let (_, facts) = vercel_model(&raw).unwrap();
        assert!(facts.first_frame);
        assert_eq!(
            (facts.min_input_images, facts.max_input_images),
            (Some(0), Some(1))
        );
        raw["video_capabilities"]["supported_operations"] = json!(["video-to-video"]);
        assert!(vercel_model(&raw).is_none());
    }

    #[test]
    fn prompt_first_frame_and_ordered_reference_photos_have_distinct_payloads() {
        let model = model_info(&sample(), "test/new", "openrouter").unwrap();
        let mut request = VideoGenerationRequest {
            model,
            prompt: "pan left".into(),
            images: vec![],
        };
        request.model.capabilities.video_first_frame = Some(true);
        assert_eq!(
            request.router_payload(),
            json!({"model":"test/new","prompt":"pan left"})
        );
        let image = |data: &str| ImageReference {
            mime: "image/png".into(),
            data: data.into(),
        };
        request.images.push(image("QQ=="));
        let frame = request.router_payload();
        assert_eq!(frame["frame_images"][0]["frame_type"], "first_frame");
        assert!(frame.get("input_references").is_none());
        request.images.push(image("Qg=="));
        let references = request.router_payload();
        assert!(references.get("frame_images").is_none());
        assert_eq!(
            references["input_references"][0]["image_url"]["url"],
            "data:image/png;base64,QQ=="
        );
        assert_eq!(
            references["input_references"][1]["image_url"]["url"],
            "data:image/png;base64,Qg=="
        );
        assert!(complete(b"<html>error</html>".to_vec()).is_err());
        assert!(complete(b"\x00\x00\x00\x10ftypavifavif".to_vec()).is_err());
    }

    #[tokio::test]
    async fn openrouter_polls_the_accepted_job_and_downloads_from_the_configured_connection() {
        use tokio::{
            io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
            net::TcpListener,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut mp4 = b"\x00\x00\x00\x18ftypisom".to_vec();
            mp4.extend_from_slice(b"\x00\x00\x00\x00isommp42");
            for (path,body) in [
                ("GET /v1/videos/models",json!({"data":[sample()]}).to_string().into_bytes()),
                ("POST /v1/videos",json!({"id":"job-1","status":"pending","polling_url":"https://example.invalid/foreign"}).to_string().into_bytes()),
                ("GET /v1/videos/job-1",json!({"id":"job-1","status":"completed","usage":{"cost":0.15}}).to_string().into_bytes()),
                ("GET /v1/videos/job-1/content",mp4)
            ] {
                let (socket,_) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                assert!(line.starts_with(&format!("{path} HTTP/")));
                let mut length = 0usize;
                let mut authorized = false;
                loop {
                    line.clear();
                    assert_ne!(socket.read_line(&mut line).await.unwrap(),0);
                    let line = line.trim().to_ascii_lowercase();
                    if line.is_empty(){break}
                    authorized |= line=="authorization: bearer fixture";
                    if let Some(raw)=line.strip_prefix("content-length:"){length=raw.trim().parse().unwrap();}
                }
                assert!(authorized);
                if path.starts_with("POST") {
                    let mut bytes=vec![0;length];
                    socket.read_exact(&mut bytes).await.unwrap();
                    assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(),json!({"model":"test/new","prompt":"pan left"}));
                }
                socket.get_mut().write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).as_bytes()).await.unwrap();
                socket.get_mut().write_all(&body).await.unwrap();
            }
        });
        let provider = crate::providers::OpenRouterProvider::with_base_url("fixture", base);
        let mut models = provider
            .list_models_for_selection(pioneer_protocol::ModelPurpose::Video)
            .await
            .unwrap();
        let request = VideoGenerationRequest::prepare(
            provider.name(),
            models.pop().unwrap(),
            "pan left".into(),
            vec![],
        )
        .await
        .unwrap();
        let GenerationResult::Pending(job) = provider.generate_video(request).await.unwrap() else {
            panic!("Expected a pending job")
        };
        let GenerationResult::Completed(video) =
            provider.poll_video_generation(&job).await.unwrap()
        else {
            panic!("Expected a video")
        };
        assert_eq!(video.mime, "video/mp4");
        assert_eq!(video.usage.unwrap().raw_usage.unwrap()["cost"], json!(0.15));
        server.await.unwrap();
    }
}
