//! Local media accounting after the existing attachment pipeline materializes
//! and verifies bytes. No inference, OCR, upload, or token-count API is used.
use super::{PreparedAttachment, attachment_bytes};
use crate::{AttachmentDataSource, ChatRequest, InputContentType, MessageContentPart};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::{collections::BTreeMap, io::Cursor};

#[derive(Clone, Debug)]
pub struct MediaInputEstimate {
    pub message: usize,
    pub part: usize,
    /// Local heuristic for context admission; never measured media billing.
    pub input_tokens: u64,
}

pub struct PreparedInputBudget {
    pub request: ChatRequest,
    pub media: Vec<MediaInputEstimate>,
}

pub(crate) async fn prepare(
    provider: &str,
    capabilities: &crate::ProviderCapabilities,
    mut request: ChatRequest,
) -> Result<PreparedInputBudget> {
    // Service-default serializers send full definitions, never positional items.
    request.tool_declarations = None;
    prepare_with_profile(
        provider,
        capabilities,
        request,
        crate::history::ProjectionProfile::ServiceDefault,
    )
    .await
}

pub(crate) async fn prepare_responses(
    provider: &str,
    capabilities: &crate::ProviderCapabilities,
    request: ChatRequest,
) -> Result<PreparedInputBudget> {
    prepare_with_profile(
        provider,
        capabilities,
        request,
        crate::history::ProjectionProfile::Responses,
    )
    .await
}

async fn prepare_with_profile(
    provider: &str,
    capabilities: &crate::ProviderCapabilities,
    mut request: ChatRequest,
    profile: crate::history::ProjectionProfile,
) -> Result<PreparedInputBudget> {
    // Budget indexes must address the same provider view that materialization
    // emits, including tool-to-user preview media follow-ups.
    if let std::borrow::Cow::Owned(messages) =
        super::project_html_preview_media(provider, &request.messages)
    {
        request.messages = messages;
    }
    if !request
        .messages
        .iter()
        .any(|message| message.has_attachments())
    {
        return Ok(PreparedInputBudget {
            request,
            media: vec![],
        });
    }
    let prepared = super::prepare_messages_for_request_with_profile(
        provider,
        capabilities,
        &request,
        &request.messages,
        profile,
    )
    .await?;
    super::ensure_no_unrendered_attachments(provider, &prepared)?;
    pin_and_estimate(provider, request, prepared.attachments).await
}

/// Isolated CLI processes accept UTF-8 documents as literal conversation text
/// and selected binary media. Never delegate paths or remote fetches to a CLI.
pub async fn prepare_ask_cli_input(
    workspace: &str,
    runtime_id: &str,
    provider: &str,
    capabilities: &crate::ProviderCapabilities,
    request: ChatRequest,
) -> Result<PreparedInputBudget> {
    ensure!(
        request.tools.is_none()
            && request.tool_declarations.is_none()
            && request.tool_choice.is_none(),
        "Ask does not accept tools"
    );
    let adapter = if provider == "openai-codex" {
        "openai"
    } else {
        provider
    };
    let request = crate::history::project_request_for_provider(provider, request)?;
    if !request.messages.iter().any(|m| m.has_attachments()) {
        return Ok(PreparedInputBudget {
            request,
            media: vec![],
        });
    }
    let permit = tokio::time::timeout(
        super::ATTACHMENT_BLOCKING_QUEUE_TIMEOUT,
        super::attachment_blocking_governor().acquire_owned(),
    )
    .await??;
    let capabilities = capabilities.clone();
    let authority = format!("ask:{workspace}:{runtime_id}");
    let workspace = workspace.to_owned();
    let name = adapter.to_owned();
    let admission = super::admission::current();
    let (request, attachments) = pioneer_observability::work::spawn_blocking(move || {
        let _permit = permit;
        super::runtime::with_blocking_authority_scope(authority, || {
            super::admission::blocking_scope(admission, || {
                let attachments = resolve_cli_inputs(&workspace, &name, &capabilities, &request)?;
                Ok::<_, anyhow::Error>((request, attachments))
            })
        })
    })
    .await
    .context("Ask attachment worker failed")?
    .map_err(|error| {
        if super::media_input_problem(&error).is_some() {
            error
        } else {
            error.context(super::MediaInputRejection(
                "Check the format and size of your uploaded files or choose another model.",
            ))
        }
    })?;
    pin_and_estimate(adapter, request, attachments).await.context(super::MediaInputRejection("Ask could not read this file. Check that the image or PDF is valid, or attach UTF-8 text."))
}

fn resolve_cli_inputs(
    workspace: &str,
    adapter: &str,
    capabilities: &crate::ProviderCapabilities,
    request: &ChatRequest,
) -> Result<Vec<PreparedAttachment>> {
    use super::contracts::{self, MediaInputRejection};
    let config = super::default_attachment_pipeline_config();
    let mut binary = Vec::new();
    let mut text = Vec::new();
    let mut total = 0;
    for (mi, message) in request.messages.iter().enumerate() {
        for (pi, part) in message.content_parts.iter().enumerate() {
            let (kind, source) = match part {
                MessageContentPart::Text { .. } => continue,
                MessageContentPart::Image { image } => (InputContentType::Image, image),
                MessageContentPart::File { file } => (InputContentType::File, file),
                _ => return Err(MediaInputRejection("Ask CLI cannot accept audio or video. Choose an API model supporting this format.").into()),
            };
            ensure!(
                message.role == crate::Role::User
                    && match &source.source {
                        AttachmentDataSource::Bytes { .. } => true,
                        AttachmentDataSource::Path { .. } => source.artifact.as_ref().is_some_and(
                            |a| a.workspace_id == workspace && !a.artifact_id.is_empty()
                        ),
                        _ => false,
                    },
                "Upload your attachment before sending it to Ask"
            );
            ensure!(
                text.len() + binary.len() < config.max_attachments_per_request,
                "Too many attachments for Ask"
            );
            let file = super::resolve_attachment(
                adapter,
                capabilities,
                mi,
                pi,
                kind,
                source,
                &config,
                total,
            )?;
            total += file.size_bytes;
            match (adapter, kind, file.mime_type.as_str()) {
                (_, InputContentType::File, mime) if mime.starts_with("text/") || matches!(mime, "application/json" | "application/xml") => text.push(file),
                ("anthropic", InputContentType::File, "application/pdf")
                | ("anthropic", InputContentType::Image, "image/gif")
                | ("anthropic" | "openai", InputContentType::Image, "image/png" | "image/jpeg" | "image/webp") => binary.push(file),
                _ => return Err(MediaInputRejection("Unsupported Ask CLI attachment format. Choose a model supporting this file or attach UTF-8 text.").into()),
            }
        }
    }
    if !binary.is_empty() {
        let profile = crate::history::ProjectionProfile::ServiceDefault;
        let mut messages = request.messages.clone();
        // Plain files are serialized as text, not as a native file modality.
        for file in &text {
            messages[file.message_index].content_parts[file.part_index] =
                MessageContentPart::text("");
        }
        let catalog = crate::catalog::model_catalog()?;
        let model = super::admission::effective_model(adapter, &request.model, &catalog).context(
            MediaInputRejection(
                "Unknown media capabilities. Choose a model with documented attachment support.",
            ),
        )?;
        contracts::validate_effective_model_inputs_for_profile(
            adapter,
            capabilities,
            &messages,
            Some(&model),
            profile,
        )?;
        contracts::validate_prepared(adapter, &messages, &binary, profile)?;
        for attachment in &binary {
            contracts::validate_materialized_constraints(&model, attachment)?;
        }
        contracts::validate_model_media_limits(adapter, &model, &binary, profile)?;
    }
    binary.extend(text);
    binary.sort_by_key(|file| (file.message_index, file.part_index));
    Ok(binary)
}

async fn pin_and_estimate(
    provider: &str,
    mut request: ChatRequest,
    attachments: Vec<PreparedAttachment>,
) -> Result<PreparedInputBudget> {
    let admission = super::admission::current();
    let provider = provider.to_owned();
    // Header/document parsing and base64 encoding remain outside async workers
    // and outside every DB scope. The pipeline bounds both count and bytes.
    pioneer_observability::work::spawn_blocking(move || {
        let mut media = Vec::with_capacity(attachments.len());
        for attachment in attachments {
            let tokens = estimate(&provider, &request.model, &attachment)?;
            let bytes = attachment_bytes(&attachment)?;
            let part = request
                .messages
                .get_mut(attachment.message_index)
                .and_then(|message| message.content_parts.get_mut(attachment.part_index))
                .context("materialized media lost its request position")?;
            let target = match part {
                MessageContentPart::Image { image } => image,
                MessageContentPart::Audio { audio } => audio,
                MessageContentPart::Video { video } => video,
                MessageContentPart::File { file } => file,
                MessageContentPart::Text { .. } => {
                    anyhow::bail!("materialized media points to text")
                }
            };
            // Pin the bytes that were actually estimated. A later provider pass
            // can neither re-fetch an edited URL nor reopen a changed file.
            // Exact artifact identity is preserved for the existing upload cache.
            if let Some(state) = &admission {
                state.pin(&attachment)?;
            }
            target.source = AttachmentDataSource::Bytes {
                base64_data: STANDARD.encode(bytes),
            };
            target.mime_type = attachment.mime_type;
            target.name = Some(attachment.name);
            target.size_bytes = Some(attachment.size_bytes as u64);
            target.sha256 = Some(attachment.sha256);
            media.push(MediaInputEstimate {
                message: attachment.message_index,
                part: attachment.part_index,
                input_tokens: tokens.max(1),
            });
        }
        Ok(PreparedInputBudget { request, media })
    })
    .await
    .context("media accounting worker failed")?
}

fn text_tokens(text: &str) -> u64 {
    pioneer_compaction::text_tokens(text)
}

fn estimate(provider: &str, model: &str, attachment: &PreparedAttachment) -> Result<u64> {
    let bytes = attachment_bytes(attachment)?;
    ensure!(!bytes.is_empty(), "media input is empty");
    match attachment.kind {
        InputContentType::Image => {
            let (width, height) = image::ImageReader::new(Cursor::new(bytes))
                .with_guessed_format()?
                .into_dimensions()
                .context("image dimensions are unavailable")?;
            image_tokens(provider, model, width, height)
        }
        InputContentType::Audio => Ok(duration_millis(bytes, &attachment.mime_type)?
            .saturating_mul(50)
            .div_ceil(1000)),
        InputContentType::Video => Ok(duration_millis(bytes, &attachment.mime_type)?
            .saturating_mul(350)
            .div_ceil(1000)),
        InputContentType::File if attachment.mime_type == "application/pdf" => {
            let document = lopdf::Document::load_mem(bytes)
                .context("PDF structure is unavailable for input accounting")?;
            let pages = document.get_pages();
            ensure!(!pages.is_empty(), "PDF has no readable pages");
            // PDFs contribute both extracted text and a visual representation.
            // Missing text extraction is not OCR: page images remain budgeted.
            let mut total = 0_u64;
            for (number, page) in &pages {
                let text = document
                    .extract_text(&[*number])
                    .context("PDF text cannot be accounted for")?;
                let (width, height) = pdf_page_dimensions(&document, *page)?;
                total = total
                    .saturating_add(text_tokens(&text))
                    .saturating_add(image_tokens(provider, model, width, height)?);
            }
            Ok(total)
        }
        InputContentType::File | InputContentType::Text => {
            let text = std::str::from_utf8(bytes)
                .context("file input requires readable text or supported document metadata")?;
            Ok(text_tokens(text))
        }
    }
}

/// Use the actual inherited page box at 144 dpi. The baseline covers normal
/// document rasterization; unusual page sizes must not collapse to one tile.
/// This is a local estimate, not a promise about a provider's PDF renderer.
fn pdf_page_dimensions(
    document: &lopdf::Document,
    mut page: lopdf::ObjectId,
) -> Result<(u32, u32)> {
    for _ in 0..64 {
        let dictionary = document.get_dictionary(page)?;
        if let Ok(value) = dictionary.get(b"MediaBox") {
            let (_, value) = document.dereference(value)?;
            let values = value.as_array()?;
            ensure!(values.len() == 4, "PDF page box is malformed");
            let numbers = values
                .iter()
                .map(|value| value.as_float().map(f64::from))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let width = (numbers[2] - numbers[0]).abs() * 2.0;
            let height = (numbers[3] - numbers[1]).abs() * 2.0;
            ensure!(
                width.is_finite() && height.is_finite() && width > 0.0 && height > 0.0,
                "PDF page dimensions are unavailable"
            );
            return Ok((
                (width.ceil() as u32).max(1536),
                (height.ceil() as u32).max(2048),
            ));
        }
        page = dictionary.get(b"Parent")?.as_reference()?;
    }
    anyhow::bail!("PDF page inheritance exceeds the bounded depth")
}

/// Provider-specific local estimates, before the common N2 safety margin.
/// Sources: https://developers.openai.com/api/docs/guides/images-vision
/// https://platform.claude.com/docs/en/build-with-claude/vision
/// https://ai.google.dev/gemini-api/docs/tokens
pub fn image_tokens(provider: &str, model: &str, width: u32, height: u32) -> Result<u64> {
    ensure!(width > 0 && height > 0, "image has empty dimensions");
    let model = model.to_ascii_lowercase();
    let family = model.rsplit('/').next().unwrap_or(&model);
    if family.contains("claude") || provider == "anthropic" {
        // Taking the high-resolution tier also bounds unknown Claude aliases.
        return Ok(u64::from(width.div_ceil(28))
            .saturating_mul(u64::from(height.div_ceil(28)))
            .min(4784));
    }
    if family.contains("gemini") || provider == "gemini" {
        // Half-size tiles intentionally bound resolution-dependent subdivision.
        return Ok(u64::from(width.div_ceil(384))
            .saturating_mul(u64::from(height.div_ceil(384)))
            .saturating_mul(258));
    }
    let tile = if family.starts_with("gpt-4o-mini") {
        Some((2833_u64, 5667_u64))
    } else if family.starts_with("gpt-4o")
        || family == "gpt-4.1"
        || family.starts_with("gpt-4.1-20")
    {
        Some((85, 170))
    } else if family == "gpt-5" || family.starts_with("gpt-5-20") || family.starts_with("gpt-5.1") {
        Some((70, 140))
    } else if family.starts_with("o1") || family.starts_with("o3") {
        Some((75, 150))
    } else {
        None
    };
    if let Some((base, tile)) = tile {
        let scale = (2048.0 / f64::from(width.max(height)))
            .min(768.0 / f64::from(width.min(height)))
            .min(1.0);
        let w = (f64::from(width) * scale).ceil() as u64;
        let h = (f64::from(height) * scale).ceil() as u64;
        return Ok(base.saturating_add(
            w.div_ceil(512)
                .saturating_mul(h.div_ceil(512))
                .saturating_mul(tile),
        ));
    }
    let multiplier = if family.starts_with("gpt-4.1-nano") {
        246
    } else if family.starts_with("gpt-4.1-mini") {
        162
    } else if family.starts_with("o4-mini") {
        172
    } else if family.starts_with("gpt-5-nano") {
        150
    } else if family.starts_with("gpt-5") || family.starts_with("gpt-6") {
        120
    } else {
        400
    };
    // Count original patches without assuming an undocumented resizing cap.
    // Other vision models use this explicit local approximation; provider
    // overflow recovery remains necessary, as for text estimation.
    Ok(u64::from(width.div_ceil(32))
        .saturating_mul(u64::from(height.div_ceil(32)))
        .saturating_mul(multiplier)
        .div_ceil(100))
}

/// Rational duration bound for native limits; rounding is only for estimates.
/// Unsupported optional MP3 trim metadata retains the fully scanned,
/// untrimmed sample span, which can overestimate but never shorten admission.
#[derive(Clone, Copy, Debug)]
pub(super) struct NativeDuration {
    numer: u128,
    denom: u128,
}
impl NativeDuration {
    pub(super) const ZERO: Self = Self { numer: 0, denom: 1 };
    fn new(numer: u128, denom: u128) -> Self {
        let g = gcd(numer, denom);
        Self {
            numer: numer / g,
            denom: denom / g,
        }
    }
    pub(super) fn add(self, other: Self) -> Result<Self> {
        let g = gcd(self.denom, other.denom);
        let a = other.denom / g;
        let b = self.denom / g;
        let numer = self
            .numer
            .checked_mul(a)
            .and_then(|n| other.numer.checked_mul(b).and_then(|m| n.checked_add(m)))
            .context("native duration rational overflow")?;
        let denom = self
            .denom
            .checked_mul(a)
            .context("native duration denominator overflow")?;
        Ok(Self::new(numer, denom))
    }
    fn max(self, other: Self) -> Result<Self> {
        let a = self
            .numer
            .checked_mul(other.denom)
            .context("native duration comparison overflow")?;
        let b = other
            .numer
            .checked_mul(self.denom)
            .context("native duration comparison overflow")?;
        Ok(if a >= b { self } else { other })
    }
    pub(super) fn within_millis(self, limit: u64) -> Result<bool> {
        let left = self
            .numer
            .checked_mul(1000)
            .context("native duration limit overflow")?;
        let right = u128::from(limit)
            .checked_mul(self.denom)
            .context("native duration limit overflow")?;
        Ok(left <= right)
    }
    fn ceil(self, units: u128) -> Result<u64> {
        u64::try_from(
            self.numer
                .checked_mul(units)
                .context("duration resolution overflow")?
                .div_ceil(self.denom),
        )
        .context("duration resolution exceeds bounded representation")
    }
}
/// Signed timestamp in exact seconds. Only subtraction against one proven
/// container origin yields a duration; raw ticks from different bases never mix.
#[derive(Clone, Copy)]
struct TimelineTime {
    numer: i128,
    denom: u128,
}
impl TimelineTime {
    fn from_ticks(ticks: i64, base: symphonia::core::units::TimeBase) -> Self {
        // i64 × u32 fits i128 exactly; no sign/width loss here.
        Self {
            numer: i128::from(ticks) * i128::from(base.numer.get()),
            denom: u128::from(base.denom.get()),
        }
    }
    fn since(self, origin: Self) -> Result<NativeDuration> {
        let g = gcd(self.denom, origin.denom);
        let a = i128::try_from(origin.denom / g)?;
        let b = i128::try_from(self.denom / g)?;
        let n = self
            .numer
            .checked_mul(a)
            .and_then(|n| origin.numer.checked_mul(b).and_then(|o| n.checked_sub(o)))
            .context("native timeline subtraction overflow")?;
        let n = u128::try_from(n).context("media timestamp precedes proven container origin")?;
        Ok(NativeDuration::new(
            n,
            self.denom
                .checked_mul(origin.denom / g)
                .context("native timeline denominator overflow")?,
        ))
    }
}
fn checked_packet_end(
    pts: symphonia::core::units::Timestamp,
    dur: symphonia::core::units::Duration,
) -> Result<i64> {
    pts.checked_add(dur)
        .map(|end| end.get())
        .context("native packet end timestamp overflow")
}

fn gcd(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}
pub(super) fn duration_millis(bytes: &[u8], mime: &str) -> Result<u64> {
    native_duration(bytes, mime)?.ceil(1000)
}
#[cfg(test)]
pub(super) fn duration_nanos(bytes: &[u8], mime: &str) -> Result<u64> {
    native_duration(bytes, mime)?.ceil(1_000_000_000)
}
pub(super) fn native_duration(bytes: &[u8], mime: &str) -> Result<NativeDuration> {
    if matches!(
        mime,
        "video/mp4" | "audio/mp4" | "video/quicktime" | "audio/x-m4a"
    ) {
        let edits = super::mp4_timing::identity_edits(bytes)?;
        let context =
            mp4parse::read_mp4(&mut Cursor::new(bytes)).context("MP4 timing is unavailable")?;
        super::mp4_timing::validate_edits(&edits, &context)?;
        let mut duration = NativeDuration::ZERO;
        for track in &context.tracks {
            // Existing MP4 track spans are zero-origin bounds. An explicit
            // leading edit/loop breaks that proof; refuse instead of dropping it.
            ensure!(
                !track.looped.unwrap_or(false) && track.empty_duration.is_none_or(|v| v.0 == 0),
                "MP4 offset/loop timeline is not proven by native track spans"
            );
            let ticks = track
                .duration
                .context("MP4 track duration is unavailable")?;
            let scale = track
                .timescale
                .context("MP4 track time base is unavailable")?;
            ensure!(scale.0 > 0, "MP4 track time base is zero");
            duration = duration.max(NativeDuration::new(
                u128::from(ticks.0),
                u128::from(scale.0),
            ))?;
        }
        ensure!(duration.numer > 0, "MP4 duration is unavailable");
        return Ok(duration);
    }
    // These demuxers may populate Some(duration) from sampled byte lengths.
    // A raw complete frame scan establishes counts without estimated end trims.
    if matches!(mime, "audio/mpeg" | "audio/mp3") {
        let (samples, rate) = super::audio_timing::mp3_samples(bytes)?;
        return Ok(NativeDuration::new(u128::from(samples), u128::from(rate)));
    }
    if mime == "audio/aac" {
        let (samples, rate) = super::audio_timing::adts_samples(bytes)?;
        return Ok(NativeDuration::new(u128::from(samples), u128::from(rate)));
    }
    use symphonia::core::{
        formats::{FormatOptions, probe::Hint},
        io::{MediaSourceStream, MediaSourceStreamOptions},
        meta::MetadataOptions,
    };
    let source = MediaSourceStream::new(
        Box::new(Cursor::new(bytes.to_vec())),
        MediaSourceStreamOptions::default(),
    );
    let mut hint = Hint::new();
    hint.mime_type(mime);
    let mut format = symphonia::default::get_probe().probe(
        &hint,
        source,
        FormatOptions::default(),
        MetadataOptions::default(),
    )?;
    let webm = matches!(mime, "audio/webm" | "video/webm")
        .then(|| super::webm::timing(bytes))
        .transpose()?;
    let media = format.media_info().clone();
    let media_base = media
        .time_base
        .context("native container time base is unavailable")?;
    // MKV uses Segment-relative timestamps. Its rounded float duration is only
    // accepted after exact raw metadata proof and packet-end verification.
    if let Some(timing) = &webm {
        ensure!(
            media.start_ts.get() == 0
                && u64::from(media_base.numer.get()) * 1_000_000_000
                    == u64::from(media_base.denom.get()) * u64::from(timing.scale_nanos),
            "WebM segment origin/time base is not proven"
        );
        ensure!(
            media.duration.map(|d| d.get()) == timing.duration_ticks,
            "WebM library/raw segment duration mismatch"
        );
    } else {
        ensure!(
            format.tracks().len() == 1 || media.start_ts.get() == 0,
            "nonzero multi-track container origin is not proven"
        );
    }
    let origin = TimelineTime::from_ticks(media.start_ts.get(), media_base);
    let mut bases = BTreeMap::new();
    let mut duration = NativeDuration::ZERO;
    let mut unknown = std::collections::BTreeSet::new();
    let mut all_known = !format.tracks().is_empty();
    for track in format.tracks() {
        let base = track.time_base.or_else(|| {
            track
                .codec_params
                .as_ref()
                .and_then(|params| params.audio())
                .and_then(|params| params.sample_rate)
                .and_then(symphonia::core::units::TimeBase::try_from_recip)
        });
        if let Some(base) = base {
            bases.insert(track.id, base);
            if let Some(ticks) = track
                .duration
                .map(symphonia::core::units::Duration::get)
                .or_else(|| {
                    // num_frames is a count; it is ticks only at reciprocal
                    // audio sample rate, never arbitrary video timebase.
                    let rate = track.codec_params.as_ref()?.audio()?.sample_rate?;
                    (u64::from(base.numer.get()) * u64::from(rate) == u64::from(base.denom.get()))
                        .then_some(track.num_frames)
                        .flatten()
                })
            {
                let end = checked_packet_end(
                    track.start_ts,
                    symphonia::core::units::Duration::new(ticks),
                )?;
                TimelineTime::from_ticks(track.start_ts.get(), base).since(origin)?;
                duration = duration.max(TimelineTime::from_ticks(end, base).since(origin)?)?;
            } else {
                all_known = false;
                unknown.insert(track.id);
            }
        } else {
            anyhow::bail!("media track time base is unavailable");
        }
    }
    if !all_known {
        // Demux packet timestamps without decoding or transcribing audio/video.
        let mut complete = false;
        let mut spans = BTreeMap::<u32, (i64, i64)>::new();
        for _ in 0..1_000_000 {
            match format.next_packet() {
                Ok(Some(packet)) => {
                    ensure!(
                        bases.contains_key(&packet.track_id),
                        "packet references unknown timed track"
                    );
                    ensure!(
                        !unknown.contains(&packet.track_id) || packet.dur.get() > 0,
                        "unknown packet end duration; native span is not established"
                    );
                    let start = packet.pts.get();
                    let end = checked_packet_end(packet.pts, packet.dur)?;
                    TimelineTime::from_ticks(start, bases[&packet.track_id]).since(origin)?;
                    ensure!(end >= start, "invalid packet time span");
                    spans
                        .entry(packet.track_id)
                        .and_modify(|span| {
                            span.0 = span.0.min(start);
                            span.1 = span.1.max(end);
                        })
                        .or_insert((start, end));
                }
                Ok(None) => {
                    complete = true;
                    break;
                }
                Err(symphonia::core::errors::Error::IoError(error))
                    if error.kind() == std::io::ErrorKind::UnexpectedEof =>
                {
                    complete = true;
                    break;
                }
                Err(error) => return Err(error.into()),
            }
        }
        ensure!(
            complete,
            "media timing scan exceeded its bounded packet quantum"
        );
        for id in &unknown {
            let (start, end) = spans.get(id).context("media track timing is unavailable")?;
            ensure!(end > start, "media track duration is unavailable");
        }
        for (id, (_, end)) in spans {
            duration = duration.max(TimelineTime::from_ticks(end, bases[&id]).since(origin)?)?;
        }
    }
    if let Some(timing) = webm {
        if let Some(ticks) = timing.duration_ticks {
            let declared = ticks_span(ticks, media_base);
            let bound = declared.max(duration)?;
            ensure!(
                bound.numer == declared.numer && bound.denom == declared.denom,
                "WebM declared segment duration precedes measured packet end"
            );
            duration = declared;
        }
    }
    ensure!(duration.numer > 0, "media duration is unavailable");
    Ok(duration)
}
fn ticks_span(ticks: u64, base: symphonia::core::units::TimeBase) -> NativeDuration {
    NativeDuration::new(
        u128::from(ticks) * u128::from(base.numer.get()),
        u128::from(base.denom.get()),
    )
}
#[cfg(test)]
fn ticks_nanos(ticks: u64, base: symphonia::core::units::TimeBase) -> u64 {
    ticks_span(ticks, base).ceil(1_000_000_000).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attachments::{
        AttachmentTransportKind, AttachmentTransportPlan, PreparedAttachmentSource,
    };

    fn attachment(kind: InputContentType, mime: &str, bytes: Vec<u8>) -> PreparedAttachment {
        PreparedAttachment {
            message_index: 0,
            part_index: 0,
            kind,
            mime_type: mime.into(),
            name: "fixture".into(),
            size_bytes: bytes.len(),
            sha256: String::new(),
            source: PreparedAttachmentSource::Bytes,
            bytes: Some(bytes),
            artifact: None,
            transport_plan: AttachmentTransportPlan {
                kind: AttachmentTransportKind::Inline,
                reason: "fixture".into(),
            },
        }
    }
    fn png(width: u32, height: u32) -> Vec<u8> {
        let mut output = Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(width, height)
            .write_to(&mut output, image::ImageFormat::Png)
            .unwrap();
        output.into_inner()
    }
    fn wav() -> Vec<u8> {
        let length = 16_000_u32;
        let mut out = Vec::new();
        out.extend(b"RIFF");
        out.extend((36 + length).to_le_bytes());
        out.extend(b"WAVEfmt ");
        out.extend(16_u32.to_le_bytes());
        out.extend(1_u16.to_le_bytes());
        out.extend(1_u16.to_le_bytes());
        out.extend(8000_u32.to_le_bytes());
        out.extend(16000_u32.to_le_bytes());
        out.extend(2_u16.to_le_bytes());
        out.extend(16_u16.to_le_bytes());
        out.extend(b"data");
        out.extend(length.to_le_bytes());
        out.resize(44 + length as usize, 0);
        out
    }
    pub(super) fn mp4(duration: u32) -> Vec<u8> {
        fn atom(name: &[u8; 4], bytes: &[u8]) -> Vec<u8> {
            let mut out = ((bytes.len() + 8) as u32).to_be_bytes().to_vec();
            out.extend(name);
            out.extend(bytes);
            out
        }
        let mut timing = vec![0; 12];
        timing.extend(1000_u32.to_be_bytes());
        timing.extend(duration.to_be_bytes());
        timing.extend([0; 4]);
        let track = atom(b"trak", &atom(b"mdia", &atom(b"mdhd", &timing)));
        atom(b"moov", &track)
    }
    #[test]
    fn input_estimate_uses_decoded_dimensions_and_container_time() {
        let small = attachment(InputContentType::Image, "image/png", png(512, 512));
        let big = attachment(InputContentType::Image, "image/png", png(1536, 1024));
        assert_eq!(estimate("openai", "gpt-4o", &small).unwrap(), 255);
        assert!(estimate("openai", "gpt-4o", &big).unwrap() > 255);
        let audio = attachment(InputContentType::Audio, "audio/wav", wav());
        assert_eq!(
            duration_millis(audio.bytes.as_ref().unwrap(), "audio/wav").unwrap(),
            1000
        );
        // Context estimate remains a rounded duration heuristic, not billing.
        assert_eq!(estimate("gemini", "gemini-fixture", &audio).unwrap(), 50);
        let video = attachment(InputContentType::Video, "video/mp4", mp4(2500));
        assert_eq!(estimate("gemini", "gemini-fixture", &video).unwrap(), 875);
        assert!(duration_millis(&mp4(u32::MAX), "video/mp4").is_err());
        let mut mixed = mp4(2500);
        mixed.extend(&mp4(u32::MAX)[8..]);
        let length = (mixed.len() as u32).to_be_bytes();
        mixed[..4].copy_from_slice(&length);
        assert!(
            duration_millis(&mixed, "video/mp4").is_err(),
            "a known audio track must not hide an unknown video duration"
        );

        assert!(duration_millis(b"unreadable", "video/mp4").is_err());
        assert!(
            estimate(
                "openai",
                "gpt-4o",
                &attachment(InputContentType::Image, "image/png", vec![0; 20])
            )
            .is_err()
        );
    }
    #[test]
    fn input_estimate_text_is_unicode_and_unknown_input_is_not_zero() {
        let text = "История работы 🦀 ".repeat(30);
        assert_eq!(
            estimate(
                "fixture",
                "fixture",
                &attachment(
                    InputContentType::File,
                    "text/plain",
                    text.as_bytes().to_vec()
                )
            )
            .unwrap(),
            text_tokens(&text)
        );
        assert!(
            estimate(
                "fixture",
                "fixture",
                &attachment(
                    InputContentType::File,
                    "application/octet-stream",
                    vec![255; 20]
                )
            )
            .is_err()
        );
    }
    #[test]
    fn input_estimate_pdf_counts_every_page_and_extracted_text() {
        use lopdf::{Object, Stream, dictionary};
        let mut document = lopdf::Document::with_version("1.5");
        let pages_id = document.new_object_id();
        let font = document.add_object(
            dictionary! { "Type" => "Font", "Subtype" => "Type1", "BaseFont" => "Helvetica" },
        );
        let resources = document.add_object(dictionary! { "Font" => dictionary! { "F1" => font } });
        let content = document.add_object(Stream::new(
            dictionary! {},
            b"BT /F1 12 Tf (Preserve the evidence) Tj ET".to_vec(),
        ));
        let mut children = Vec::new();
        for _ in 0..2 {
            children.push(Object::Reference(document.add_object(
                dictionary! { "Type" => "Page", "Parent" => pages_id, "Contents" => content },
            )));
        }
        document.objects.insert(pages_id, dictionary! { "Type" => "Pages", "Kids" => children, "Count" => 2, "Resources" => resources, "MediaBox" => vec![0.into(), 0.into(), 612.into(), 792.into()] }.into());
        let catalog = document.add_object(dictionary! { "Type" => "Catalog", "Pages" => pages_id });
        document.trailer.set("Root", catalog);
        let mut bytes = Vec::new();
        document.save_to(&mut bytes).unwrap();
        let pages = attachment(InputContentType::File, "application/pdf", bytes);
        let total = estimate("openai", "gpt-4o", &pages).unwrap();
        assert!(total > 2 * image_tokens("openai", "gpt-4o", 1536, 2048).unwrap());
        assert!(
            estimate(
                "openai",
                "gpt-4o",
                &attachment(
                    InputContentType::File,
                    "application/pdf",
                    b"bad pdf".to_vec()
                )
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn input_estimate_pins_materialized_bytes_before_source_changes() {
        use crate::{
            ChatMessage, InputTypeSupport, MessageAttachment, ProviderCapabilities,
            ProviderInputCapabilities,
        };
        use std::sync::Arc;
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("image.png");
        let bytes = png(512, 512);
        std::fs::write(&path, &bytes).unwrap();
        let caps = ProviderCapabilities {
            streaming: true,
            vision: true,
            tool_calling: true,
            decision: false,
            embeddings: false,
            transcription: false,
            input_types: ProviderInputCapabilities {
                text: true,
                file: InputTypeSupport::native_inline_only(),
                image: InputTypeSupport::native_inline_only(),
                audio: InputTypeSupport::native_inline_only(),
                video: InputTypeSupport::native_inline_only(),
            },
        };
        let mut message = ChatMessage::user("inspect");
        message
            .content_parts
            .push(MessageContentPart::image(MessageAttachment::from_path(
                path.to_str().unwrap(),
                "image/png",
            )));
        let request = ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model: "gpt-4o".into(),
            messages: vec![message],
            temperature: None,
            max_tokens: None,
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning: None,
            compiled_prompt: None,
        };
        let catalog = Arc::new(
            crate::catalog::ModelCatalog::parse(
                include_str!("../../tests/fixtures/catalog/models.json"),
                include_str!("../../tests/fixtures/catalog/provenance.json"),
            )
            .unwrap(),
        );
        let state = Arc::new(super::super::admission::AdmissionState::for_test(catalog));
        let prepared = super::super::admission::scope(
            state.clone(),
            super::super::runtime::with_async_authority_scope(
                "fixture-media-authority".into(),
                prepare("openai", &caps, request),
            ),
        )
        .await
        .unwrap();
        std::fs::write(&path, b"changed after accounting").unwrap();
        assert_eq!(prepared.media[0].input_tokens, 255);
        let MessageContentPart::Image { image } = &prepared.request.messages[0].content_parts[0]
        else {
            panic!("lost image")
        };
        let AttachmentDataSource::Bytes { base64_data } = &image.source else {
            panic!("unpinned image")
        };
        assert_eq!(STANDARD.decode(base64_data).unwrap(), bytes);
        let next = super::super::admission::scope(
            state,
            super::super::runtime::with_async_authority_scope(
                "fixture-media-authority".into(),
                super::super::prepare_messages_for_provider_async(
                    "openai",
                    prepared.request.model.as_str(),
                    &caps,
                    &prepared.request.messages,
                ),
            ),
        )
        .await
        .unwrap();
        assert_eq!(attachment_bytes(&next.attachments[0]).unwrap(), bytes);
        assert_eq!(
            next.attachments[0].sha256,
            image.sha256.as_ref().unwrap().as_str()
        );
    }
}

#[cfg(test)]
mod native_span_rounding_tests {
    use super::*;
    #[test]
    fn native_timebase_rounding_has_no_inclusive_timestamp_tick() {
        use std::num::NonZeroU32;
        let base = symphonia::core::units::TimeBase::new(
            NonZeroU32::new(1).unwrap(),
            NonZeroU32::new(8000).unwrap(),
        );
        assert_eq!(ticks_nanos(8000, base), 1_000_000_000);
        assert_eq!(ticks_nanos(8001, base), 1_000_125_000);
        let thirds = symphonia::core::units::TimeBase::new(
            NonZeroU32::new(1).unwrap(),
            NonZeroU32::new(3).unwrap(),
        );
        assert_eq!(ticks_nanos(1, thirds), 333_333_334);
        assert_eq!(ticks_nanos(3, thirds), 1_000_000_000);
        let exact = ticks_span(1, thirds)
            .add(ticks_span(1, thirds))
            .unwrap()
            .add(ticks_span(1, thirds))
            .unwrap();
        assert!(exact.within_millis(1000).unwrap());
        assert!(!exact.within_millis(999).unwrap());
        assert_eq!(exact.ceil(1000).unwrap(), 1000);
    }
}

#[cfg(test)]
mod container_timeline_regressions {
    use super::*;
    use crate::attachments::media_fixtures::{TimingFixture, webm_timeline};
    #[test]
    fn mixed_shift_overlap_metadata_and_packet_scan_use_segment_timeline() {
        for declared_duration in [None, Some(11000.0)] {
            let bytes = webm_timeline(
                true,
                true,
                "webm",
                TimingFixture {
                    video_start: 10000,
                    declared_duration,
                    ..Default::default()
                },
            );
            assert_eq!(duration_millis(&bytes, "video/webm").unwrap(), 11000);
        }
        let half_ms = webm_timeline(
            false,
            true,
            "webm",
            TimingFixture {
                video_start: 20000,
                video_duration: 2000,
                timestamp_scale: 500_000,
                declared_duration: Some(22000.0),
                ..Default::default()
            },
        );
        assert_eq!(duration_millis(&half_ms, "video/webm").unwrap(), 11000);
        let trailing = webm_timeline(
            true,
            true,
            "webm",
            TimingFixture {
                video_start: 10000,
                declared_duration: Some(12000.0),
                ..Default::default()
            },
        );
        assert_eq!(duration_millis(&trailing, "video/webm").unwrap(), 12000);
        for (audio_start, video_start, expected) in [(0, 0, 1000), (0, 500, 1500), (500, 0, 1500)] {
            let bytes = webm_timeline(
                true,
                true,
                "webm",
                TimingFixture {
                    audio_start,
                    video_start,
                    ..Default::default()
                },
            );
            assert_eq!(duration_millis(&bytes, "video/webm").unwrap(), expected);
        }
        let leading = webm_timeline(
            false,
            true,
            "webm",
            TimingFixture {
                cluster_timestamp: 5000,
                ..Default::default()
            },
        );
        assert_eq!(duration_millis(&leading, "video/webm").unwrap(), 6000); // Segment zero, not per-track reset
        for timing in [
            TimingFixture {
                video_start: -1,
                ..Default::default()
            },
            TimingFixture {
                codec_delay: 1,
                ..Default::default()
            },
            TimingFixture {
                track_scale: 2.0,
                ..Default::default()
            },
            TimingFixture {
                declared_duration: Some(999.5),
                ..Default::default()
            },
            TimingFixture {
                declared_duration: Some(999.0),
                ..Default::default()
            },
        ] {
            assert!(
                native_duration(&webm_timeline(true, true, "webm", timing), "video/webm").is_err()
            );
        }
    }
    #[test]
    fn container_packet_end_near_i64_boundary_is_checked_not_clamped() {
        let overflow = webm_timeline(
            false,
            true,
            "webm",
            TimingFixture {
                cluster_timestamp: (i64::MAX - 1000) as u64,
                video_duration: 2000,
                ..Default::default()
            },
        );
        let error = native_duration(&overflow, "video/webm").unwrap_err();
        assert!(error.to_string().contains("packet end timestamp overflow"));
        let valid = webm_timeline(
            false,
            true,
            "webm",
            TimingFixture {
                cluster_timestamp: (i64::MAX - 2000) as u64,
                video_duration: 2000,
                ..Default::default()
            },
        );
        assert_eq!(
            duration_millis(&valid, "video/webm").unwrap(),
            i64::MAX as u64
        );
    }
    #[test]
    fn rational_origin_and_different_timebases_do_not_add_raw_ticks() {
        use std::num::NonZeroU32;
        let ms = symphonia::core::units::TimeBase::new(
            NonZeroU32::new(1).unwrap(),
            NonZeroU32::new(1000).unwrap(),
        );
        let sec = symphonia::core::units::TimeBase::new(
            NonZeroU32::new(1).unwrap(),
            NonZeroU32::new(1).unwrap(),
        );
        let origin = TimelineTime::from_ticks(5000, ms);
        assert_eq!(
            TimelineTime::from_ticks(11, sec)
                .since(origin)
                .unwrap()
                .ceil(1000)
                .unwrap(),
            6000
        );
        assert_eq!(
            TimelineTime::from_ticks(1000, ms)
                .since(TimelineTime::from_ticks(-1, sec))
                .unwrap()
                .ceil(1000)
                .unwrap(),
            2000
        );
        assert!(TimelineTime::from_ticks(-1, sec).since(origin).is_err());
    }
}

#[cfg(test)]
mod mp4_timeline_boundary_regressions {
    use super::*;
    #[test]
    fn leading_movie_edit_is_not_silently_erased_from_track_duration() {
        fn atom(id: &[u8; 4], bytes: &[u8]) -> Vec<u8> {
            [(bytes.len() as u32 + 8).to_be_bytes().as_slice(), id, bytes].concat()
        }
        // Valid metadata edit list: a 10s empty segment, then 1s media.
        // The existing narrow metadata timing fixture supplies the media track;
        // this negative test claims no complete encoded/endpoint acceptance.
        let raw = super::tests::mp4(1000);
        let mut edits = vec![0; 4];
        edits.extend(2u32.to_be_bytes());
        for (duration, start) in [(10000u32, -1i32), (1000, 0)] {
            edits.extend(duration.to_be_bytes());
            edits.extend(start.to_be_bytes());
            edits.extend(1i16.to_be_bytes());
            edits.extend(0i16.to_be_bytes());
        }
        let mut track = atom(b"edts", &atom(b"elst", &edits));
        track.extend(&raw[16..]);
        let bytes = atom(b"moov", &atom(b"trak", &track));
        assert!(
            native_duration(&bytes, "video/mp4")
                .unwrap_err()
                .to_string()
                .contains("MP4 nonidentity edit timeline")
        );
    }
}

#[cfg(test)]
mod confirmed_duration_regressions {
    use super::*;
    use crate::attachments::media_fixtures::{Mp4Edit, encoded_audio_mp4, vbr_adts, vbr_mp3};
    #[test]
    fn elementary_vbr_counts_are_independent_of_initial_bitrate_estimate() {
        // 100 MPEG1 frames *1152 samples /48000Hz =2400ms.
        let mp3 = native_duration(&vbr_mp3(100), "audio/mpeg").unwrap();
        assert_eq!(mp3.ceil(1000).unwrap(), 2400);
        assert!(mp3.within_millis(2400).unwrap());
        assert!(!mp3.within_millis(2399).unwrap());
        assert!(
            !native_duration(&vbr_mp3(101), "audio/mpeg")
                .unwrap()
                .within_millis(2400)
                .unwrap()
        );
        // 441 ADTS single raw blocks *1024 /44100Hz =10240ms.
        let aac = native_duration(&vbr_adts(441), "audio/aac").unwrap();
        assert_eq!(aac.ceil(1000).unwrap(), 10240);
        assert!(aac.within_millis(10240).unwrap());
        assert!(!aac.within_millis(10239).unwrap());
        assert!(
            !native_duration(&vbr_adts(442), "audio/aac")
                .unwrap()
                .within_millis(10240)
                .unwrap()
        );
        for (mime, mut bytes) in [("audio/mpeg", vbr_mp3(100)), ("audio/aac", vbr_adts(441))] {
            bytes.pop();
            assert!(native_duration(&bytes, mime).is_err());
        }
        let mut changed = vbr_mp3(100);
        changed[960 * 20 + 2] = 0x10; // 44.1kHz instead of48kHz
        assert!(native_duration(&changed, "audio/mpeg").is_err());
        let mut multiple = vbr_adts(441);
        multiple[6] |= 1;
        assert!(native_duration(&multiple, "audio/aac").is_err());
        assert!(native_duration(b"\xff\xf1", "audio/aac").is_err());
        assert!(native_duration(b"ID3", "audio/mpeg").is_err());
        let xing = crate::attachments::media_fixtures::xing_mp3(100, 100);
        assert_eq!(duration_millis(&xing, "audio/mpeg").unwrap(), 2400);
        assert!(
            native_duration(
                &crate::attachments::media_fixtures::xing_mp3(100, 99),
                "audio/mpeg"
            )
            .is_err()
        );
        let mut bad_trim = crate::attachments::media_fixtures::trimmed_xing_mp3(b"Info");
        // LAME requires the tag CRC; mutate descriptive data without changing
        // the MPEG frames. Unlike unprotected Lavc, this checksum is required.
        bad_trim[33 + 10] ^= 1;
        assert!(native_duration(&bad_trim, "audio/mpeg").is_err());
        assert!(native_duration(crate::attachments::regression::mp3(), "audio/mpeg").is_ok());
    }
    #[test]
    fn full_mp4_edit_table_requires_exact_single_identity_in_both_scales() {
        // Valid encoded AAC container; movie scale1000 and media scale44100.
        let no_edit = encoded_audio_mp4(None);
        assert_eq!(duration_millis(&no_edit, "audio/mp4").unwrap(), 10240);
        let identity = encoded_audio_mp4(Some(&[Mp4Edit {
            duration: 10240,
            start: 0,
            rate: 0x10000,
        }]));
        assert_eq!(duration_millis(&identity, "audio/mp4").unwrap(), 10240);
        for edits in [
            vec![
                Mp4Edit {
                    duration: 1000,
                    start: 0,
                    rate: 0x10000
                };
                2
            ],
            vec![Mp4Edit {
                duration: 1000,
                start: 44100,
                rate: 0x10000,
            }],
            vec![Mp4Edit {
                duration: 10240,
                start: 0,
                rate: 0x20000,
            }],
            vec![Mp4Edit {
                duration: 451584,
                start: 0,
                rate: 0x10000,
            }], // raw ticks are not movie ticks
        ] {
            assert!(native_duration(&encoded_audio_mp4(Some(&edits)), "audio/mp4").is_err());
        }
        // Exact reviewer metadata-only counterexample, distinct from encoded
        // admission fixtures: MDHD1s, movie1000Hz, two 1s positive edits, flags0.
        fn atom(id: &[u8], data: &[u8]) -> Vec<u8> {
            [((data.len() + 8) as u32).to_be_bytes().as_slice(), id, data].concat()
        }
        let mdia = super::tests::mp4(1000)[16..].to_vec();
        let mut elst = vec![0; 4];
        elst.extend(2u32.to_be_bytes());
        for _ in 0..2 {
            elst.extend(1000u32.to_be_bytes());
            elst.extend(0i32.to_be_bytes());
            elst.extend(0x10000i32.to_be_bytes());
        }
        let mut mvhd = vec![0; 12];
        mvhd.extend(1000u32.to_be_bytes());
        mvhd.extend(2000u32.to_be_bytes());
        mvhd.resize(100, 0);
        let bytes = atom(
            b"moov",
            &[
                atom(b"mvhd", &mvhd),
                atom(
                    b"trak",
                    &[mdia, atom(b"edts", &atom(b"elst", &elst))].concat(),
                ),
            ]
            .concat(),
        );
        assert!(
            native_duration(&bytes, "video/mp4")
                .unwrap_err()
                .to_string()
                .contains("nonidentity edit timeline")
        );
    }
}
