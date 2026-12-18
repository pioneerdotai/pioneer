//! Speech has an operation-specific catalogue. Audio chat models and voice cloning
//! endpoints without preset voices do not satisfy the text-only composer contract.
use crate::{ProviderTimeoutPolicy, http};
use anyhow::{Context, Result, ensure};
use pioneer_protocol::ProviderModelInfo;
use serde_json::Value;

const MAX_BYTES: usize = 32 * 1024 * 1024;

pub struct SpeechGenerationRequest {
    model: String,
    input: String,
    voice: String,
    format: String,
}

pub struct SpeechGenerationResponse {
    pub bytes: Vec<u8>,
    pub mime: &'static str,
    pub extension: &'static str,
}

impl SpeechGenerationRequest {
    pub fn prepare(
        model: ProviderModelInfo,
        input: String,
        selected: Option<&str>,
    ) -> Result<Self> {
        ensure!(!input.trim().is_empty(), "Enter text to read aloud");
        let voices = &model.capabilities.speech_voices;
        let voice = match selected {
            Some(id) => voices.iter().find(|v| v.as_str() == id),
            None => voices.first(),
        }
        .context("Choose an available voice for this speech model")?
        .clone();
        let format = model
            .capabilities
            .speech_format
            .filter(|f| matches!(f.as_str(), "mp3" | "wav"))
            .context("Unsupported speech format")?;
        Ok(Self {
            model: model.id,
            input,
            voice,
            format,
        })
    }
}

fn model_info(row: &Value, provider: &str) -> Option<ProviderModelInfo> {
    let id = row["id"].as_str()?.trim();
    if id.is_empty()
        || row["active"] == false
        || row["available"] == false
        || matches!(
            row["status"].as_str(),
            Some("inactive" | "disabled" | "retired" | "deleted" | "unavailable")
        )
    {
        return None;
    }
    let (voices, format) = match provider {
        "openrouter" => {
            if !row["input_modalities"]
                .as_array()?
                .iter()
                .any(|m| m["type"] == "text" || m == "text")
            {
                return None;
            }
            let output = row["output_modalities"]
                .as_array()?
                .iter()
                .find(|m| m["type"] == "speech")?;
            let params = &output["supported_parameters"];
            let formats = params["response_format"]["values"].as_array()?;
            let format = ["mp3", "wav"]
                .into_iter()
                .find(|fmt| formats.iter().any(|v| v == *fmt))?;
            let voices = params["voice"]["values"]
                .as_array()?
                .iter()
                .filter_map(Value::as_str)
                .filter(|v| {
                    !v.trim().is_empty() && v.len() <= 512 && !v.chars().any(char::is_control)
                })
                .map(str::to_owned)
                .collect::<Vec<_>>();
            (voices, format)
        }
        // /models only gives IDs. Intersect the live account with the
        // /audio/speech contract, including its smaller legacy voice set.
        "openai" => {
            let mut voices = vec!["alloy", "echo", "fable", "onyx", "nova", "shimmer"];
            match id {
                "tts-1" | "tts-1-hd" => {}
                "gpt-4o-mini-tts" | "gpt-4o-mini-tts-2025-03-20" | "gpt-4o-mini-tts-2025-12-15" => {
                    voices.extend(["ash", "ballad", "coral", "sage", "verse", "marin", "cedar"])
                }
                _ => return None,
            }
            (voices.into_iter().map(String::from).collect(), "mp3")
        }
        _ => return None,
    };
    if voices.is_empty() {
        return None;
    }
    let mut model = crate::media::model_info(row, id, provider);
    model.capabilities.input_modalities = Some(vec!["text".into()]);
    model.capabilities.output_modalities = Some(vec!["speech".into()]);
    model.capabilities.speech_voices = voices;
    model.capabilities.speech_format = Some(format.into());
    Some(model)
}

pub(crate) async fn list(
    request: reqwest::RequestBuilder,
    policy: ProviderTimeoutPolicy,
    provider: &str,
) -> Result<Vec<ProviderModelInfo>> {
    let response = http::non_stream_request(request, policy).send().await?;
    if !response.status().is_success() {
        return Err(http::provider_api_error(response, provider).await);
    }
    let data: Value =
        http::read_response_json_bounded(response, Default::default(), "speech_models").await?;
    Ok(data["data"]
        .as_array()
        .context("Invalid list of speech models")?
        .iter()
        .filter_map(|row| model_info(row, provider))
        .collect())
}

fn audio(bytes: Vec<u8>, format: &str) -> Result<SpeechGenerationResponse> {
    let (mime, extension) = match format {
        "mp3"
            if bytes.len() > 10
                && (bytes.starts_with(b"ID3") || (bytes[0] == 0xff && bytes[1] & 0xe0 == 0xe0)) =>
        {
            ("audio/mpeg", "mp3")
        }
        "wav" if bytes.len() > 44 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WAVE" => {
            ("audio/wav", "wav")
        }
        _ => anyhow::bail!("Speech provider returned invalid audio"),
    };
    Ok(SpeechGenerationResponse {
        bytes,
        mime,
        extension,
    })
}

pub(crate) async fn generate(
    request: reqwest::RequestBuilder,
    policy: ProviderTimeoutPolicy,
    provider: &str,
    speech: SpeechGenerationRequest,
) -> Result<SpeechGenerationResponse> {
    let body = serde_json::json!({"model":speech.model,"input":speech.input,"voice":speech.voice,"response_format":speech.format});
    let response = http::non_stream_request(request.json(&body), policy)
        .send()
        .await?;
    if !response.status().is_success() {
        return Err(http::provider_api_error(response, provider).await);
    }
    let bytes = http::read_response_bytes_bounded(response, MAX_BYTES, "speech_generation").await?;
    audio(bytes, &speech.format)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn speech_is_scoped_to_the_live_voice_and_format_list() {
        let mut row = json!({"id":"a/b","input_modalities":[{"type":"text"}],"output_modalities":[{"type":"speech","supported_parameters":{"voice":{"values":["Puck","Kore"]},"response_format":{"values":["pcm","wav"]}}}]});
        let model = model_info(&row, "openrouter").unwrap();
        let req =
            SpeechGenerationRequest::prepare(model.clone(), "Hello".into(), Some("Kore")).unwrap();
        assert_eq!((req.voice.as_str(), req.format.as_str()), ("Kore", "wav"));
        assert!(SpeechGenerationRequest::prepare(model, "Hello".into(), Some("alloy")).is_err());
        row["output_modalities"][0]["type"] = json!("audio");
        assert!(model_info(&row, "openrouter").is_none());
        assert!(model_info(&json!({"id":"gpt-audio"}), "openai").is_none());
        assert!(audio(b"{\"error\":true}".to_vec(), "mp3").is_err());
    }
}
