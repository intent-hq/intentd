use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde::Deserialize;
use serde_json::json;

use crate::engine::{TranscribeRequest, Transcript, VoiceEngine};
use crate::error::{Error, Result};

pub const SCRIBE_V2: &str = "fal-ai/elevenlabs/speech-to-text/scribe-v2";
pub const COHERE_TRANSCRIBE: &str = "fal-ai/cohere-transcribe";
const SCRIBE_V1: &str = "fal-ai/elevenlabs/speech-to-text";
const CANARY: &str = "fal-ai/speech-to-text";
const CANARY_TURBO: &str = "fal-ai/speech-to-text/turbo";
const WIZPER: &str = "fal-ai/wizper";
pub const MODELS: &[&str] = &[
    SCRIBE_V2,
    COHERE_TRANSCRIBE,
    SCRIBE_V1,
    CANARY,
    CANARY_TURBO,
    WIZPER,
];

const SCRIBE_V1: &str = "fal-ai/elevenlabs/speech-to-text";
const WIZPER: &str = "fal-ai/wizper";

pub const MODELS: &[&str] = &[
    SCRIBE_V2,
    COHERE_TRANSCRIBE,
    SCRIBE_V1,
    "fal-ai/speech-to-text",
    "fal-ai/speech-to-text/turbo",
    WIZPER,
];

pub(crate) struct FalEngine {
    http: reqwest::Client,
    authorization: reqwest::header::HeaderValue,
    endpoint: String,
    model: String,
}

impl FalEngine {
    pub fn new(key: &str, base_url: Option<&str>, model: Option<&str>) -> Result<Self> {
        let model = model.unwrap_or(SCRIBE_V2);
        if !MODELS.contains(&model) {
            return Err(Error::Config("unsupported fal.ai dictation model".into()));
        }
        let mut authorization = reqwest::header::HeaderValue::from_str(&format!("Key {key}"))
            .map_err(|_| Error::Config("invalid fal.ai API key".into()))?;
        authorization.set_sensitive(true);
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(60))
            .build()
            .map_err(|error| Error::Config(format!("failed to build fal.ai client: {error}")))?;
        let base_url = base_url.unwrap_or("https://fal.run").trim_end_matches('/');
        Ok(Self {
            http,
            authorization,
            endpoint: format!("{base_url}/{model}"),
            model: model.to_owned(),
        })
    }
}

#[derive(Deserialize)]
struct FalTranscript {
    text: String,
}

#[derive(Deserialize)]
struct CanaryTranscript {
    output: String,
    #[serde(default)]
    partial: bool,
}

#[async_trait]
impl VoiceEngine for FalEngine {
    async fn transcribe(&self, request: TranscribeRequest) -> Result<Transcript> {
        let audio = STANDARD.encode(&request.audio);
        let mut input = json!({"audio_url": format!("data:{};base64,{audio}", request.mime_type)});
        if matches!(self.model.as_str(), SCRIBE_V1 | SCRIBE_V2) {
            input["tag_audio_events"] = json!(false);
            input["diarize"] = json!(false);
            if let Some(language) = request.language {
                input["language_code"] = json!(language);
            }
            if self.model == SCRIBE_V2 && !request.keyterms.is_empty() {
                input["keyterms"] = json!(request.keyterms);
            }
        } else if matches!(self.model.as_str(), COHERE_TRANSCRIBE | WIZPER) {
            if let Some(language) = request.language {
                input["language"] = json!(language);
            }
        }
        let response = self
            .http
            .post(&self.endpoint)
            .header(reqwest::header::AUTHORIZATION, self.authorization.clone())
            .json(&input)
            .send()
            .await?;
        let status = response.status();
        if !status.is_success() {
            let message = format!("fal.ai returned {status}");
            return Err(match status.as_u16() {
                401 | 403 => Error::Auth(message),
                404 => Error::ModelUnavailable(message),
                429 => Error::RateLimited(message),
                _ => Error::Api(message),
            });
        }
        let text = if matches!(self.model.as_str(), CANARY | CANARY_TURBO) {
            let transcript = response
                .json::<CanaryTranscript>()
                .await
                .map_err(|_| Error::Decode("invalid Canary transcription response".into()))?;
            if transcript.partial {
                return Err(Error::Decode("Canary returned a partial transcript".into()));
            }
            transcript.output
        } else {
            response
                .json::<FalTranscript>()
                .await
                .map_err(|_| Error::Decode("invalid fal.ai transcription response".into()))?
                .text
        };
        Ok(Transcript {
            text,
            duration_ms: None,
        })
    }

    fn provider_name(&self) -> &'static str {
        "fal"
    }
}
