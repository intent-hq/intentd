//! Wire-policy glue for the `voice.transcribe` method.
//!
//! The engine + HTTP transports live in `intent-voice`; this module owns only
//! the parity-critical wire glue so it stays unit-testable without a network:
//! parsing/validating the wire request (base64 audio, size cap, provider
//! override, context), selecting the provider (per-call override else the
//! `voice.provider` setting), resolving the active [`VoiceEngine`] (injected
//! handle else the registry-built engine from the secrets store / env), and
//! mapping engine errors onto domain errors. It mirrors
//! `linear_ops::resolve_engine` / `sentry_ops`.
//!
//! GUARDRAIL: the provider API keys are secrets. They never appear here — the
//! engine reads them internally and only the transcript crosses the wire.

use std::sync::Arc;

use base64::Engine as _;
use intent_core::{Error, Result};
use intent_voice::{
    context, TranscribeRequest, VoiceEngine, VoiceProvider, VoiceRegistry, VoiceSettings,
};

/// Decoded-audio size cap (~25 MB): the provider upload limit; anything
/// larger is rejected with `InvalidParams` before touching the network.
pub(crate) const MAX_AUDIO_BYTES: usize = 25 * 1024 * 1024;

/// Default MIME type when the wire request omits `mimeType` (the FE recorder
/// produces webm/opus).
const DEFAULT_MIME_TYPE: &str = "audio/webm";

/// Settings path of the local Whisper model (`voice.whisper.model`).
pub(crate) const WHISPER_MODEL_SETTING_PATH: &str = "voice.whisper.model";

/// Overrides where local Whisper models live (dev sandboxes, tests).
const WHISPER_MODELS_DIR_ENV: &str = "INTENTD_WHISPER_MODELS_DIR";

/// Default value of the `voice.vocabulary` setting: a minimal seed biased
/// into every transcription until the user edits the list. Users add their
/// own terms; the shipped default carries only the product name.
pub(crate) const DEFAULT_VOCABULARY: &[&str] = &["Intent"];

/// The retired original 17-term seed default. Referenced only by the boot
/// migration ([`crate::settings::migrate_default_vocabulary`]): a stored
/// `voice.vocabulary` row that exactly matches this list (order-sensitive)
/// is treated as an untouched default and deleted so [`DEFAULT_VOCABULARY`]
/// applies.
pub(crate) const LEGACY_DEFAULT_VOCABULARY: &[&str] = &[
    "intentd",
    "Cloudlands",
    "workspace",
    "agent",
    "spec",
    "PR",
    "CI",
    "clippy",
    "Svelte",
    "TypeScript",
    "submodule",
    "monorepo",
    "JSON-RPC",
    "SQLite",
    "Rust",
    "cargo",
    "WebSocket",
];

/// A parsed `voice.transcribe` wire request.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParsedRequest {
    pub audio: Vec<u8>,
    pub mime_type: String,
    pub language: Option<String>,
    pub provider_override: Option<VoiceProvider>,
    pub prompt: Option<String>,
    pub keyterms: Vec<String>,
    /// Opt-in workspace-vocabulary injection (PROTOCOL §5.41, v4.6).
    /// Tolerant by design: absent/blank (and explicit `null`, like
    /// `context.keyterms`) parse to `None`; an unknown or stale id is the
    /// caller's concern (never an error there either); only a non-string
    /// value rejects with `InvalidParams`.
    pub workspace_id: Option<String>,
    /// Client log-correlation ID (`requestId?`, PROTOCOL §5.41). Logged with
    /// the request's daemon lines only. Tolerant: a missing, non-string or
    /// unsafe value parses to `None`, never an error.
    pub request_id: Option<String>,
}

/// Longest `requestId` the daemon logs.
const MAX_REQUEST_ID_LEN: usize = 64;

/// The client's `requestId` when it is a short token of `[A-Za-z0-9._:-]`.
/// Anything else is dropped so a log line can never carry client text.
fn parse_request_id(value: Option<&serde_json::Value>) -> Option<String> {
    let id = value?.as_str()?.trim();
    let safe = !id.is_empty()
        && id.len() <= MAX_REQUEST_ID_LEN
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'));
    safe.then(|| id.to_string())
}

/// Stable, log-safe class of a voice engine failure.
pub(crate) fn error_kind(e: &intent_voice::Error) -> &'static str {
    match e {
        intent_voice::Error::NotConfigured(_) => "not-configured",
        intent_voice::Error::ModelUnavailable(_) => "model-unavailable",
        intent_voice::Error::Config(_) => "config",
        intent_voice::Error::Auth(_) => "auth",
        intent_voice::Error::RateLimited(_) => "rate-limited",
        intent_voice::Error::Api(_) => "api",
        intent_voice::Error::Decode(_) => "decode",
        intent_voice::Error::ModelMissing(_) => "model-missing",
        intent_voice::Error::Unsupported(_) => "unsupported",
        intent_voice::Error::InvalidAudio(_) => "invalid-audio",
        intent_voice::Error::Local(_) => "local",
    }
}

/// Milliseconds since `started`, saturating.
pub(crate) fn elapsed_ms(started: std::time::Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// Log a `voice.transcribe` that failed before reaching the provider (no
/// key, missing Whisper model) and hand the error back unchanged.
pub(crate) fn log_setup_failure(
    request_id: &str,
    provider: VoiceProvider,
    started: std::time::Instant,
    error: Error,
) -> Error {
    let error_kind = match &error {
        Error::VoiceNotConfigured { .. } => "not-configured",
        Error::VoiceModelMissing { .. } => "model-missing",
        _ => "setup",
    };
    tracing::warn!(
        target: "intent_voice::transcribe",
        request_id,
        provider = provider.as_str(),
        elapsed_ms = elapsed_ms(started),
        error_kind,
        detail = %log_safe_detail(&error.to_string()),
        "voice.transcribe failed"
    );
    error
}

/// Longest failure detail the daemon logs.
const MAX_LOG_DETAIL_CHARS: usize = 200;

/// A failure message safe to log: URLs (which may be signed or carry a
/// custom base URL) are replaced and the text is bounded. Provider errors
/// never contain the API key (the header is marked sensitive).
pub(crate) fn log_safe_detail(message: &str) -> String {
    let mut out = String::with_capacity(message.len().min(MAX_LOG_DETAIL_CHARS));
    for (i, word) in message.split_whitespace().enumerate() {
        if i > 0 {
            out.push(' ');
        }
        let lower = word.to_ascii_lowercase();
        if let Some(start) = ["http://", "https://", "data:", "ws://", "wss://"]
            .iter()
            .filter_map(|scheme| lower.find(scheme))
            .min()
        {
            out.push_str(&word[..start]);
            out.push_str("<url>");
            if word.ends_with(')') {
                out.push(')');
            }
        } else {
            out.push_str(word);
        }
    }
    if out.chars().count() > MAX_LOG_DETAIL_CHARS {
        out = out.chars().take(MAX_LOG_DETAIL_CHARS).collect::<String>() + "…";
    }
    out
}

/// Map a voice engine/registry error onto a domain error (→ `-32603`): a
/// missing key (`NotConfigured` — exclusively the registry's no-key case;
/// provider failures such as `OpenAI` model-unavailable use distinct variants)
/// surfaces as `VoiceNotConfigured` so the wire carries
/// `error.data.code = "voice-no-api-key"` (monorepo#1448); any other
/// provider failure surfaces as `Internal` with a descriptive message (§9).
/// The descriptive text is identical in both shapes.
pub(crate) fn map_voice_err(e: intent_voice::Error) -> Error {
    match e {
        intent_voice::Error::NotConfigured(_) => Error::VoiceNotConfigured {
            detail: e.to_string(),
        },
        // A local Whisper model that is not downloaded → structured
        // `voice-whisper-model-missing` so clients offer the download.
        intent_voice::Error::ModelMissing(_) => Error::VoiceModelMissing {
            detail: e.to_string(),
        },
        // Audio the local engine cannot read is the caller's input problem.
        intent_voice::Error::InvalidAudio(message) => Error::InvalidParams(message),
        other => Error::Internal(other.to_string()),
    }
}

/// Where local Whisper models live: `INTENTD_WHISPER_MODELS_DIR`, else
/// `~/.intent/models/whisper` (next to the daemon's other user data).
pub(crate) fn whisper_models_dir() -> std::path::PathBuf {
    if let Some(dir) = std::env::var_os(WHISPER_MODELS_DIR_ENV).filter(|d| !d.is_empty()) {
        return dir.into();
    }
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .filter(|h| !h.is_empty())
        .map_or_else(std::env::temp_dir, std::path::PathBuf::from);
    home.join(".intent").join("models").join("whisper")
}

/// The catalog entry for a wire `model` id; anything else is the caller's
/// mistake (`-32602`).
pub(crate) fn whisper_spec(
    models: &intent_voice::whisper::WhisperModels,
    model: &str,
) -> Result<&'static intent_voice::whisper::WhisperModelSpec> {
    models.spec(model).ok_or_else(|| {
        Error::InvalidParams(format!(
            "model must be one of: {}",
            intent_voice::whisper::MODEL_IDS.join(", ")
        ))
    })
}

/// The local Whisper engine for the configured `model`: a model that is not
/// downloaded → `voice-whisper-model-missing`; an id outside the catalog
/// (a hand-edited setting) is reported the same way, naming the id.
pub(crate) fn whisper_engine(
    models: &intent_voice::whisper::WhisperModels,
    model: &str,
) -> Result<Arc<dyn VoiceEngine>> {
    models.engine(model).map_err(|e| match e {
        intent_voice::Error::Config(detail) => Error::VoiceModelMissing { detail },
        other => map_voice_err(other),
    })
}

/// Parse/validate the wire params: `audio` (required, base64), optional
/// `mimeType`, `language`, `provider`, and `context { prompt?, keyterms? }`.
/// Violations reject with `InvalidParams` (→ `-32602`).
pub(crate) fn parse_request(params: &serde_json::Value) -> Result<ParsedRequest> {
    let audio_b64 = params
        .get("audio")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| {
            Error::InvalidParams("Missing required parameter: audio (base64)".to_string())
        })?;
    // Reject oversized payloads before decoding: base64 expands ~4/3, so a
    // decoded cap of N is exceeded whenever the encoded text tops N*4/3.
    if audio_b64.len() > MAX_AUDIO_BYTES / 3 * 4 + 4 {
        return Err(Error::InvalidParams(format!(
            "audio exceeds the {} MB limit",
            MAX_AUDIO_BYTES / (1024 * 1024)
        )));
    }
    let audio = base64::engine::general_purpose::STANDARD
        .decode(audio_b64.trim())
        .map_err(|e| Error::InvalidParams(format!("audio is not valid base64: {e}")))?;
    if audio.is_empty() {
        return Err(Error::InvalidParams(
            "audio decoded to zero bytes".to_string(),
        ));
    }
    if audio.len() > MAX_AUDIO_BYTES {
        return Err(Error::InvalidParams(format!(
            "audio exceeds the {} MB limit",
            MAX_AUDIO_BYTES / (1024 * 1024)
        )));
    }

    let mime_type = params
        .get("mimeType")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(DEFAULT_MIME_TYPE)
        .to_string();
    let language = params
        .get("language")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string);
    let provider_override = match params.get("provider").and_then(|v| v.as_str()) {
        None => None,
        Some(s) => Some(VoiceProvider::parse(s).ok_or_else(|| {
            Error::InvalidParams(
                "provider must be one of: elevenlabs, openai, fal, whisper".to_string(),
            )
        })?),
    };

    let workspace_id = match params.get("workspaceId") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(s)) => {
            let trimmed = s.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        }
        Some(_) => {
            return Err(Error::InvalidParams(
                "workspaceId must be a string".to_string(),
            ))
        }
    };

    let ctx = params.get("context");
    let prompt = ctx
        .and_then(|c| c.get("prompt"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string);
    let keyterms = match ctx.and_then(|c| c.get("keyterms")) {
        None | Some(serde_json::Value::Null) => Vec::new(),
        Some(serde_json::Value::Array(items)) => items
            .iter()
            .map(|v| {
                v.as_str().map(str::to_string).ok_or_else(|| {
                    Error::InvalidParams("context.keyterms must be an array of strings".to_string())
                })
            })
            .collect::<Result<Vec<String>>>()?,
        Some(_) => {
            return Err(Error::InvalidParams(
                "context.keyterms must be an array of strings".to_string(),
            ))
        }
    };

    Ok(ParsedRequest {
        audio,
        mime_type,
        language,
        provider_override,
        prompt,
        keyterms,
        workspace_id,
        request_id: parse_request_id(params.get("requestId")),
    })
}

/// Select the active provider: the per-call override wins, else the
/// `voice.provider` setting value, else the default (`ElevenLabs`). An invalid
/// stored setting value falls back to the default rather than erroring.
pub(crate) fn select_provider(
    setting_value: Option<&str>,
    override_provider: Option<VoiceProvider>,
) -> VoiceProvider {
    if let Some(p) = override_provider {
        return p;
    }
    setting_value
        .and_then(VoiceProvider::parse)
        .unwrap_or_default()
}

/// Resolve the transcription language: the per-call `language` wins, else
/// the `voice.language` setting, else `None` (provider auto-detection). Both
/// inputs are trimmed and blank degrades to unset.
pub(crate) fn resolve_language(
    per_call: Option<&str>,
    setting_value: Option<&str>,
) -> Option<String> {
    per_call
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            setting_value
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
}

/// Parse the stored `voice.vocabulary` setting value into a term list: a JSON
/// array yields its string elements; anything else (absent, `null`, wrong
/// type, non-string elements) degrades to an empty list — never an error.
pub(crate) fn parse_vocabulary_setting(value: Option<&serde_json::Value>) -> Vec<String> {
    match value.and_then(|v| v.as_array()) {
        Some(items) => items
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect(),
        None => Vec::new(),
    }
}

/// Build the provider [`TranscribeRequest`]: merge the configured
/// `voice.vocabulary` terms, the auto-derived workspace vocabulary (empty
/// when the call carries no `workspaceId` — PROTOCOL §5.41, v4.6), and the
/// request keyterms — in that fixed order, under the existing dedup/cap
/// rules — and compose the `OpenAI` prompt from the merged terms verbatim
/// (see [`intent_voice::context`]). The `keyterms` field alone is then
/// sanitized to the `ElevenLabs` Scribe v2 rules
/// ([`context::sanitize_keyterms`]) — only `ElevenLabs` consumes it, and
/// `OpenAI` biasing must keep unsanitized spellings. Both fields are always
/// populated; each engine consumes the one it supports. `language` is the
/// resolved value from [`resolve_language`] (per-call > `voice.language`
/// setting > auto-detect).
pub(crate) fn build_engine_request(
    parsed: &ParsedRequest,
    vocabulary: &[String],
    workspace_terms: &[String],
    language: Option<String>,
) -> TranscribeRequest {
    // user voice.vocabulary → workspace auto-terms, ahead of the request
    // keyterms; merge_keyterms dedups case-insensitively with first spelling
    // winning, so earlier tiers keep priority.
    let mut biased: Vec<String> = Vec::with_capacity(vocabulary.len() + workspace_terms.len());
    biased.extend_from_slice(vocabulary);
    biased.extend_from_slice(workspace_terms);
    let merged = context::merge_keyterms(&biased, &parsed.keyterms);
    let prompt = context::compose_prompt(&merged, parsed.prompt.as_deref());
    let keyterms = context::sanitize_keyterms(&merged);
    TranscribeRequest {
        audio: parsed.audio.clone(),
        mime_type: parsed.mime_type.clone(),
        language,
        keyterms,
        prompt: Some(prompt),
    }
}

/// Resolve the active [`VoiceEngine`] for `provider`: the injected handle
/// (tests / explicit wiring) else the registry-built engine (key from the
/// secrets store / `ELEVENLABS_API_KEY` / `OPENAI_API_KEY`). A missing key
/// yields `VoiceNotConfigured` (graceful "not configured"), never a panic. Async
/// because the secrets lookup runs on the blocking pool with a bounded
/// timeout so a wedged backing store never blocks the async runtime.
pub(crate) async fn resolve_engine(
    injected: Option<Arc<dyn VoiceEngine>>,
    provider: VoiceProvider,
    model: Option<String>,
    secrets: &intent_core::SharedSecretStore,
) -> Result<Arc<dyn VoiceEngine>> {
    match injected {
        Some(engine) => Ok(engine),
        None => VoiceRegistry::from_settings(
            &VoiceSettings {
                provider,
                openai_model: if provider == VoiceProvider::OpenAi {
                    model.clone()
                } else {
                    None
                },
                fal_model: if provider == VoiceProvider::Fal {
                    model
                } else {
                    None
                },
                ..VoiceSettings::default()
            },
            secrets,
        )
        .await
        .map_err(map_voice_err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn b64(bytes: &[u8]) -> String {
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }

    #[test]
    fn parses_minimal_request_with_defaults() {
        let parsed = parse_request(&json!({ "audio": b64(b"hi") })).unwrap();
        assert_eq!(parsed.audio, b"hi");
        assert_eq!(parsed.mime_type, DEFAULT_MIME_TYPE);
        assert_eq!(parsed.language, None);
        assert_eq!(parsed.provider_override, None);
        assert_eq!(parsed.prompt, None);
        assert!(parsed.keyterms.is_empty());
    }

    #[test]
    fn parses_full_request() {
        let parsed = parse_request(&json!({
            "audio": b64(b"audio-bytes"),
            "mimeType": "audio/wav",
            "language": "en",
            "provider": "openai",
            "context": { "prompt": "Discussing CI.", "keyterms": ["Endara"] },
        }))
        .unwrap();
        assert_eq!(parsed.mime_type, "audio/wav");
        assert_eq!(parsed.language.as_deref(), Some("en"));
        assert_eq!(parsed.provider_override, Some(VoiceProvider::OpenAi));
        assert_eq!(parsed.prompt.as_deref(), Some("Discussing CI."));
        assert_eq!(parsed.keyterms, vec!["Endara".to_string()]);
    }

    #[test]
    fn request_id_keeps_safe_tokens_and_drops_the_rest() {
        let parse = |id: serde_json::Value| {
            parse_request(&json!({ "audio": b64(b"hi"), "requestId": id }))
                .unwrap()
                .request_id
        };
        assert_eq!(
            parse(json!("dict-7f3a91c2b04e")).as_deref(),
            Some("dict-7f3a91c2b04e")
        );
        assert_eq!(parse(json!("  a.b:c_d-1  ")).as_deref(), Some("a.b:c_d-1"));
        assert_eq!(parse(json!("has space")), None);
        assert_eq!(parse(json!("line\nbreak")), None);
        assert_eq!(parse(json!("x".repeat(MAX_REQUEST_ID_LEN + 1))), None);
        assert_eq!(parse(json!("")), None);
        assert_eq!(parse(json!(42)), None);
        assert_eq!(parse(json!(null)), None);
        assert_eq!(
            parse_request(&json!({ "audio": b64(b"hi") }))
                .unwrap()
                .request_id,
            None
        );
    }

    #[test]
    fn log_safe_detail_drops_urls_and_bounds_length() {
        assert_eq!(
            log_safe_detail(
                "voice api error: error sending request for url (https://fal.run/fal-ai/x?sig=abc)"
            ),
            "voice api error: error sending request for url (<url>)"
        );
        assert_eq!(
            log_safe_detail("fal.ai returned 500"),
            "fal.ai returned 500"
        );
        let long = "e".repeat(MAX_LOG_DETAIL_CHARS + 50);
        assert_eq!(
            log_safe_detail(&long).chars().count(),
            MAX_LOG_DETAIL_CHARS + 1
        );
    }

    #[test]
    fn missing_audio_rejects() {
        for params in [json!({}), json!({ "audio": "" }), json!({ "audio": "   " })] {
            let err = parse_request(&params).unwrap_err();
            assert!(matches!(err, Error::InvalidParams(m) if m.contains("audio")));
        }
    }

    #[test]
    fn invalid_base64_rejects() {
        let err = parse_request(&json!({ "audio": "!!not-base64!!" })).unwrap_err();
        assert!(matches!(err, Error::InvalidParams(m) if m.contains("base64")));
    }

    #[test]
    fn oversized_audio_rejects_before_decoding() {
        // Encoded length > cap*4/3 without allocating a 25MB decode.
        let big = "A".repeat(MAX_AUDIO_BYTES / 3 * 4 + 8);
        let err = parse_request(&json!({ "audio": big })).unwrap_err();
        assert!(matches!(err, Error::InvalidParams(m) if m.contains("limit")));
    }

    #[test]
    fn invalid_provider_rejects() {
        let err = parse_request(&json!({ "audio": b64(b"x"), "provider": "local" })).unwrap_err();
        assert!(matches!(err, Error::InvalidParams(m) if m.contains("provider")));
        let parsed = parse_request(&json!({ "audio": b64(b"x"), "provider": "whisper" })).unwrap();
        assert_eq!(parsed.provider_override, Some(VoiceProvider::Whisper));
    }

    #[test]
    fn non_string_keyterms_reject() {
        let err = parse_request(&json!({
            "audio": b64(b"x"),
            "context": { "keyterms": [1, 2] },
        }))
        .unwrap_err();
        assert!(matches!(err, Error::InvalidParams(m) if m.contains("keyterms")));
        let err = parse_request(&json!({
            "audio": b64(b"x"),
            "context": { "keyterms": "intentd" },
        }))
        .unwrap_err();
        assert!(matches!(err, Error::InvalidParams(m) if m.contains("keyterms")));
    }

    #[test]
    fn selects_provider_override_then_setting_then_default() {
        assert_eq!(
            select_provider(None, Some(VoiceProvider::OpenAi)),
            VoiceProvider::OpenAi
        );
        assert_eq!(select_provider(Some("openai"), None), VoiceProvider::OpenAi);
        assert_eq!(
            select_provider(Some("elevenlabs"), Some(VoiceProvider::OpenAi)),
            VoiceProvider::OpenAi,
            "per-call override wins over the setting"
        );
        assert_eq!(select_provider(None, None), VoiceProvider::ElevenLabs);
        assert_eq!(
            select_provider(Some("bogus"), None),
            VoiceProvider::ElevenLabs,
            "invalid stored value falls back to the default"
        );
    }

    #[test]
    fn engine_request_merges_context() {
        let parsed = parse_request(&json!({
            "audio": b64(b"x"),
            "context": { "prompt": "Release planning.", "keyterms": ["Endara"] },
        }))
        .unwrap();
        let vocabulary = vec!["intentd".to_string(), "clippy".to_string()];
        let req = build_engine_request(&parsed, &vocabulary, &[], parsed.language.clone());
        assert!(
            req.keyterms.contains(&"intentd".to_string()),
            "configured vocabulary merged in"
        );
        assert!(
            req.keyterms.contains(&"Endara".to_string()),
            "request terms"
        );
        let prompt = req.prompt.unwrap();
        assert!(prompt.contains("Vocabulary:"));
        assert!(prompt.ends_with("Release planning."));
    }

    #[test]
    fn engine_request_honors_custom_vocabulary() {
        let parsed = parse_request(&json!({ "audio": b64(b"x") })).unwrap();
        let vocabulary = vec!["Endara".to_string(), "TOON".to_string()];
        let req = build_engine_request(&parsed, &vocabulary, &[], parsed.language.clone());
        assert_eq!(req.keyterms, vec!["Endara".to_string(), "TOON".to_string()]);
        assert!(
            !req.keyterms.contains(&"intentd".to_string()),
            "no hardcoded base vocabulary"
        );
    }

    #[test]
    fn engine_request_with_empty_vocabulary_sends_only_request_keyterms() {
        let parsed = parse_request(&json!({
            "audio": b64(b"x"),
            "context": { "keyterms": ["Endara"] },
        }))
        .unwrap();
        let req = build_engine_request(&parsed, &[], &[], parsed.language.clone());
        assert_eq!(req.keyterms, vec!["Endara".to_string()]);
    }

    #[test]
    fn engine_request_sanitizes_keyterms_but_keeps_prompt_unsanitized() {
        let parsed = parse_request(&json!({
            "audio": b64(b"x"),
            "context": { "keyterms": ["[fix] task"] },
        }))
        .unwrap();
        let vocabulary = vec!["C:\\src".to_string()];
        let req = build_engine_request(&parsed, &vocabulary, &[], parsed.language.clone());
        assert_eq!(
            req.keyterms,
            vec!["C:src".to_string(), "fix task".to_string()],
            "keyterms carry the ElevenLabs-sanitized spellings"
        );
        let prompt = req.prompt.unwrap();
        assert!(
            prompt.contains("C:\\src") && prompt.contains("[fix] task"),
            "OpenAI prompt keeps unsanitized spellings: {prompt}"
        );
    }

    #[test]
    fn parses_workspace_id_tolerantly() {
        let parsed = parse_request(&json!({ "audio": b64(b"x") })).unwrap();
        assert_eq!(parsed.workspace_id, None, "absent → None");
        let parsed = parse_request(&json!({ "audio": b64(b"x"), "workspaceId": null })).unwrap();
        assert_eq!(parsed.workspace_id, None, "explicit null → None");
        let parsed = parse_request(&json!({ "audio": b64(b"x"), "workspaceId": "  " })).unwrap();
        assert_eq!(parsed.workspace_id, None, "blank → None");
        let parsed =
            parse_request(&json!({ "audio": b64(b"x"), "workspaceId": "ws-abc" })).unwrap();
        assert_eq!(parsed.workspace_id.as_deref(), Some("ws-abc"));
    }

    #[test]
    fn non_string_workspace_id_rejects() {
        for bad in [json!(42), json!(true), json!(["ws-abc"]), json!({})] {
            let err =
                parse_request(&json!({ "audio": b64(b"x"), "workspaceId": bad })).unwrap_err();
            assert!(
                matches!(err, Error::InvalidParams(ref m) if m.contains("workspaceId")),
                "expected InvalidParams naming workspaceId"
            );
        }
    }

    #[test]
    fn engine_request_merges_workspace_terms_between_vocab_and_request() {
        let parsed = parse_request(&json!({
            "audio": b64(b"x"),
            "context": { "keyterms": ["Endara"] },
        }))
        .unwrap();
        let vocabulary = vec!["Intent".to_string()];
        let workspace_terms = vec!["intentd".to_string(), "clippy".to_string()];
        let req = build_engine_request(
            &parsed,
            &vocabulary,
            &workspace_terms,
            parsed.language.clone(),
        );
        assert_eq!(
            req.keyterms,
            vec![
                "Intent".to_string(),
                "intentd".to_string(),
                "clippy".to_string(),
                "Endara".to_string(),
            ],
            "fixed merge order: user vocabulary → workspace auto-terms → request keyterms"
        );
    }

    #[test]
    fn workspace_terms_dedup_first_spelling_wins() {
        let parsed = parse_request(&json!({
            "audio": b64(b"x"),
            "context": { "keyterms": ["INTENTD"] },
        }))
        .unwrap();
        let vocabulary = vec!["Clippy".to_string()];
        let workspace_terms = vec!["intentd".to_string(), "clippy".to_string()];
        let req = build_engine_request(
            &parsed,
            &vocabulary,
            &workspace_terms,
            parsed.language.clone(),
        );
        assert_eq!(
            req.keyterms,
            vec!["Clippy".to_string(), "intentd".to_string()],
            "case-insensitive dedup, earlier tier's spelling wins"
        );
    }

    #[test]
    fn resolves_language_per_call_then_setting_then_none() {
        assert_eq!(
            resolve_language(Some("en"), Some("de")),
            Some("en".to_string()),
            "per-call language wins over the setting"
        );
        assert_eq!(resolve_language(None, Some("de")), Some("de".to_string()));
        assert_eq!(
            resolve_language(None, Some("  fr  ")),
            Some("fr".to_string()),
            "stored value is trimmed"
        );
        assert_eq!(
            resolve_language(Some("  fr  "), None),
            Some("fr".to_string()),
            "per-call value is trimmed"
        );
        assert_eq!(
            resolve_language(Some("   "), Some("de")),
            Some("de".to_string()),
            "blank per-call value falls back to the setting"
        );
        assert_eq!(resolve_language(None, Some("")), None, "blank means unset");
        assert_eq!(resolve_language(None, Some("   ")), None);
        assert_eq!(resolve_language(None, None), None, "auto-detect");
    }

    #[test]
    fn default_vocabulary_is_the_minimal_intent_seed() {
        assert_eq!(DEFAULT_VOCABULARY, &["Intent"]);
    }

    #[test]
    fn legacy_default_vocabulary_matches_the_original_terms() {
        assert_eq!(
            LEGACY_DEFAULT_VOCABULARY,
            &[
                "intentd",
                "Cloudlands",
                "workspace",
                "agent",
                "spec",
                "PR",
                "CI",
                "clippy",
                "Svelte",
                "TypeScript",
                "submodule",
                "monorepo",
                "JSON-RPC",
                "SQLite",
                "Rust",
                "cargo",
                "WebSocket",
            ]
        );
        assert_eq!(LEGACY_DEFAULT_VOCABULARY.len(), 17);
    }

    #[test]
    fn parses_vocabulary_setting_array() {
        let value = json!(["Endara", "TOON"]);
        assert_eq!(
            parse_vocabulary_setting(Some(&value)),
            vec!["Endara".to_string(), "TOON".to_string()]
        );
    }

    #[test]
    fn malformed_vocabulary_setting_degrades_to_empty() {
        for value in [
            json!(null),
            json!("intentd"),
            json!(42),
            json!({ "terms": ["intentd"] }),
        ] {
            assert!(
                parse_vocabulary_setting(Some(&value)).is_empty(),
                "expected empty for {value}"
            );
        }
        assert!(parse_vocabulary_setting(None).is_empty());
        // Non-string elements are skipped, string elements survive.
        let mixed = json!(["Endara", 42, null]);
        assert_eq!(
            parse_vocabulary_setting(Some(&mixed)),
            vec!["Endara".to_string()]
        );
    }

    #[test]
    fn maps_not_configured_to_voice_not_configured() {
        let mapped = map_voice_err(intent_voice::Error::NotConfigured("no key".into()));
        match mapped {
            Error::VoiceNotConfigured { detail } => {
                assert_eq!(
                    detail, "voice not configured: no key",
                    "detail carries the descriptive text unchanged"
                );
            }
            other => panic!("expected VoiceNotConfigured, got {other:?}"),
        }
    }

    #[test]
    fn maps_other_voice_errors_to_internal() {
        for e in [
            intent_voice::Error::Auth("401 Unauthorized".into()),
            intent_voice::Error::Api("500: Internal Server Error".into()),
            intent_voice::Error::ModelUnavailable("openai returned 404: model not found".into()),
            intent_voice::Error::Unsupported("built without local Whisper".into()),
            intent_voice::Error::Local("Whisper inference failed".into()),
        ] {
            let expected = e.to_string();
            let mapped = map_voice_err(e);
            assert!(
                matches!(mapped, Error::Internal(m) if m == expected),
                "non-NotConfigured errors keep mapping to Internal"
            );
        }
    }

    #[test]
    fn maps_local_whisper_errors() {
        let mapped = map_voice_err(intent_voice::Error::ModelMissing("not downloaded".into()));
        assert!(
            matches!(&mapped, Error::VoiceModelMissing { detail } if detail == "voice model missing: not downloaded"),
            "{mapped:?}"
        );
        let mapped = map_voice_err(intent_voice::Error::InvalidAudio("needs WAV".into()));
        assert!(
            matches!(&mapped, Error::InvalidParams(m) if m == "needs WAV"),
            "{mapped:?}"
        );
    }

    #[test]
    fn whisper_lookups_validate_model_ids() {
        let dir = tempfile::tempdir().unwrap();
        let models = intent_voice::whisper::WhisperModels::new(dir.path());
        assert_eq!(whisper_spec(&models, "base.en").unwrap().id, "base.en");
        let err = whisper_spec(&models, "medium").unwrap_err();
        assert!(
            matches!(&err, Error::InvalidParams(m) if m.contains("large-v3-turbo-q5_0")),
            "{err:?}"
        );
        // A stored id outside the catalog and an undownloaded model both
        // surface as the structured model-missing error.
        for id in ["medium", "base"] {
            let Err(err) = whisper_engine(&models, id) else {
                panic!("{id} must not build an engine");
            };
            if intent_voice::whisper::BUILT {
                assert!(
                    matches!(&err, Error::VoiceModelMissing { detail } if detail.contains(id)),
                    "{err:?}"
                );
            }
        }
    }
}
