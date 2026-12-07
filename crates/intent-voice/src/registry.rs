//! Engine selection from settings.
//!
//! [`VoiceRegistry::from_settings`] resolves the provider API key (inline,
//! secrets store, or env fallback) and builds a [`VoiceEngine`]. A missing key
//! yields a typed [`Error::NotConfigured`] so the daemon stays up (graceful,
//! mirroring `intent-linear`).

use std::sync::Arc;

use intent_core::SharedSecretStore;
use serde::{Deserialize, Serialize};

use crate::engine::VoiceEngine;
use crate::error::{Error, Result};
use crate::providers::elevenlabs::ElevenLabsEngine;
use crate::providers::fal::FalEngine;
use crate::providers::openai::OpenAiEngine;
use crate::token;

/// A speech-to-text provider selectable via `voice.provider` or the per-call
/// `provider` override.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VoiceProvider {
    /// `ElevenLabs` Scribe (`scribe_v2`) — the default.
    #[default]
    ElevenLabs,
    /// `OpenAI` (configurable model, `whisper-1` fallback).
    OpenAi,
    /// fal.ai hosted transcription.
    Fal,
    /// Local whisper.cpp inference on the daemon host (no API key). Built by
    /// [`crate::whisper::WhisperModels::engine`], not by [`VoiceRegistry`].
    Whisper,
}

impl VoiceProvider {
    /// Wire spelling (`elevenlabs` | `openai` | `whisper`).
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            VoiceProvider::ElevenLabs => "elevenlabs",
            VoiceProvider::OpenAi => "openai",
            VoiceProvider::Fal => "fal",
            VoiceProvider::Whisper => "whisper",
        }
    }

    /// Parse a wire spelling; `None` for anything unknown.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "elevenlabs" => Some(VoiceProvider::ElevenLabs),
            "openai" => Some(VoiceProvider::OpenAi),
            "fal" => Some(VoiceProvider::Fal),
            "whisper" => Some(VoiceProvider::Whisper),
            _ => None,
        }
    }
}

/// Voice settings (`voice.*`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VoiceSettings {
    /// Selected provider (default `ElevenLabs`).
    #[serde(default)]
    pub provider: VoiceProvider,
    /// Inline API key (already resolved, e.g. read from the secrets store by
    /// the caller). When present and non-empty it takes precedence over the
    /// store/env resolution. SECRET — never logged.
    #[serde(default)]
    pub api_key: Option<String>,
    /// Override for the provider API endpoint (defaults to the public API).
    #[serde(default)]
    pub api_base_url: Option<String>,
    /// `OpenAI` transcription model (`voice.openai.model`); `None` uses the
    /// engine default. Ignored by other providers.
    #[serde(default)]
    pub openai_model: Option<String>,
    /// Hosted fal.ai transcription model.
    pub fal_model: Option<String>,
}

/// Builds the active [`VoiceEngine`] from settings.
pub struct VoiceRegistry;

impl VoiceRegistry {
    /// Construct the engine for the selected provider, or a typed
    /// [`Error::NotConfigured`] when no key is available. A stored key is read
    /// from `secrets` (the caller's store). Async because the
    /// secrets-store lookup runs on the blocking pool with a bounded timeout
    /// (see [`token::resolve`]).
    ///
    /// # Errors
    ///
    /// Returns [`Error::NotConfigured`] when no API key is available, and
    /// [`Error::Config`] for [`VoiceProvider::Whisper`] (a local engine needs
    /// the model store, see [`crate::whisper::WhisperModels::engine`]);
    /// propagates engine-construction failures.
    pub async fn from_settings(
        settings: &VoiceSettings,
        secrets: &SharedSecretStore,
    ) -> Result<Arc<dyn VoiceEngine>> {
        if settings.provider == VoiceProvider::Whisper {
            return Err(Error::Config(
                "voice: the local Whisper engine is built from the model store".to_string(),
            ));
        }
        let key = resolve_key(settings, secrets).await?;
        let base_url = settings.api_base_url.as_deref();
        Ok(match settings.provider {
            VoiceProvider::ElevenLabs => Arc::new(ElevenLabsEngine::new(&key, base_url)?),
            VoiceProvider::Fal => Arc::new(FalEngine::new(
                &key,
                base_url,
                settings.fal_model.as_deref(),
            )?),
            VoiceProvider::OpenAi => Arc::new(OpenAiEngine::new(
                &key,
                base_url,
                settings.openai_model.as_deref(),
            )?),
            VoiceProvider::Whisper => unreachable!("handled above"),
        })
    }
}

/// Resolve the API key from inline settings or the store/env chain.
async fn resolve_key(settings: &VoiceSettings, secrets: &SharedSecretStore) -> Result<String> {
    if let Some(key) = settings.api_key.as_deref() {
        if !key.trim().is_empty() {
            return Ok(key.trim().to_string());
        }
    }
    token::resolve(settings.provider, secrets)
        .await
        .ok_or_else(|| {
            Error::NotConfigured(format!(
                "voice: no API key found for {} (set {} or {})",
                settings.provider.as_str(),
                token::secret_account(settings.provider).unwrap_or_default(),
                token::env_var(settings.provider).unwrap_or_default(),
            ))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_secrets() -> SharedSecretStore {
        Arc::new(intent_core::InMemorySecretStore::default())
    }

    #[test]
    fn provider_round_trips_wire_spellings() {
        assert_eq!(VoiceProvider::ElevenLabs.as_str(), "elevenlabs");
        assert_eq!(VoiceProvider::OpenAi.as_str(), "openai");
        assert_eq!(
            VoiceProvider::parse("elevenlabs"),
            Some(VoiceProvider::ElevenLabs)
        );
        assert_eq!(VoiceProvider::parse("openai"), Some(VoiceProvider::OpenAi));
        assert_eq!(
            VoiceProvider::parse("whisper"),
            Some(VoiceProvider::Whisper)
        );
        assert_eq!(VoiceProvider::Whisper.as_str(), "whisper");
        assert_eq!(VoiceProvider::parse("local"), None);
        assert_eq!(VoiceProvider::default(), VoiceProvider::ElevenLabs);
    }

    #[tokio::test]
    async fn inline_key_builds_engine() {
        let settings = VoiceSettings {
            api_key: Some("xi-test".to_string()),
            ..VoiceSettings::default()
        };
        let engine = VoiceRegistry::from_settings(&settings, &test_secrets())
            .await
            .unwrap();
        assert_eq!(engine.provider_name(), "elevenlabs");
    }

    #[tokio::test]
    async fn inline_key_selects_openai() {
        let settings = VoiceSettings {
            provider: VoiceProvider::OpenAi,
            api_key: Some("sk-test".to_string()),
            ..VoiceSettings::default()
        };
        let engine = VoiceRegistry::from_settings(&settings, &test_secrets())
            .await
            .unwrap();
        assert_eq!(engine.provider_name(), "openai");
    }

    #[tokio::test]
    async fn registry_refuses_whisper() {
        let settings = VoiceSettings {
            provider: VoiceProvider::Whisper,
            ..VoiceSettings::default()
        };
        let Err(err) = VoiceRegistry::from_settings(&settings, &test_secrets()).await else {
            panic!("whisper must not build through the key registry");
        };
        assert!(matches!(err, Error::Config(_)), "{err}");
    }
}
