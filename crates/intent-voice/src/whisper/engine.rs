//! [`VoiceEngine`] over in-process whisper.cpp.
//!
//! The loaded model is cached in [`Runtime`] (one at a time; switching model
//! reloads) and inference is serialized: whisper.cpp saturates the CPU or
//! GPU on its own, and a second concurrent model would double memory.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Once};

use async_trait::async_trait;
use tokio::sync::Mutex;
use whisper_rs::{FullParams, SamplingStrategy, WhisperContext, WhisperContextParameters};

use crate::engine::{TranscribeRequest, Transcript, VoiceEngine};
use crate::error::{Error, Result};
use crate::whisper::audio;

/// whisper.cpp skips input under 1 s; pad short clips with silence.
const MIN_SAMPLES: usize = audio::SAMPLE_RATE as usize * 11 / 10;
const MAX_THREADS: usize = 8;

struct Loaded {
    path: PathBuf,
    ctx: Arc<WhisperContext>,
}

/// The cached model shared by every engine of one [`super::WhisperModels`].
#[derive(Default)]
pub(crate) struct Runtime {
    loaded: Arc<Mutex<Option<Loaded>>>,
}

impl Runtime {
    /// Drop the cached model if it is `path` (before deleting the file).
    pub(crate) async fn unload(&self, path: &Path) {
        let mut loaded = self.loaded.lock().await;
        if loaded.as_ref().is_some_and(|l| l.path == path) {
            *loaded = None;
        }
    }
}

pub(crate) struct WhisperEngine {
    runtime: Arc<Runtime>,
    path: PathBuf,
    english_only: bool,
}

impl WhisperEngine {
    pub(crate) fn new(runtime: Arc<Runtime>, path: PathBuf, english_only: bool) -> Self {
        Self {
            runtime,
            path,
            english_only,
        }
    }
}

#[async_trait]
impl VoiceEngine for WhisperEngine {
    async fn transcribe(&self, request: TranscribeRequest) -> Result<Transcript> {
        let mut samples = audio::decode_wav(&request.audio)?;
        let duration_ms = samples.len() as u64 * 1_000 / u64::from(audio::SAMPLE_RATE);
        if samples.len() < MIN_SAMPLES {
            samples.resize(MIN_SAMPLES, 0.0);
        }
        let language = if self.english_only {
            Some("en".to_string())
        } else {
            request.language.as_deref().and_then(whisper_language)
        };
        let prompt = request
            .prompt
            .map(|p| p.replace('\0', ""))
            .filter(|p| !p.trim().is_empty());
        let guard = self.runtime.loaded.clone().lock_owned().await;
        let path = self.path.clone();
        let text = tokio::task::spawn_blocking(move || {
            let mut guard = guard;
            run(
                &mut guard,
                &path,
                &samples,
                language.as_deref(),
                prompt.as_deref(),
            )
        })
        .await
        .map_err(|e| Error::Local(format!("whisper task failed: {e}")))??;
        Ok(Transcript {
            text,
            duration_ms: Some(duration_ms),
        })
    }

    fn provider_name(&self) -> &'static str {
        "whisper"
    }
}

fn run(
    loaded: &mut Option<Loaded>,
    path: &Path,
    samples: &[f32],
    language: Option<&str>,
    prompt: Option<&str>,
) -> Result<String> {
    static LOGGING: Once = Once::new();
    LOGGING.call_once(whisper_rs::install_logging_hooks);

    let ctx = match loaded.as_ref() {
        Some(l) if l.path == path => l.ctx.clone(),
        _ => {
            // Free the previous model before loading the next one.
            *loaded = None;
            let path_str = path
                .to_str()
                .ok_or_else(|| Error::Local("model path is not UTF-8".to_string()))?;
            let ctx =
                WhisperContext::new_with_params(path_str, WhisperContextParameters::default())
                    .map_err(|e| Error::Local(format!("cannot load Whisper model: {e}")))?;
            let ctx = Arc::new(ctx);
            *loaded = Some(Loaded {
                path: path.to_path_buf(),
                ctx: ctx.clone(),
            });
            ctx
        }
    };
    let mut state = ctx
        .create_state()
        .map_err(|e| Error::Local(format!("cannot start Whisper: {e}")))?;
    let mut params = FullParams::new(SamplingStrategy::Greedy { best_of: 1 });
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get().min(MAX_THREADS));
    params.set_n_threads(i32::try_from(threads).unwrap_or(4));
    params.set_translate(false);
    params.set_language(Some(language.unwrap_or("auto")));
    params.set_no_context(true);
    params.set_no_timestamps(true);
    params.set_suppress_blank(true);
    params.set_suppress_nst(true);
    params.set_print_special(false);
    params.set_print_progress(false);
    params.set_print_realtime(false);
    params.set_print_timestamps(false);
    if let Some(prompt) = prompt {
        params.set_initial_prompt(prompt);
    }
    state
        .full(params, samples)
        .map_err(|e| Error::Local(format!("Whisper inference failed: {e}")))?;
    let segments: Vec<String> = state
        .as_iter()
        .filter_map(|segment| {
            segment
                .to_str_lossy()
                .ok()
                .map(std::borrow::Cow::into_owned)
        })
        .collect();
    Ok(clean_transcript(&segments))
}

/// Whisper wants a bare ISO-639-1 code: `en-US` → `en`.
fn whisper_language(hint: &str) -> Option<String> {
    let primary = hint.trim().split(['-', '_']).next()?.to_ascii_lowercase();
    (primary.len() == 2 || primary.len() == 3).then_some(primary)
}

/// Join segments and drop Whisper's non-speech markers (`[BLANK_AUDIO]`,
/// `(silence)`, `[Music]`), which it emits for silent or noisy clips.
fn clean_transcript(segments: &[String]) -> String {
    segments
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty() && !is_marker(s))
        .collect::<Vec<_>>()
        .join(" ")
}

fn is_marker(segment: &str) -> bool {
    let bracketed = |open: char, close: char| {
        segment.starts_with(open)
            && segment.ends_with(close)
            && !segment[1..segment.len() - 1].contains([open, close])
    };
    bracketed('[', ']') || bracketed('(', ')')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleans_markers_and_joins_segments() {
        let segs = |v: &[&str]| v.iter().map(|s| (*s).to_string()).collect::<Vec<_>>();
        assert_eq!(clean_transcript(&segs(&[" [BLANK_AUDIO]"])), "");
        assert_eq!(
            clean_transcript(&segs(&[
                " Bump the submodule.",
                " (silence) ",
                " Then rerun CI."
            ])),
            "Bump the submodule. Then rerun CI."
        );
        assert_eq!(
            clean_transcript(&segs(&[" Use foo(bar) here."])),
            "Use foo(bar) here."
        );
    }

    #[test]
    fn normalizes_language_hints() {
        assert_eq!(whisper_language("en-US").as_deref(), Some("en"));
        assert_eq!(whisper_language(" FR ").as_deref(), Some("fr"));
        assert_eq!(whisper_language("auto"), None);
    }

    /// Real inference against a downloaded model. Set
    /// `INTENT_WHISPER_TEST_MODEL` (a ggml file) and
    /// `INTENT_WHISPER_TEST_WAV` (speech) to run it.
    #[tokio::test]
    #[ignore = "needs a Whisper model and a speech WAV on disk"]
    async fn transcribes_real_speech() {
        let model = std::env::var("INTENT_WHISPER_TEST_MODEL").expect("INTENT_WHISPER_TEST_MODEL");
        let wav = std::env::var("INTENT_WHISPER_TEST_WAV").expect("INTENT_WHISPER_TEST_WAV");
        let engine = WhisperEngine::new(Arc::new(Runtime::default()), PathBuf::from(model), false);
        let transcript = engine
            .transcribe(TranscribeRequest {
                audio: std::fs::read(wav).unwrap(),
                mime_type: "audio/wav".to_string(),
                language: Some("en".to_string()),
                ..TranscribeRequest::default()
            })
            .await
            .unwrap();
        println!("transcript: {}", transcript.text);
        assert!(!transcript.text.is_empty());
        assert!(transcript.duration_ms.unwrap() > 0);
    }
}
