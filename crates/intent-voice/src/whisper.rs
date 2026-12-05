//! Local speech-to-text: whisper.cpp running inside the daemon.
//!
//! - [`models`] — the curated ggml model catalog (ids, sizes, SHA-256).
//! - [`audio`] — WAV decoding to the 16 kHz mono samples Whisper needs.
//! - [`store`] — [`WhisperModels`]: model files on disk, background
//!   downloads, and the engine for a downloaded model.
//! - `engine` — the [`crate::VoiceEngine`] over whisper.cpp (only with the
//!   `local-whisper` feature on Unix or `x86_64` Windows MSVC; otherwise [`WhisperModels::engine`]
//!   reports [`crate::Error::Unsupported`]).
//!
//! No API key and no network at transcription time: the only network use is
//! the explicit model download from the public model host.

pub mod audio;
#[cfg(all(
    feature = "local-whisper",
    any(unix, all(windows, target_env = "msvc", target_arch = "x86_64"))
))]
mod engine;
pub mod models;
pub mod store;

pub use models::{WhisperModelSpec, DEFAULT_MODEL, MODELS, MODEL_IDS};
pub use store::{ModelState, WhisperModelStatus, WhisperModels};

/// Whether this build carries the in-process whisper.cpp engine (the
/// `local-whisper` feature on a Unix or `x86_64` Windows MSVC target).
pub const BUILT: bool = cfg!(all(
    feature = "local-whisper",
    any(
        unix,
        all(windows, target_env = "msvc", target_arch = "x86_64")
    )
));
