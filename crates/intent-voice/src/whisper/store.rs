//! On-disk Whisper models: status, verified background downloads, delete,
//! and the engine for a downloaded model.
//!
//! A model is `ready` when its file exists with the catalog size (the
//! SHA-256 is checked once, at download time). Downloads stream to
//! `<file>.part`, hash as they go, and are renamed into place only after
//! both size and digest match. One download per model at a time; `delete`
//! cancels a running one.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::engine::VoiceEngine;
use crate::error::{Error, Result};
use crate::whisper::models::{self, WhisperModelSpec};

/// Public model host (`<base>/<file>`).
pub const DEFAULT_SOURCE_URL: &str = "https://huggingface.co/ggerganov/whisper.cpp/resolve/main";

const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const READ_TIMEOUT: Duration = Duration::from_secs(60);

/// A model's download state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ModelState {
    /// Not on disk.
    Absent,
    /// A download is running.
    Downloading,
    /// On disk and usable.
    Ready,
}

/// One row of `voice.whisperModels.list`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WhisperModelStatus {
    pub id: &'static str,
    pub size_bytes: u64,
    pub english_only: bool,
    pub state: ModelState,
    /// Bytes on disk so far: the full size when ready, progress while
    /// downloading, 0 otherwise.
    pub downloaded_bytes: u64,
    /// Why the last download failed; cleared by the next download or delete.
    pub error: Option<String>,
}

#[derive(Default)]
struct Slot {
    active: Option<Download>,
    error: Option<String>,
}

#[derive(Clone)]
struct Download {
    received: Arc<AtomicU64>,
    cancel: Arc<AtomicBool>,
    /// This download's own temporary file: a cancelled download that wakes
    /// late cleans up only its own file, never a newer download's.
    part: PathBuf,
}

/// Distinguishes temporary files of successive downloads.
static NEXT_PART: AtomicU64 = AtomicU64::new(0);

/// The model directory plus in-flight downloads. Cheap to clone.
#[derive(Clone)]
pub struct WhisperModels {
    dir: PathBuf,
    source_url: String,
    catalog: &'static [WhisperModelSpec],
    http: reqwest::Client,
    slots: Arc<Mutex<HashMap<&'static str, Slot>>>,
    #[cfg(all(
        feature = "local-whisper",
        any(unix, all(windows, target_env = "msvc", target_arch = "x86_64"))
    ))]
    runtime: Arc<super::engine::Runtime>,
}

impl WhisperModels {
    /// Models live in `dir`; downloads come from [`DEFAULT_SOURCE_URL`].
    #[must_use]
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self::with_source(dir, DEFAULT_SOURCE_URL, models::MODELS)
    }

    /// A store over another source and catalog (tests).
    #[must_use]
    pub fn with_source(
        dir: impl Into<PathBuf>,
        source_url: &str,
        catalog: &'static [WhisperModelSpec],
    ) -> Self {
        let dir = dir.into();
        remove_stale_parts(&dir, catalog);
        #[expect(
            clippy::disallowed_methods,
            reason = "desktop-only Whisper model download from fixed host (huggingface.co); with_source is test-only"
        )]
        let http = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(READ_TIMEOUT)
            .build()
            .unwrap_or_default();
        Self {
            dir,
            source_url: source_url.trim_end_matches('/').to_string(),
            catalog,
            http,
            slots: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(all(
                feature = "local-whisper",
                any(unix, all(windows, target_env = "msvc", target_arch = "x86_64"))
            ))]
            runtime: Arc::new(super::engine::Runtime::default()),
        }
    }

    /// The model directory.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The catalog entry for `id`, if it is one of this store's models.
    #[must_use]
    pub fn spec(&self, id: &str) -> Option<&'static WhisperModelSpec> {
        self.catalog.iter().find(|m| m.id == id)
    }

    fn final_path(&self, spec: &WhisperModelSpec) -> PathBuf {
        self.dir.join(spec.file)
    }

    fn part_path(&self, spec: &WhisperModelSpec) -> PathBuf {
        let n = NEXT_PART.fetch_add(1, Ordering::Relaxed);
        self.dir
            .join(format!("{}.{}-{n}.part", spec.file, std::process::id()))
    }

    fn is_ready(&self, spec: &WhisperModelSpec) -> bool {
        std::fs::metadata(self.final_path(spec))
            .is_ok_and(|m| m.is_file() && m.len() == spec.size_bytes)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<&'static str, Slot>> {
        self.slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Status of every catalog model, in catalog order.
    #[must_use]
    pub fn list(&self) -> Vec<WhisperModelStatus> {
        let slots = self.lock();
        self.catalog
            .iter()
            .map(|spec| {
                let slot = slots.get(spec.id);
                let (state, downloaded_bytes) = match slot.and_then(|s| s.active.as_ref()) {
                    Some(d) => (ModelState::Downloading, d.received.load(Ordering::Relaxed)),
                    None if self.is_ready(spec) => (ModelState::Ready, spec.size_bytes),
                    None => (ModelState::Absent, 0),
                };
                WhisperModelStatus {
                    id: spec.id,
                    size_bytes: spec.size_bytes,
                    english_only: spec.english_only,
                    state,
                    downloaded_bytes,
                    error: slot.and_then(|s| s.error.clone()),
                }
            })
            .collect()
    }

    /// Current state of one model.
    #[must_use]
    pub fn state(&self, spec: &WhisperModelSpec) -> ModelState {
        if self.lock().get(spec.id).is_some_and(|s| s.active.is_some()) {
            ModelState::Downloading
        } else if self.is_ready(spec) {
            ModelState::Ready
        } else {
            ModelState::Absent
        }
    }

    /// Start downloading `spec` in the background unless it is already ready
    /// or downloading; returns the resulting state. Must run inside a tokio
    /// runtime.
    #[must_use = "the state says whether a download started"]
    pub fn start_download(&self, spec: &'static WhisperModelSpec) -> ModelState {
        let download = {
            let mut slots = self.lock();
            let slot = slots.entry(spec.id).or_default();
            if slot.active.is_some() {
                return ModelState::Downloading;
            }
            if self.is_ready(spec) {
                return ModelState::Ready;
            }
            let download = Download {
                received: Arc::new(AtomicU64::new(0)),
                cancel: Arc::new(AtomicBool::new(false)),
                part: self.part_path(spec),
            };
            slot.active = Some(download.clone());
            slot.error = None;
            download
        };
        let store = self.clone();
        tokio::spawn(async move {
            let outcome = store.download(spec, &download).await;
            let mut slots = store.lock();
            let slot = slots.entry(spec.id).or_default();
            // A delete may have replaced or cleared this download already.
            let current = slot
                .active
                .as_ref()
                .is_some_and(|d| Arc::ptr_eq(&d.cancel, &download.cancel));
            if current {
                slot.active = None;
                if let Err(e) = outcome {
                    tracing::warn!(model = spec.id, error = %e, "whisper model download failed");
                    slot.error = Some(e.to_string());
                }
            }
        });
        ModelState::Downloading
    }

    async fn download(&self, spec: &WhisperModelSpec, download: &Download) -> Result<()> {
        let result = self.fetch_to(spec, &download.part, download).await;
        if result.is_err() {
            let _ = tokio::fs::remove_file(&download.part).await;
        }
        result
    }

    async fn fetch_to(
        &self,
        spec: &WhisperModelSpec,
        part: &Path,
        download: &Download,
    ) -> Result<()> {
        tokio::fs::create_dir_all(&self.dir)
            .await
            .map_err(|e| local(&format!("cannot create {}: {e}", self.dir.display())))?;
        let url = format!("{}/{}", self.source_url, spec.file);
        let mut response = self.http.get(&url).send().await?.error_for_status()?;
        let mut file = tokio::fs::File::create(part)
            .await
            .map_err(|e| local(&format!("cannot write {}: {e}", part.display())))?;
        let mut hasher = Sha256::new();
        let mut received = 0u64;
        while let Some(chunk) = response.chunk().await? {
            if download.cancel.load(Ordering::Relaxed) {
                return Err(local("download cancelled"));
            }
            received += chunk.len() as u64;
            if received > spec.size_bytes {
                return Err(local("download is larger than the expected model size"));
            }
            hasher.update(&chunk);
            file.write_all(&chunk)
                .await
                .map_err(|e| local(&format!("cannot write {}: {e}", part.display())))?;
            download.received.store(received, Ordering::Relaxed);
        }
        file.flush()
            .await
            .map_err(|e| local(&format!("cannot write {}: {e}", part.display())))?;
        drop(file);
        if download.cancel.load(Ordering::Relaxed) {
            return Err(local("download cancelled"));
        }
        if received != spec.size_bytes {
            return Err(local(&format!(
                "download ended early ({received} of {} bytes)",
                spec.size_bytes
            )));
        }
        let digest = hex(&hasher.finalize());
        if digest != spec.sha256 {
            return Err(local("downloaded model failed its SHA-256 check"));
        }
        tokio::fs::rename(part, self.final_path(spec))
            .await
            .map_err(|e| local(&format!("cannot move model into place: {e}")))
    }

    /// Cancel any download of `spec` and remove its files. Returns whether
    /// there was anything to remove or cancel.
    ///
    /// # Errors
    ///
    /// [`Error::Local`] when an existing model file cannot be removed.
    pub async fn delete(&self, spec: &WhisperModelSpec) -> Result<bool> {
        let cancelled = {
            let mut slots = self.lock();
            slots.remove(spec.id).and_then(|s| s.active).map(|d| {
                d.cancel.store(true, Ordering::Relaxed);
                d.part
            })
        };
        #[cfg(all(
            feature = "local-whisper",
            any(unix, all(windows, target_env = "msvc", target_arch = "x86_64"))
        ))]
        self.runtime.unload(&self.final_path(spec)).await;
        let removed = match tokio::fs::remove_file(self.final_path(spec)).await {
            Ok(()) => true,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
            Err(e) => return Err(local(&format!("cannot delete model: {e}"))),
        };
        let cancelled = match cancelled {
            Some(part) => {
                let _ = tokio::fs::remove_file(part).await;
                true
            }
            None => false,
        };
        Ok(cancelled || removed)
    }

    /// The transcription engine for a downloaded model.
    ///
    /// # Errors
    ///
    /// [`Error::Unsupported`] without the `local-whisper` feature,
    /// [`Error::Config`] for an unknown id, [`Error::ModelMissing`] when the
    /// model is not downloaded.
    pub fn engine(&self, id: &str) -> Result<Arc<dyn VoiceEngine>> {
        if !super::BUILT {
            return Err(Error::Unsupported(
                "this daemon was built without local Whisper".to_string(),
            ));
        }
        let spec = self
            .spec(id)
            .ok_or_else(|| Error::Config(format!("unknown Whisper model {id:?}")))?;
        if self.state(spec) != ModelState::Ready {
            return Err(Error::ModelMissing(format!(
                "the Whisper model {id:?} is not downloaded (download it in Settings → Voice)"
            )));
        }
        #[cfg(all(
            feature = "local-whisper",
            any(unix, all(windows, target_env = "msvc", target_arch = "x86_64"))
        ))]
        {
            Ok(Arc::new(super::engine::WhisperEngine::new(
                self.runtime.clone(),
                self.final_path(spec),
                spec.english_only,
            )))
        }
        #[cfg(not(all(
            feature = "local-whisper",
            any(unix, all(windows, target_env = "msvc", target_arch = "x86_64"))
        )))]
        {
            unreachable!("BUILT is false without local-whisper")
        }
    }
}

/// Remove `<model file>.*.part` leftovers of downloads a previous daemon
/// run did not finish. Only called while constructing the store, before any
/// download of this process can exist.
fn remove_stale_parts(dir: &Path, catalog: &[WhisperModelSpec]) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let stale = Path::new(name).extension().is_some_and(|ext| ext == "part")
            && catalog
                .iter()
                .any(|spec| name.starts_with(&format!("{}.", spec.file)));
        if stale {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

fn local(message: &str) -> Error {
    Error::Local(message.to_string())
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut out, b| {
            let _ = write!(out, "{b:02x}");
            out
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::mock_http;

    fn hex_sha(bytes: &[u8]) -> String {
        hex(&Sha256::digest(bytes))
    }

    fn catalog(body: &str, sha: Option<String>) -> &'static [WhisperModelSpec] {
        let sha: &'static str = Box::leak(
            sha.unwrap_or_else(|| hex_sha(body.as_bytes()))
                .into_boxed_str(),
        );
        Box::leak(Box::new([WhisperModelSpec {
            id: "tiny",
            file: "ggml-tiny.bin",
            size_bytes: body.len() as u64,
            sha256: sha,
            english_only: false,
        }]))
    }

    fn no_part_files(dir: &Path) -> bool {
        std::fs::read_dir(dir).map_or(true, |entries| {
            !entries
                .flatten()
                .any(|e| e.path().extension().is_some_and(|ext| ext == "part"))
        })
    }

    async fn settle(store: &WhisperModels, spec: &WhisperModelSpec) {
        for _ in 0..200 {
            if store.state(spec) != ModelState::Downloading {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("download did not settle");
    }

    #[tokio::test]
    async fn downloads_verifies_and_deletes() {
        let body = "fake-ggml-model-bytes";
        let (url, log) = mock_http::spawn(vec![(200, body.to_string())]).await;
        let dir = tempfile::tempdir().unwrap();
        let store =
            WhisperModels::with_source(dir.path().join("whisper"), &url, catalog(body, None));
        let spec = store.spec("tiny").unwrap();
        assert_eq!(store.list()[0].state, ModelState::Absent);
        assert!(matches!(
            store.engine("tiny"),
            Err(Error::ModelMissing(_) | Error::Unsupported(_))
        ));

        assert_eq!(store.start_download(spec), ModelState::Downloading);
        settle(&store, spec).await;
        let row = &store.list()[0];
        assert_eq!(row.state, ModelState::Ready, "{row:?}");
        assert_eq!(row.downloaded_bytes, body.len() as u64);
        assert_eq!(row.error, None);
        assert!(log.lock().unwrap()[0]
            .head
            .starts_with("GET /ggml-tiny.bin "));
        assert!(no_part_files(store.dir()));
        // Already ready: no second request.
        assert_eq!(store.start_download(spec), ModelState::Ready);
        assert_eq!(log.lock().unwrap().len(), 1);

        assert!(store.delete(spec).await.unwrap());
        assert_eq!(store.list()[0].state, ModelState::Absent);
        assert!(!store.delete(spec).await.unwrap());
    }

    #[tokio::test]
    async fn digest_mismatch_is_discarded_with_error() {
        let body = "tampered-model";
        let (url, _log) = mock_http::spawn(vec![(200, body.to_string())]).await;
        let dir = tempfile::tempdir().unwrap();
        let store =
            WhisperModels::with_source(dir.path(), &url, catalog(body, Some("0".repeat(64))));
        let spec = store.spec("tiny").unwrap();
        assert_eq!(store.start_download(spec), ModelState::Downloading);
        settle(&store, spec).await;
        let row = &store.list()[0];
        assert_eq!(row.state, ModelState::Absent);
        assert!(row.error.as_deref().unwrap().contains("SHA-256"), "{row:?}");
        assert!(!store.final_path(spec).exists());
        assert!(no_part_files(store.dir()));
        // Delete clears the remembered failure.
        store.delete(spec).await.unwrap();
        assert_eq!(store.list()[0].error, None);
    }

    #[tokio::test]
    async fn http_failure_is_reported() {
        let (url, _log) = mock_http::spawn(vec![(404, "{}".to_string())]).await;
        let dir = tempfile::tempdir().unwrap();
        let store = WhisperModels::with_source(dir.path(), &url, catalog("x", None));
        let spec = store.spec("tiny").unwrap();
        assert_eq!(store.start_download(spec), ModelState::Downloading);
        settle(&store, spec).await;
        let row = &store.list()[0];
        assert_eq!(row.state, ModelState::Absent);
        assert!(row.error.as_deref().unwrap().contains("404"), "{row:?}");
    }

    /// Serves `body` on each connection: half, then the rest after
    /// `halves_delay[0]` on the first connection and `halves_delay[1]` on
    /// later ones.
    async fn slow_server(body: &'static [u8], halves_delay: [Duration; 2]) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let mut n = 0usize;
            while let Ok((mut socket, _)) = listener.accept().await {
                let delay = halves_delay[n.min(1)];
                n += 1;
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let _ = socket.read(&mut buf).await;
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let half = body.len() / 2;
                    let _ = socket.write_all(head.as_bytes()).await;
                    let _ = socket.write_all(&body[..half]).await;
                    let _ = socket.flush().await;
                    tokio::time::sleep(delay).await;
                    let _ = socket.write_all(&body[half..]).await;
                });
            }
        });
        format!("http://127.0.0.1:{port}")
    }

    /// Delete then download again while the first download is stalled: the
    /// cancelled download's cleanup must not touch the new download's file
    /// (review of intentd#4046).
    #[tokio::test]
    async fn cancelled_download_does_not_break_the_next_one() {
        const BODY: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
        let url = slow_server(
            BODY,
            [Duration::from_millis(300), Duration::from_millis(900)],
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let body = std::str::from_utf8(BODY).unwrap();
        let store = WhisperModels::with_source(dir.path(), &url, catalog(body, None));
        let spec = store.spec("tiny").unwrap();
        assert_eq!(store.start_download(spec), ModelState::Downloading);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(store.delete(spec).await.unwrap());
        assert_eq!(store.start_download(spec), ModelState::Downloading);
        for _ in 0..300 {
            if store.state(spec) != ModelState::Downloading {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let row = &store.list()[0];
        assert_eq!(row.state, ModelState::Ready, "{row:?}");
        assert_eq!(row.error, None);
    }

    #[test]
    fn stale_part_files_are_removed_on_start() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("ggml-tiny.bin.7.part"), b"stale").unwrap();
        std::fs::write(dir.path().join("notes.txt"), b"keep").unwrap();
        let _store =
            WhisperModels::with_source(dir.path(), "http://127.0.0.1:1", catalog("x", None));
        assert!(!dir.path().join("ggml-tiny.bin.7.part").exists());
        assert!(dir.path().join("notes.txt").exists());
    }

    #[test]
    fn wrong_size_file_is_not_ready() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            WhisperModels::with_source(dir.path(), "http://127.0.0.1:1", catalog("abcd", None));
        let spec = store.spec("tiny").unwrap();
        std::fs::write(store.final_path(spec), b"abc").unwrap();
        assert_eq!(store.state(spec), ModelState::Absent);
        std::fs::write(store.final_path(spec), b"abcd").unwrap();
        assert_eq!(store.state(spec), ModelState::Ready);
    }
}
