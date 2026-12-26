//! Update engine: fetch the channel manifest, compare versions, download +
//! sha256-verify + extract the platform archive, install atomically, prune.
//!
//! Every failure — network, HTTP status, manifest shape, checksum, archive —
//! is a soft failure returned as [`UpdateError`]; nothing here panics. The
//! caller (the supervisor) falls back to the last installed version.
//!
//! Install sequence (crash-safe, state written last):
//!
//! 1. download the archive to `sitter/tmp/…`, hashing while streaming
//! 2. verify sha256 against the manifest, extract next to the download
//! 3. stage `versions/.staging-…/intentd[.exe]` (exec perms, fsync) plus the
//!    archive's sibling payload (e.g. `libexec/tailcat`), preserving layout
//! 4. atomically rename the staging dir to `versions/<version>/`
//! 5. write `state.json` (`current_version`) via temp file + rename
//! 6. prune: keep the new and previous versions, delete the rest best-effort

use std::fmt::Write as _;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use sha2::{Digest, Sha256};

use crate::activity;
use crate::cli::Channel;
use crate::manifest::{self, ChannelManifest, ManifestError, PlatformEntry, TARGET_TRIPLE};
use crate::paths::{SitterPaths, DAEMON_BIN_NAME};
use crate::state::{self, SitterState};
use crate::telemetry::{self, CheckParams, CheckTrigger, UpdateEndpoint};

/// TCP connect timeout for all requests (fail fast when offline).
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Total timeout for fetching a channel manifest.
pub const MANIFEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Total timeout for downloading a platform archive.
pub const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// Result of a successful update check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpdateOutcome {
    /// A new version was downloaded, verified, and installed.
    Installed {
        version: String,
        /// Version that was current before this install, if any.
        previous: Option<String>,
    },
    /// The installed version is equal to or newer than the manifest's.
    AlreadyCurrent { version: String },
}

/// Result of a dry-run check ([`Updater::check_only`]): installed vs latest,
/// nothing downloaded or installed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateCheck {
    /// Currently installed version, when its binary actually exists (a
    /// wiped `versions/` dir reads as nothing installed, mirroring
    /// [`Updater::check_and_install`]).
    pub installed: Option<String>,
    /// Version the channel manifest points at.
    pub latest: String,
    /// True when a real check would install `latest` or repair the current release.
    pub update_available: bool,
}

/// Soft failures from an update check. The caller decides how to proceed
/// (typically: log and start the last installed daemon).
#[derive(Debug, thiserror::Error)]
pub enum UpdateError {
    #[error("failed to initialize http client: {0}")]
    Client(#[source] reqwest::Error),
    #[error("network error fetching {url}: {source}")]
    Network {
        url: String,
        #[source]
        source: reqwest::Error,
    },
    #[error("HTTP {status} fetching {url}")]
    HttpStatus {
        url: String,
        status: reqwest::StatusCode,
    },
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    #[error("manifest has no platform entry for {triple}")]
    NoPlatformEntry { triple: &'static str },
    #[error("manifest version {version:?} is not valid semver: {source}")]
    InvalidManifestVersion {
        version: String,
        #[source]
        source: semver::Error,
    },
    #[error("sha256 mismatch for {asset}: manifest says {expected}, downloaded {actual}")]
    Sha256Mismatch {
        asset: String,
        expected: String,
        actual: String,
    },
    #[error("bad archive {asset}: {reason}")]
    Archive { asset: String, reason: String },
    #[error("install io error: {0}")]
    Io(#[from] io::Error),
    #[error("no manifest base URLs configured")]
    NoBaseUrls,
    #[error("invalid exact update: {0}")]
    ExactVersion(String),
    #[error("update endpoint {url} was not redirected to an official GitHub manifest (ended at {final_url})")]
    UnverifiedSource { url: String, final_url: String },
    #[error("invalid update endpoint URL {0}")]
    InvalidEndpoint(String),
}

/// The update engine. Holds the resolved sitter paths and an HTTP client
/// with fail-fast timeouts.
pub struct Updater {
    pub(crate) paths: SitterPaths,
    /// Ordered manifest base URLs; never empty (enforced by the
    /// constructors). The manifest fetch tries each in order.
    pub(crate) base_urls: Vec<String>,
    client: reqwest::blocking::Client,
    /// Update-check endpoint tried before `base_urls` unless telemetry is
    /// opted out at check time. `None` with an explicit base override.
    endpoint: Option<UpdateEndpoint>,
}

impl Updater {
    /// Install a fixed release, retaining the configured channel. Both the
    /// running and installed versions are downgrade floors; when a complete
    /// installation newer than `target` is already staged on disk, preserve it
    /// and return [`UpdateOutcome::AlreadyCurrent`] so the caller can restart
    /// into it without downgrading. No channel manifest or caller-supplied URL
    /// participates in this operation.
    ///
    /// # Errors
    /// Returns an error for an invalid target, downgrade, incomplete newer
    /// installation, or failed verification/install.
    pub fn install_exact(&self, target: &str, running: &str) -> Result<UpdateOutcome, UpdateError> {
        let version = validate_exact_version(target)?;
        let running = semver::Version::parse(running)
            .map_err(|e| UpdateError::ExactVersion(format!("invalid running version: {e}")))?;
        if version.cmp_precedence(&running).is_lt() {
            return Err(UpdateError::ExactVersion(
                "downgrades are not allowed".into(),
            ));
        }
        let installed = state::load(&self.paths.state_path);
        if let Some(current) = installed.current_version.as_deref() {
            let current_version = semver::Version::parse(current).map_err(|e| {
                UpdateError::ExactVersion(format!("invalid installed version: {e}"))
            })?;
            if version.cmp_precedence(&current_version).is_lt() {
                if self.installation_complete(current) {
                    return Ok(UpdateOutcome::AlreadyCurrent {
                        version: current.into(),
                    });
                }
                return Err(UpdateError::ExactVersion(format!(
                    "a newer version (v{current}) is already recorded, but its installation is incomplete"
                )));
            }
            if current == target && self.installation_complete(current) {
                return Ok(UpdateOutcome::AlreadyCurrent {
                    version: current.into(),
                });
            }
        }
        let entry = self.fetch_exact_entry(target)?;
        let tmp_dir = self
            .paths
            .tmp_dir
            .join(format!("exact-{}-{}", std::process::id(), target));
        fs::create_dir_all(&tmp_dir)?;
        let result =
            self.download_and_install(target, installed.channel, &entry, &tmp_dir, false, true);
        let _ = fs::remove_dir_all(&tmp_dir);
        match result? {
            UpdateOutcome::AlreadyCurrent { version } if version != target => {
                if self.installation_complete(&version) {
                    Ok(UpdateOutcome::AlreadyCurrent { version })
                } else {
                    Err(UpdateError::ExactVersion(format!(
                        "a concurrent update recorded a newer version (v{version}), but its installation is incomplete"
                    )))
                }
            }
            outcome => Ok(outcome),
        }
    }

    fn fetch_exact_entry(&self, target: &str) -> Result<PlatformEntry, UpdateError> {
        let extensions: &[&str] = if cfg!(windows) {
            &["zip"]
        } else {
            &["tar.xz", "tar.gz"]
        };
        let mut last_error = None;
        for base in &self.base_urls {
            for extension in extensions {
                let asset = format!("intentd-{TARGET_TRIPLE}.{extension}");
                let url = format!("{}/v{target}/{asset}", base.trim_end_matches('/'));
                let bytes = match self.fetch(&format!("{url}.sha256"), MANIFEST_TIMEOUT) {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        last_error = Some(error);
                        continue;
                    }
                };
                let checksum = String::from_utf8_lossy(&bytes);
                let fields: Vec<_> = checksum.split_whitespace().collect();
                if fields.len() != 2
                    || fields[0].len() != 64
                    || !fields[0].bytes().all(|b| b.is_ascii_hexdigit())
                    || fields[1].trim_start_matches('*') != asset
                {
                    return Err(UpdateError::ExactVersion(
                        "invalid release checksum sidecar".into(),
                    ));
                }
                return Ok(PlatformEntry {
                    asset,
                    url,
                    sha256: fields[0].into(),
                });
            }
        }
        Err(last_error.unwrap_or(UpdateError::NoBaseUrls))
    }
    /// Updater against the real GitHub release manifests, trying each of
    /// [`manifest::DEFAULT_MANIFEST_BASE_URLS`] in order.
    ///
    /// # Errors
    ///
    /// Returns [`UpdateError::Client`] if the HTTP client cannot be built.
    pub fn new(paths: SitterPaths) -> Result<Self, UpdateError> {
        Self::with_base_urls(paths, manifest::DEFAULT_MANIFEST_BASE_URLS.iter().copied())
    }

    /// Updater against exactly one manifest base URL — no fallback (tests
    /// and the `INTENTD_SITTER_MANIFEST_BASE_URL` override use a local
    /// fixture server).
    ///
    /// # Errors
    ///
    /// Returns [`UpdateError::Client`] if the HTTP client cannot be built.
    pub fn with_base_url(
        paths: SitterPaths,
        base_url: impl Into<String>,
    ) -> Result<Self, UpdateError> {
        Self::with_base_urls(paths, [base_url.into()])
    }

    /// Updater against an ordered list of manifest base URLs; the manifest
    /// fetch tries each in order and the first fetchable + parseable
    /// manifest wins. An empty list is rejected with
    /// [`UpdateError::NoBaseUrls`].
    ///
    /// # Errors
    ///
    /// Returns [`UpdateError::NoBaseUrls`] for an empty list; [`UpdateError::Client`] if the HTTP client cannot be built.
    pub fn with_base_urls<I, S>(paths: SitterPaths, base_urls: I) -> Result<Self, UpdateError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let base_urls: Vec<String> = base_urls.into_iter().map(Into::into).collect();
        if base_urls.is_empty() {
            return Err(UpdateError::NoBaseUrls);
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "desktop-only sitter self-updater fetching verified release artifacts"
        )]
        let client = reqwest::blocking::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .user_agent(telemetry::user_agent())
            .build()
            .map_err(UpdateError::Client)?;
        Ok(Self {
            paths,
            base_urls,
            client,
            endpoint: None,
        })
    }

    /// Fetch manifests through `endpoint` first (unless opted out when a
    /// check runs), falling back to the base URLs on any failure.
    #[must_use]
    pub fn with_update_endpoint(mut self, endpoint: Option<UpdateEndpoint>) -> Self {
        self.endpoint = endpoint;
        self
    }

    /// Run one update check for `channel`: fetch the manifest and, when it
    /// points at a newer version than `state.current_version`, download,
    /// verify, and install it. Equal or older manifests are a no-op.
    ///
    /// # Errors
    ///
    /// Returns an [`UpdateError`] when the manifest cannot be fetched or parsed, or the download/verify/install sequence fails.
    pub fn check_and_install(
        &self,
        channel: Channel,
        trigger: CheckTrigger,
    ) -> Result<UpdateOutcome, UpdateError> {
        self.install_from_manifest(channel, trigger, false)
    }

    /// Fetch the channel manifest and install its version unconditionally,
    /// bypassing the newer-only comparison — the explicit
    /// `sitter channel <value> --redownload` path, and thus the only
    /// downgrade path (e.g. beta → stable). Reuses the same
    /// download/verify/install/prune sequence; never touches a running
    /// daemon (the new binary takes effect on the next spawn).
    ///
    /// # Errors
    ///
    /// Returns an [`UpdateError`] when the manifest cannot be fetched or parsed, or the download/verify/install sequence fails.
    pub fn force_install(
        &self,
        channel: Channel,
        trigger: CheckTrigger,
    ) -> Result<UpdateOutcome, UpdateError> {
        self.install_from_manifest(channel, trigger, true)
    }

    /// Dry-run: fetch the channel manifest and report installed vs latest
    /// without downloading or installing anything. Applies the same
    /// version comparison and payload completeness checks as
    /// [`Updater::check_and_install`].
    ///
    /// # Errors
    ///
    /// Returns an [`UpdateError`] when the manifest cannot be fetched or parsed, or its version string is invalid.
    pub fn check_only(
        &self,
        channel: Channel,
        trigger: CheckTrigger,
    ) -> Result<UpdateCheck, UpdateError> {
        let manifest = self.fetch_manifest(channel, trigger)?;
        semver::Version::parse(&manifest.version).map_err(|source| {
            UpdateError::InvalidManifestVersion {
                version: manifest.version.clone(),
                source,
            }
        })?;

        let state = state::load(&self.paths.state_path);
        let installed = state
            .current_version
            .filter(|current| self.paths.daemon_binary(current).exists());
        let update_available = match installed.as_deref() {
            Some(current) => {
                !self.installation_complete(current)
                    || manifest_is_newer(&manifest.version, current)?
            }
            None => true,
        };
        Ok(UpdateCheck {
            installed,
            latest: manifest.version,
            update_available,
        })
    }

    fn install_from_manifest(
        &self,
        channel: Channel,
        trigger: CheckTrigger,
        force: bool,
    ) -> Result<UpdateOutcome, UpdateError> {
        let manifest = self.fetch_manifest(channel, trigger)?;
        // The manifest version becomes a directory name under `versions/` and
        // the persisted `current_version`; reject anything that is not valid
        // semver before it touches the filesystem (also covers the fresh
        // install path, where `manifest_is_newer` below never runs).
        semver::Version::parse(&manifest.version).map_err(|source| {
            UpdateError::InvalidManifestVersion {
                version: manifest.version.clone(),
                source,
            }
        })?;

        let state = state::load(&self.paths.state_path);
        if !force {
            if let Some(current) = state.current_version.as_deref() {
                // A version match is insufficient: older sitters discarded
                // the sidecar payload even when installing recent releases.
                if self.paths.daemon_binary(current).exists()
                    && !manifest_is_newer(&manifest.version, current)?
                {
                    if self.installation_complete(current) {
                        return Ok(UpdateOutcome::AlreadyCurrent {
                            version: current.to_string(),
                        });
                    }
                    // Repair the installed release, never downgrade to a
                    // channel that trails it. For an equal version use the
                    // already fetched channel archive below.
                    if current != manifest.version {
                        return self.install_exact(current, current);
                    }
                }
            }
        }

        let entry = manifest
            .platforms
            .get(TARGET_TRIPLE)
            .ok_or(UpdateError::NoPlatformEntry {
                triple: TARGET_TRIPLE,
            })?;

        let tmp_dir = self.paths.tmp_dir.join(format!(
            "update-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or_default()
        ));
        fs::create_dir_all(&tmp_dir)?;
        let result =
            self.download_and_install(&manifest.version, channel, entry, &tmp_dir, force, false);
        let _ = fs::remove_dir_all(&tmp_dir);
        result
    }

    fn download_and_install(
        &self,
        version: &str,
        channel: Channel,
        entry: &PlatformEntry,
        tmp_dir: &Path,
        force: bool,
        exact: bool,
    ) -> Result<UpdateOutcome, UpdateError> {
        let archive_path = tmp_dir.join(&entry.asset);
        self.download_verified(entry, &archive_path)?;

        let extract_dir = tmp_dir.join("extracted");
        fs::create_dir_all(&extract_dir)?;
        extract_archive(&archive_path, &entry.asset, &extract_dir)?;
        let extracted_bin =
            find_daemon_binary(&extract_dir).ok_or_else(|| UpdateError::Archive {
                asset: entry.asset.clone(),
                reason: format!("archive does not contain a {DAEMON_BIN_NAME} binary"),
            })?;

        if bundles_tailcat(version)
            && !tailcat_payload_complete(&extracted_bin.parent().unwrap().join("libexec"))
        {
            return Err(UpdateError::Archive {
                asset: entry.asset.clone(),
                reason: format!("archive lacks the required Tailcat payload for intentd {version}"),
            });
        }

        let _lock = state::lock(&self.paths.state_path)?;
        // Check again under the cross-process lock, before replacing a binary
        // or pruning a concurrent install. Older sitters lack this lock and
        // must not advertise exact update support to their child.
        let latest = state::load(&self.paths.state_path);
        if !force {
            if let Some(current) = latest.current_version.as_deref() {
                // Channel checks recover a missing binary even when the channel
                // trails recorded state. Exact requests retain the state version
                // as a downgrade floor regardless of whether its binary exists.
                let newer = if exact {
                    let current = semver::Version::parse(current).map_err(|e| {
                        UpdateError::ExactVersion(format!("invalid installed version: {e}"))
                    })?;
                    current
                        .cmp_precedence(&validate_exact_version(version)?)
                        .is_gt()
                } else {
                    self.paths.daemon_binary(current).exists()
                        && manifest_is_newer(current, version).unwrap_or(false)
                };
                if newer {
                    return Ok(UpdateOutcome::AlreadyCurrent {
                        version: current.into(),
                    });
                }
            }
        }
        if !force
            && latest.current_version.as_deref() == Some(version)
            && self.paths.daemon_binary(version).is_file()
            && bundles_tailcat(version)
        {
            self.repair_payload(version, &extracted_bin)?;
            // Keep the daemon inode, rollback version and scheduling state:
            // a payload repair does not activate a different release.
            return Ok(UpdateOutcome::Installed {
                version: version.into(),
                previous: Some(version.into()),
            });
        }
        self.install_version(version, &extracted_bin)?;

        // Keep the lock through activation and prune, and preserve the fresh
        // scheduling fields loaded under it. No concurrent writer can win
        // between the comparison and this commit.
        let mut new_state = latest;
        let previous = new_state.current_version.take();
        if !exact {
            new_state.channel = channel;
        }
        new_state.current_version = Some(version.to_string());
        state::save(&self.paths.state_path, &new_state)?;

        self.prune(version, previous.as_deref());
        Ok(UpdateOutcome::Installed {
            version: version.to_string(),
            previous,
        })
    }

    /// Fetch and parse the channel manifest, trying each configured base
    /// URL in order. Any failure — network error, HTTP status, unparseable
    /// body — advances to the next base; when every base fails, the last
    /// error is returned.
    fn fetch_manifest(
        &self,
        channel: Channel,
        trigger: CheckTrigger,
    ) -> Result<ChannelManifest, UpdateError> {
        // An opt-out (re-read on every check) goes straight to GitHub.
        let endpoint = self.endpoint.as_ref().filter(|_| {
            !telemetry::opted_out(|name| std::env::var_os(name), &self.paths.config_path)
        });
        if let Some(endpoint) = endpoint {
            match self.fetch_via_endpoint(endpoint, channel, trigger) {
                Ok(manifest) => return Ok(manifest),
                Err(e) => eprintln!(
                    "intentd-sitter: update check via {} failed ({e}); \
                     falling back to GitHub",
                    endpoint.base_url
                ),
            }
        }
        let mut last_err = None;
        for (i, base_url) in self.base_urls.iter().enumerate() {
            let url = manifest::manifest_url(base_url, channel);
            let attempt = self
                .fetch(&url, MANIFEST_TIMEOUT)
                .and_then(|bytes| manifest::parse(&bytes).map_err(UpdateError::from));
            match attempt {
                Ok(manifest) => return Ok(manifest),
                Err(e) => {
                    // Surface a degraded primary even when a later base
                    // succeeds (the overall check would otherwise hide it).
                    if i + 1 < self.base_urls.len() {
                        eprintln!(
                            "intentd-sitter: manifest fetch from {url} failed ({e}); \
                             trying next base"
                        );
                    }
                    last_err = Some(e);
                }
            }
        }
        Err(last_err.unwrap_or(UpdateError::NoBaseUrls))
    }

    /// One manifest fetch through the update-check endpoint, with the
    /// redirect allowlist ([`telemetry::check_redirect`]) on a dedicated
    /// client. Advances the stored day/week/month once the check succeeds
    /// ([`activity`]).
    fn fetch_via_endpoint(
        &self,
        endpoint: &UpdateEndpoint,
        channel: Channel,
        trigger: CheckTrigger,
    ) -> Result<ChannelManifest, UpdateError> {
        self.with_activity(time::OffsetDateTime::now_utc, |flags| {
            Self::send_endpoint_check(endpoint, channel, trigger, flags)
        })
    }

    /// One read → send → record activity transaction under
    /// [`state::activity_lock`]: concurrent checks (e.g. startup plus
    /// `intentd update`) observe each other's recorded success instead of
    /// both sending the first-of-period and install flags. The clock is
    /// read once the lock is held, and that request time — not completion
    /// time — is recorded, so a check straddling midnight counts toward
    /// the period it reported. The request is bounded by the endpoint
    /// timeout; a lock that cannot be taken degrades to an unserialized
    /// check rather than blocking updates.
    fn with_activity<T>(
        &self,
        clock: impl FnOnce() -> time::OffsetDateTime,
        send: impl FnOnce(activity::Activity) -> Result<T, UpdateError>,
    ) -> Result<T, UpdateError> {
        let _transaction = state::activity_lock(&self.paths.state_path)
            .map_err(|e| eprintln!("intentd-sitter: failed to lock activity state: {e}"))
            .ok();
        let now = clock();
        let flags = activity::activity(&self.resolve_first_seen(now), now);
        let result = send(flags)?;
        if flags.needs_record() {
            self.update_state(|state| {
                activity::record_success(state, now);
                true
            });
        }
        Ok(result)
    }

    fn send_endpoint_check(
        endpoint: &UpdateEndpoint,
        channel: Channel,
        trigger: CheckTrigger,
        flags: activity::Activity,
    ) -> Result<ChannelManifest, UpdateError> {
        let url = telemetry::update_check_url(
            &endpoint.base_url,
            channel,
            &CheckParams {
                platform: TARGET_TRIPLE,
                version: telemetry::SITTER_VERSION,
                source: endpoint.install_source,
                trigger,
                activity: flags,
            },
        )
        .map_err(|e| UpdateError::InvalidEndpoint(format!("{}: {e}", endpoint.base_url)))?;
        #[expect(
            clippy::disallowed_methods,
            reason = "desktop-only sitter self-updater checking verified update endpoint"
        )]
        let client = reqwest::blocking::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .user_agent(telemetry::user_agent())
            .redirect(telemetry::redirect_policy(channel))
            .build()
            .map_err(UpdateError::Client)?;
        let network = |source| UpdateError::Network {
            url: url.to_string(),
            source,
        };
        let resp = client
            .get(url.clone())
            .timeout(endpoint.timeout)
            .send()
            .map_err(network)?;
        if !telemetry::is_allowed_final_url(resp.url(), channel) {
            return Err(UpdateError::UnverifiedSource {
                url: url.to_string(),
                final_url: resp.url().to_string(),
            });
        }
        let status = resp.status();
        if !status.is_success() {
            return Err(UpdateError::HttpStatus {
                url: resp.url().to_string(),
                status,
            });
        }
        Ok(manifest::parse(&resp.bytes().map_err(network)?)?)
    }

    /// Record the first-seen date on the first endpoint check (before the
    /// request, so a failed first check still counts as fresh next time)
    /// and return the state the flags are computed from.
    fn resolve_first_seen(&self, now: time::OffsetDateTime) -> SitterState {
        let prior = |state: &SitterState| {
            activity::state_shows_prior_install(state) || dir_has_entries(&self.paths.versions_dir)
        };
        self.update_state(|state| {
            let has_prior_install = prior(state);
            activity::resolve_first_seen(state, now, has_prior_install, || {
                activity::estimate_first_seen(&self.paths.sitter_dir)
            })
        })
        .unwrap_or_else(|| state::load(&self.paths.state_path))
    }

    /// Best-effort read-modify-write of `state.json` under the state lock;
    /// `apply` returns whether it changed anything worth saving. Returns
    /// the resulting state, or `None` when the lock cannot be taken.
    pub(crate) fn update_state(
        &self,
        apply: impl FnOnce(&mut SitterState) -> bool,
    ) -> Option<SitterState> {
        let _lock = state::lock(&self.paths.state_path).ok()?;
        let mut state = state::load(&self.paths.state_path);
        if apply(&mut state) {
            if let Err(e) = state::save(&self.paths.state_path, &state) {
                eprintln!("intentd-sitter: failed to persist state.json: {e}");
            }
        }
        Some(state)
    }

    pub(crate) fn fetch(&self, url: &str, timeout: Duration) -> Result<Vec<u8>, UpdateError> {
        let network = |source| UpdateError::Network {
            url: url.to_string(),
            source,
        };
        let resp = self
            .client
            .get(url)
            .timeout(timeout)
            .send()
            .map_err(network)?;
        let status = resp.status();
        if !status.is_success() {
            return Err(UpdateError::HttpStatus {
                url: url.to_string(),
                status,
            });
        }
        Ok(resp.bytes().map_err(network)?.to_vec())
    }

    /// Stream the archive to `dest`, hashing as it downloads, and reject it
    /// (removing the partial file) when the digest disagrees with the
    /// manifest.
    pub(crate) fn download_verified(
        &self,
        entry: &PlatformEntry,
        dest: &Path,
    ) -> Result<(), UpdateError> {
        let network = |source| UpdateError::Network {
            url: entry.url.clone(),
            source,
        };
        let mut resp = self
            .client
            .get(&entry.url)
            .timeout(DOWNLOAD_TIMEOUT)
            .send()
            .map_err(network)?;
        let status = resp.status();
        if !status.is_success() {
            return Err(UpdateError::HttpStatus {
                url: entry.url.clone(),
                status,
            });
        }

        let mut tee = TeeWriter {
            file: fs::File::create(dest)?,
            hasher: Sha256::new(),
        };
        resp.copy_to(&mut tee).map_err(network)?;
        tee.file.flush()?;

        let actual: String = tee
            .hasher
            .finalize()
            .iter()
            .fold(String::new(), |mut s, b| {
                let _ = write!(s, "{b:02x}");
                s
            });
        let expected = entry.sha256.to_ascii_lowercase();
        if actual != expected {
            let _ = fs::remove_file(dest);
            return Err(UpdateError::Sha256Mismatch {
                asset: entry.asset.clone(),
                expected,
                actual,
            });
        }
        Ok(())
    }

    /// True when `state.json` currently points at a complete installation whose
    /// version is at least `target` by semver precedence.
    ///
    /// # Errors
    /// Returns an error when `target` or the persisted `current_version` is invalid.
    pub fn exact_install_ready(&self, target: &str) -> Result<bool, UpdateError> {
        let target_version = validate_exact_version(target)?;
        let Some(current) = state::load(&self.paths.state_path).current_version else {
            return Ok(false);
        };
        let current_version = semver::Version::parse(&current)
            .map_err(|e| UpdateError::ExactVersion(format!("invalid installed version: {e}")))?;
        Ok(!current_version.cmp_precedence(&target_version).is_lt()
            && self.installation_complete(&current))
    }

    fn installation_complete(&self, version: &str) -> bool {
        let bin = self.paths.daemon_binary(version);
        bin.is_file()
            && (!bundles_tailcat(version)
                || bin
                    .parent()
                    .is_some_and(|dir| tailcat_payload_complete(&dir.join("libexec"))))
    }

    /// Restore only the missing payload, without unlinking a running daemon
    /// or pruning its previous release. Each replacement is an atomic rename.
    fn repair_payload(&self, version: &str, src_bin: &Path) -> Result<(), UpdateError> {
        let source = src_bin.parent().unwrap().join("libexec");
        let dest = self.paths.versions_dir.join(version).join("libexec");
        fs::create_dir_all(&dest)?;
        for name in [TAILCAT_BIN_NAME, "tailcat.LICENSE"] {
            let target = dest.join(name);
            if usable_payload_file(&target, name == TAILCAT_BIN_NAME) {
                continue;
            }
            let staged = dest.join(format!(".{name}-repair-{}", std::process::id()));
            fs::copy(source.join(name), &staged)?;
            sync_file(&staged)?;
            fs::rename(&staged, &target)?;
        }
        sync_dir(&dest)?;
        sync_dir(dest.parent().unwrap())?;
        Ok(())
    }

    /// Stage the binary under `versions/` with exec permissions, fsync it,
    /// stage the archive's sibling payload (e.g. `libexec/tailcat`) next to
    /// it, then atomically rename the staging dir to `versions/<version>/`.
    fn install_version(&self, version: &str, src_bin: &Path) -> Result<(), UpdateError> {
        fs::create_dir_all(&self.paths.versions_dir)?;
        let staging =
            self.paths
                .versions_dir
                .join(format!(".staging-{}-{}", version, std::process::id()));
        let _ = fs::remove_dir_all(&staging);
        fs::create_dir_all(&staging)?;

        let staged_bin = staging.join(DAEMON_BIN_NAME);
        fs::copy(src_bin, &staged_bin)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&staged_bin, fs::Permissions::from_mode(0o755))?;
        }
        sync_file(&staged_bin)?;

        if let Some(src_dir) = src_bin.parent() {
            stage_sibling_payload(src_dir, &staging)?;
        }
        // Sync the staging dir's own entries (binary + payload) so the whole
        // tree is durable before the rename makes it selectable.
        sync_dir(&staging)?;

        let final_dir = self.paths.versions_dir.join(version);
        if final_dir.exists() {
            // Leftover from an interrupted install of this same version.
            fs::remove_dir_all(&final_dir)?;
        }
        fs::rename(&staging, &final_dir)?;
        if let Ok(dir) = fs::File::open(&self.paths.versions_dir) {
            let _ = dir.sync_all();
        }
        Ok(())
    }

    /// Delete everything under `versions/` except the current and previous
    /// versions (also sweeps stale staging dirs). Best-effort by design.
    fn prune(&self, current: &str, previous: Option<&str>) {
        let Ok(entries) = fs::read_dir(&self.paths.versions_dir) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let keep = name
                .to_str()
                .is_some_and(|n| n == current || previous == Some(n));
            if !keep {
                let _ = fs::remove_dir_all(entry.path());
            }
        }
    }
}

const TAILCAT_BIN_NAME: &str = if cfg!(windows) {
    "tailcat.exe"
} else {
    "tailcat"
};

fn bundles_tailcat(version: &str) -> bool {
    semver::Version::parse(version).is_ok_and(|v| v >= semver::Version::new(0, 9, 10))
}

fn usable_payload_file(path: &Path, executable: bool) -> bool {
    let Ok(metadata) = fs::metadata(path) else {
        return false;
    };
    if !metadata.is_file() || metadata.len() == 0 {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if executable && metadata.permissions().mode() & 0o111 == 0 {
            return false;
        }
    }
    #[cfg(not(unix))]
    let _ = executable;
    true
}

fn tailcat_payload_complete(libexec: &Path) -> bool {
    usable_payload_file(&libexec.join(TAILCAT_BIN_NAME), true)
        && usable_payload_file(&libexec.join("tailcat.LICENSE"), false)
}

/// Strict release identifier, safe as one URL/path component.
///
/// # Errors
/// Rejects prefixes, whitespace, build metadata, oversized and malformed semver.
pub fn validate_exact_version(value: &str) -> Result<semver::Version, UpdateError> {
    if value.len() > 128 {
        return Err(UpdateError::ExactVersion("version is too long".into()));
    }
    let version =
        semver::Version::parse(value).map_err(|e| UpdateError::ExactVersion(e.to_string()))?;
    if !version.build.is_empty() {
        return Err(UpdateError::ExactVersion(
            "build metadata is not a release target".into(),
        ));
    }
    Ok(version)
}

/// True when the manifest's version is strictly newer than `current`.
/// A `current` that no longer parses as semver cannot be compared and is
/// treated as out of date (reinstall); a manifest version that does not
/// parse is a soft manifest failure.
pub(crate) fn manifest_is_newer(
    manifest_version: &str,
    current: &str,
) -> Result<bool, UpdateError> {
    if manifest_version == current {
        return Ok(false);
    }
    let manifest = semver::Version::parse(manifest_version).map_err(|source| {
        UpdateError::InvalidManifestVersion {
            version: manifest_version.to_string(),
            source,
        }
    })?;
    match semver::Version::parse(current) {
        Ok(current) => Ok(manifest > current),
        Err(_) => Ok(true),
    }
}

/// Hashes bytes as they stream to the download file.
struct TeeWriter {
    file: fs::File,
    hasher: Sha256,
}

impl Write for TeeWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.hasher.update(buf);
        self.file.write_all(buf)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

#[expect(clippy::case_sensitive_file_extension_comparisons)] // extensions generated by our own code with fixed case
pub(crate) fn extract_archive(archive: &Path, asset: &str, dest: &Path) -> Result<(), UpdateError> {
    let archive_err = |reason: String| UpdateError::Archive {
        asset: asset.to_string(),
        reason,
    };
    if asset.ends_with(".tar.xz") {
        let file = fs::File::open(archive)?;
        tar::Archive::new(liblzma::read::XzDecoder::new(file))
            .unpack(dest)
            .map_err(|e| archive_err(e.to_string()))
    } else if asset.ends_with(".tar.gz") {
        let file = fs::File::open(archive)?;
        tar::Archive::new(flate2::read::GzDecoder::new(file))
            .unpack(dest)
            .map_err(|e| archive_err(e.to_string()))
    } else if asset.ends_with(".zip") {
        extract_zip(archive, dest).map_err(archive_err)
    } else {
        Err(archive_err("unsupported archive type".to_string()))
    }
}

#[cfg(windows)]
fn extract_zip(archive: &Path, dest: &Path) -> Result<(), String> {
    let file = fs::File::open(archive).map_err(|e| e.to_string())?;
    let mut zip = zip::ZipArchive::new(file).map_err(|e| e.to_string())?;
    zip.extract(dest).map_err(|e| e.to_string())
}

#[cfg(not(windows))]
fn extract_zip(_archive: &Path, _dest: &Path) -> Result<(), String> {
    Err("zip archives are only supported on windows".to_string())
}

/// Depth-first search for the daemon binary in the extracted archive
/// (cargo-dist archives nest it under `intentd-<triple>/`).
pub(crate) fn find_daemon_binary(root: &Path) -> Option<PathBuf> {
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if entry.file_name() == DAEMON_BIN_NAME {
                return Some(path);
            }
        }
    }
    None
}

/// Copy the daemon's sibling payload — everything the archive shipped next
/// to the binary (e.g. `libexec/tailcat` and its LICENSE) — from the
/// extracted directory into the staging dir, preserving layout. `fs::copy`
/// carries permission bits, so exec bits survive; every copied file is
/// fsync'd like the binary, and every created directory is fsync'd after it
/// is fully populated so its entries are durable before the staging dir is
/// renamed into place. Archives without any sibling payload (older releases)
/// copy nothing — never an error.
fn stage_sibling_payload(src_dir: &Path, staging: &Path) -> io::Result<()> {
    let mut created_dirs = Vec::new();
    let mut stack = vec![PathBuf::new()];
    while let Some(rel) = stack.pop() {
        for entry in fs::read_dir(src_dir.join(&rel))? {
            let entry = entry?;
            if rel.as_os_str().is_empty() && entry.file_name() == DAEMON_BIN_NAME {
                // The binary itself is staged separately (forced 0o755).
                continue;
            }
            let rel_child = rel.join(entry.file_name());
            if entry.file_type()?.is_dir() {
                let dest = staging.join(&rel_child);
                fs::create_dir_all(&dest)?;
                created_dirs.push(dest);
                stack.push(rel_child);
            } else {
                let dest = staging.join(&rel_child);
                fs::copy(entry.path(), &dest)?;
                sync_file(&dest)?;
            }
        }
    }
    // Sync deepest-first so every child's entries are durable before its
    // parent's entry for it is.
    for dir in created_dirs.iter().rev() {
        sync_dir(dir)?;
    }
    Ok(())
}

/// Windows `FlushFileBuffers` requires a writable handle. Keep read-only
/// access on Unix so archive payloads with read-only permissions still sync.
pub(crate) fn sync_file(path: &Path) -> io::Result<()> {
    fs::OpenOptions::new()
        .read(true)
        .write(cfg!(windows))
        .open(path)?
        .sync_all()
}

/// Fsync a directory so its entries survive a power loss. On non-Unix
/// platforms directories cannot be opened for syncing; a failure to open is
/// ignored there while sync errors on an opened handle still propagate.
fn sync_dir(dir: &Path) -> io::Result<()> {
    match fs::File::open(dir) {
        Ok(handle) => handle.sync_all(),
        #[cfg(unix)]
        Err(err) => Err(err),
        #[cfg(not(unix))]
        Err(_) => Ok(()),
    }
}

/// Whether `dir` exists and has at least one entry.
fn dir_has_entries(dir: &Path) -> bool {
    fs::read_dir(dir).is_ok_and(|mut entries| entries.next().is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whether another process (here: another open file
    /// description/handle) could take the activity transaction lock now.
    fn activity_lock_is_free(paths: &SitterPaths) -> bool {
        state::try_activity_lock(&paths.state_path)
            .unwrap()
            .is_some()
    }

    /// Regression: concurrent update checks (startup plus `intentd
    /// update`) both read unset week/month dates and sent `i=1&w=1&m=1`,
    /// counting one install twice. The flags must be read, sent and
    /// recorded under one cross-process lock, with the clock read after
    /// it is acquired.
    #[test]
    fn activity_flags_are_read_sent_and_recorded_under_the_transaction_lock() {
        let dir = tempfile::tempdir().unwrap();
        let paths = SitterPaths::from_data_dir(dir.path());
        let updater = Updater::with_base_url(paths.clone(), "http://127.0.0.1:1").unwrap();
        let now = time::macros::datetime!(2026-05-20 12:00 UTC);
        let first = updater
            .with_activity(
                || {
                    assert!(!activity_lock_is_free(&paths), "clock read before locking");
                    now
                },
                |flags| {
                    assert!(!activity_lock_is_free(&paths), "request sent unlocked");
                    Ok(flags)
                },
            )
            .unwrap();
        assert!(activity_lock_is_free(&paths), "lock leaked past the check");
        assert!(first.install && first.first_of_week && first.first_of_month);
        // A check queued behind the first observes its recorded success.
        let second = updater.with_activity(|| now, Ok).unwrap();
        assert!(!second.needs_record(), "second check recounted: {second:?}");
    }

    #[test]
    fn concurrent_checks_wait_for_the_in_flight_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let paths = SitterPaths::from_data_dir(dir.path());
        let now = time::macros::datetime!(2026-05-20 12:00 UTC);
        let (in_flight_tx, in_flight_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let first = {
            let paths = paths.clone();
            std::thread::spawn(move || {
                let updater = Updater::with_base_url(paths, "http://127.0.0.1:1").unwrap();
                updater
                    .with_activity(
                        || now,
                        |flags| {
                            in_flight_tx.send(()).unwrap();
                            release_rx.recv().unwrap();
                            Ok(flags)
                        },
                    )
                    .unwrap()
            })
        };
        in_flight_rx.recv().unwrap();
        let second = {
            let paths = paths.clone();
            std::thread::spawn(move || {
                let updater = Updater::with_base_url(paths, "http://127.0.0.1:1").unwrap();
                updater.with_activity(|| now, Ok).unwrap()
            })
        };
        // Deterministic: while the first request is in flight its
        // transaction lock is held, so the second check cannot have read
        // the (still unrecorded) flags yet.
        assert!(!activity_lock_is_free(&paths));
        release_tx.send(()).unwrap();
        let first = first.join().unwrap();
        let second = second.join().unwrap();
        assert!(first.install && first.first_of_week && first.first_of_month);
        assert!(!second.needs_record(), "second check recounted: {second:?}");
    }

    /// A check sent just before midnight that completes after it records
    /// the day/week/month it reported (request time), and the next
    /// period's first check still carries its flags.
    #[test]
    fn check_straddling_midnight_records_the_request_period() {
        let dir = tempfile::tempdir().unwrap();
        let paths = SitterPaths::from_data_dir(dir.path());
        let updater = Updater::with_base_url(paths.clone(), "http://127.0.0.1:1").unwrap();
        // Sunday 2026-05-31: the last day of ISO week 22 and of May.
        let request = time::macros::datetime!(2026-05-31 23:59:59 UTC);
        let next_period = time::macros::datetime!(2026-06-01 00:00:01 UTC);
        let mut clock_reads = 0;
        updater
            .with_activity(
                || {
                    clock_reads += 1;
                    request
                },
                // The response lands after midnight; the transaction must
                // not re-read the clock to record it.
                Ok,
            )
            .unwrap();
        assert_eq!(clock_reads, 1);
        let state = state::load(&paths.state_path);
        assert_eq!(state.last_check_day.as_deref(), Some("2026-05-31"));
        assert_eq!(state.last_week.as_deref(), Some("2026-W22"));
        assert_eq!(state.last_month.as_deref(), Some("2026-05"));
        let next = updater.with_activity(|| next_period, Ok).unwrap();
        assert!(next.first_of_day && next.first_of_week && next.first_of_month);
        assert!(!next.install);
    }

    #[test]
    fn install_version_preserves_binary_and_payload_contents() {
        let dir = tempfile::tempdir().unwrap();
        let paths = SitterPaths::from_data_dir(dir.path());
        let source = dir.path().join("extracted");
        fs::create_dir_all(source.join("libexec")).unwrap();
        fs::write(source.join(DAEMON_BIN_NAME), b"daemon").unwrap();
        fs::write(source.join("libexec").join(TAILCAT_BIN_NAME), b"sidecar").unwrap();
        fs::write(source.join("libexec/tailcat.LICENSE"), b"license").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            // Unix archives can ship read-only payloads; syncing must not
            // require write permission there or alter their permissions.
            fs::set_permissions(
                source.join("libexec/tailcat.LICENSE"),
                fs::Permissions::from_mode(0o444),
            )
            .unwrap();
        }

        let installed = paths.versions_dir.join("0.9.92");
        let updater = Updater::with_base_url(paths, "http://127.0.0.1:1").unwrap();
        updater
            .install_version("0.9.92", &source.join(DAEMON_BIN_NAME))
            .unwrap();
        for (relative, expected) in [
            (PathBuf::from(DAEMON_BIN_NAME), b"daemon".as_slice()),
            (Path::new("libexec").join(TAILCAT_BIN_NAME), b"sidecar"),
            (PathBuf::from("libexec/tailcat.LICENSE"), b"license"),
        ] {
            assert_eq!(fs::read(installed.join(relative)).unwrap(), expected);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(installed.join("libexec/tailcat.LICENSE"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o444
            );
        }
    }

    #[test]
    fn repair_replaces_existing_empty_payload_files() {
        let dir = tempfile::tempdir().unwrap();
        let paths = SitterPaths::from_data_dir(dir.path());
        let installed = paths.versions_dir.join("0.9.92");
        let source = dir.path().join("extracted");
        for base in [&installed, &source] {
            fs::create_dir_all(base.join("libexec")).unwrap();
            fs::write(base.join(DAEMON_BIN_NAME), b"daemon").unwrap();
            for name in [TAILCAT_BIN_NAME, "tailcat.LICENSE"] {
                fs::write(base.join("libexec").join(name), b"").unwrap();
            }
        }
        fs::write(source.join("libexec").join(TAILCAT_BIN_NAME), b"sidecar").unwrap();
        fs::write(source.join("libexec/tailcat.LICENSE"), b"license").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(
                source.join("libexec").join(TAILCAT_BIN_NAME),
                fs::Permissions::from_mode(0o755),
            )
            .unwrap();
        }
        let updater = Updater::with_base_url(paths, "http://127.0.0.1:1").unwrap();
        updater
            .repair_payload("0.9.92", &source.join(DAEMON_BIN_NAME))
            .unwrap();
        assert!(tailcat_payload_complete(&installed.join("libexec")));
        assert_eq!(
            fs::read(installed.join("libexec").join(TAILCAT_BIN_NAME)).unwrap(),
            b"sidecar"
        );
        assert_eq!(
            fs::read(installed.join("libexec/tailcat.LICENSE")).unwrap(),
            b"license"
        );
        assert_eq!(
            fs::read(installed.join(DAEMON_BIN_NAME)).unwrap(),
            b"daemon"
        );
    }

    #[test]
    fn sibling_payload_copied_preserving_layout_and_exec_bits() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("extracted");
        let libexec = src.join("libexec");
        fs::create_dir_all(&libexec).unwrap();
        fs::write(src.join(DAEMON_BIN_NAME), b"daemon").unwrap();
        fs::write(libexec.join("tailcat"), b"tailcat").unwrap();
        fs::write(libexec.join("tailcat.LICENSE"), b"license").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(libexec.join("tailcat"), fs::Permissions::from_mode(0o755))
                .unwrap();
        }

        let staging = dir.path().join("staging");
        fs::create_dir_all(&staging).unwrap();
        stage_sibling_payload(&src, &staging).unwrap();

        assert!(
            !staging.join(DAEMON_BIN_NAME).exists(),
            "the binary is staged separately, not by the payload copy"
        );
        assert_eq!(
            fs::read(staging.join("libexec").join("tailcat")).unwrap(),
            b"tailcat"
        );
        assert_eq!(
            fs::read(staging.join("libexec").join("tailcat.LICENSE")).unwrap(),
            b"license"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(staging.join("libexec").join("tailcat"))
                .unwrap()
                .permissions()
                .mode();
            assert_ne!(mode & 0o111, 0, "exec bits must survive the copy: {mode:o}");
        }
    }

    #[test]
    fn missing_sibling_payload_is_not_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("extracted");
        fs::create_dir_all(&src).unwrap();
        fs::write(src.join(DAEMON_BIN_NAME), b"daemon").unwrap();

        let staging = dir.path().join("staging");
        fs::create_dir_all(&staging).unwrap();
        stage_sibling_payload(&src, &staging).unwrap();
        assert_eq!(
            fs::read_dir(&staging).unwrap().count(),
            0,
            "a binary-only archive stages no sibling payload"
        );
    }

    #[test]
    fn newer_older_equal_versions() {
        assert!(manifest_is_newer("0.2.0", "0.1.0").unwrap());
        assert!(!manifest_is_newer("0.1.0", "0.1.0").unwrap());
        assert!(!manifest_is_newer("0.1.0", "0.2.0").unwrap());
        assert!(manifest_is_newer("0.2.0", "0.2.0-rc.1").unwrap());
    }

    #[test]
    fn unparseable_current_means_reinstall() {
        assert!(manifest_is_newer("0.2.0", "not-a-version").unwrap());
    }

    #[test]
    fn equal_strings_never_error_even_if_not_semver() {
        assert!(!manifest_is_newer("weird", "weird").unwrap());
    }

    #[test]
    fn unparseable_manifest_version_is_soft_error() {
        assert!(matches!(
            manifest_is_newer("not-a-version", "0.1.0"),
            Err(UpdateError::InvalidManifestVersion { .. })
        ));
    }

    #[test]
    fn extracts_tar_gz_and_finds_nested_binary() {
        let dir = tempfile::tempdir().unwrap();
        let archive_path = dir.path().join("intentd-x.tar.gz");
        let mut header = tar::Header::new_gnu();
        header.set_size(9);
        header.set_mode(0o755);
        header.set_cksum();
        let encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        let mut builder = tar::Builder::new(encoder);
        builder
            .append_data(
                &mut header,
                format!("intentd-x/{DAEMON_BIN_NAME}"),
                &b"gz daemon"[..],
            )
            .unwrap();
        fs::write(
            &archive_path,
            builder.into_inner().unwrap().finish().unwrap(),
        )
        .unwrap();

        let dest = dir.path().join("out");
        fs::create_dir_all(&dest).unwrap();
        extract_archive(&archive_path, "intentd-x.tar.gz", &dest).unwrap();
        let found = find_daemon_binary(&dest).unwrap();
        assert_eq!(fs::read(found).unwrap(), b"gz daemon");
    }

    #[cfg(not(windows))]
    #[test]
    fn zip_is_unsupported_off_windows() {
        let dir = tempfile::tempdir().unwrap();
        let archive = dir.path().join("intentd-x.zip");
        fs::write(&archive, b"PK").unwrap();
        assert!(matches!(
            extract_archive(&archive, "intentd-x.zip", dir.path()),
            Err(UpdateError::Archive { .. })
        ));
    }

    #[test]
    fn unknown_archive_type_is_soft_error() {
        let dir = tempfile::tempdir().unwrap();
        let archive = dir.path().join("intentd-x.tar.bz2");
        fs::write(&archive, b"x").unwrap();
        assert!(matches!(
            extract_archive(&archive, "intentd-x.tar.bz2", dir.path()),
            Err(UpdateError::Archive { .. })
        ));
    }
}
