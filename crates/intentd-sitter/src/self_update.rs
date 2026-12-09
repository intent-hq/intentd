//! Sitter self-update: replace the sitter's own binary with the newest
//! `sitter-vX.Y.Z` release, to take effect at the next restart.
//!
//! The sitter otherwise only ever updates the daemon, so installs kept
//! whatever sitter they were installed with (intent1 ran 0.1.24 while
//! releases reached 0.1.51 and carried the intentd#4072 respawn fix).
//!
//! Source: `<base>/sitter-latest/sitter.json`, a schema-v1 channel manifest
//! that release-sitter.yml publishes next to the fixed `sitter-latest`
//! archives; its archive URLs point at the immutable `sitter-vX.Y.Z` release.
//!
//! Only installs the sitter owns are replaced: script (`install.sh`,
//! `install.ps1`) and direct-download installs in a writable directory.
//! Homebrew and system-package installs belong to their package manager, so
//! they only report a newer release ([`SelfUpdateOutcome::ManagedUpdateAvailable`]);
//! cargo build outputs are never touched. Opt out with
//! `INTENTD_SITTER_SELF_UPDATE=0` or `self_update = false` in the sitter
//! `config.toml`.
//!
//! Nothing is restarted: on Unix the new file is renamed over the binary
//! (the running process keeps the old inode); on Windows the running
//! `intentd.exe` is renamed to `intentd.exe.old` first. The service runs the
//! new sitter the next time it starts.

use std::fmt::Write as _;
use std::fs;
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use sha2::{Digest, Sha256};

use crate::config;
use crate::manifest::{self, ChannelManifest, TARGET_TRIPLE};
use crate::state;
use crate::telemetry::SITTER_VERSION;
use crate::updater::{
    extract_archive, find_daemon_binary, manifest_is_newer, sync_file, UpdateError, Updater,
    MANIFEST_TIMEOUT,
};

/// Environment switch: `0`, `false`, `off` or `no` turns self-update off.
pub const SELF_UPDATE_ENV: &str = "INTENTD_SITTER_SELF_UPDATE";

/// Path of the sitter manifest under a release download base URL.
pub const SELF_MANIFEST_PATH: &str = "sitter-latest/sitter.json";

/// File-name prefix of a new binary staged next to the installed one.
pub const STAGING_PREFIX: &str = ".intentd.self-update-";

/// Who owns the sitter binary on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallKind {
    /// Installed by a script or by hand: the sitter may replace it.
    SelfManaged,
    /// A Homebrew keg (`brew upgrade intentd`).
    Homebrew,
    /// A system package under `/usr` (the `.deb`; `apt` upgrades it).
    SystemPackage,
    /// A cargo build output (`target/<profile>/`).
    DevBuild,
}

impl InstallKind {
    /// How a person upgrades an install the sitter does not own.
    #[must_use]
    pub fn upgrade_hint(self) -> &'static str {
        match self {
            InstallKind::Homebrew => "brew upgrade intentd",
            InstallKind::SystemPackage => {
                "install the new intentd .deb from the sitter-latest release"
            }
            InstallKind::SelfManaged | InstallKind::DevBuild => "rerun the install script",
        }
    }
}

/// Why a self-update check did nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkipReason {
    /// `INTENTD_SITTER_SELF_UPDATE` or `self_update = false`.
    OptedOut,
    /// A cargo build output.
    DevBuild,
    /// The binary's directory is not writable by this user.
    NotWritable,
    /// The release has no archive for this platform (the optional Intel
    /// macOS build was omitted).
    NoPlatformBuild,
}

/// Result of one self-update check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SelfUpdateOutcome {
    /// `version` was written over `path`; it runs from the next restart.
    Installed { version: String, path: PathBuf },
    /// Nothing newer than `version` (running, or already written to disk).
    AlreadyCurrent { version: String },
    /// A package manager owns the binary and `version` is newer.
    ManagedUpdateAvailable { version: String, kind: InstallKind },
    /// Not checked.
    Skipped(SkipReason),
}

/// Classify an (already canonical) sitter binary path.
#[must_use]
pub fn classify(exe: &Path) -> InstallKind {
    let parts: Vec<&str> = exe
        .components()
        .filter_map(|c| match c {
            Component::Normal(part) => part.to_str(),
            _ => None,
        })
        .collect();
    if parts.contains(&"Cellar") || parts.windows(2).any(|w| w == ["opt", "homebrew"]) {
        return InstallKind::Homebrew;
    }
    let dir = &parts[..parts.len().saturating_sub(1)];
    // target/<profile>/ or target/<triple>/<profile>/
    let profile = |p: &str| p == "debug" || p == "release";
    let dir = match dir.split_last() {
        Some((&("deps" | "examples"), rest)) => rest,
        _ => dir,
    };
    let n = dir.len();
    if (n >= 2 && dir[n - 2] == "target" && profile(dir[n - 1]))
        || (n >= 3 && dir[n - 3] == "target" && profile(dir[n - 1]))
    {
        return InstallKind::DevBuild;
    }
    if exe.starts_with("/usr") && !exe.starts_with("/usr/local") {
        return InstallKind::SystemPackage;
    }
    InstallKind::SelfManaged
}

/// Whether an `INTENTD_SITTER_SELF_UPDATE` value turns self-update off.
#[must_use]
pub fn opted_out(value: Option<&str>) -> bool {
    value.is_some_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "off" | "no"
        )
    })
}

impl Updater {
    /// Check for a newer sitter and, when this install owns its binary,
    /// write it over `exe` (the running sitter's canonical path). `running`
    /// is the running sitter's version.
    ///
    /// # Errors
    ///
    /// Soft failures: the manifest cannot be fetched or parsed, or the
    /// download, verification or replacement fails. The binary on disk is
    /// left as it was.
    pub fn self_update(&self, exe: &Path, running: &str) -> Result<SelfUpdateOutcome, UpdateError> {
        self.self_update_as(exe, running, classify(exe))
    }

    /// [`Self::self_update`] with the install kind given instead of derived
    /// from `exe` (tests cannot create Homebrew or `/usr` paths).
    ///
    /// # Errors
    ///
    /// As [`Self::self_update`].
    pub fn self_update_as(
        &self,
        exe: &Path,
        running: &str,
        kind: InstallKind,
    ) -> Result<SelfUpdateOutcome, UpdateError> {
        if opted_out(std::env::var(SELF_UPDATE_ENV).ok().as_deref())
            || config::load_self_update(&self.paths.config_path) == Some(false)
        {
            return Ok(SelfUpdateOutcome::Skipped(SkipReason::OptedOut));
        }
        let dir = match kind {
            InstallKind::DevBuild => return Ok(SelfUpdateOutcome::Skipped(SkipReason::DevBuild)),
            InstallKind::Homebrew | InstallKind::SystemPackage => None,
            InstallKind::SelfManaged => {
                let dir = exe
                    .parent()
                    .ok_or_else(|| io::Error::other("sitter binary has no parent directory"))?;
                // A cargo profile dir under a custom CARGO_TARGET_DIR.
                if dir.join(".fingerprint").is_dir() {
                    return Ok(SelfUpdateOutcome::Skipped(SkipReason::DevBuild));
                }
                remove_replaced(exe);
                remove_stale_staging(dir);
                if !writable(dir) {
                    return Ok(SelfUpdateOutcome::Skipped(SkipReason::NotWritable));
                }
                Some(dir)
            }
        };

        let manifest = self.fetch_self_manifest()?;
        // A daemon manifest uploaded here by mistake must never install the
        // daemon over the sitter.
        if manifest.channel.as_deref() != Some("sitter") {
            return Err(UpdateError::Io(io::Error::other(format!(
                "{SELF_MANIFEST_PATH} is for channel {:?}, not \"sitter\"",
                manifest.channel
            ))));
        }
        semver::Version::parse(&manifest.version).map_err(|source| {
            UpdateError::InvalidManifestVersion {
                version: manifest.version.clone(),
                source,
            }
        })?;
        let Some(dir) = dir else {
            return Ok(if manifest_is_newer(&manifest.version, running)? {
                SelfUpdateOutcome::ManagedUpdateAvailable {
                    version: manifest.version,
                    kind,
                }
            } else {
                SelfUpdateOutcome::AlreadyCurrent {
                    version: running.to_string(),
                }
            });
        };

        let current = on_disk_version(exe, running);
        if !manifest_is_newer(&manifest.version, &current)? {
            return Ok(SelfUpdateOutcome::AlreadyCurrent { version: current });
        }
        let Some(entry) = manifest.platforms.get(TARGET_TRIPLE) else {
            return Ok(SelfUpdateOutcome::Skipped(SkipReason::NoPlatformBuild));
        };

        let tmp_dir = self
            .paths
            .tmp_dir
            .join(format!("self-update-{}", unique_suffix()));
        fs::create_dir_all(&tmp_dir)?;
        let staged = dir.join(format!("{STAGING_PREFIX}{}", std::process::id()));
        let result = (|| {
            let archive = tmp_dir.join(&entry.asset);
            self.download_verified(entry, &archive)?;
            let extracted = tmp_dir.join("extract");
            fs::create_dir_all(&extracted)?;
            extract_archive(&archive, &entry.asset, &extracted)?;
            let bin = find_daemon_binary(&extracted).ok_or_else(|| UpdateError::Archive {
                asset: entry.asset.clone(),
                reason: "no sitter binary in archive".into(),
            })?;
            fs::copy(&bin, &staged)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&staged, fs::Permissions::from_mode(0o755))?;
            }
            sync_file(&staged)?;
            // Every sitter running this binary (any data dir, the service or
            // `intentd update`) can get here: check again, replace, and
            // record under one lock kept beside the binary, so a slower older
            // download never replaces a newer install and the recorded
            // version always matches the recorded hash.
            let _lock = state::exclusive_lock(&sidecar(exe, LOCK_SUFFIX))?;
            let current = on_disk_version(exe, running);
            if !manifest_is_newer(&manifest.version, &current)? {
                return Ok(SelfUpdateOutcome::AlreadyCurrent { version: current });
            }
            replace(&staged, exe)?;
            if let Err(e) = write_record(exe, &manifest.version) {
                eprintln!("intentd-sitter: failed to record the sitter self-update: {e}");
            }
            Ok::<_, UpdateError>(SelfUpdateOutcome::Installed {
                version: manifest.version.clone(),
                path: exe.to_path_buf(),
            })
        })();
        let _ = fs::remove_file(&staged);
        let _ = fs::remove_dir_all(&tmp_dir);
        result
    }

    /// The first parseable `sitter.json` across the base URLs.
    fn fetch_self_manifest(&self) -> Result<ChannelManifest, UpdateError> {
        let mut last = None;
        for base in &self.base_urls {
            let url = format!("{}/{SELF_MANIFEST_PATH}", base.trim_end_matches('/'));
            match self
                .fetch(&url, MANIFEST_TIMEOUT)
                .and_then(|bytes| manifest::parse(&bytes).map_err(UpdateError::from))
            {
                Ok(manifest) => return Ok(manifest),
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or(UpdateError::NoBaseUrls))
    }
}

/// What self-update last wrote over a binary, kept beside it
/// (`.<name>.self-update.json`) so every sitter sharing that binary sees it.
#[derive(serde::Serialize, serde::Deserialize)]
struct Record {
    version: String,
    sha256: String,
}

const RECORD_SUFFIX: &str = "self-update.json";
const LOCK_SUFFIX: &str = "self-update.lock";

/// `<dir>/.<exe name>.<suffix>`.
fn sidecar(exe: &Path, suffix: &str) -> PathBuf {
    let name = exe.file_name().unwrap_or_default().to_string_lossy();
    exe.with_file_name(format!(".{name}.{suffix}"))
}

/// The newer of `running` and the version self-update last wrote, while
/// the binary on disk is still that file (a reinstall by hand voids it).
fn on_disk_version(exe: &Path, running: &str) -> String {
    let record = fs::read(sidecar(exe, RECORD_SUFFIX))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Record>(&bytes).ok());
    if let Some(record) = record {
        if file_sha256(exe).is_ok_and(|actual| actual == record.sha256)
            && manifest_is_newer(&record.version, running).unwrap_or(false)
        {
            return record.version;
        }
    }
    running.to_string()
}

/// Record `version` as written over `exe` (call with the lock held).
fn write_record(exe: &Path, version: &str) -> io::Result<()> {
    let record = Record {
        version: version.to_string(),
        sha256: file_sha256(exe)?,
    };
    let path = sidecar(exe, RECORD_SUFFIX);
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, serde_json::to_vec(&record).map_err(io::Error::other)?)?;
    fs::rename(&tmp, &path)
}

/// The running sitter's canonical path. After a replacement Linux reports
/// `/proc/self/exe` as `<path> (deleted)`; the path itself is the new file.
///
/// # Errors
///
/// When the executable path cannot be resolved.
pub fn running_exe() -> io::Result<PathBuf> {
    let exe = std::env::current_exe()?;
    let exe = match exe.to_str().and_then(|s| s.strip_suffix(" (deleted)")) {
        Some(stripped) => PathBuf::from(stripped),
        None => exe,
    };
    dunce::canonicalize(exe)
}

/// One self-update check for the running sitter, logged to stderr: the
/// supervisor's automatic checks and `intentd update` call this.
pub fn check_and_log(updater: &Updater) {
    let exe = match running_exe() {
        Ok(exe) => exe,
        Err(e) => {
            eprintln!("intentd-sitter: sitter self-update skipped: cannot resolve own path: {e}");
            return;
        }
    };
    match updater.self_update(&exe, SITTER_VERSION) {
        Ok(SelfUpdateOutcome::Installed { version, path }) => eprintln!(
            "intentd-sitter: installed sitter {version} at {} (running {SITTER_VERSION}); \
             it takes effect when the service next restarts",
            path.display()
        ),
        Ok(SelfUpdateOutcome::ManagedUpdateAvailable { version, kind }) => eprintln!(
            "intentd-sitter: sitter {version} is available (running {SITTER_VERSION}); \
             update it with: {}",
            kind.upgrade_hint()
        ),
        Ok(SelfUpdateOutcome::AlreadyCurrent { .. } | SelfUpdateOutcome::Skipped(_)) => {}
        Err(e) => eprintln!("intentd-sitter: sitter self-update check failed: {e}"),
    }
}

static CHECK_RUNNING: AtomicBool = AtomicBool::new(false);

/// Clears [`CHECK_RUNNING`] when the background check ends, even by panic.
struct CheckRunning;

impl Drop for CheckRunning {
    fn drop(&mut self) {
        CHECK_RUNNING.store(false, Ordering::Release);
    }
}

/// Start [`check_and_log`] on the blocking pool and return at once; a call
/// while one is still running does nothing. The supervisor's daemon checks
/// (startup, crash recovery) must never wait on the sitter's own download.
/// Must be called inside a tokio runtime.
pub fn spawn_check(updater: Arc<Updater>) {
    if CHECK_RUNNING.swap(true, Ordering::AcqRel) {
        return;
    }
    let release = CheckRunning;
    tokio::task::spawn_blocking(move || {
        let _release = release;
        check_and_log(&updater);
    });
}

/// Probe by creating a file: permission bits alone miss ACLs and read-only
/// mounts.
fn writable(dir: &Path) -> bool {
    let probe = dir.join(format!(".intentd.self-update-probe-{}", std::process::id()));
    match fs::File::create(&probe) {
        Ok(_) => {
            let _ = fs::remove_file(&probe);
            true
        }
        Err(_) => false,
    }
}

#[cfg(unix)]
fn replace(staged: &Path, exe: &Path) -> io::Result<()> {
    fs::rename(staged, exe)?;
    if let Some(dir) = exe.parent() {
        if let Ok(dir) = fs::File::open(dir) {
            let _ = dir.sync_all();
        }
    }
    Ok(())
}

/// Windows cannot overwrite a running executable but can rename it.
#[cfg(windows)]
fn replace(staged: &Path, exe: &Path) -> io::Result<()> {
    let mut old = replaced_prefix(exe);
    // A second release before the service restarts: `.old` is still the
    // running image and cannot be removed, so move this one aside too.
    if fs::remove_file(&old).is_err() && old.exists() {
        old.as_mut_os_string().push(format!("-{}", unique_suffix()));
    }
    fs::rename(exe, &old)?;
    if let Err(e) = fs::rename(staged, exe) {
        let _ = fs::rename(&old, exe);
        return Err(e);
    }
    Ok(())
}

/// `<exe>.old`: where a Windows replacement moves the running binary
/// (`<exe>.old-<suffix>` when that name is still in use).
fn replaced_prefix(exe: &Path) -> PathBuf {
    let mut name = exe.file_name().unwrap_or_default().to_os_string();
    name.push(".old");
    exe.with_file_name(name)
}

/// Remove binaries earlier Windows replacements moved aside (each removal
/// fails harmlessly while that old sitter is still running).
fn remove_replaced(exe: &Path) {
    let prefix = replaced_prefix(exe);
    let (Some(dir), Some(prefix)) = (exe.parent(), prefix.file_name().and_then(|p| p.to_str()))
    else {
        return;
    };
    for_each_entry(dir, |name, path| {
        if name.starts_with(prefix) {
            let _ = fs::remove_file(path);
        }
    });
}

/// Remove staged binaries a crashed self-update left behind. Recent ones may
/// belong to a check still running (`intentd update` beside the service).
fn remove_stale_staging(dir: &Path) {
    const STALE_AFTER: std::time::Duration = std::time::Duration::from_secs(60 * 60);
    for_each_entry(dir, |name, path| {
        let stale = || {
            fs::metadata(path)
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.elapsed().ok())
                .is_some_and(|age| age > STALE_AFTER)
        };
        if name.starts_with(STAGING_PREFIX) && stale() {
            let _ = fs::remove_file(path);
        }
    });
}

fn for_each_entry(dir: &Path, mut f: impl FnMut(&str, &Path)) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if let Some(name) = entry.file_name().to_str() {
            f(name, &entry.path());
        }
    }
}

fn unique_suffix() -> String {
    format!(
        "{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default()
    )
}

fn file_sha256(path: &Path) -> io::Result<String> {
    let mut file = fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    }))
}
