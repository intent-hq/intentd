//! Warm checkouts (monorepo `docs/protocol/node-link.md` § Warm checkouts):
//! per repository, a warm template in `<repoKey>.warm/<build>/`, a detached
//! worktree of the cache (with its submodules) where the repository's warm
//! script ran. A new checkout gets the template's ignored directories
//! (dependency downloads, build output), copied on write, before its setup
//! script runs. Git state is never copied: the checkout is a plain worktree.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use intent_core::node_link::SubmodulePin;
use intent_core::{Error, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{ensure_no_symlink, io, parent_of, run, CheckoutCache};
use crate::cow::{cow_clone, cow_probe, CowSupport};

/// Next to the caches: `<repoKey>.warm` holds the repository's template.
const WARM_DIRS: &str = ".warm";

/// The template's state file, in its `.warm` folder.
const STATE_FILE: &str = "state.json";

/// The last failed build, in the `.warm` folder: the same script is not
/// tried again before `refreshHours`.
const FAILED_FILE: &str = "failed.json";

/// The prefix an old template is renamed to before it is deleted.
const OLD_PREFIX: &str = ".old-";

/// Test seam: copy bytes where the disk cannot copy on write, so a test
/// on such a disk (Linux CI's ext4) still covers warm checkouts. Never set
/// it in production: a byte copy of build output can be very large.
pub const BYTE_COPY_ENV: &str = "INTENTD_NODE_WARM_BYTE_COPY";

/// The published template of a repository.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WarmState {
    /// The template's folder name in the `.warm` folder.
    build: String,
    /// SHA-256 (hex) of the script that built it.
    script_sha256: String,
    /// When it was built, in seconds since the Unix epoch.
    built_at: u64,
}

/// The last failed build of a repository.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WarmFailed {
    script_sha256: String,
    failed_at: u64,
}

/// What [`CheckoutCache::warm_copy`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WarmCopied {
    /// Ignored directories copied into the checkout.
    pub dirs: usize,
}

fn script_sha256(script: &str) -> String {
    use std::fmt::Write as _;
    Sha256::digest(script.as_bytes())
        .iter()
        .fold(String::new(), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        })
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

fn byte_copy_allowed() -> bool {
    std::env::var_os(BYTE_COPY_ENV).is_some_and(|value| value == "1")
}

impl CheckoutCache {
    fn warm_dir(&self, repo_key: &str) -> Result<PathBuf> {
        crate::hub::component(repo_key)?;
        Ok(self.root.join(format!("{repo_key}{WARM_DIRS}")))
    }

    fn warm_state(&self, repo_key: &str) -> Option<WarmState> {
        let dir = self.warm_dir(repo_key).ok()?;
        let body = std::fs::read(dir.join(STATE_FILE)).ok()?;
        let state: WarmState = serde_json::from_slice(&body).ok()?;
        crate::hub::component(&state.build).ok()?;
        Some(state)
    }

    /// Whether this machine can give a checkout in `checkouts` (a folder
    /// new checkouts are created in) a template's output: copy on write
    /// works from the caches to there.
    #[must_use]
    pub fn warm_supported(&self, checkouts: &Path) -> bool {
        if byte_copy_allowed() {
            return true;
        }
        if std::fs::create_dir_all(&self.root).is_err()
            || std::fs::create_dir_all(checkouts).is_err()
        {
            return false;
        }
        matches!(cow_probe(&self.root, checkouts), Ok(CowSupport::Supported))
    }

    /// Whether `repo_key` needs a new template for `script`: it has none,
    /// its template was built with another script, or it is at least
    /// `refresh_hours` old. A build of `script` that failed less than
    /// `refresh_hours` ago is not tried again yet.
    #[must_use]
    pub fn warm_build_due(&self, repo_key: &str, script: &str, refresh_hours: u32) -> bool {
        let max_age = Duration::from_secs(u64::from(refresh_hours.max(1)) * 3600).as_secs();
        let hash = script_sha256(script);
        let failed = self
            .warm_dir(repo_key)
            .ok()
            .and_then(|dir| std::fs::read(dir.join(FAILED_FILE)).ok())
            .and_then(|body| serde_json::from_slice::<WarmFailed>(&body).ok());
        if failed.is_some_and(|failed| {
            failed.script_sha256 == hash && now_secs().saturating_sub(failed.failed_at) < max_age
        }) {
            return false;
        }
        let Some(state) = self.warm_state(repo_key) else {
            return true;
        };
        state.script_sha256 != hash || now_secs().saturating_sub(state.built_at) >= max_age
    }

    /// Copy the ignored directories of `repo_key`'s template into the new
    /// checkout `worktree`: the superproject's, and each of `pins`'s that
    /// the template and the checkout both have. A directory the checkout
    /// already has is left alone. `Ok(None)`: there is no template yet.
    ///
    /// # Errors
    ///
    /// When `repo_key` is not a safe name, a listing fails, or a copy fails
    /// (a partial copy is removed).
    pub async fn warm_copy(
        &self,
        repo_key: &str,
        worktree: &Path,
        pins: &[SubmodulePin],
    ) -> Result<Option<WarmCopied>> {
        let warm = self.warm_dir(repo_key)?;
        // A rebuild deletes an old template only while no copy reads it.
        let _reading = self.warm.read().await;
        let Some(state) = self.warm_state(repo_key) else {
            return Ok(None);
        };
        let template = warm.join(&state.build);
        if !template.is_dir() {
            return Ok(None);
        }
        let mut roots = vec![String::new()];
        roots.extend(pins.iter().map(|pin| pin.path.clone()));
        let mut wanted = Vec::new();
        for root in &roots {
            let from = if root.is_empty() {
                template.clone()
            } else {
                template.join(root)
            };
            let to = if root.is_empty() {
                worktree.to_path_buf()
            } else {
                worktree.join(root)
            };
            if !from.join(".git").exists() || !to.join(".git").exists() {
                continue;
            }
            let mut list = self.git.command(&from);
            list.args([
                "ls-files",
                "-z",
                "--others",
                "--ignored",
                "--exclude-standard",
                "--directory",
            ]);
            let output = list.output().await.map_err(io)?;
            if !output.status.success() {
                return Err(Error::Internal(format!(
                    "node-git-failed: list the warm template's ignored files in {root:?}"
                )));
            }
            let mut candidates = Vec::new();
            for entry in output.stdout.split(|byte| *byte == 0) {
                let Ok(entry) = std::str::from_utf8(entry) else {
                    continue;
                };
                // Directories only: build output, never a stray file.
                let Some(dir) = entry.strip_suffix('/') else {
                    continue;
                };
                if dir.is_empty()
                    || dir
                        .split('/')
                        .any(|part| part.is_empty() || part == "." || part == "..")
                {
                    continue;
                }
                let path = if root.is_empty() {
                    dir.to_owned()
                } else {
                    format!("{root}/{dir}")
                };
                // A deeper submodule's output comes from its own listing.
                let deeper = |pin: &&SubmodulePin| {
                    pin.path != *root && (root.is_empty() || super::is_nested_in(&pin.path, root))
                };
                if pins
                    .iter()
                    .filter(deeper)
                    .any(|pin| path == pin.path || super::is_nested_in(&path, &pin.path))
                {
                    continue;
                }
                candidates.push((dir.to_owned(), path));
            }
            // Only what the checkout ignores too: its own ignore rules may
            // differ from the template's commit, and a copy must never show
            // up as untracked.
            let ignored = self
                .ignored_dirs(&to, candidates.iter().map(|(dir, _)| dir.as_str()))
                .await?;
            wanted.extend(
                candidates
                    .into_iter()
                    .filter(|(dir, _)| ignored.contains(dir))
                    .map(|(_, path)| path),
            );
        }
        let worktree = worktree.to_path_buf();
        let copied = tokio::task::spawn_blocking(move || {
            let mut dirs = 0;
            for path in wanted {
                // Never through a symlink the checkout has where the
                // template had a directory.
                let parent = path.rsplit_once('/').map(|(parent, _)| parent);
                if let Some(parent) = parent {
                    ensure_no_symlink(&worktree, parent)?;
                }
                let target = worktree.join(&path);
                if std::fs::symlink_metadata(&target).is_ok() {
                    continue;
                }
                if let Some(parent) = target.parent() {
                    std::fs::create_dir_all(parent).map_err(io)?;
                }
                copy_dir(&template.join(&path), &target)?;
                dirs += 1;
            }
            Ok::<_, Error>(dirs)
        })
        .await
        .map_err(|error| Error::Internal(format!("warm copy task: {error}")))??;
        Ok(Some(WarmCopied { dirs: copied }))
    }

    /// Which of `dirs` (relative to the work tree `repo`) `repo`'s own
    /// ignore rules ignore, as directories.
    async fn ignored_dirs<'d>(
        &self,
        repo: &Path,
        dirs: impl Iterator<Item = &'d str>,
    ) -> Result<std::collections::HashSet<String>> {
        use tokio::io::AsyncWriteExt as _;
        let mut input = Vec::new();
        for dir in dirs {
            input.extend_from_slice(dir.as_bytes());
            input.extend_from_slice(b"/\0");
        }
        if input.is_empty() {
            return Ok(std::collections::HashSet::new());
        }
        let mut check = self.git.command(repo);
        check
            .args(["check-ignore", "--stdin", "-z"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        let mut child = check.spawn().map_err(io)?;
        let stdin = child.stdin.take();
        // Written while the output drains: git answers as it reads, so a
        // long list would fill both pipes if one waited for the other.
        let write = async move {
            if let Some(mut stdin) = stdin {
                stdin.write_all(&input).await?;
            }
            Ok::<_, std::io::Error>(())
        };
        let (written, output) = tokio::join!(write, child.wait_with_output());
        let output = output.map_err(io)?;
        written.map_err(io)?;
        // 1: none of them is ignored.
        if !matches!(output.status.code(), Some(0 | 1)) {
            return Err(Error::Internal(
                "node-git-failed: check the checkout's ignore rules".into(),
            ));
        }
        Ok(output
            .stdout
            .split(|byte| *byte == 0)
            .filter_map(|entry| std::str::from_utf8(entry).ok())
            .filter_map(|entry| entry.strip_suffix('/'))
            .map(str::to_owned)
            .collect())
    }

    /// Build a new template of `repo_key` at `base`, with `pins` (whose
    /// commits the caches already hold), run `warm` in it, and publish it
    /// when `warm` succeeds; the previous template is then deleted. When
    /// `warm` fails the previous template stays. Returns whether a new one
    /// was published. One build per repository at a time is the caller's.
    ///
    /// # Errors
    ///
    /// When `repo_key` is not a safe name or a git step fails.
    pub async fn warm_build<F>(
        &self,
        repo_key: &str,
        base: &str,
        pins: &[SubmodulePin],
        script: &str,
        warm: F,
    ) -> Result<bool>
    where
        F: AsyncFnOnce(&Path) -> bool,
    {
        let cache = self.cache(repo_key)?;
        let dir = self.warm_dir(repo_key)?;
        std::fs::create_dir_all(&dir).map_err(io)?;
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos());
        let build = format!("b{nanos}-{}", std::process::id());
        let template = dir.join(&build);
        let added = self
            .warm_template(&cache, repo_key, base, pins, &template)
            .await;
        let published = match added {
            Ok(()) if warm(&template).await => {
                let state = WarmState {
                    build: build.clone(),
                    script_sha256: script_sha256(script),
                    built_at: now_secs(),
                };
                write_json(&dir, STATE_FILE, &state)?;
                let _ = std::fs::remove_file(dir.join(FAILED_FILE));
                true
            }
            added => {
                if let Err(error) = added {
                    tracing::warn!(%error, "node git: could not add the warm template");
                }
                let failed = WarmFailed {
                    script_sha256: script_sha256(script),
                    failed_at: now_secs(),
                };
                write_json(&dir, FAILED_FILE, &failed)?;
                false
            }
        };
        // Every build but the published one goes: renamed aside while no
        // copy reads it, then deleted without holding up copies.
        let keep = self.warm_state(repo_key).map(|state| state.build);
        let mut old = Vec::new();
        {
            let _writing = self.warm.write().await;
            for entry in std::fs::read_dir(&dir).map_err(io)?.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if !entry.path().is_dir() || keep.as_deref() == Some(name.as_str()) {
                    continue;
                }
                if name.starts_with(OLD_PREFIX) {
                    old.push(entry.path());
                    continue;
                }
                let aside = dir.join(format!("{OLD_PREFIX}{name}"));
                match std::fs::rename(entry.path(), &aside) {
                    Ok(()) => old.push(aside),
                    Err(error) => {
                        tracing::warn!(%error, "node git: could not set an old warm template aside");
                    }
                }
            }
        }
        let deleted = tokio::task::spawn_blocking(move || {
            for path in old {
                if let Err(error) = std::fs::remove_dir_all(&path) {
                    tracing::warn!(%error, "node git: could not delete an old warm template");
                }
            }
        })
        .await;
        if let Err(error) = deleted {
            tracing::warn!(%error, "node git: the warm template delete task failed");
        }
        let _serial = self.lock.lock("warm_build").await;
        self.prune_cache(&cache).await?;
        self.prune_dir(
            &self
                .root
                .join(format!("{repo_key}{}", super::MODULE_CACHES)),
        )
        .await?;
        Ok(published)
    }

    /// Add the template's worktree at `base` and its modules at their pins.
    async fn warm_template(
        &self,
        cache: &Path,
        repo_key: &str,
        base: &str,
        pins: &[SubmodulePin],
        template: &Path,
    ) -> Result<()> {
        let _serial = self.lock.lock("warm_template").await;
        let mut add = self.git.command(cache);
        add.args(["worktree", "add", "--quiet", "--detach"])
            .arg(template)
            .arg(base);
        run(add).await?;
        for (index, pin) in pins.iter().enumerate() {
            ensure_no_symlink(template, &pin.path)?;
            let (parent, rel) = match parent_of(pins, index) {
                Some(parent) => (
                    template.join(&pins[parent].path),
                    &pin.path[pins[parent].path.len() + 1..],
                ),
                None => (template.to_path_buf(), pin.path.as_str()),
            };
            let pathspec = format!(":(literal){rel}");
            let staged = self
                .git
                .git(&parent, &["ls-files", "--stage", "--", &pathspec])
                .await?;
            if !staged.starts_with("160000 ") {
                continue;
            }
            let module = self.module_cache(repo_key, &pin.module_key)?;
            let dir = template.join(&pin.path);
            if dir.exists() {
                std::fs::remove_dir(&dir).map_err(io)?;
            }
            let mut add = self.git.command(&module);
            add.args(["worktree", "add", "--quiet", "--detach"])
                .arg(&dir)
                .arg(&pin.commit);
            run(add).await?;
            self.activate(&parent, &pin.name).await?;
        }
        Ok(())
    }
}

/// Write `value` to `dir/name`: written aside, then renamed over.
fn write_json(dir: &Path, name: &str, value: &impl Serialize) -> Result<()> {
    let body = serde_json::to_vec(value)
        .map_err(|error| Error::Internal(format!("encode {name}: {error}")))?;
    let staged = dir.join(format!(".{name}.tmp"));
    std::fs::write(&staged, body).map_err(io)?;
    std::fs::rename(&staged, dir.join(name)).map_err(io)
}

/// Copy `from` to the new `to`: on write, or bytes under [`BYTE_COPY_ENV`].
fn copy_dir(from: &Path, to: &Path) -> Result<()> {
    match cow_clone(from, to) {
        Ok(_) => Ok(()),
        Err(Error::Unsupported(_)) if byte_copy_allowed() => {
            let copied = byte_copy(from, to);
            if copied.is_err() {
                let _ = std::fs::remove_dir_all(to);
            }
            copied
        }
        Err(error) => Err(error),
    }
}

fn byte_copy(from: &Path, to: &Path) -> Result<()> {
    std::fs::create_dir(to).map_err(io)?;
    for entry in std::fs::read_dir(from).map_err(io)? {
        let entry = entry.map_err(io)?;
        let kind = entry.file_type().map_err(io)?;
        let target = to.join(entry.file_name());
        if kind.is_dir() {
            byte_copy(&entry.path(), &target)?;
        } else if kind.is_symlink() {
            #[cfg(unix)]
            std::os::unix::fs::symlink(std::fs::read_link(entry.path()).map_err(io)?, &target)
                .map_err(io)?;
        } else if kind.is_file() {
            std::fs::copy(entry.path(), &target).map_err(io)?;
        }
    }
    Ok(())
}
