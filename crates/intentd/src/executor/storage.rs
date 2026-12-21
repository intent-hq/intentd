//! One backend's private storage on this machine,
//! `<data_dir>/executor/<credentialId>/`: its journal, checkout caches and
//! per-agent records. Remote agents never get rows in the daemon's store.
//!
//! An agent's home (worktree, temp folder, setup files) lives in a short
//! work dir without spaces, `~/.intentd/w/<8 hex of the credential>/<12 hex
//! of the agent>` (`INTENTD_EXECUTOR_WORK_DIR` overrides the base), because
//! a data dir such as `~/Library/Application Support/...` breaks tools that
//! split paths on spaces. The record `agents/<agentId>/home` names it. An
//! agent recorded before the work dir keeps `agents/<agentId>/` as its home.
//!
//! The root must be a real directory owned by the daemon's user and closed
//! to group and others. The daemon holds an exclusive lock on it while it
//! serves the credential.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{ensure, Context as _};
use intent_core::{AgentId, HomeId, WorkspaceId};

const LOCK: &str = "executor.lock";
const JOURNAL: &str = "journal";
const AGENTS: &str = "agents";
const CACHE: &str = "cache";
const BIN: &str = "bin";
const REPOS: &str = "repos";
const GIT_SOCKET: &str = "git.sock";
const PULLS: &str = "pulls";
const HOME: &str = "home";
/// The provider session an agent last ran with, in its record.
const PROVIDER_SESSION: &str = "provider-session.json";
/// In an agent's record: the id of the workspace it belongs to.
const AGENT_WORKSPACE: &str = "workspace";
/// In an agent's or home's record: Unix epoch seconds of last activity.
const LAST_USED: &str = "last-used";
/// In an agent's or home's record: JSON marker written when idle cleanup
/// purges the checkout while preserving the record for resume.
const IDLE_PURGED: &str = "idle-purged";
/// In a home's record: JSON metadata written when `home_open` recreates a
/// checkout that was idle-purged, so resuming agents in that home get a notice.
const HOME_RECREATED_PURGE: &str = "recreated-from-purge.json";
/// In an agent's record: the latest home `purgeId` this agent has been told about.
const SEEN_HOME_PURGE: &str = "seen-home-purge";
/// In an agent's home: the id of the agent that owns it.
const OWNER: &str = ".agent";
/// In a workspace home's directory: the id of the home that owns it.
const HOME_OWNER: &str = ".home";
const WORK: &str = "work";
const TMP: &str = "tmp";
/// The workspace homes' directories (nodeProtocol 19), one per `homeId`:
/// `<work dir>/homes/<homeId>`, each holding the checkout (`work`), its
/// temp folder and its setup files. Pointer records live under
/// `<root>/homes/<homeId>/home`, mirroring `agents/<agentId>/home`.
const HOMES: &str = "homes";
/// In a home's directory: the id of the workspace it belongs to.
const HOME_WORKSPACE: &str = "workspace";
/// In the credential's storage root: newline-separated work bases whose
/// legacy workspace homes could not all be migrated to pointer records yet.
/// Retained across restarts and `remoteAgents.workDir` switches so lookup,
/// removal, and revocation cleanup never lose track of them.
const LEGACY_WORK_BASES: &str = "legacy-work-bases";
/// In the daemon's `data_dir`: durable last-known runner work bases so
/// external on-disk edits to `config.toml` (including rejected reloads
/// followed by a restart) or incomplete startup scans still recover legacy
/// workspace homes from the previous custom `remoteAgents.workDir`.
const EXECUTOR_WORK_BASES: &str = "executor-work-bases";

/// Dynamic resolver for the base directory holding runner checkouts (read live
/// from `SettingsRegistry` in the daemon; constant in tests).
pub(super) type WorkBaseResolver = Arc<dyn Fn() -> anyhow::Result<Option<PathBuf>> + Send + Sync>;

/// Constant [`WorkBaseResolver`] returning `base`.
#[cfg(test)]
pub(super) fn static_work_base(base: Option<PathBuf>) -> WorkBaseResolver {
    Arc::new(move || Ok(base.clone()))
}

/// Longest Unix socket path in bytes, without the trailing NUL
/// (`sun_path` holds 104 bytes on macOS, 108 on Linux).
#[cfg(target_os = "macos")]
pub(super) const MAX_SOCKET_PATH: usize = 103;
#[cfg(not(target_os = "macos"))]
pub(super) const MAX_SOCKET_PATH: usize = 107;

/// Where per-user runtime files go: `$XDG_RUNTIME_DIR` when set, else
/// `/tmp`.
pub(super) fn runtime_base() -> PathBuf {
    std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .filter(|dir| dir.is_absolute())
        .unwrap_or_else(|| PathBuf::from("/tmp"))
}

/// Where `credential`'s git helper socket goes: next to its root in
/// `executor_dir`, named by a prefix of the credential id, when that path
/// fits a Unix socket address; otherwise (a deep data dir) in a private
/// per-user directory under `runtime_base`, named by a hash of the data
/// dir and the whole credential id, so its length no longer depends on the data dir. The socket
/// itself is unauthenticated, so that directory must be the user's own and
/// closed to group and others.
pub(super) fn git_socket_path(
    executor_dir: &Path,
    credential: &str,
    runtime_base: &Path,
) -> anyhow::Result<PathBuf> {
    let beside = executor_dir.join(format!("{}.sock", &credential[..credential.len().min(12)]));
    if beside.as_os_str().len() <= MAX_SOCKET_PATH {
        return Ok(beside);
    }
    let dir = private_socket_dir(runtime_base)?;
    let socket = dir.join(format!("{}.sock", short_hash(executor_dir, credential)));
    ensure!(
        socket.as_os_str().len() <= MAX_SOCKET_PATH,
        "the executor's git socket path {} is longer than a Unix socket allows \
         ({MAX_SOCKET_PATH} bytes); use a shorter XDG_RUNTIME_DIR",
        socket.display()
    );
    Ok(socket)
}

/// The user's private socket directory under `runtime_base`, closed to
/// group and others.
fn private_socket_dir(runtime_base: &Path) -> anyhow::Result<PathBuf> {
    let uid = nix::unistd::getuid();
    let dir = runtime_base.join(format!("intentd-{uid}"));
    match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => {
            return Err(e).with_context(|| format!("create socket directory {}", dir.display()))
        }
    }
    let metadata = std::fs::symlink_metadata(&dir)
        .with_context(|| format!("inspect socket directory {}", dir.display()))?;
    ensure!(
        metadata.is_dir() && metadata.uid() == uid.as_raw(),
        "socket directory {} must be a directory owned by the user running intentd",
        dir.display()
    );
    ensure!(
        metadata.mode().trailing_zeros() >= 6,
        "socket directory {} must not be accessible to group or others (chmod 700)",
        dir.display()
    );
    Ok(dir)
}

/// 16 hex digits of the SHA-256 of `path` and `id`.
fn short_hash(path: &Path, id: &str) -> String {
    use sha2::Digest as _;
    use std::os::unix::ffi::OsStrExt as _;

    let mut hasher = sha2::Sha256::new();
    hasher.update(path.as_os_str().as_bytes());
    hasher.update([0]);
    hasher.update(id.as_bytes());
    hex(&hasher.finalize()[..8])
}

/// Where a sub-agent's own forge helper socket goes (nodeProtocol 17):
/// beside the machine's `git_socket` when that path fits, else in the
/// private directory under `runtime_base`.
pub(super) fn forge_socket_path(
    git_socket: &Path,
    agent_id: &str,
    runtime_base: &Path,
) -> anyhow::Result<PathBuf> {
    let name = format!("f{}.sock", short_hash(git_socket, agent_id));
    if let Some(parent) = git_socket.parent() {
        let beside = parent.join(&name);
        if beside.as_os_str().len() <= MAX_SOCKET_PATH {
            return Ok(beside);
        }
    }
    let socket = private_socket_dir(runtime_base)?.join(name);
    ensure!(
        socket.as_os_str().len() <= MAX_SOCKET_PATH,
        "the agent's git socket path {} is longer than a Unix socket allows",
        socket.display()
    );
    Ok(socket)
}

/// The base of the agents' work dir: `override_dir`
/// (`INTENTD_EXECUTOR_WORK_DIR`) or `<home>/.intentd/w`. `None` without an
/// absolute one.
#[cfg(test)]
pub(super) fn work_base(
    override_dir: Option<&std::ffi::OsStr>,
    home: Option<&Path>,
) -> Option<PathBuf> {
    let base = match override_dir.filter(|dir| !dir.is_empty()) {
        Some(dir) => PathBuf::from(dir),
        None => home?.join(".intentd").join("w"),
    };
    base.is_absolute().then_some(base)
}

/// `credential`'s work dir under `base`: 8 hex digits of its id.
#[cfg(test)]
pub(super) fn work_dir(base: &Path, credential: &str) -> PathBuf {
    base.join(hex_digest(credential.as_bytes(), 4))
}

/// The first `bytes` bytes of the SHA-256 of `data`, in hex.
fn hex_digest(data: &[u8], bytes: usize) -> String {
    use sha2::Digest as _;
    hex(&sha2::Sha256::digest(data)[..bytes])
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut name, b| {
        use std::fmt::Write as _;
        let _ = write!(name, "{b:02x}");
        name
    })
}

/// The 8 hex digits naming the work dir of the credential whose root is
/// `root`.
fn credential_tag(root: &Path) -> String {
    use std::os::unix::ffi::OsStrExt as _;
    hex_digest(root.file_name().unwrap_or_default().as_bytes(), 4)
}

/// The home named by the agent record `record`: only a plain absolute
/// path into a work dir named `tag`, to a directory `agent_id` owns.
fn read_home(record: &Path, tag: &str, agent_id: &str) -> Option<PathBuf> {
    use std::os::unix::ffi::OsStrExt as _;
    use std::path::Component;
    let body = std::fs::read(record.join(HOME)).ok()?;
    let home = PathBuf::from(std::ffi::OsStr::from_bytes(&body));
    let mut parts = home.components();
    let plain = parts.next() == Some(Component::RootDir)
        && parts.all(|part| matches!(part, Component::Normal(_)));
    let name = home.file_name()?.to_str()?;
    let in_tag = home.parent()?.file_name()? == std::ffi::OsStr::new(tag);
    (plain && valid_id(name) && in_tag && owned_by(&home, agent_id)).then_some(home)
}

/// Whether `dir` is a real directory whose owner file names `agent_id`.
fn owned_by(dir: &Path, agent_id: &str) -> bool {
    std::fs::symlink_metadata(dir).is_ok_and(|m| m.is_dir())
        && std::fs::read(dir.join(OWNER)).is_ok_and(|owner| owner == agent_id.as_bytes())
}

/// Whether `dir` is a real directory (not a symlink) owned by the current user.
fn owned_real_dir(dir: &Path) -> bool {
    std::fs::symlink_metadata(dir)
        .is_ok_and(|m| m.is_dir() && m.uid() == nix::unistd::getuid().as_raw())
}

/// Write `<dir>/.home`, `<record>/workspace` (when known), and atomically
/// record `<dir>` in `<record>/home` so pointer-based lookup and cleanup keep
/// working across `remoteAgents.workDir` changes.
fn write_home_pointer(
    record: &Path,
    dir: &Path,
    home_id: &str,
    workspace_id: Option<&str>,
) -> anyhow::Result<()> {
    // Claim the target directory before creating `<root>/homes/<id>` so a
    // read-only checkout directory leaves no empty record dir behind.
    std::fs::write(dir.join(HOME_OWNER), home_id.as_bytes())
        .context("claim the home's directory")?;
    let mut private = std::fs::DirBuilder::new();
    private.recursive(true).mode(0o700);
    private
        .create(record)
        .context("create the home's record directory")?;
    let ws = workspace_id.map(str::to_owned).or_else(|| {
        std::fs::read_to_string(dir.join(HOME_WORKSPACE))
            .ok()
            .filter(|id| valid_id(id))
    });
    if let Some(ws) = ws {
        std::fs::write(record.join(HOME_WORKSPACE), ws.as_bytes())
            .context("record the home's workspace")?;
    }
    let pointer = record.join(HOME);
    let scratch = record.join("home.tmp");
    let written = std::fs::write(
        &scratch,
        std::os::unix::ffi::OsStrExt::as_bytes(dir.as_os_str()),
    )
    .and_then(|()| std::fs::rename(&scratch, &pointer));
    if let Err(e) = written {
        let _ = std::fs::remove_file(&scratch);
        return Err(e).context("record the home's pointer");
    }
    Ok(())
}

/// Whether `path` is a plain absolute path (only `RootDir` + `Normal` segments).
fn is_plain_absolute(path: &Path) -> bool {
    use std::path::Component;
    let mut parts = path.components();
    parts.next() == Some(Component::RootDir)
        && parts.all(|part| matches!(part, Component::Normal(_)))
}

fn parse_path_list(bytes: &[u8]) -> Vec<PathBuf> {
    use std::os::unix::ffi::OsStrExt as _;
    let mut bases = Vec::new();
    for line in bytes.split(|&b| b == b'\n') {
        if line.is_empty() {
            continue;
        }
        let path = PathBuf::from(std::ffi::OsStr::from_bytes(line));
        if is_plain_absolute(&path) && !bases.contains(&path) {
            bases.push(path);
        }
    }
    bases
}

fn read_path_list_strict(file: &Path) -> anyhow::Result<Vec<PathBuf>> {
    match std::fs::read(file) {
        Ok(bytes) => Ok(parse_path_list(&bytes)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e).with_context(|| format!("read {}", file.display())),
    }
}

fn read_path_list(file: &Path) -> Vec<PathBuf> {
    read_path_list_strict(file).unwrap_or_default()
}

/// Read the retained unmigrated legacy work bases recorded in
/// `<root>/legacy-work-bases`.
fn read_legacy_work_bases(root: &Path) -> Vec<PathBuf> {
    read_path_list(&root.join(LEGACY_WORK_BASES))
}

/// Read durable last-known runner work bases from `<data_dir>/executor-work-bases`.
/// Returns an empty list only when the file does not exist (`NotFound`); any
/// other I/O error is propagated so callers preserve the existing recovery file
/// and fail closed instead of overwriting or pruning unknown bases.
pub(super) fn read_known_work_bases(data_dir: &Path) -> anyhow::Result<Vec<PathBuf>> {
    read_path_list_strict(&data_dir.join(EXECUTOR_WORK_BASES))
}

/// Outcome of migrating pre-pointer workspace homes under one work base.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LegacyMigration {
    /// Every legacy home in this base is pointer-tracked (or none exist) and
    /// the base is no longer retained.
    Complete,
    /// At least one legacy home could not be migrated, and the base was
    /// durably recorded in `<root>/legacy-work-bases`.
    Retained,
    /// Migration was incomplete AND writing `<root>/legacy-work-bases` also
    /// failed (for example, `<root>` is read-only or full). Callers must
    /// retain the base in memory and refuse allocating replacement homes in a
    /// different base until durable tracking succeeds.
    RetentionFailed,
}

/// Atomically persist `bases` to `file`, or remove `file` when empty.
fn write_path_list(file: &Path, bases: &[PathBuf]) -> anyhow::Result<()> {
    use std::os::unix::ffi::OsStrExt as _;
    if bases.is_empty() {
        match std::fs::remove_file(file) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => {
                return Err(e).with_context(|| format!("remove {}", file.display()));
            }
        }
    }
    let mut body = Vec::new();
    for base in bases {
        if !is_plain_absolute(base) {
            continue;
        }
        body.extend_from_slice(base.as_os_str().as_bytes());
        body.push(b'\n');
    }
    if body.is_empty() {
        match std::fs::remove_file(file) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => {
                return Err(e).with_context(|| format!("remove {}", file.display()));
            }
        }
    }
    let mut tmp_name = file
        .file_name()
        .map(std::ffi::OsString::from)
        .unwrap_or_default();
    tmp_name.push(".tmp");
    let scratch = file.with_file_name(tmp_name);
    let written = std::fs::write(&scratch, &body).and_then(|()| std::fs::rename(&scratch, file));
    if let Err(e) = written {
        let _ = std::fs::remove_file(&scratch);
        return Err(e).with_context(|| format!("persist {}", file.display()));
    }
    Ok(())
}

/// Atomically persist `bases` to `<root>/legacy-work-bases`, or remove the
/// file when empty.
fn write_legacy_work_bases(root: &Path, bases: &[PathBuf]) -> anyhow::Result<()> {
    write_path_list(&root.join(LEGACY_WORK_BASES), bases)
}

/// Atomically persist durable last-known runner work bases to
/// `<data_dir>/executor-work-bases`, or remove the file when empty.
pub(super) fn write_known_work_bases(data_dir: &Path, bases: &[PathBuf]) -> anyhow::Result<()> {
    write_path_list(&data_dir.join(EXECUTOR_WORK_BASES), bases)
}

fn retain_legacy_work_base(root: &Path, base: &Path) -> anyhow::Result<()> {
    ensure!(
        is_plain_absolute(base),
        "legacy work base {} must be a plain absolute path",
        base.display()
    );
    let mut bases = read_path_list_strict(&root.join(LEGACY_WORK_BASES))?;
    let owned = base.to_path_buf();
    if !bases.contains(&owned) {
        bases.push(owned);
        write_legacy_work_bases(root, &bases)?;
    }
    Ok(())
}

fn forget_legacy_work_base(root: &Path, base: &Path) -> anyhow::Result<()> {
    let mut bases = read_path_list_strict(&root.join(LEGACY_WORK_BASES))?;
    let before = bases.len();
    bases.retain(|b| b != base);
    if bases.len() != before {
        write_legacy_work_bases(root, &bases)?;
    }
    Ok(())
}

/// Migrate pre-pointer workspace homes under `<base>/<tag>/homes/<homeId>` into
/// `<root>/homes/<homeId>/home` pointer records (plus `.home` owner markers) so
/// changing `remoteAgents.workDir` preserves untouched pre-upgrade homes.
///
/// If reading `<base>/<tag>/homes` fails (other than `NotFound`) or any legacy
/// home fails to receive its pointer, `base` is persisted in
/// `<root>/legacy-work-bases` (`Retained`). If persisting that fallback record
/// also fails, returns `RetentionFailed` so callers keep `base` in memory and
/// refuse switching/allocating in another base until tracking succeeds.
pub(super) fn migrate_legacy_homes_in_base(root: &Path, base: &Path) -> LegacyMigration {
    let tag = credential_tag(root);
    let legacy_homes = base.join(&tag).join(HOMES);
    let entries = match std::fs::read_dir(&legacy_homes) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let _ = forget_legacy_work_base(root, base);
            return LegacyMigration::Complete;
        }
        Err(error) => {
            tracing::warn!(
                path = %legacy_homes.display(),
                %error,
                "executor: could not read legacy workspace homes; retaining old work base"
            );
            return match retain_legacy_work_base(root, base) {
                Ok(()) => LegacyMigration::Retained,
                Err(retain_err) => {
                    tracing::warn!(
                        path = %root.display(),
                        error = %retain_err,
                        "executor: could not persist retained legacy work base"
                    );
                    LegacyMigration::RetentionFailed
                }
            };
        }
    };
    let mut complete = true;
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                tracing::warn!(%error, "executor: error reading legacy workspace homes entry");
                complete = false;
                continue;
            }
        };
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if !valid_id(&name) {
            continue;
        }
        let dir = entry.path();
        if !owned_real_dir(&dir) {
            continue;
        }
        let record = root.join(HOMES).join(&name);
        if record.join(HOME).exists() {
            continue;
        }
        if let Err(error) = write_home_pointer(&record, &dir, &name, None) {
            tracing::warn!(
                home = %name,
                %error,
                "executor: could not migrate legacy workspace home pointer; retaining old work base"
            );
            complete = false;
        }
    }
    if complete {
        let _ = forget_legacy_work_base(root, base);
        LegacyMigration::Complete
    } else {
        match retain_legacy_work_base(root, base) {
            Ok(()) => LegacyMigration::Retained,
            Err(retain_err) => {
                tracing::warn!(
                    path = %root.display(),
                    error = %retain_err,
                    "executor: could not persist retained legacy work base"
                );
                LegacyMigration::RetentionFailed
            }
        }
    }
}

/// Whether `dir` is a real directory whose workspace-home owner file names
/// `home_id`.
fn home_owned_by(dir: &Path, home_id: &str) -> bool {
    owned_real_dir(dir)
        && std::fs::read(dir.join(HOME_OWNER)).is_ok_and(|owner| owner == home_id.as_bytes())
}

/// The workspace home named by `record/home`: only a plain absolute path
/// `<work_base>/<tag>/homes/<home_id>` to a real directory `home_id` owns.
fn read_workspace_home(record: &Path, tag: &str, home_id: &str) -> Option<PathBuf> {
    use std::os::unix::ffi::OsStrExt as _;
    use std::path::Component;
    let body = std::fs::read(record.join(HOME)).ok()?;
    let home = PathBuf::from(std::ffi::OsStr::from_bytes(&body));
    let mut parts = home.components();
    let plain = parts.next() == Some(Component::RootDir)
        && parts.all(|part| matches!(part, Component::Normal(_)));
    let name = home.file_name()?.to_str()?;
    let homes_parent = home.parent()?;
    let in_homes = homes_parent.file_name()? == std::ffi::OsStr::new(HOMES);
    let in_tag = homes_parent.parent()?.file_name()? == std::ffi::OsStr::new(tag);
    (plain
        && name == home_id
        && valid_id(name)
        && in_homes
        && in_tag
        && home_owned_by(&home, home_id))
    .then_some(home)
}

/// The names `agent_id`'s home may have in a work dir: 12 hex digits of
/// its id, or the whole id when that name is taken.
fn home_names(work: &Path, agent_id: &AgentId) -> [PathBuf; 2] {
    [
        work.join(hex_digest(agent_id.0.as_bytes(), 6)),
        work.join(&agent_id.0),
    ]
}

/// Make (or take back, after a crash) an owner-only home for `agent_id` in
/// `work`. A name another agent owns is never touched.
fn reserve_home(work: &Path, agent_id: &AgentId) -> anyhow::Result<PathBuf> {
    for dir in home_names(work, agent_id) {
        match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                if owned_by(&dir, &agent_id.0) {
                    return Ok(dir);
                }
                // Empty and unowned: a crash right after its creation.
                if std::fs::remove_dir(&dir).is_err() {
                    continue;
                }
                std::fs::DirBuilder::new()
                    .mode(0o700)
                    .create(&dir)
                    .with_context(|| format!("create {}", dir.display()))?;
            }
            Err(e) => return Err(e).with_context(|| format!("create {}", dir.display())),
        }
        if let Err(e) = std::fs::write(dir.join(OWNER), &agent_id.0) {
            let _ = std::fs::remove_dir_all(&dir);
            return Err(e).with_context(|| format!("claim {}", dir.display()));
        }
        return Ok(dir);
    }
    anyhow::bail!("no free home for the agent in {}", work.display())
}

/// Remove `dir`; a missing one is already removed.
fn remove_dir(dir: &Path) -> anyhow::Result<()> {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e).with_context(|| format!("remove {}", dir.display())),
    }
}

/// Remove the homes of the credential whose root is `root`, before the
/// root itself goes (a revoked credential's purge): those its agent and
/// workspace-home records name (across any previous `workDir`), any retained
/// legacy work bases (both persisted and in-memory), then its current work dir
/// under `work_base`. False when one stays, so the caller keeps the root (and
/// its records) for a later retry.
#[cfg(test)]
pub(super) fn remove_agent_homes(root: &Path, work_base: Option<&Path>) -> bool {
    remove_agent_homes_with_retained(root, work_base, &[])
}

pub(super) fn remove_agent_homes_with_retained(
    root: &Path,
    work_base: Option<&Path>,
    extra_legacy_bases: &[PathBuf],
) -> bool {
    let tag = credential_tag(root);
    let mut removed = true;
    let mut fail = |error: anyhow::Error| {
        tracing::warn!(%error, "executor: could not remove an agent's home");
        removed = false;
    };
    if let Ok(entries) = std::fs::read_dir(root.join(AGENTS)) {
        for entry in entries.filter_map(std::result::Result::ok) {
            let Ok(agent_id) = entry.file_name().into_string() else {
                continue;
            };
            if let Some(home) = read_home(&entry.path(), &tag, &agent_id) {
                if let Err(error) = remove_dir(&home) {
                    fail(error);
                } else if let Some(tag_dir) = home.parent() {
                    let _ = std::fs::remove_dir(tag_dir);
                }
            }
        }
    }
    if let Ok(entries) = std::fs::read_dir(root.join(HOMES)) {
        for entry in entries.filter_map(std::result::Result::ok) {
            let Ok(home_id) = entry.file_name().into_string() else {
                continue;
            };
            if let Some(home) = read_workspace_home(&entry.path(), &tag, &home_id) {
                if let Err(error) = remove_dir(&home) {
                    fail(error);
                } else if let Some(homes_dir) = home.parent() {
                    let _ = std::fs::remove_dir(homes_dir);
                    if let Some(tag_dir) = homes_dir.parent() {
                        let _ = std::fs::remove_dir(tag_dir);
                    }
                }
            }
        }
    }
    let mut legacy_bases = match read_path_list_strict(&root.join(LEGACY_WORK_BASES)) {
        Ok(bases) => bases,
        Err(error) => {
            tracing::warn!(
                path = %root.display(),
                %error,
                "executor: could not read retained legacy work bases; deferring storage removal"
            );
            return false;
        }
    };
    for base in extra_legacy_bases {
        if is_plain_absolute(base) && !legacy_bases.contains(base) {
            legacy_bases.push(base.clone());
        }
    }
    for base in legacy_bases {
        if let Err(error) = remove_dir(&base.join(&tag)) {
            fail(error);
        }
    }
    if let Some(base) = work_base {
        if let Err(error) = remove_dir(&base.join(&tag)) {
            fail(error);
        }
    }
    removed
}

/// Marker recorded on `<record>/idle-purged` when idle cleanup removes a
/// checkout while keeping the record for a future resume.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct IdlePurgeMarker {
    pub(super) purge_id: String,
    pub(super) purged_at: String,
}

/// Recorded on `<home_record>/recreated-from-purge.json` when `home_open`
/// recreates an idle-purged workspace home, so agents resuming in that home
/// receive one notice per purge event.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct HomePurgeRecreated {
    pub(super) purge_id: String,
    pub(super) purged_at: String,
    pub(super) setup_ran: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) unrestored: Vec<String>,
}

/// Atomically write `bytes` to `path` with mode `0600`.
fn write_atomic_private(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    use std::io::Write as _;
    static TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut tmp_name = path
        .file_name()
        .map(std::ffi::OsString::from)
        .unwrap_or_default();
    tmp_name.push(format!(".tmp.{}.{seq}", std::process::id()));
    let scratch = path.with_file_name(tmp_name);
    let written = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&scratch)
        .and_then(|mut f| f.write_all(bytes))
        .and_then(|()| std::fs::rename(&scratch, path));
    if let Err(error) = written {
        let _ = std::fs::remove_file(&scratch);
        return Err(error).with_context(|| format!("write {}", path.display()));
    }
    Ok(())
}

/// Convert a `SystemTime` to whole Unix epoch seconds.
pub(super) fn unix_secs(time: std::time::SystemTime) -> u64 {
    time.duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Read a Unix-seconds timestamp file (`last-used`).
fn read_last_used(file: &Path) -> Option<std::time::SystemTime> {
    let text = std::fs::read_to_string(file).ok()?;
    let secs: u64 = text.trim().parse().ok()?;
    Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(secs))
}

/// Return the newest filesystem modification time across existing `paths`.
fn latest_mtime(paths: &[PathBuf]) -> Option<std::time::SystemTime> {
    paths
        .iter()
        .filter_map(|p| std::fs::symlink_metadata(p).ok())
        .filter_map(|m| m.modified().ok())
        .max()
}

/// Remove checkout artifacts stored directly inside a legacy in-root record
/// directory while preserving record metadata (`provider-session.json`,
/// `workspace`, `last-used`, `idle-purged`).
fn remove_legacy_checkout_entries(
    record: &Path,
    remove_home_record_file: bool,
) -> anyhow::Result<()> {
    for dir in [WORK, TMP, "setup-excludes"] {
        remove_dir(&record.join(dir))?;
    }
    for file in [
        "submodules.json",
        "base-commit",
        "setup.json",
        "setup-pending",
    ] {
        match std::fs::remove_file(record.join(file)) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(e).with_context(|| format!("remove {}", record.join(file).display()))
            }
        }
    }
    if remove_home_record_file {
        match std::fs::remove_file(record.join("record")) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(e)
                    .with_context(|| format!("remove {}", record.join("record").display()))
            }
        }
    }
    Ok(())
}

/// The ACP session an agent's provider last opened here, with the
/// provider and model it ran: a launch after a disk resume loads it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ProviderSession {
    pub(super) session_id: String,
    pub(super) provider: String,
    pub(super) model: Option<String>,
    /// The reasoning effort the session opened on, its default: a load
    /// with a cleared effort restores it. Absent from older records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) effort_default: Option<String>,
}

/// Whether `id` is safe as one path component.
pub(super) fn valid_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id != "."
        && id != ".."
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// An opened, locked storage root.
pub(super) struct Storage {
    root: PathBuf,
    git_socket: PathBuf,
    /// Resolves where new agents' and workspace homes' checkouts go; `None`
    /// keeps them in `root`.
    work_base: Option<WorkBaseResolver>,
    /// Held while a home is looked up, made or removed.
    homes: std::sync::Mutex<()>,
    /// Daemon `data_dir` holding `<data_dir>/executor-work-bases`, when attached.
    /// Checked strictly in `home_dir` before allocating a replacement home so an
    /// unreadable global recovery file never allows creating a duplicate home.
    known_work_bases_dir: Option<PathBuf>,
    /// Legacy work bases whose migration failed AND could not yet be durably
    /// persisted to `<root>/legacy-work-bases` (e.g. read-only/full `<root>`).
    /// Kept in memory so lookup/cleanup never loses them and `home_dir` refuses
    /// allocating replacements in a new base until durable tracking succeeds.
    unpersisted_legacy_bases: std::sync::Mutex<Vec<PathBuf>>,
    _lock: nix::fcntl::Flock<File>,
}

impl std::fmt::Debug for Storage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Storage")
            .field("root", &self.root)
            .field("git_socket", &self.git_socket)
            .finish_non_exhaustive()
    }
}

impl Storage {
    /// Create (0700) or open `root` and lock it. The helper socket lives at
    /// `git_socket` when given (a short path: Unix socket paths are limited
    /// to about 100 bytes), else in the root.
    pub(super) fn open(root: &Path, git_socket: Option<PathBuf>) -> anyhow::Result<Self> {
        ensure!(
            root.is_absolute(),
            "the storage root must be an absolute path"
        );
        if !root.exists() {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(root)
                .with_context(|| format!("create executor root {}", root.display()))?;
        }
        let metadata = std::fs::symlink_metadata(root)
            .with_context(|| format!("inspect executor root {}", root.display()))?;
        ensure!(
            metadata.is_dir(),
            "executor root must be a directory, not a symlink or file"
        );
        ensure!(
            metadata.mode().trailing_zeros() >= 6,
            "executor root must not be accessible to group or others (chmod 700)"
        );
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(root.join(LOCK))
            .context("open executor root lock")?;
        // The lock file was created by (or belongs to) this process's user.
        ensure!(
            metadata.uid() == lock.metadata()?.uid(),
            "executor root must be owned by the user running intentd"
        );
        let lock = nix::fcntl::Flock::lock(lock, nix::fcntl::FlockArg::LockExclusiveNonblock)
            .map_err(|_| anyhow::anyhow!("another intentd is already using {}", root.display()))?;
        Ok(Self {
            root: root.to_owned(),
            git_socket: git_socket.unwrap_or_else(|| root.join(GIT_SOCKET)),
            work_base: None,
            homes: std::sync::Mutex::default(),
            known_work_bases_dir: None,
            unpersisted_legacy_bases: std::sync::Mutex::default(),
            _lock: lock,
        })
    }

    /// Where this credential's PTY id floor lives, so a restarted machine
    /// never reuses a terminal id its backend may still hold.
    pub(super) fn pty_ids_dir(&self) -> PathBuf {
        self.root.clone()
    }

    pub(super) fn journal_dir(&self) -> PathBuf {
        self.root.join(JOURNAL)
    }

    /// Put new agents' and workspace homes' checkouts in this credential's
    /// work dir under `base`, instead of `root`.
    #[cfg(test)]
    pub(super) fn with_work_base(self, base: Option<&Path>) -> Self {
        self.with_work_base_resolver(static_work_base(base.map(Path::to_path_buf)))
    }

    /// Resolve the work base dynamically (e.g. live from `SettingsRegistry`)
    /// whenever a new agent or workspace home is allocated. Immediately
    /// migrates any pre-pointer workspace homes in the current work base so
    /// a later `remoteAgents.workDir` switch keeps them tracked and cleanable.
    pub(super) fn with_work_base_resolver(mut self, resolver: WorkBaseResolver) -> Self {
        self.work_base = Some(resolver);
        self.migrate_legacy_homes();
        self
    }

    /// Attach the daemon's `data_dir` so `Storage` includes durable bases from
    /// `<data_dir>/executor-work-bases` and strictly refuses allocating
    /// replacement homes while that recovery record is unreadable.
    pub(super) fn with_known_work_bases_dir(mut self, data_dir: PathBuf) -> Self {
        self.known_work_bases_dir = Some(data_dir);
        self.migrate_legacy_homes();
        self
    }

    /// Seed any legacy work bases that startup migration could not durably
    /// persist to `<root>/legacy-work-bases` so this open storage retains them.
    pub(super) fn with_retained_legacy_bases(self, bases: &[PathBuf]) -> Self {
        {
            let mut held = self
                .unpersisted_legacy_bases
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for base in bases {
                if is_plain_absolute(base) && !held.contains(base) {
                    held.push(base.clone());
                }
            }
        }
        self.migrate_legacy_homes();
        self
    }

    fn record_migration_outcome(&self, base: &Path, outcome: LegacyMigration) {
        let mut held = self
            .unpersisted_legacy_bases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match outcome {
            LegacyMigration::Complete | LegacyMigration::Retained => {
                held.retain(|b| b != base);
            }
            LegacyMigration::RetentionFailed => {
                if is_plain_absolute(base) && !held.iter().any(|b| b == base) {
                    held.push(base.to_path_buf());
                }
            }
        }
    }

    fn all_retained_legacy_bases(&self) -> Vec<PathBuf> {
        let mut bases = read_legacy_work_bases(&self.root);
        if let Some(data_dir) = &self.known_work_bases_dir {
            if let Ok(known) = read_known_work_bases(data_dir) {
                for base in known {
                    if !bases.contains(&base) {
                        bases.push(base);
                    }
                }
            }
        }
        let held = self
            .unpersisted_legacy_bases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for base in held.iter() {
            if !bases.contains(base) {
                bases.push(base.clone());
            }
        }
        bases
    }

    /// Migrate any untouched pre-pointer workspace homes in retained old bases
    /// and the currently configured work base into `<root>/homes/<homeId>/home`
    /// pointer records.
    fn migrate_legacy_homes(&self) {
        let _homes = self.lock_homes();
        for base in self.all_retained_legacy_bases() {
            let outcome = migrate_legacy_homes_in_base(&self.root, &base);
            self.record_migration_outcome(&base, outcome);
        }
        if let Some(base) = self.work_base.as_ref().and_then(|r| r().ok().flatten()) {
            let outcome = migrate_legacy_homes_in_base(&self.root, &base);
            self.record_migration_outcome(&base, outcome);
        }
    }

    /// All `<base>/<tag>` work directories that may still hold unmigrated
    /// legacy workspace homes: the current work base plus any retained bases
    /// (persisted or in-memory) whose earlier migration was incomplete.
    fn legacy_work_dirs(&self) -> Vec<PathBuf> {
        let tag = credential_tag(&self.root);
        let mut dirs = Vec::new();
        if let Some(work) = self.current_work_best_effort() {
            dirs.push(work);
        }
        for base in self.all_retained_legacy_bases() {
            let dir = base.join(&tag);
            if !dirs.contains(&dir) {
                dirs.push(dir);
            }
        }
        dirs
    }

    fn current_work(&self) -> anyhow::Result<Option<PathBuf>> {
        let Some(resolver) = &self.work_base else {
            return Ok(None);
        };
        let base = resolver()?;
        Ok(base.map(|base| base.join(credential_tag(&self.root))))
    }

    fn current_work_best_effort(&self) -> Option<PathBuf> {
        self.current_work().ok().flatten()
    }

    fn ensure_private_work_dir(work: &Path) -> anyhow::Result<()> {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder
            .create(work)
            .with_context(|| format!("create the work dir {}", work.display()))?;
        let metadata = std::fs::symlink_metadata(work)
            .with_context(|| format!("inspect the work dir {}", work.display()))?;
        ensure!(
            metadata.is_dir() && metadata.uid() == nix::unistd::getuid().as_raw(),
            "the work dir {} must be a directory owned by the user running intentd",
            work.display()
        );
        ensure!(
            metadata.mode().trailing_zeros() >= 6,
            "the work dir {} must not be accessible to group or others (chmod 700)",
            work.display()
        );
        Ok(())
    }

    fn lock_homes(&self) -> std::sync::MutexGuard<'_, ()> {
        self.homes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn record_dir(&self, agent_id: &AgentId) -> PathBuf {
        self.root.join(AGENTS).join(&agent_id.0)
    }

    /// `agent_id`'s home, if it has one: the directory named by its
    /// record's `home` file, else (an agent from before the work dir) the
    /// record itself when it holds a checkout or temp folder.
    fn find_home(&self, agent_id: &AgentId) -> Option<PathBuf> {
        if !valid_id(&agent_id.0) {
            return None;
        }
        let record = self.record_dir(agent_id);
        if let Some(home) = read_home(&record, &credential_tag(&self.root), &agent_id.0) {
            return Some(home);
        }
        let legacy = match self.current_work_best_effort() {
            None => record.is_dir(),
            Some(_) => {
                !record.join(HOME).exists()
                    && (record.join(WORK).exists() || record.join(TMP).exists())
            }
        };
        legacy.then_some(record)
    }

    /// `agent_id`'s home, made on first use: owner-only, in the work dir
    /// when there is one. It holds the worktree (`work`), the temp folder
    /// and the setup files.
    fn home(&self, agent_id: &AgentId) -> anyhow::Result<PathBuf> {
        ensure!(
            valid_id(&agent_id.0),
            "agent id is not a safe path component"
        );
        let _homes = self.lock_homes();
        if let Some(home) = self.find_home(agent_id) {
            return Ok(home);
        }
        let work = self.current_work()?;
        let record = self.record_dir(agent_id);
        let private = || {
            let mut builder = std::fs::DirBuilder::new();
            builder.recursive(true).mode(0o700);
            builder
        };
        // The record comes first, so the orphan sweep (which lists records)
        // finds a home reserved just before a crash.
        private()
            .create(&record)
            .context("create agent directory")?;
        let Some(work) = work else {
            return Ok(record);
        };
        Self::ensure_private_work_dir(&work)?;
        let home = reserve_home(&work, agent_id)?;
        let pointer = record.join(HOME);
        let scratch = record.join("home.tmp");
        let written = std::fs::write(
            &scratch,
            std::os::unix::ffi::OsStrExt::as_bytes(home.as_os_str()),
        )
        .and_then(|()| std::fs::rename(&scratch, &pointer));
        if let Err(e) = written {
            // The owned home is taken back on the next try, or removed with
            // the record.
            let _ = std::fs::remove_file(&scratch);
            return Err(e).context("record the agent's home");
        }
        Ok(home)
    }

    /// Where `agent_id`'s git worktree lives. Its parent exists; the
    /// worktree itself is created by `git worktree add`.
    pub(super) fn agent_worktree(&self, agent_id: &AgentId) -> anyhow::Result<PathBuf> {
        Ok(self.home(agent_id)?.join(WORK))
    }

    /// Where `agent_id`'s worktree lives, if it has a home already.
    pub(super) fn existing_worktree(&self, agent_id: &AgentId) -> Option<PathBuf> {
        Some(self.find_home(agent_id)?.join(WORK))
    }

    /// `agent_id`'s private temp folder, created owner-only on demand
    /// beside its worktree, so [`Self::remove_agent`] removes it with the
    /// checkout.
    pub(super) fn agent_tmp(&self, agent_id: &AgentId) -> anyhow::Result<PathBuf> {
        let dir = self.home(agent_id)?.join(TMP);
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&dir)
            .context("create the agent's temp folder")?;
        Ok(dir)
    }

    /// The agents with a directory under `agents/`; names that are not safe
    /// ids are left alone.
    pub(super) fn agent_ids(&self) -> Vec<AgentId> {
        let Ok(entries) = std::fs::read_dir(self.root.join(AGENTS)) else {
            return Vec::new();
        };
        let mut ids: Vec<AgentId> = entries
            .filter_map(std::result::Result::ok)
            .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
            .filter_map(|entry| entry.file_name().into_string().ok())
            .filter(|name| valid_id(name))
            .map(AgentId::from)
            .collect();
        ids.sort_by(|a, b| a.0.cmp(&b.0));
        ids
    }

    /// The provider session `agent_id` last ran with here, if recorded.
    pub(super) fn provider_session(&self, agent_id: &AgentId) -> Option<ProviderSession> {
        if !valid_id(&agent_id.0) {
            return None;
        }
        let bytes = std::fs::read(self.record_dir(agent_id).join(PROVIDER_SESSION)).ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    /// Record `session` as the one `agent_id` runs with, in its record.
    pub(super) fn record_provider_session(
        &self,
        agent_id: &AgentId,
        session: &ProviderSession,
    ) -> anyhow::Result<()> {
        ensure!(
            valid_id(&agent_id.0),
            "agent id is not a safe path component"
        );
        let record = self.record_dir(agent_id);
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&record)
            .context("create agent directory")?;
        let scratch = record.join("provider-session.tmp");
        let written = std::fs::write(&scratch, serde_json::to_vec(session)?)
            .and_then(|()| std::fs::rename(&scratch, record.join(PROVIDER_SESSION)));
        if let Err(error) = written {
            let _ = std::fs::remove_file(&scratch);
            return Err(error).context("record the provider session");
        }
        Ok(())
    }

    /// Record `workspace_id` in `agent_id`'s record so idle cleanup can push
    /// a safety backup when online even after a runner restart.
    pub(super) fn record_agent_workspace(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
    ) -> anyhow::Result<()> {
        ensure!(
            valid_id(&agent_id.0),
            "agent id is not a safe path component"
        );
        ensure!(
            valid_id(&workspace_id.0),
            "workspace id is not a safe path component"
        );
        let record = self.record_dir(agent_id);
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&record)
            .context("create agent directory")?;
        write_atomic_private(&record.join(AGENT_WORKSPACE), workspace_id.0.as_bytes())
    }

    /// The workspace recorded for `agent_id`, if any.
    pub(super) fn agent_workspace(&self, agent_id: &AgentId) -> Option<WorkspaceId> {
        if !valid_id(&agent_id.0) {
            return None;
        }
        std::fs::read_to_string(self.record_dir(agent_id).join(AGENT_WORKSPACE))
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|id| valid_id(id))
            .map(WorkspaceId::from)
    }

    /// Record `now` as `agent_id`'s latest activity time.
    pub(super) fn touch_agent(
        &self,
        agent_id: &AgentId,
        now: std::time::SystemTime,
    ) -> anyhow::Result<()> {
        ensure!(
            valid_id(&agent_id.0),
            "agent id is not a safe path component"
        );
        let record = self.record_dir(agent_id);
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&record)
            .context("create agent directory")?;
        write_atomic_private(
            &record.join(LAST_USED),
            unix_secs(now).to_string().as_bytes(),
        )
    }

    /// Latest known activity time for `agent_id`: its explicit `last-used`
    /// file, else the newest mtime across its record and checkout files.
    pub(super) fn agent_last_used(&self, agent_id: &AgentId) -> Option<std::time::SystemTime> {
        if !valid_id(&agent_id.0) {
            return None;
        }
        let record = self.record_dir(agent_id);
        if let Some(ts) = read_last_used(&record.join(LAST_USED)) {
            return Some(ts);
        }
        let mut candidates = vec![
            record.clone(),
            record.join(PROVIDER_SESSION),
            record.join(HOME),
        ];
        if let Some(home) = self.find_home(agent_id) {
            candidates.push(home.join(WORK).join(".git"));
            candidates.push(home.join(WORK));
            candidates.push(home);
        }
        latest_mtime(&candidates)
    }

    /// Whether `agent_id` has prior persisted history on this runner
    /// (`provider-session.json` or `last-used`).
    pub(super) fn has_agent_record(&self, agent_id: &AgentId) -> bool {
        if !valid_id(&agent_id.0) {
            return false;
        }
        let record = self.record_dir(agent_id);
        record.join(PROVIDER_SESSION).exists() || record.join(LAST_USED).exists()
    }

    /// Whether `agent_id`'s checkout was purged by idle cleanup and has not
    /// been recreated yet.
    pub(super) fn has_agent_idle_purge(&self, agent_id: &AgentId) -> bool {
        valid_id(&agent_id.0) && self.record_dir(agent_id).join(IDLE_PURGED).exists()
    }

    /// Clear `agent_id`'s `idle-purged` marker after the checkout is recreated.
    pub(super) fn clear_agent_idle_purge(&self, agent_id: &AgentId) {
        if valid_id(&agent_id.0) {
            let _ = std::fs::remove_file(self.record_dir(agent_id).join(IDLE_PURGED));
        }
    }

    /// Whether `agent_id` currently holds a checkout directory on disk (as
    /// opposed to only a record or idle-purge tombstone).
    fn agent_has_checkout_locked(&self, agent_id: &AgentId) -> bool {
        let record = self.record_dir(agent_id);
        match self.find_home(agent_id) {
            Some(home) if home != record => true,
            Some(home) => home.join(WORK).exists() || home.join(TMP).exists(),
            None => false,
        }
    }

    /// Purge `agent_id`'s idle checkout directory while keeping its record
    /// (`provider-session.json`, `workspace`, `last-used`) and writing an
    /// `idle-purged` marker so the next launch notifies the agent. Returns
    /// `Ok(true)` if a checkout was actually removed, `Ok(false)` if none
    /// existed (already purged or no own checkout).
    pub(super) fn purge_idle_agent(
        &self,
        agent_id: &AgentId,
        purged_at: &str,
    ) -> anyhow::Result<bool> {
        ensure!(
            valid_id(&agent_id.0),
            "agent id is not a safe path component"
        );
        let _homes = self.lock_homes();
        if !self.agent_has_checkout_locked(agent_id) {
            return Ok(false);
        }
        let record = self.record_dir(agent_id);
        let current_work = self.current_work_best_effort();
        if let Some(home) = read_home(&record, &credential_tag(&self.root), &agent_id.0) {
            remove_dir(&home)?;
            if let Some(tag_dir) = home.parent() {
                if current_work.as_deref() != Some(tag_dir) {
                    let _ = std::fs::remove_dir(tag_dir);
                }
            }
            match std::fs::remove_file(record.join(HOME)) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(e)
                        .with_context(|| format!("remove {}", record.join(HOME).display()))
                }
            }
        }
        if let Some(work) = current_work {
            for dir in home_names(&work, agent_id) {
                if owned_by(&dir, &agent_id.0) {
                    remove_dir(&dir)?;
                }
            }
        }
        if record.join(WORK).exists() || record.join(TMP).exists() {
            remove_legacy_checkout_entries(&record, false)?;
        }
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&record)
            .context("ensure agent directory for purge marker")?;
        let marker = IdlePurgeMarker {
            purge_id: intent_core::node_link::LinkId::new_v4().to_string(),
            purged_at: purged_at.to_owned(),
        };
        write_atomic_private(&record.join(IDLE_PURGED), &serde_json::to_vec(&marker)?)?;
        Ok(true)
    }

    /// Remove `agent_id`'s home (its worktree included), then its record;
    /// a missing one is already removed.
    pub(super) fn remove_agent(&self, agent_id: &AgentId) -> anyhow::Result<()> {
        ensure!(
            valid_id(&agent_id.0),
            "agent id is not a safe path component"
        );
        let _homes = self.lock_homes();
        let record = self.record_dir(agent_id);
        let current_work = self.current_work_best_effort();
        if let Some(home) = read_home(&record, &credential_tag(&self.root), &agent_id.0) {
            remove_dir(&home)?;
            if let Some(tag_dir) = home.parent() {
                if current_work.as_deref() != Some(tag_dir) {
                    let _ = std::fs::remove_dir(tag_dir);
                }
            }
        }
        if let Some(work) = current_work {
            for dir in home_names(&work, agent_id) {
                if owned_by(&dir, &agent_id.0) {
                    remove_dir(&dir)?;
                }
            }
        }
        remove_dir(&record)
    }

    fn home_record_dir(&self, home_id: &HomeId) -> PathBuf {
        self.root.join(HOMES).join(&home_id.0)
    }

    /// `home_id`'s existing checkout directory, if it has one: the directory
    /// named by `<root>/homes/<homeId>/home`, else a legacy pre-pointer home
    /// in `<current work>/homes/<homeId>` or `<root>/homes/<homeId>`.
    fn find_workspace_home(&self, home_id: &HomeId) -> Option<PathBuf> {
        if !valid_id(&home_id.0) {
            return None;
        }
        let record = self.home_record_dir(home_id);
        if let Some(home) = read_workspace_home(&record, &credential_tag(&self.root), &home_id.0) {
            return Some(home);
        }
        let legacy_works = self.legacy_work_dirs();
        for work in &legacy_works {
            let legacy = work.join(HOMES).join(&home_id.0);
            if !record.join(HOME).exists() && owned_real_dir(&legacy) {
                return Some(legacy);
            }
        }
        let legacy_in_root = match self.current_work_best_effort() {
            None => owned_real_dir(&record),
            Some(_) => {
                owned_real_dir(&record)
                    && !record.join(HOME).exists()
                    && (record.join(WORK).exists() || record.join(TMP).exists())
            }
        };
        legacy_in_root.then_some(record)
    }

    /// `home_id`'s directory, made owner-only on first use with its
    /// workspace recorded and a pointer under `<root>/homes/<homeId>/home`
    /// so changing `remoteAgents.workDir` keeps existing homes tracked.
    /// Its checkout goes in `work` inside it.
    pub(super) fn home_dir(
        &self,
        workspace_id: &WorkspaceId,
        home_id: &HomeId,
    ) -> anyhow::Result<PathBuf> {
        ensure!(valid_id(&home_id.0), "home id is not a safe path component");
        ensure!(
            valid_id(&workspace_id.0),
            "workspace id is not a safe path component"
        );
        let _homes = self.lock_homes();
        // Retry any previously incomplete legacy-home migrations (both
        // persisted and in-memory) before deciding whether `home_id` already
        // exists on disk.
        let mut unpersisted_retention_failure: Option<PathBuf> = None;
        for base in self.all_retained_legacy_bases() {
            let outcome = migrate_legacy_homes_in_base(&self.root, &base);
            self.record_migration_outcome(&base, outcome);
            if outcome == LegacyMigration::RetentionFailed {
                unpersisted_retention_failure = Some(base);
            }
        }
        let record = self.home_record_dir(home_id);
        if let Some(existing) = self.find_workspace_home(home_id) {
            std::fs::write(existing.join(HOME_WORKSPACE), workspace_id.0.as_bytes())
                .context("record the home's workspace")?;
            if existing != record && !record.join(HOME).exists() {
                // Backfill pointer and `.home` owner marker for a legacy or
                // crash-recovered workspace home so a later `workDir` change
                // never orphans it.
                write_home_pointer(&record, &existing, &home_id.0, Some(&workspace_id.0))?;
            } else if record.join(HOME).exists() {
                let _ = std::fs::write(record.join(HOME_WORKSPACE), workspace_id.0.as_bytes());
            }
            return Ok(existing);
        }
        if let Some(base) = unpersisted_retention_failure {
            anyhow::bail!(
                "legacy workspace homes in {} could not be migrated or durably retained in {}; \
                 refusing to allocate a new home until metadata storage is writable",
                base.display(),
                self.root.display()
            );
        }
        // Verify both `<data_dir>/executor-work-bases` (when attached) and
        // `<root>/legacy-work-bases` are readable (or absent) before allocating
        // a replacement home in a new work base.
        if let Some(data_dir) = &self.known_work_bases_dir {
            read_known_work_bases(data_dir).context(
                "cannot inspect known runner work bases; refusing to allocate a replacement home",
            )?;
        }
        read_path_list_strict(&self.root.join(LEGACY_WORK_BASES)).context(
            "cannot inspect retained legacy work bases; refusing to allocate a replacement home",
        )?;
        // If any retained old work base is unreadable, we cannot prove
        // `home_id` is not already there: refuse to allocate a duplicate in a
        // new work base until the old base is readable/migrated.
        let tag = credential_tag(&self.root);
        for base in self.all_retained_legacy_bases() {
            let legacy_homes = base.join(&tag).join(HOMES);
            if let Err(error) = std::fs::read_dir(&legacy_homes) {
                if error.kind() != std::io::ErrorKind::NotFound {
                    return Err(error).with_context(|| {
                        format!(
                            "cannot inspect retained legacy workspace homes in {}; \
                             refusing to allocate a replacement home in a new workDir",
                            legacy_homes.display()
                        )
                    });
                }
            }
        }
        let work = self.current_work()?;
        let private = || {
            let mut builder = std::fs::DirBuilder::new();
            builder.recursive(true).mode(0o700);
            builder
        };
        let Some(work) = work else {
            private()
                .create(&record)
                .context("create the home's directory")?;
            let metadata =
                std::fs::symlink_metadata(&record).context("inspect the home's directory")?;
            ensure!(
                metadata.is_dir() && metadata.uid() == nix::unistd::getuid().as_raw(),
                "the home's directory must be a directory owned by the user running intentd"
            );
            std::fs::write(record.join(HOME_WORKSPACE), workspace_id.0.as_bytes())
                .context("record the home's workspace")?;
            return Ok(record);
        };
        // Validate and prepare `work` before minting `<root>/homes/<homeId>`
        // so a permission/ownership/read-only error leaves no phantom record.
        Self::ensure_private_work_dir(&work)?;
        let dir = work.join(HOMES).join(&home_id.0);
        private()
            .create(&dir)
            .context("create the home's directory")?;
        let metadata = std::fs::symlink_metadata(&dir).context("inspect the home's directory")?;
        ensure!(
            metadata.is_dir() && metadata.uid() == nix::unistd::getuid().as_raw(),
            "the home's directory must be a directory owned by the user running intentd"
        );
        std::fs::write(dir.join(HOME_WORKSPACE), workspace_id.0.as_bytes())
            .context("record the home's workspace")?;
        write_home_pointer(&record, &dir, &home_id.0, Some(&workspace_id.0))?;
        Ok(dir)
    }

    /// `home_id`'s checkout, if it has a directory here.
    pub(super) fn existing_home_worktree(&self, home_id: &HomeId) -> Option<PathBuf> {
        Some(self.find_workspace_home(home_id)?.join(WORK))
    }

    /// The homes with a directory here, with their recorded workspace (a
    /// directory without one, from a crash before it was written, has
    /// none). Includes pointer-tracked homes from any `workDir` plus legacy
    /// pre-pointer homes in the current `workDir`.
    pub(super) fn home_ids(&self) -> Vec<(HomeId, Option<WorkspaceId>)> {
        let mut by_id: BTreeMap<String, Option<WorkspaceId>> = BTreeMap::new();
        let read_ws = |dir: &Path| {
            std::fs::read_to_string(dir.join(HOME_WORKSPACE))
                .ok()
                .filter(|id| valid_id(id))
                .map(WorkspaceId::from)
        };
        let tag = credential_tag(&self.root);
        if let Ok(entries) = std::fs::read_dir(self.root.join(HOMES)) {
            for entry in entries.filter_map(std::result::Result::ok) {
                if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                    continue;
                }
                let Ok(name) = entry.file_name().into_string() else {
                    continue;
                };
                if !valid_id(&name) {
                    continue;
                }
                let rec = entry.path();
                let ws = read_ws(&rec).or_else(|| {
                    read_workspace_home(&rec, &tag, &name).and_then(|dir| read_ws(&dir))
                });
                by_id.insert(name, ws);
            }
        }
        for work in self.legacy_work_dirs() {
            if let Ok(entries) = std::fs::read_dir(work.join(HOMES)) {
                for entry in entries.filter_map(std::result::Result::ok) {
                    if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                        continue;
                    }
                    let Ok(name) = entry.file_name().into_string() else {
                        continue;
                    };
                    if !valid_id(&name) {
                        continue;
                    }
                    let ws = read_ws(&entry.path());
                    by_id
                        .entry(name)
                        .and_modify(|existing| {
                            if existing.is_none() {
                                existing.clone_from(&ws);
                            }
                        })
                        .or_insert(ws);
                }
            }
        }
        by_id
            .into_iter()
            .map(|(name, ws)| (HomeId::from(name), ws))
            .collect()
    }

    /// Record `now` as `home_id`'s latest activity time.
    pub(super) fn touch_home(
        &self,
        home_id: &HomeId,
        now: std::time::SystemTime,
    ) -> anyhow::Result<()> {
        ensure!(valid_id(&home_id.0), "home id is not a safe path component");
        let record = self.home_record_dir(home_id);
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&record)
            .context("create home record directory")?;
        write_atomic_private(
            &record.join(LAST_USED),
            unix_secs(now).to_string().as_bytes(),
        )
    }

    /// Latest known activity time for `home_id`: its explicit `last-used`
    /// file, else the newest mtime across its record and checkout files.
    pub(super) fn home_last_used(&self, home_id: &HomeId) -> Option<std::time::SystemTime> {
        if !valid_id(&home_id.0) {
            return None;
        }
        let record = self.home_record_dir(home_id);
        if let Some(ts) = read_last_used(&record.join(LAST_USED)) {
            return Some(ts);
        }
        let mut candidates = vec![record.clone(), record.join(HOME)];
        if let Some(home) = self.find_workspace_home(home_id) {
            candidates.push(home.join(WORK).join(".git"));
            candidates.push(home.join(WORK));
            candidates.push(home);
        }
        latest_mtime(&candidates)
    }

    /// Read `home_id`'s `idle-purged` marker, if present.
    pub(super) fn read_home_idle_purge(&self, home_id: &HomeId) -> Option<IdlePurgeMarker> {
        if !valid_id(&home_id.0) {
            return None;
        }
        let bytes = std::fs::read(self.home_record_dir(home_id).join(IDLE_PURGED)).ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    /// Clear `home_id`'s `idle-purged` marker once recreated.
    pub(super) fn clear_home_idle_purge(&self, home_id: &HomeId) {
        if valid_id(&home_id.0) {
            let _ = std::fs::remove_file(self.home_record_dir(home_id).join(IDLE_PURGED));
        }
    }

    /// Record that `home_id` was recreated after an idle purge, so resuming
    /// agents sharing that home receive a one-time notice.
    pub(super) fn record_home_recreated_from_purge(
        &self,
        home_id: &HomeId,
        info: &HomePurgeRecreated,
    ) -> anyhow::Result<()> {
        ensure!(valid_id(&home_id.0), "home id is not a safe path component");
        let record = self.home_record_dir(home_id);
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&record)
            .context("create home record directory")?;
        write_atomic_private(
            &record.join(HOME_RECREATED_PURGE),
            &serde_json::to_vec(info)?,
        )
    }

    /// Return the latest purge-recreation event recorded for `home_id`.
    pub(super) fn home_recreated_from_purge(&self, home_id: &HomeId) -> Option<HomePurgeRecreated> {
        if !valid_id(&home_id.0) {
            return None;
        }
        let bytes = std::fs::read(self.home_record_dir(home_id).join(HOME_RECREATED_PURGE)).ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    /// The last home `purge_id` that `agent_id` was notified about.
    pub(super) fn agent_seen_home_purge(&self, agent_id: &AgentId) -> Option<String> {
        if !valid_id(&agent_id.0) {
            return None;
        }
        std::fs::read_to_string(self.record_dir(agent_id).join(SEEN_HOME_PURGE))
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
    }

    /// Record that `agent_id` has been notified about home `purge_id`.
    pub(super) fn mark_agent_seen_home_purge(
        &self,
        agent_id: &AgentId,
        purge_id: &str,
    ) -> anyhow::Result<()> {
        ensure!(
            valid_id(&agent_id.0),
            "agent id is not a safe path component"
        );
        let record = self.record_dir(agent_id);
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&record)
            .context("create agent directory")?;
        write_atomic_private(&record.join(SEEN_HOME_PURGE), purge_id.as_bytes())
    }

    /// Whether `home_id` currently holds a checkout directory on disk (as
    /// opposed to only a record or idle-purge tombstone).
    fn home_has_checkout_locked(&self, home_id: &HomeId) -> bool {
        let record = self.home_record_dir(home_id);
        match self.find_workspace_home(home_id) {
            Some(home) if home != record => true,
            Some(home) => home.join(WORK).exists() || home.join(TMP).exists(),
            None => false,
        }
    }

    /// Purge `home_id`'s idle checkout directory while keeping its record
    /// (`workspace`, `last-used`) and writing an `idle-purged` marker so a
    /// future `home_open` recreates it and notifies resuming agents. Returns
    /// `Ok(true)` if a checkout was removed, `Ok(false)` if none existed.
    pub(super) fn purge_idle_home(
        &self,
        home_id: &HomeId,
        purged_at: &str,
    ) -> anyhow::Result<bool> {
        ensure!(valid_id(&home_id.0), "home id is not a safe path component");
        let _homes = self.lock_homes();
        if !self.home_has_checkout_locked(home_id) {
            return Ok(false);
        }
        let record = self.home_record_dir(home_id);
        let current_work = self.current_work_best_effort();
        // Preserve `workspace` in `<record>/workspace` before deleting any
        // legacy checkout dir that held the only copy.
        let preserved_ws = std::fs::read_to_string(record.join(HOME_WORKSPACE))
            .ok()
            .filter(|id| valid_id(id.trim()))
            .or_else(|| {
                self.find_workspace_home(home_id).and_then(|dir| {
                    std::fs::read_to_string(dir.join(HOME_WORKSPACE))
                        .ok()
                        .filter(|id| valid_id(id.trim()))
                })
            });
        if let Some(pointed) = read_workspace_home(&record, &credential_tag(&self.root), &home_id.0)
        {
            remove_dir(&pointed)?;
            if let Some(homes_dir) = pointed.parent() {
                if let Some(tag_dir) = homes_dir.parent() {
                    if current_work.as_deref() != Some(tag_dir) {
                        let _ = std::fs::remove_dir(homes_dir);
                        let _ = std::fs::remove_dir(tag_dir);
                    }
                }
            }
            match std::fs::remove_file(record.join(HOME)) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(e)
                        .with_context(|| format!("remove {}", record.join(HOME).display()))
                }
            }
        }
        for work in self.legacy_work_dirs() {
            let legacy = work.join(HOMES).join(&home_id.0);
            if std::fs::symlink_metadata(&legacy).is_ok() {
                remove_dir(&legacy)?;
                if current_work.as_deref() != Some(work.as_path()) {
                    if let Some(homes_dir) = legacy.parent() {
                        let _ = std::fs::remove_dir(homes_dir);
                        if let Some(tag_dir) = homes_dir.parent() {
                            let _ = std::fs::remove_dir(tag_dir);
                        }
                    }
                }
            }
        }
        if record.join(WORK).exists() || record.join(TMP).exists() {
            remove_legacy_checkout_entries(&record, true)?;
        }
        let _ = std::fs::remove_file(record.join(HOME_RECREATED_PURGE));
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&record)
            .context("ensure home record directory for purge marker")?;
        if let Some(ws) = preserved_ws {
            write_atomic_private(&record.join(HOME_WORKSPACE), ws.trim().as_bytes())?;
        }
        let marker = IdlePurgeMarker {
            purge_id: intent_core::node_link::LinkId::new_v4().to_string(),
            purged_at: purged_at.to_owned(),
        };
        write_atomic_private(&record.join(IDLE_PURGED), &serde_json::to_vec(&marker)?)?;
        Ok(true)
    }

    /// Remove `home_id`'s directory (at its pointer path or legacy path), its
    /// checkout included, then its record; a missing one is already removed.
    pub(super) fn remove_home(&self, home_id: &HomeId) -> anyhow::Result<()> {
        ensure!(valid_id(&home_id.0), "home id is not a safe path component");
        let _homes = self.lock_homes();
        let record = self.home_record_dir(home_id);
        let current_work = self.current_work_best_effort();
        if let Some(pointed) = read_workspace_home(&record, &credential_tag(&self.root), &home_id.0)
        {
            remove_dir(&pointed)?;
            if let Some(homes_dir) = pointed.parent() {
                if let Some(tag_dir) = homes_dir.parent() {
                    if current_work.as_deref() != Some(tag_dir) {
                        let _ = std::fs::remove_dir(homes_dir);
                        let _ = std::fs::remove_dir(tag_dir);
                    }
                }
            }
        }
        for work in self.legacy_work_dirs() {
            let legacy = work.join(HOMES).join(&home_id.0);
            if std::fs::symlink_metadata(&legacy).is_ok() {
                remove_dir(&legacy)?;
                if current_work.as_deref() != Some(work.as_path()) {
                    if let Some(homes_dir) = legacy.parent() {
                        let _ = std::fs::remove_dir(homes_dir);
                        if let Some(tag_dir) = homes_dir.parent() {
                            let _ = std::fs::remove_dir(tag_dir);
                        }
                    }
                }
            }
        }
        for base in self.all_retained_legacy_bases() {
            let outcome = migrate_legacy_homes_in_base(&self.root, &base);
            self.record_migration_outcome(&base, outcome);
        }
        remove_dir(&record)
    }

    /// The machine-local stand-in for head's main checkout of the
    /// repository `repo_key`, created empty: a setup script's
    /// `MAIN_CHECKOUT`, where the machine's owner can put untracked files.
    pub(super) fn main_checkout(&self, repo_key: &str) -> anyhow::Result<PathBuf> {
        ensure!(valid_id(repo_key), "repo key is not a safe path component");
        let dir = self.root.join(REPOS).join(repo_key).join("main");
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&dir)
            .context("create the main checkout directory")?;
        Ok(dir)
    }

    /// Where folders another agent pulls from this machine are packed
    /// (`ws.file.pull`, nodeProtocol 16), outside every checkout. Emptied
    /// here: a packed folder never outlives its daemon.
    pub(super) fn pull_staging_dir(&self) -> PathBuf {
        let dir = self.root.join(PULLS);
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// The per-repository bare caches holding agent worktrees.
    pub(super) fn cache_dir(&self) -> PathBuf {
        self.root.join(CACHE)
    }

    /// Where the `git-remote-intent` helper link is installed.
    pub(super) fn helper_dir(&self) -> PathBuf {
        self.root.join(BIN)
    }

    /// The local socket the helper reaches head's git sessions through.
    pub(super) fn git_socket(&self) -> PathBuf {
        self.git_socket.clone()
    }

    /// `agent_id`'s test working directory, if [`Self::agent_dir`] made it.
    #[cfg(test)]
    pub(super) fn existing_agent_dir(&self, agent_id: &AgentId) -> Option<PathBuf> {
        self.existing_worktree(agent_id).filter(|dir| dir.is_dir())
    }

    /// A fresh working directory for `agent_id`, created on demand.
    #[cfg(test)]
    pub(super) fn agent_dir(&self, agent_id: &AgentId) -> anyhow::Result<PathBuf> {
        let dir = self.agent_worktree(agent_id)?;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&dir)
            .or_else(|e| {
                if e.kind() == std::io::ErrorKind::AlreadyExists {
                    Ok(())
                } else {
                    Err(e)
                }
            })
            .context("create agent directory")?;
        Ok(dir)
    }
}

impl Drop for Storage {
    /// The socket may sit in a shared runtime directory: remove it with
    /// its backend, while the root's lock still keeps other daemons out.
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.git_socket);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt as _;

    #[test]
    fn executor_storage_creates_a_private_locked_root() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("node");
        let storage = Storage::open(&root, None).unwrap();
        let mode = std::fs::metadata(&root).unwrap().permissions().mode();
        assert_eq!(mode & 0o077, 0, "{mode:o}");
        let error = Storage::open(&root, None).unwrap_err().to_string();
        assert!(error.contains("already using"), "{error}");
        drop(storage);
        Storage::open(&root, None).unwrap();
    }

    #[test]
    fn executor_storage_refuses_shared_symlinked_or_relative_roots() {
        let parent = tempfile::tempdir().unwrap();
        let open = parent.path().join("open");
        std::fs::create_dir(&open).unwrap();
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o755)).unwrap();
        let error = Storage::open(&open, None).unwrap_err().to_string();
        assert!(error.contains("chmod 700"), "{error}");

        let real = parent.path().join("real");
        std::fs::create_dir(&real).unwrap();
        std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o700)).unwrap();
        let alias = parent.path().join("alias");
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        assert!(Storage::open(&alias, None).is_err());

        assert!(Storage::open(Path::new("relative/root"), None).is_err());
    }

    #[test]
    fn the_git_socket_sits_beside_the_root_when_the_path_fits() {
        let runtime = tempfile::tempdir().unwrap();
        let executor = Path::new("/data/executor");
        let socket = git_socket_path(executor, "0123456789abcdef", runtime.path()).unwrap();
        assert_eq!(socket, executor.join("0123456789ab.sock"));
        assert_eq!(
            std::fs::read_dir(runtime.path()).unwrap().count(),
            0,
            "no private directory is needed"
        );
    }

    #[test]
    fn a_long_data_dir_moves_the_git_socket_to_a_short_private_path() {
        let runtime = tempfile::tempdir().unwrap();
        let mut executor = PathBuf::from("/data");
        while executor.as_os_str().len() < 200 {
            executor.push("a-long-segment");
        }
        let socket = git_socket_path(&executor, "0123456789abcdef", runtime.path()).unwrap();
        assert!(
            socket.as_os_str().len() <= MAX_SOCKET_PATH,
            "{}",
            socket.display()
        );
        let dir = socket.parent().unwrap();
        assert!(dir.starts_with(runtime.path()), "{}", socket.display());
        let mode = std::fs::metadata(dir).unwrap().permissions().mode();
        assert_eq!(mode & 0o077, 0, "{mode:o}");
        // Stable for one data dir and credential; distinct across either.
        assert_eq!(
            git_socket_path(&executor, "0123456789abcdef", runtime.path()).unwrap(),
            socket
        );
        assert_ne!(
            git_socket_path(&executor, "0123456789abcdeX", runtime.path()).unwrap(),
            socket
        );
        assert_ne!(
            git_socket_path(&executor.join("other"), "0123456789abcdef", runtime.path()).unwrap(),
            socket
        );
    }

    #[test]
    fn a_shared_runtime_socket_dir_is_refused() {
        let runtime = tempfile::tempdir().unwrap();
        let mut executor = PathBuf::from("/data");
        while executor.as_os_str().len() < 200 {
            executor.push("a-long-segment");
        }
        let socket = git_socket_path(&executor, "0123456789abcdef", runtime.path()).unwrap();
        let dir = socket.parent().unwrap();
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        let error = git_socket_path(&executor, "0123456789abcdef", runtime.path())
            .unwrap_err()
            .to_string();
        assert!(error.contains("chmod 700"), "{error}");

        let elsewhere = tempfile::tempdir().unwrap();
        std::fs::remove_dir(dir).unwrap();
        std::os::unix::fs::symlink(elsewhere.path(), dir).unwrap();
        assert!(git_socket_path(&executor, "0123456789abcdef", runtime.path()).is_err());
    }

    #[test]
    fn the_work_dir_is_short_and_has_no_spaces_on_macos_style_homes() {
        let credential = "0f6c1b52-9a3e-4d7a-b7f0-3c2e8d1a9b64";
        let home = Path::new("/Users/username");
        let base = work_base(None, Some(home)).unwrap();
        assert_eq!(base, Path::new("/Users/username/.intentd/w"));
        assert_eq!(
            work_base(Some("/opt/w".as_ref()), Some(home)),
            Some(PathBuf::from("/opt/w"))
        );
        assert!(work_base(Some("relative".as_ref()), None).is_none());
        assert!(work_base(None, None).is_none());
        let work = work_dir(&base, credential);
        assert_eq!(work, base.join(hex_digest(credential.as_bytes(), 4)));

        let parent = tempfile::tempdir().unwrap();
        let storage = Storage::open(&parent.path().join("Application Support/node"), None)
            .unwrap()
            .with_work_base(Some(&parent.path().join("w")));
        let agent = AgentId::from("agent-081a6de9-213a-4f30-9fb7-6df75e5be8e3");
        let worktree = storage.agent_worktree(&agent).unwrap();
        let name = worktree.strip_prefix(parent.path().join("w")).unwrap();
        assert!(
            name.starts_with(hex_digest(b"node", 4)),
            "{}",
            name.display()
        );
        let on_mac = Path::new("/Users/username/.intentd/w").join(name);
        assert!(on_mac.as_os_str().len() <= 60, "{}", on_mac.display());
        assert!(!worktree.to_string_lossy().contains(' '));
        assert!(worktree.parent().unwrap().is_dir());
        assert_eq!(storage.agent_worktree(&agent).unwrap(), worktree, "stable");
        let tmp = storage.agent_tmp(&agent).unwrap();
        assert_eq!(tmp.parent(), worktree.parent());
        let mode = std::fs::metadata(worktree.parent().unwrap())
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o077, 0, "{mode:o}");
        assert_eq!(storage.agent_ids(), vec![agent]);
    }

    #[track_caller]
    fn private_dirs(path: &Path) {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)
            .unwrap();
    }

    #[track_caller]
    fn short_storage(parent: &Path) -> (Storage, PathBuf) {
        let base = parent.join("w");
        let storage = Storage::open(&parent.join("node"), None)
            .unwrap()
            .with_work_base(Some(&base));
        (storage, work_dir(&base, "node"))
    }

    #[track_caller]
    fn write_record(parent: &Path, agent: &str, home: &Path) {
        let record = parent.join("node").join(AGENTS).join(agent);
        private_dirs(&record);
        std::fs::write(
            record.join(HOME),
            std::os::unix::ffi::OsStrExt::as_bytes(home.as_os_str()),
        )
        .unwrap();
    }

    #[test]
    fn a_record_naming_a_folder_outside_the_work_dir_never_removes_it() {
        let parent = tempfile::tempdir().unwrap();
        let (storage, work) = short_storage(parent.path());
        let victim = parent.path().join("victim");
        private_dirs(&victim);
        std::fs::write(victim.join("keep"), "x").unwrap();
        let sneaky = work.join("..").join("..").join("victim");
        for (agent, home) in [("a1", victim.clone()), ("a2", sneaky)] {
            write_record(parent.path(), agent, &home);
            let agent = AgentId::from(agent);
            assert_ne!(storage.existing_worktree(&agent), Some(home.join(WORK)));
            assert!(storage.agent_worktree(&agent).unwrap().starts_with(&work));
            storage.remove_agent(&agent).unwrap();
        }
        write_record(parent.path(), "a3", &victim);
        drop(storage);
        remove_agent_homes(&parent.path().join("node"), Some(&parent.path().join("w")));
        assert!(victim.join("keep").is_file());
    }

    #[test]
    fn a_home_reserved_before_its_record_was_written_is_reused_then_removed() {
        let parent = tempfile::tempdir().unwrap();
        let (storage, work) = short_storage(parent.path());
        let agent = AgentId::from("a1");
        let reserved = work.join(hex_digest(b"a1", 6));
        private_dirs(&reserved);
        std::fs::write(reserved.join(OWNER), "a1").unwrap();
        private_dirs(&parent.path().join("node").join(AGENTS).join("a1"));
        assert_eq!(storage.existing_worktree(&agent), None);
        assert_eq!(storage.agent_worktree(&agent).unwrap(), reserved.join(WORK));

        std::fs::remove_file(
            parent
                .path()
                .join("node")
                .join(AGENTS)
                .join("a1")
                .join(HOME),
        )
        .unwrap();
        assert_eq!(storage.agent_ids(), vec![agent.clone()]);
        storage.remove_agent(&agent).unwrap();
        assert!(!reserved.exists(), "the sweep finds a home its record lost");
    }

    #[test]
    fn a_record_whose_home_is_gone_gets_a_fresh_private_home() {
        let parent = tempfile::tempdir().unwrap();
        let (storage, _) = short_storage(parent.path());
        let agent = AgentId::from("a1");
        let worktree = storage.agent_worktree(&agent).unwrap();
        let home = worktree.parent().unwrap().to_owned();
        std::fs::remove_dir_all(&home).unwrap();
        assert_eq!(storage.existing_worktree(&agent), None);
        let again = storage.agent_worktree(&agent).unwrap();
        let home = again.parent().unwrap();
        assert!(home.is_dir());
        let mode = std::fs::metadata(home).unwrap().permissions().mode();
        assert_eq!(mode & 0o077, 0, "{mode:o}");
        assert_eq!(storage.existing_worktree(&agent), Some(again));
    }

    #[test]
    fn concurrent_lookups_give_one_agent_one_home() {
        let parent = tempfile::tempdir().unwrap();
        let (storage, work) = short_storage(parent.path());
        let agent = AgentId::from("a1");
        let homes: Vec<PathBuf> = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| storage.agent_worktree(&agent).unwrap()))
                .collect();
            workers.into_iter().map(|w| w.join().unwrap()).collect()
        });
        assert!(homes.iter().all(|home| home == &homes[0]), "{homes:?}");
        assert_eq!(std::fs::read_dir(&work).unwrap().count(), 1);
    }

    #[test]
    fn a_purge_that_cannot_remove_a_home_reports_it() {
        let parent = tempfile::tempdir().unwrap();
        let (storage, work) = short_storage(parent.path());
        let worktree = storage.agent_worktree(&AgentId::from("a1")).unwrap();
        private_dirs(&worktree);
        drop(storage);
        let mut locked = std::fs::metadata(&work).unwrap().permissions();
        locked.set_mode(0o500);
        std::fs::set_permissions(&work, locked).unwrap();
        let removed =
            remove_agent_homes(&parent.path().join("node"), Some(&parent.path().join("w")));
        let mut open = std::fs::metadata(&work).unwrap().permissions();
        open.set_mode(0o700);
        std::fs::set_permissions(&work, open).unwrap();
        assert!(!removed);
        assert!(
            worktree.parent().unwrap().is_dir(),
            "the home stays for a retry"
        );
    }

    #[test]
    fn a_taken_short_name_falls_back_to_the_full_agent_id() {
        let parent = tempfile::tempdir().unwrap();
        let base = parent.path().join("w");
        let work = work_dir(&base, "node");
        let storage = Storage::open(&parent.path().join("node"), None)
            .unwrap()
            .with_work_base(Some(&base));
        let agent = AgentId::from("agent-1");
        let taken = work.join(hex_digest(b"agent-1", 6));
        private_dirs(&taken);
        std::fs::write(taken.join(OWNER), "agent-2").unwrap();
        let worktree = storage.agent_worktree(&agent).unwrap();
        assert_eq!(worktree, work.join("agent-1").join(WORK));
        storage.remove_agent(&agent).unwrap();
        assert!(taken.join(OWNER).is_file(), "another agent's home stays");
    }

    #[test]
    fn a_legacy_checkout_in_the_data_dir_is_still_used() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("node");
        let legacy = root.join(AGENTS).join("a1").join(WORK);
        private_dirs(&legacy.join(".git"));
        let storage = Storage::open(&root, None)
            .unwrap()
            .with_work_base(Some(&parent.path().join("w")));
        let agent = AgentId::from("a1");
        assert_eq!(storage.existing_worktree(&agent), Some(legacy.clone()));
        assert_eq!(storage.agent_worktree(&agent).unwrap(), legacy);
        assert_eq!(
            storage.agent_tmp(&agent).unwrap(),
            root.join(AGENTS).join("a1").join(TMP)
        );
        assert!(!parent.path().join("w").exists(), "no short home is made");
        storage.remove_agent(&agent).unwrap();
        assert!(!root.join(AGENTS).join("a1").exists());
    }

    #[test]
    fn removing_an_agent_cleans_its_short_home_and_its_record() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("node");
        let storage = Storage::open(&root, None)
            .unwrap()
            .with_work_base(Some(&parent.path().join("w")));
        let agent = AgentId::from("a1");
        assert_eq!(storage.existing_worktree(&agent), None);
        let worktree = storage.agent_worktree(&agent).unwrap();
        std::fs::create_dir_all(worktree.join(".git")).unwrap();
        assert_eq!(storage.existing_worktree(&agent), Some(worktree.clone()));
        storage.remove_agent(&agent).unwrap();
        assert!(!worktree.parent().unwrap().exists());
        assert!(!root.join(AGENTS).join("a1").exists());
        assert!(storage.agent_ids().is_empty());
        storage.remove_agent(&agent).unwrap();
    }

    #[test]
    fn purging_a_root_removes_the_short_homes_it_records() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("node");
        let storage = Storage::open(&root, None)
            .unwrap()
            .with_work_base(Some(&parent.path().join("w")));
        let home = storage.agent_tmp(&AgentId::from("a1")).unwrap();
        let home = home.parent().unwrap().to_owned();
        drop(storage);
        assert!(remove_agent_homes(&root, Some(&parent.path().join("w"))));
        assert!(!home.exists());
        assert!(
            !home.parent().unwrap().exists(),
            "the credential's work dir goes too"
        );
        assert!(
            root.join(AGENTS).join("a1").exists(),
            "the root is the caller's"
        );
    }

    #[test]
    fn executor_agent_dirs_refuse_unsafe_ids() {
        let parent = tempfile::tempdir().unwrap();
        let storage = Storage::open(&parent.path().join("node"), None).unwrap();
        let dir = storage.agent_dir(&AgentId::from("agent-1")).unwrap();
        assert!(dir.is_dir());
        assert!(dir.starts_with(parent.path().join("node").join(AGENTS)));
        for bad in ["..", "a/b", ""] {
            assert!(storage.agent_dir(&AgentId::from(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn live_work_base_switch_preserves_existing_agents_and_homes_and_purges_both() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("node");
        let work_a = parent.path().join("work-a");
        let work_b = parent.path().join("work-b");
        let active = Arc::new(std::sync::Mutex::new(Some(work_a.clone())));
        let resolver: WorkBaseResolver = {
            let active = active.clone();
            Arc::new(move || Ok(active.lock().unwrap().clone()))
        };
        let storage = Storage::open(&root, None)
            .unwrap()
            .with_work_base_resolver(resolver);

        let a1 = AgentId::from("agent-1");
        let a2 = AgentId::from("agent-2");
        let ws1 = WorkspaceId::from("ws-1");
        let ws2 = WorkspaceId::from("ws-2");
        let h1 = HomeId::from("home-1");
        let h2 = HomeId::from("home-2");
        let h3 = HomeId::from("home-3");

        let a1_wt = storage.agent_worktree(&a1).unwrap();
        assert!(a1_wt.starts_with(&work_a));
        let h1_dir = storage.home_dir(&ws1, &h1).unwrap();
        assert!(h1_dir.starts_with(&work_a));
        private_dirs(&h1_dir.join(WORK));

        // Switch work_base live to work_b.
        *active.lock().unwrap() = Some(work_b.clone());

        // Existing agent and workspace home remain tracked in work_a.
        assert_eq!(storage.existing_worktree(&a1), Some(a1_wt.clone()));
        assert_eq!(storage.existing_home_worktree(&h1), Some(h1_dir.join(WORK)));
        assert_eq!(storage.home_dir(&ws1, &h1).unwrap(), h1_dir);
        assert_eq!(storage.home_ids(), vec![(h1.clone(), Some(ws1.clone()))]);

        // New agent and workspace home allocate under work_b.
        let a2_wt = storage.agent_worktree(&a2).unwrap();
        assert!(a2_wt.starts_with(&work_b));
        let h2_dir = storage.home_dir(&ws2, &h2).unwrap();
        assert!(h2_dir.starts_with(&work_b));
        assert_eq!(
            storage.home_ids(),
            vec![
                (h1.clone(), Some(ws1.clone())),
                (h2.clone(), Some(ws2.clone())),
            ]
        );

        // Removing h1 cleans its checkout in work_a and its record, leaving work_b intact.
        storage.remove_home(&h1).unwrap();
        assert!(!h1_dir.exists());
        assert!(!root.join(HOMES).join("home-1").exists());
        assert!(h2_dir.is_dir());

        // Allocate h3 in work_a, switch back to work_b, then revoke/purge.
        *active.lock().unwrap() = Some(work_a.clone());
        let h3_dir = storage.home_dir(&ws1, &h3).unwrap();
        assert!(h3_dir.starts_with(&work_a));
        *active.lock().unwrap() = Some(work_b.clone());
        drop(storage);

        assert!(remove_agent_homes(&root, Some(&work_b)));
        assert!(!a1_wt.parent().unwrap().exists(), "old agent dir removed");
        assert!(!h3_dir.exists(), "old workspace home removed");
        assert!(!a2_wt.parent().unwrap().exists(), "new agent dir removed");
        assert!(!h2_dir.exists(), "new workspace home removed");
    }

    #[test]
    fn legacy_workspace_home_is_migrated_and_survives_work_base_switch() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("node");
        let work_a = parent.path().join("w-a");
        let work_b = parent.path().join("w-b");
        let legacy_home = work_dir(&work_a, "node").join(HOMES).join("h-legacy");
        private_dirs(&legacy_home.join(WORK));
        std::fs::write(legacy_home.join(HOME_WORKSPACE), "ws-old").unwrap();

        let active = Arc::new(std::sync::Mutex::new(Some(work_a.clone())));
        let resolver: WorkBaseResolver = {
            let active = active.clone();
            Arc::new(move || Ok(active.lock().unwrap().clone()))
        };
        let storage = Storage::open(&root, None)
            .unwrap()
            .with_work_base_resolver(resolver);
        let hid = HomeId::from("h-legacy");
        let wid = WorkspaceId::from("ws-old");

        // Switch work_base live BEFORE touching h-legacy: startup/open migration
        // already persisted its pointer + `.home` marker so it is never stranded.
        *active.lock().unwrap() = Some(work_b.clone());

        assert_eq!(
            storage.existing_home_worktree(&hid),
            Some(legacy_home.join(WORK))
        );
        assert_eq!(storage.home_ids(), vec![(hid.clone(), Some(wid.clone()))]);
        assert_eq!(storage.home_dir(&wid, &hid).unwrap(), legacy_home);
        assert!(legacy_home.join(HOME_OWNER).is_file());
        assert!(root.join(HOMES).join("h-legacy").join(HOME).is_file());

        storage.remove_home(&hid).unwrap();
        assert!(!legacy_home.exists());
        assert!(storage.home_ids().is_empty());
    }

    #[test]
    fn tampered_workspace_home_pointers_and_symlinks_are_refused() {
        let parent = tempfile::tempdir().unwrap();
        let (storage, work) = short_storage(parent.path());
        let victim = parent.path().join("victim");
        private_dirs(&victim);
        std::fs::write(victim.join("keep"), "x").unwrap();

        let sneaky = work.join(HOMES).join("..").join("..").join("victim");
        for (hid, target) in [("h1", victim.clone()), ("h2", sneaky)] {
            let rec = parent.path().join("node").join(HOMES).join(hid);
            private_dirs(&rec);
            std::fs::write(
                rec.join(HOME),
                std::os::unix::ffi::OsStrExt::as_bytes(target.as_os_str()),
            )
            .unwrap();
            let id = HomeId::from(hid);
            assert_eq!(storage.existing_home_worktree(&id), None);
            storage.remove_home(&id).unwrap();
            assert!(victim.join("keep").is_file());
        }

        // A symlink placed at the legacy home path is never followed.
        let sym_home = work.join(HOMES).join("h-sym");
        private_dirs(sym_home.parent().unwrap());
        std::os::unix::fs::symlink(&victim, &sym_home).unwrap();
        assert_eq!(storage.existing_home_worktree(&HomeId::from("h-sym")), None);
        assert!(victim.join("keep").is_file());

        // Revocation purge also ignores tampered pointers outside `<tag>/homes/<id>`.
        let rec3 = parent.path().join("node").join(HOMES).join("h3");
        private_dirs(&rec3);
        std::fs::write(
            rec3.join(HOME),
            std::os::unix::ffi::OsStrExt::as_bytes(victim.as_os_str()),
        )
        .unwrap();
        drop(storage);
        remove_agent_homes(&parent.path().join("node"), Some(&parent.path().join("w")));
        assert!(victim.join("keep").is_file());
    }

    #[test]
    fn bad_permissions_work_dir_leaves_no_phantom_home_record() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("node");
        let base = parent.path().join("w");
        let tag_dir = work_dir(&base, "node");
        std::fs::create_dir_all(&tag_dir).unwrap();
        let mut open = std::fs::metadata(&tag_dir).unwrap().permissions();
        open.set_mode(0o755);
        std::fs::set_permissions(&tag_dir, open).unwrap();

        let storage = Storage::open(&root, None)
            .unwrap()
            .with_work_base(Some(&base));
        let err = storage
            .home_dir(&WorkspaceId::from("ws1"), &HomeId::from("h-bad"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("chmod 700"), "{err}");
        assert!(
            !root.join(HOMES).join("h-bad").exists(),
            "no phantom home record left after failed work dir check"
        );
        assert!(storage.home_ids().is_empty());
    }

    #[test]
    fn resolved_work_dir_forms_round_trip_through_pointer_readers() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("node");
        let raw_with_dots = format!("{}/./sub/", parent.path().display());
        let resolved = intent_core::settings_file::resolve_remote_agents_work_dir(
            Some(&raw_with_dots),
            None,
            Some(parent.path()),
        )
        .unwrap();
        let storage = Storage::open(&root, None)
            .unwrap()
            .with_work_base(resolved.as_deref());
        let a1 = AgentId::from("agent-dot");
        let h1 = HomeId::from("home-dot");
        let wt = storage.agent_worktree(&a1).unwrap();
        let hd = storage.home_dir(&WorkspaceId::from("ws1"), &h1).unwrap();
        assert_eq!(storage.existing_worktree(&a1), Some(wt));
        assert_eq!(storage.existing_home_worktree(&h1), Some(hd.join(WORK)));

        // Derived `<workspace.worktreesLocation>/w` (including spaces) also
        // round-trips through pointer readers.
        let wt_loc = parent.path().join("ext drive").join("worktrees");
        let resolved_default = intent_core::settings_file::resolve_remote_agents_work_dir(
            None,
            Some(&wt_loc.to_string_lossy()),
            Some(parent.path()),
        )
        .unwrap();
        assert_eq!(resolved_default, Some(wt_loc.join("w")));
        let root2 = parent.path().join("node2");
        let storage2 = Storage::open(&root2, None)
            .unwrap()
            .with_work_base(resolved_default.as_deref());
        let a2 = AgentId::from("agent-wt-default");
        let h2 = HomeId::from("home-wt-default");
        let wt2 = storage2.agent_worktree(&a2).unwrap();
        let hd2 = storage2.home_dir(&WorkspaceId::from("ws2"), &h2).unwrap();
        assert!(wt2.starts_with(wt_loc.join("w")));
        assert!(hd2.starts_with(wt_loc.join("w")));
        assert_eq!(storage2.existing_worktree(&a2), Some(wt2));
        assert_eq!(storage2.existing_home_worktree(&h2), Some(hd2.join(WORK)));
    }

    #[test]
    fn failed_legacy_migration_retains_old_base_across_work_dir_switch_and_purge() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("node");
        let work_a = parent.path().join("w-a");
        let work_b = parent.path().join("w-b");
        let legacy_home = work_dir(&work_a, "node").join(HOMES).join("h-ro");
        private_dirs(&legacy_home.join(WORK));
        std::fs::write(legacy_home.join(HOME_WORKSPACE), "ws-ro").unwrap();

        // Make legacy_home read-only so writing `.home` fails during open migration.
        let mut ro = std::fs::metadata(&legacy_home).unwrap().permissions();
        ro.set_mode(0o500);
        std::fs::set_permissions(&legacy_home, ro).unwrap();

        let active = Arc::new(std::sync::Mutex::new(Some(work_a.clone())));
        let resolver: WorkBaseResolver = {
            let active = active.clone();
            Arc::new(move || Ok(active.lock().unwrap().clone()))
        };
        let storage = Storage::open(&root, None)
            .unwrap()
            .with_work_base_resolver(resolver);

        // Migration failed -> work_a is persisted in `legacy-work-bases`.
        assert!(root.join(LEGACY_WORK_BASES).is_file());
        assert!(!legacy_home.join(HOME_OWNER).exists());

        // Switch work_base live to work_b while h-ro is still unmigrated.
        *active.lock().unwrap() = Some(work_b.clone());

        let hid = HomeId::from("h-ro");
        let wid = WorkspaceId::from("ws-ro");
        assert_eq!(
            storage.existing_home_worktree(&hid),
            Some(legacy_home.join(WORK)),
            "retained old base keeps unmigrated legacy home discoverable"
        );
        assert_eq!(storage.home_ids(), vec![(hid.clone(), Some(wid.clone()))]);
        assert!(
            storage.home_dir(&wid, &hid).is_err(),
            "read-only legacy home fails rather than allocating a replacement in work_b"
        );
        assert!(
            !work_dir(&work_b, "node").join(HOMES).join("h-ro").exists(),
            "no duplicate home allocated in work_b"
        );

        // Make legacy_home writable again: home_dir backfills its pointer and
        // clears `legacy-work-bases`, and removal/revocation cleans work_a too.
        let mut rw = std::fs::metadata(&legacy_home).unwrap().permissions();
        rw.set_mode(0o700);
        std::fs::set_permissions(&legacy_home, rw).unwrap();

        assert_eq!(storage.home_dir(&wid, &hid).unwrap(), legacy_home);
        assert!(legacy_home.join(HOME_OWNER).is_file());
        assert!(!root.join(LEGACY_WORK_BASES).exists());

        // Also verify unreadable legacy `homes/` refuses allocating a replacement
        // in work_b and keeps the old base for revocation retry.
        let legacy_homes_dir = work_dir(&work_a, "node").join(HOMES);
        let h2_dir = legacy_homes_dir.join("h-unreadable");
        private_dirs(&h2_dir.join(WORK));
        let mut no_access = std::fs::metadata(&legacy_homes_dir).unwrap().permissions();
        no_access.set_mode(0o000);
        std::fs::set_permissions(&legacy_homes_dir, no_access).unwrap();

        assert!(migrate_legacy_homes_in_base(&root, &work_a) == LegacyMigration::Retained);
        assert!(root.join(LEGACY_WORK_BASES).is_file());
        assert!(
            storage
                .home_dir(&WorkspaceId::from("ws-2"), &HomeId::from("h-unreadable"))
                .is_err(),
            "unreadable retained legacy base must refuse allocating a replacement in work_b"
        );
        drop(storage);

        assert!(
            !remove_agent_homes(&root, Some(&work_b)),
            "revocation purge must report failure when retained old base cannot be removed"
        );
        let mut restored = std::fs::metadata(&legacy_homes_dir).unwrap().permissions();
        restored.set_mode(0o700);
        std::fs::set_permissions(&legacy_homes_dir, restored).unwrap();
        assert!(remove_agent_homes(&root, Some(&work_b)));
        assert!(!work_dir(&work_a, "node").exists());
    }

    #[test]
    fn failed_pointer_and_retention_persistence_recovers_after_root_writable_and_base_switch() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("node");
        let work_a = parent.path().join("w-a");
        let work_b = parent.path().join("w-b");
        let legacy_home = work_dir(&work_a, "node").join(HOMES).join("h-meta");
        private_dirs(&legacy_home.join(WORK));
        std::fs::write(legacy_home.join(HOME_WORKSPACE), "ws-meta").unwrap();

        let storage = Storage::open(&root, None).unwrap();
        // Make `<root>` read-only so BOTH pointer persistence (`<root>/homes/...`)
        // AND fallback retention persistence (`<root>/legacy-work-bases`) fail.
        let mut ro_root = std::fs::metadata(&root).unwrap().permissions();
        ro_root.set_mode(0o500);
        std::fs::set_permissions(&root, ro_root).unwrap();

        let active = Arc::new(std::sync::Mutex::new(Some(work_a.clone())));
        let resolver: WorkBaseResolver = {
            let active = active.clone();
            Arc::new(move || Ok(active.lock().unwrap().clone()))
        };
        let storage = storage.with_work_base_resolver(resolver);

        // Neither pointer nor durable retention file could be written yet.
        assert!(!root.join(LEGACY_WORK_BASES).exists());
        assert!(!root.join(HOMES).join("h-meta").exists());

        // Switch work_base live to work_b while `<root>` is still read-only.
        *active.lock().unwrap() = Some(work_b.clone());

        let hid = HomeId::from("h-meta");
        let wid = WorkspaceId::from("ws-meta");
        assert_eq!(
            storage.existing_home_worktree(&hid),
            Some(legacy_home.join(WORK)),
            "in-memory retained base keeps legacy home discoverable even when durable retention failed"
        );
        assert_eq!(storage.home_ids(), vec![(hid.clone(), Some(wid.clone()))]);
        // Allocating a new home in work_b is refused until durable tracking succeeds.
        assert!(
            storage
                .home_dir(&WorkspaceId::from("ws-new"), &HomeId::from("h-new"))
                .is_err(),
            "must refuse allocating in a new base while legacy base retention is unpersisted"
        );
        assert!(!work_dir(&work_b, "node").exists());

        // Metadata storage recovers while resolver stays on work_b.
        let mut writable_root = std::fs::metadata(&root).unwrap().permissions();
        writable_root.set_mode(0o700);
        std::fs::set_permissions(&root, writable_root).unwrap();

        // Retried migration promotes h-meta to a pointer in work_a; no duplicate in work_b.
        assert_eq!(storage.home_dir(&wid, &hid).unwrap(), legacy_home);
        assert!(root.join(HOMES).join("h-meta").join(HOME).is_file());
        assert!(legacy_home.join(HOME_OWNER).is_file());
        assert!(!work_dir(&work_b, "node")
            .join(HOMES)
            .join("h-meta")
            .exists());

        // Now a brand-new home safely allocates in work_b.
        let h_new = storage
            .home_dir(&WorkspaceId::from("ws-new"), &HomeId::from("h-new"))
            .unwrap();
        assert!(h_new.starts_with(&work_b));

        // Cleanup removes h-meta from work_a while keeping h-new in work_b.
        storage.remove_home(&hid).unwrap();
        assert!(!legacy_home.exists());
        assert!(h_new.is_dir());
    }

    #[test]
    fn invalid_work_base_resolver_error_fails_closed() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("node");
        let resolver: WorkBaseResolver = Arc::new(|| anyhow::bail!("workDir is relative"));
        let storage = Storage::open(&root, None)
            .unwrap()
            .with_work_base_resolver(resolver);
        assert!(storage.agent_worktree(&AgentId::from("a1")).is_err());
        assert!(storage
            .home_dir(&WorkspaceId::from("ws1"), &HomeId::from("h1"))
            .is_err());
        assert!(
            !root.join(AGENTS).join("a1").exists(),
            "no record created before workDir validation"
        );
        assert!(
            !root.join(HOMES).join("h1").exists(),
            "no home record created before workDir validation"
        );
    }

    #[test]
    fn idle_purge_agent_preserves_provider_session_and_is_idempotent() {
        for use_work_base in [true, false] {
            let parent = tempfile::tempdir().unwrap();
            let root = parent.path().join("node");
            let work = parent.path().join("w");
            let storage = Storage::open(&root, None)
                .unwrap()
                .with_work_base(use_work_base.then_some(work.as_path()));

            let agent = AgentId::from("agent-idle-1");
            let ws = WorkspaceId::from("ws-idle-1");
            let worktree = storage.agent_dir(&agent).unwrap();
            let tmp = storage.agent_tmp(&agent).unwrap();
            std::fs::write(worktree.join("hello.txt"), "hi").unwrap();
            std::fs::write(tmp.join("scratch"), "tmp").unwrap();
            storage.record_agent_workspace(&agent, &ws).unwrap();
            let session = ProviderSession {
                session_id: "sess-keep".into(),
                provider: "claude-code".into(),
                model: Some("opus".into()),
                effort_default: None,
            };
            storage.record_provider_session(&agent, &session).unwrap();
            let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
            storage.touch_agent(&agent, old).unwrap();
            assert_eq!(storage.agent_last_used(&agent), Some(old));
            assert!(!storage.has_agent_idle_purge(&agent));

            assert!(
                storage
                    .purge_idle_agent(&agent, "2026-12-10T00:00:00Z")
                    .unwrap(),
                "first idle purge removes the checkout (use_work_base={use_work_base})"
            );
            assert!(!worktree.exists(), "worktree removed");
            assert!(!tmp.exists(), "tmp removed");
            assert_eq!(storage.existing_agent_dir(&agent), None);
            assert!(storage.has_agent_idle_purge(&agent), "marker written");
            assert_eq!(
                storage.provider_session(&agent),
                Some(session.clone()),
                "provider-session.json preserved"
            );
            assert_eq!(
                storage.agent_workspace(&agent),
                Some(ws.clone()),
                "workspace preserved"
            );
            assert!(
                !storage
                    .purge_idle_agent(&agent, "2026-12-10T00:00:00Z")
                    .unwrap(),
                "second idle purge is an idempotent no-op"
            );

            // Recreating the checkout keeps the marker until explicitly cleared.
            let recreated = storage.agent_dir(&agent).unwrap();
            assert!(recreated.is_dir());
            assert!(storage.has_agent_idle_purge(&agent));
            storage.clear_agent_idle_purge(&agent);
            assert!(!storage.has_agent_idle_purge(&agent));

            // Full removal deletes record and any tombstone completely.
            storage
                .purge_idle_agent(&agent, "2026-12-10T01:00:00Z")
                .unwrap();
            assert!(storage.has_agent_idle_purge(&agent));
            storage.remove_agent(&agent).unwrap();
            assert!(!root.join(AGENTS).join(&agent.0).exists());
            assert!(storage.agent_ids().is_empty());
        }
    }

    #[test]
    fn idle_purge_home_preserves_workspace_and_tracks_recreation() {
        for use_work_base in [true, false] {
            let parent = tempfile::tempdir().unwrap();
            let root = parent.path().join("node");
            let work = parent.path().join("w");
            let storage = Storage::open(&root, None)
                .unwrap()
                .with_work_base(use_work_base.then_some(work.as_path()));

            let ws = WorkspaceId::from("ws-home-1");
            let hid = HomeId::from("home-idle-1");
            let dir = storage.home_dir(&ws, &hid).unwrap();
            let wt = dir.join(WORK);
            std::fs::create_dir_all(&wt).unwrap();
            std::fs::write(wt.join("file.txt"), "content").unwrap();
            let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
            storage.touch_home(&hid, old).unwrap();
            assert_eq!(storage.home_last_used(&hid), Some(old));

            assert!(
                storage
                    .purge_idle_home(&hid, "2026-12-10T00:00:00Z")
                    .unwrap(),
                "first idle home purge removes checkout (use_work_base={use_work_base})"
            );
            assert!(!wt.exists());
            let marker = storage
                .read_home_idle_purge(&hid)
                .expect("home idle-purged marker present");
            assert_eq!(marker.purged_at, "2026-12-10T00:00:00Z");
            assert_eq!(storage.home_ids(), vec![(hid.clone(), Some(ws.clone()))]);
            assert!(
                !storage
                    .purge_idle_home(&hid, "2026-12-10T00:00:00Z")
                    .unwrap(),
                "second idle home purge is idempotent"
            );

            // Recording recreation + per-agent seen tracking.
            let info = HomePurgeRecreated {
                purge_id: marker.purge_id.clone(),
                purged_at: marker.purged_at.clone(),
                setup_ran: true,
                unrestored: vec!["wip-unrestored".into()],
            };
            storage
                .record_home_recreated_from_purge(&hid, &info)
                .unwrap();
            storage.clear_home_idle_purge(&hid);
            assert!(storage.read_home_idle_purge(&hid).is_none());
            assert_eq!(storage.home_recreated_from_purge(&hid), Some(info));

            let agent = AgentId::from("agent-in-home");
            assert_eq!(storage.agent_seen_home_purge(&agent), None);
            storage
                .mark_agent_seen_home_purge(&agent, &marker.purge_id)
                .unwrap();
            assert_eq!(
                storage.agent_seen_home_purge(&agent).as_deref(),
                Some(marker.purge_id.as_str())
            );

            // Full removal deletes the record completely.
            storage.remove_home(&hid).unwrap();
            assert!(!root.join(HOMES).join(&hid.0).exists());
        }
    }

    #[test]
    fn concurrent_touch_agent_writes_never_collide() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("exec");
        let storage = std::sync::Arc::new(Storage::open(&root, None).unwrap());
        let id = AgentId::from("concurrent-touch");
        let _ = storage.agent_dir(&id).unwrap();
        let mut handles = Vec::new();
        for t in 0..16u64 {
            let storage = storage.clone();
            let id = id.clone();
            handles.push(std::thread::spawn(move || {
                for i in 0..20u64 {
                    let ts = std::time::UNIX_EPOCH
                        + std::time::Duration::from_secs(1_700_000_000 + t * 100 + i);
                    storage.touch_agent(&id, ts).unwrap();
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        assert!(storage.agent_last_used(&id).is_some());
        let leftovers: Vec<_> = std::fs::read_dir(root.join(AGENTS).join(&id.0))
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
            .collect();
        assert!(leftovers.is_empty(), "leftover temp files: {leftovers:?}");
    }
}
