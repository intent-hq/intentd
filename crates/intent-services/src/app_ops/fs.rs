//! `app.fs.*` (PROTOCOL §5.60 M3): file access inside the granted roots.
//!
//! Every `path` resolves through [`super::paths::resolve`] (`realpath`),
//! must be inside a root of the needed access, and is never a blocked or
//! (unless the root is at or inside it) sensitive path. Every operation then
//! runs on directory handles opened from `/` one component at a time with
//! `O_NOFOLLOW` ([`at`]), so a symlink swapped into the path, at any depth,
//! after the check is refused, never followed. Unix only: intentd does not
//! announce the M3 capabilities on other platforms. All work here is
//! blocking: the caller runs it on a blocking thread.

use std::ffi::{OsStr, OsString};
use std::io::{Read as _, Seek as _, Write as _};
use std::path::{Path, PathBuf};

use base64::Engine as _;
use intent_core::apps::{app_invalid_params, app_refusal};
use intent_core::Error;
use serde_json::{json, Map, Value};

use super::paths::{check_access, outside_root, resolve, Access, PathPolicy, Root};

pub(crate) const MAX_FS_BYTES: usize = 16 * 1024 * 1024;

fn not_found() -> Error {
    app_refusal("file-not-found", "no such file or directory")
}

fn io_error(e: &std::io::Error) -> Error {
    match e.kind() {
        std::io::ErrorKind::NotFound => not_found(),
        std::io::ErrorKind::AlreadyExists => app_refusal("file-exists", "the path exists"),
        _ => {
            if e.raw_os_error() == Some(libc::ELOOP) {
                return app_invalid_params("a path component is a symlink");
            }
            app_invalid_params(format!("file system error: {e}"))
        }
    }
}

/// Anchored file system calls: every path is walked from `/` with
/// `openat(O_NOFOLLOW)`, and the last step runs relative to its parent's
/// handle.
mod at {
    use std::ffi::OsStr;
    use std::os::fd::{AsFd, OwnedFd};
    use std::path::{Component, Path};

    use nix::dir::Dir;
    use nix::fcntl::{openat, renameat, AtFlags, OFlag, AT_FDCWD};
    use nix::sys::stat::{fstatat, mkdirat, FileStat, Mode, SFlag};
    use nix::unistd::{unlinkat, UnlinkatFlags};

    pub(super) type Io<T> = std::io::Result<T>;

    fn io(e: nix::Error) -> std::io::Error {
        std::io::Error::from(e)
    }

    const DIR_FLAGS: OFlag = OFlag::O_RDONLY
        .union(OFlag::O_DIRECTORY)
        .union(OFlag::O_NOFOLLOW)
        .union(OFlag::O_CLOEXEC);

    /// Open the directory `dir` (absolute) without following any symlink.
    pub(super) fn open_dir(dir: &Path) -> Io<OwnedFd> {
        let mut fd = openat(AT_FDCWD, "/", DIR_FLAGS, Mode::empty()).map_err(io)?;
        for comp in dir.components() {
            match comp {
                Component::RootDir => {}
                Component::Normal(name) => {
                    fd = openat(&fd, name, DIR_FLAGS, Mode::empty()).map_err(io)?;
                }
                _ => return Err(std::io::Error::other("the path is not canonical")),
            }
        }
        Ok(fd)
    }

    /// The anchored parent handle and the last name of `path`.
    pub(super) fn parent(path: &Path) -> Io<(OwnedFd, &OsStr)> {
        let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
            return Err(std::io::Error::other("the path has no parent"));
        };
        Ok((open_dir(parent)?, name))
    }

    /// Open `name` in `dir` with `flags | O_NOFOLLOW | O_CLOEXEC`.
    pub(super) fn open_in(
        dir: &impl AsFd,
        name: &OsStr,
        flags: OFlag,
        mode: Mode,
    ) -> Io<std::fs::File> {
        let fd = openat(
            dir,
            name,
            flags | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            mode,
        )
        .map_err(io)?;
        Ok(std::fs::File::from(fd))
    }

    /// `lstat` of `name` in `dir`.
    pub(super) fn lstat_in(dir: &impl AsFd, name: &OsStr) -> Io<FileStat> {
        fstatat(dir, name, AtFlags::AT_SYMLINK_NOFOLLOW).map_err(io)
    }

    pub(super) fn is_dir(st: &FileStat) -> bool {
        SFlag::from_bits_truncate(st.st_mode) & SFlag::S_IFMT == SFlag::S_IFDIR
    }

    pub(super) fn kind(st: &FileStat) -> &'static str {
        let fmt = SFlag::from_bits_truncate(st.st_mode) & SFlag::S_IFMT;
        if fmt == SFlag::S_IFLNK {
            "symlink"
        } else if fmt == SFlag::S_IFDIR {
            "directory"
        } else if fmt == SFlag::S_IFREG {
            "file"
        } else {
            "other"
        }
    }

    pub(super) fn mkdir_in(dir: &impl AsFd, name: &OsStr) -> Io<()> {
        mkdirat(dir, name, Mode::from_bits_truncate(0o755)).map_err(io)
    }

    /// Create every missing directory of `path` (absolute, canonical up to
    /// its existing part), anchored at each step.
    pub(super) fn mkdir_all(path: &Path) -> Io<()> {
        let mut fd = openat(AT_FDCWD, "/", DIR_FLAGS, Mode::empty()).map_err(io)?;
        for comp in path.components() {
            match comp {
                Component::RootDir => {}
                Component::Normal(name) => {
                    match mkdirat(&fd, name, Mode::from_bits_truncate(0o755)) {
                        Ok(()) | Err(nix::Error::EEXIST) => {}
                        Err(e) => return Err(io(e)),
                    }
                    fd = openat(&fd, name, DIR_FLAGS, Mode::empty()).map_err(io)?;
                }
                _ => return Err(std::io::Error::other("the path is not canonical")),
            }
        }
        Ok(())
    }

    pub(super) fn unlink_in(dir: &impl AsFd, name: &OsStr, is_dir: bool) -> Io<()> {
        let flag = if is_dir {
            UnlinkatFlags::RemoveDir
        } else {
            UnlinkatFlags::NoRemoveDir
        };
        unlinkat(dir, name, flag).map_err(io)
    }

    pub(super) fn rename_in(dir: &impl AsFd, from: &OsStr, to: &OsStr) -> Io<()> {
        renameat(dir, from, dir, to).map_err(io)
    }

    /// The entries of the directory open at `fd` (not `.` / `..`), with
    /// their `lstat`.
    pub(super) fn entries(fd: &OwnedFd) -> Io<Vec<(std::ffi::OsString, FileStat)>> {
        let dup = fd.try_clone()?;
        let mut d = Dir::from_fd(dup).map_err(io)?;
        let mut out = Vec::new();
        for entry in d.iter() {
            let entry = entry.map_err(io)?;
            let name = entry.file_name().to_bytes();
            if name == b"." || name == b".." {
                continue;
            }
            let name = <OsStr as std::os::unix::ffi::OsStrExt>::from_bytes(name).to_os_string();
            if let Ok(st) = lstat_in(fd, &name) {
                out.push((name, st));
            }
        }
        Ok(out)
    }

    /// Remove the directory `name` in `dir` and everything under it, never
    /// following a symlink (a link is removed, its target untouched).
    pub(super) fn remove_tree_in(dir: &OwnedFd, name: &OsStr) -> Io<()> {
        let sub = openat(dir, name, DIR_FLAGS, Mode::empty()).map_err(io)?;
        for (child, st) in entries(&sub)? {
            if is_dir(&st) {
                remove_tree_in(&sub, &child)?;
            } else {
                unlink_in(&sub, &child, false)?;
            }
        }
        unlink_in(dir, name, true)
    }
}

/// An ISO 8601 UTC time from `stat` seconds and nanoseconds.
fn iso_ts(secs: i64, nsec: i64) -> Value {
    chrono::DateTime::<chrono::Utc>::from_timestamp(secs, u32::try_from(nsec).unwrap_or(0))
        .map_or(Value::Null, |t| {
            json!(t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        })
}

// The 64-bit Unix targets intentd ships for have 64-bit `time_t`, `long`
// and `off_t`.
fn mtime(st: &nix::sys::stat::FileStat) -> Value {
    iso_ts(st.st_mtime, st.st_mtime_nsec)
}

fn size(st: &nix::sys::stat::FileStat) -> u64 {
    u64::try_from(st.st_size).unwrap_or(0)
}

#[cfg(target_os = "macos")]
fn ctime(st: &nix::sys::stat::FileStat) -> Value {
    iso_ts(st.st_birthtime, st.st_birthtime_nsec)
}

#[cfg(not(target_os = "macos"))]
fn ctime(_st: &nix::sys::stat::FileStat) -> Value {
    Value::Null
}

fn path_str(p: &Path) -> String {
    p.to_string_lossy().into_owned()
}

fn req_path(params: &Map<String, Value>) -> Result<PathBuf, Error> {
    match params.get("path") {
        Some(Value::String(s)) => resolve(s),
        None | Some(Value::Null) => Err(app_invalid_params("path is required")),
        Some(_) => Err(app_invalid_params("path must be a string")),
    }
}

/// The roots and policy one call checks against.
pub(crate) struct FsCtx<'a> {
    pub(crate) policy: &'a PathPolicy,
    pub(crate) roots: &'a [Root],
}

impl FsCtx<'_> {
    fn check(&self, p: &Path, access: Access) -> Result<(), Error> {
        check_access(self.policy, self.roots, p, access).map(|_| ())
    }
}

/// `lstat` of a resolved path through its anchored parent.
fn lstat(p: &Path) -> Result<nix::sys::stat::FileStat, Error> {
    if p.parent().is_none() {
        // `/` (a granted root) has no parent: stat its own handle.
        let fd = at::open_dir(p).map_err(|e| io_error(&e))?;
        return nix::sys::stat::fstat(&fd).map_err(|e| io_error(&std::io::Error::from(e)));
    }
    let (dir, name) = at::parent(p).map_err(|e| io_error(&e))?;
    at::lstat_in(&dir, name).map_err(|e| io_error(&e))
}

pub(crate) fn stat(ctx: &FsCtx<'_>, params: &Map<String, Value>) -> Result<Value, Error> {
    let p = req_path(params)?;
    ctx.check(&p, Access::Read)?;
    // The path is canonical, so a symlink here was swapped in after the
    // check: report it as one, never follow it.
    let st = lstat(&p)?;
    Ok(json!({
        "path": path_str(&p),
        "type": at::kind(&st),
        "sizeBytes": size(&st),
        "modifiedAt": mtime(&st),
        "createdAt": ctime(&st),
    }))
}

pub(crate) fn list(ctx: &FsCtx<'_>, params: &Map<String, Value>) -> Result<Value, Error> {
    let p = req_path(params)?;
    let root = check_access(ctx.policy, ctx.roots, &p, Access::Read)?
        .path
        .clone();
    let limit = super::opt_u64(params, "limit")?.unwrap_or(200);
    if !(1..=1000).contains(&limit) {
        return Err(app_invalid_params("limit must be 1–1000"));
    }
    let include_hidden = match params.get("includeHidden") {
        None | Some(Value::Null) => true,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(app_invalid_params("includeHidden must be a boolean")),
    };
    let after = super::opt_str(params, "cursor")?
        .map(super::decode_cursor)
        .transpose()?;
    if !at::is_dir(&lstat(&p)?) {
        return Err(app_invalid_params("path is not a directory"));
    }
    let fd = at::open_dir(&p).map_err(|e| io_error(&e))?;
    let mut entries: Vec<(String, Value)> = Vec::new();
    for (raw, st) in at::entries(&fd).map_err(|e| io_error(&e))? {
        let name = raw.to_string_lossy().into_owned();
        if !include_hidden && name.starts_with('.') {
            continue;
        }
        // Blocked and sensitive subtrees are cut out of a broader root.
        if !ctx.policy.root_reaches(&root, &p.join(&raw)) {
            continue;
        }
        if after
            .as_ref()
            .is_some_and(|a| name.as_bytes() <= a.as_bytes())
        {
            continue;
        }
        entries.push((
            name.clone(),
            json!({
                "name": name,
                "type": at::kind(&st),
                "sizeBytes": size(&st),
                "modifiedAt": mtime(&st),
            }),
        ));
    }
    entries.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    let limit = usize::try_from(limit).unwrap_or(1000);
    let next = if entries.len() > limit {
        entries.truncate(limit);
        entries
            .last()
            .map(|(n, _)| super::bundle::hex(n.as_bytes()))
    } else {
        None
    };
    Ok(json!({
        "entries": entries.into_iter().map(|(_, v)| v).collect::<Vec<_>>(),
        "nextCursor": next,
    }))
}

pub(crate) fn read(ctx: &FsCtx<'_>, params: &Map<String, Value>) -> Result<Value, Error> {
    let p = req_path(params)?;
    ctx.check(&p, Access::Read)?;
    let offset = super::opt_u64(params, "offset")?.unwrap_or(0);
    let length = super::opt_u64(params, "length")?.unwrap_or(MAX_FS_BYTES as u64);
    if !(1..=MAX_FS_BYTES as u64).contains(&length) {
        return Err(app_invalid_params("length must be 1–16777216"));
    }
    let (dir, name) = at::parent(&p).map_err(|e| io_error(&e))?;
    let mut file = at::open_in(
        &dir,
        name,
        nix::fcntl::OFlag::O_RDONLY | nix::fcntl::OFlag::O_NONBLOCK,
        nix::sys::stat::Mode::empty(),
    )
    .map_err(|e| io_error(&e))?;
    let meta = file.metadata().map_err(|e| io_error(&e))?;
    if !meta.is_file() {
        return Err(app_invalid_params("path is not a file"));
    }
    file.seek(std::io::SeekFrom::Start(offset))
        .map_err(|e| io_error(&e))?;
    let mut buf = Vec::new();
    file.take(length)
        .read_to_end(&mut buf)
        .map_err(|e| io_error(&e))?;
    let size = meta.len();
    Ok(json!({
        "contentBase64": base64::engine::general_purpose::STANDARD.encode(&buf),
        "sizeBytes": size,
        "offset": offset,
        "bytesRead": buf.len(),
        "eof": offset.saturating_add(buf.len() as u64) >= size,
    }))
}

pub(crate) fn write(ctx: &FsCtx<'_>, params: &Map<String, Value>) -> Result<Value, Error> {
    use nix::fcntl::OFlag;
    let p = req_path(params)?;
    ctx.check(&p, Access::Write)?;
    let content = match params.get("contentBase64") {
        Some(Value::String(s)) => base64::engine::general_purpose::STANDARD
            .decode(s)
            .map_err(|_| app_invalid_params("contentBase64 is not base64"))?,
        None | Some(Value::Null) => return Err(app_invalid_params("contentBase64 is required")),
        Some(_) => return Err(app_invalid_params("contentBase64 must be a string")),
    };
    if content.len() > MAX_FS_BYTES {
        return Err(app_invalid_params("content is larger than 16 MiB"));
    }
    let mode = super::opt_str(params, "mode")?.unwrap_or("overwrite");
    if !matches!(mode, "overwrite" | "create" | "append") {
        return Err(app_invalid_params(
            "mode must be overwrite, create or append",
        ));
    }
    let create_parents = super::opt_bool(params, "createParents")?;
    let parent_path = p
        .parent()
        .ok_or_else(|| app_invalid_params("path has no parent"))?
        .to_path_buf();
    let dir = match at::open_dir(&parent_path) {
        Ok(dir) => dir,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && create_parents => {
            // Everything between the root and the file is inside the root
            // (the path is), and each step is created anchored.
            at::mkdir_all(&parent_path).map_err(|e| io_error(&e))?;
            at::open_dir(&parent_path).map_err(|e| io_error(&e))?
        }
        Err(e) => return Err(io_error(&e)),
    };
    let name = p.file_name().unwrap_or_default();
    if at::lstat_in(&dir, name).is_ok_and(|st| at::is_dir(&st)) {
        return Err(app_invalid_params("path is a directory"));
    }
    match mode {
        "create" => {
            let mut f = at::open_in(
                &dir,
                name,
                OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL,
                nix::sys::stat::Mode::from_bits_truncate(0o644),
            )
            .map_err(|e| io_error(&e))?;
            f.write_all(&content).map_err(|e| io_error(&e))?;
        }
        "append" => {
            let mut f = at::open_in(
                &dir,
                name,
                OFlag::O_WRONLY | OFlag::O_APPEND | OFlag::O_CREAT,
                nix::sys::stat::Mode::from_bits_truncate(0o644),
            )
            .map_err(|e| io_error(&e))?;
            f.write_all(&content).map_err(|e| io_error(&e))?;
        }
        _ => {
            let tmp = OsString::from(format!(
                ".intent-app-write-{}",
                uuid::Uuid::new_v4().simple()
            ));
            let result = (|| -> std::io::Result<()> {
                let mut f = at::open_in(
                    &dir,
                    &tmp,
                    OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL,
                    nix::sys::stat::Mode::from_bits_truncate(0o644),
                )?;
                f.write_all(&content)?;
                f.sync_all()?;
                at::rename_in(&dir, &tmp, name)
            })();
            if let Err(e) = result {
                let _ = at::unlink_in(&dir, &tmp, false);
                return Err(io_error(&e));
            }
        }
    }
    let size = at::lstat_in(&dir, name).map_or(0, |st| size(&st));
    Ok(json!({ "sizeBytes": size }))
}

pub(crate) fn mkdir(ctx: &FsCtx<'_>, params: &Map<String, Value>) -> Result<Value, Error> {
    let p = req_path(params)?;
    ctx.check(&p, Access::Write)?;
    let recursive = super::opt_bool(params, "recursive")?;
    match lstat(&p) {
        Ok(st) if at::is_dir(&st) => return Ok(json!({ "created": false })),
        Ok(_) => return Err(app_invalid_params("path exists and is not a directory")),
        Err(_) => {}
    }
    let r = if recursive {
        at::mkdir_all(&p)
    } else {
        at::parent(&p).and_then(|(dir, name)| at::mkdir_in(&dir, name))
    };
    r.map_err(|e| io_error(&e))?;
    Ok(json!({ "created": true }))
}

pub(crate) fn delete(ctx: &FsCtx<'_>, params: &Map<String, Value>) -> Result<Value, Error> {
    let raw = super::req_str(params, "path")?;
    if super::paths::has_dot_segment(raw) {
        return Err(app_invalid_params("path segments must not be . or .."));
    }
    // Resolve the parent and keep the last name as given: a delete acts on
    // the entry itself and never follows a symlink to its target.
    let raw_path = Path::new(raw);
    let (Some(parent), Some(name)) = (raw_path.parent(), raw_path.file_name()) else {
        return Err(app_invalid_params("path has no parent"));
    };
    let parent = resolve(&parent.to_string_lossy())?;
    let p = parent.join(name);
    let root = check_access(ctx.policy, ctx.roots, &p, Access::Write)?
        .path
        .clone();
    if ctx.roots.iter().any(|r| r.path == p) {
        return Err(outside_root("outside-root", &p));
    }
    let recursive = super::opt_bool(params, "recursive")?;
    let dir = match at::open_dir(&parent) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(json!({ "deleted": false }))
        }
        Err(e) => return Err(io_error(&e)),
    };
    let name: &OsStr = name;
    let Ok(st) = at::lstat_in(&dir, name) else {
        return Ok(json!({ "deleted": false }));
    };
    if at::is_dir(&st) {
        // A recursive delete must not take a blocked subtree, or a
        // sensitive one this root does not reach, with it.
        if ctx.policy.touches_blocked(&p) {
            return Err(outside_root("blocked", &p));
        }
        if ctx.policy.cuts_sensitive(&root, &p) {
            return Err(outside_root("blocked", &p));
        }
        if recursive {
            at::remove_tree_in(&dir, name).map_err(|e| io_error(&e))?;
        } else {
            match at::unlink_in(&dir, name, true) {
                Ok(()) => {}
                Err(e)
                    if e.raw_os_error() == Some(libc::ENOTEMPTY)
                        || e.raw_os_error() == Some(libc::EEXIST) =>
                {
                    return Err(app_invalid_params(
                        "the directory is not empty; pass recursive: true",
                    ))
                }
                Err(e) => return Err(io_error(&e)),
            }
        }
    } else {
        at::unlink_in(&dir, name, false).map_err(|e| io_error(&e))?;
    }
    Ok(json!({ "deleted": true }))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fixture {
        _dir: tempfile::TempDir,
        base: PathBuf,
        policy: PathPolicy,
        roots: Vec<Root>,
    }

    fn fixture() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let base = std::fs::canonicalize(dir.path()).unwrap();
        for d in ["root/sub", "outside", "home/.ssh", "data"] {
            std::fs::create_dir_all(base.join(d)).unwrap();
        }
        std::fs::write(base.join("root/a.txt"), b"hello").unwrap();
        std::fs::write(base.join("outside/secret"), b"s").unwrap();
        let policy = PathPolicy::new(&[base.join("data")], Some(base.join("home")));
        let roots = vec![
            Root {
                path: base.join("root"),
                access: Access::Read,
            },
            Root {
                path: base.join("root"),
                access: Access::Write,
            },
        ];
        Fixture {
            _dir: dir,
            base,
            policy,
            roots,
        }
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "call sites pass json! literals"
    )]
    fn p(v: Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    #[test]
    #[expect(clippy::many_single_char_names, reason = "short fixture names")]
    fn read_write_list_and_delete_inside_a_root() {
        let f = fixture();
        let ctx = FsCtx {
            policy: &f.policy,
            roots: &f.roots,
        };
        let a = f.base.join("root/a.txt");
        let r = read(&ctx, &p(json!({ "path": a }))).unwrap();
        assert_eq!(r["contentBase64"], "aGVsbG8=");
        assert_eq!(r["eof"], true);
        let b = f.base.join("root/new/b.txt");
        assert!(write(&ctx, &p(json!({ "path": b, "contentBase64": "eA==" }))).is_err());
        write(
            &ctx,
            &p(json!({ "path": b, "contentBase64": "eA==", "createParents": true })),
        )
        .unwrap();
        let e = write(
            &ctx,
            &p(json!({ "path": b, "contentBase64": "eA==", "mode": "create" })),
        )
        .unwrap_err();
        assert!(e.to_string().contains("exists"), "{e}");
        write(
            &ctx,
            &p(json!({ "path": b, "contentBase64": "eQ==", "mode": "append" })),
        )
        .unwrap();
        assert_eq!(std::fs::read(&b).unwrap(), b"xy");
        let l = list(&ctx, &p(json!({ "path": f.base.join("root"), "limit": 1 }))).unwrap();
        assert_eq!(l["entries"][0]["name"], "a.txt");
        let next = l["nextCursor"].as_str().unwrap();
        let l2 = list(
            &ctx,
            &p(json!({ "path": f.base.join("root"), "cursor": next })),
        )
        .unwrap();
        let names: Vec<&str> = l2["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["new", "sub"]);
        let e = delete(&ctx, &p(json!({ "path": f.base.join("root/new") }))).unwrap_err();
        assert!(e.to_string().contains("not empty"), "{e}");
        assert_eq!(
            delete(
                &ctx,
                &p(json!({ "path": f.base.join("root/new"), "recursive": true }))
            )
            .unwrap()["deleted"],
            true
        );
        assert_eq!(
            delete(&ctx, &p(json!({ "path": f.base.join("root/new") }))).unwrap()["deleted"],
            false
        );
        // The root itself cannot be deleted.
        assert!(delete(
            &ctx,
            &p(json!({ "path": f.base.join("root"), "recursive": true }))
        )
        .is_err());
        assert!(stat(&ctx, &p(json!({ "path": f.base.join("outside/secret") }))).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_escape_is_refused_for_every_call() {
        let f = fixture();
        let ctx = FsCtx {
            policy: &f.policy,
            roots: &f.roots,
        };
        std::os::unix::fs::symlink(f.base.join("outside"), f.base.join("root/esc")).unwrap();
        std::os::unix::fs::symlink(f.base.join("outside/secret"), f.base.join("root/file-link"))
            .unwrap();
        for (name, call) in [
            (
                "stat",
                stat as fn(&FsCtx<'_>, &Map<String, Value>) -> Result<Value, Error>,
            ),
            ("read", read),
        ] {
            let e = call(&ctx, &p(json!({ "path": f.base.join("root/esc/secret") }))).unwrap_err();
            assert!(e.to_string().contains("outside-root"), "{name}: {e}");
            let e = call(&ctx, &p(json!({ "path": f.base.join("root/file-link") }))).unwrap_err();
            assert!(e.to_string().contains("outside-root"), "{name}: {e}");
        }
        let e = write(
            &ctx,
            &p(json!({ "path": f.base.join("root/esc/new"), "contentBase64": "eA==" })),
        )
        .unwrap_err();
        assert!(e.to_string().contains("outside-root"), "{e}");
        let e = list(&ctx, &p(json!({ "path": f.base.join("root/esc") }))).unwrap_err();
        assert!(e.to_string().contains("outside-root"), "{e}");
        // list reports the link without following it; delete removes the
        // link, never the target.
        let l = list(&ctx, &p(json!({ "path": f.base.join("root") }))).unwrap();
        assert!(l["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["name"] == "esc" && e["type"] == "symlink"));
        assert_eq!(
            delete(&ctx, &p(json!({ "path": f.base.join("root/file-link") }))).unwrap()["deleted"],
            true
        );
        assert!(f.base.join("outside/secret").exists());
    }

    #[test]
    fn blocked_and_sensitive_subtrees_are_cut_out_of_a_broad_root() {
        let f = fixture();
        let broad = vec![Root {
            path: f.base.clone(),
            access: Access::Read,
        }];
        let ctx = FsCtx {
            policy: &f.policy,
            roots: &broad,
        };
        let l = list(&ctx, &p(json!({ "path": f.base }))).unwrap();
        let names: Vec<&str> = l["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["name"].as_str().unwrap())
            .collect();
        assert!(!names.contains(&"data"), "{names:?}");
        let l = list(&ctx, &p(json!({ "path": f.base.join("home") }))).unwrap();
        assert!(l["entries"].as_array().unwrap().is_empty());
        let e = list(&ctx, &p(json!({ "path": f.base.join("data") }))).unwrap_err();
        assert!(e.to_string().contains("blocked"), "{e}");
        assert!(list(&ctx, &p(json!({ "path": f.base.join("home/.ssh") }))).is_err());
    }

    #[test]
    fn the_anchored_walk_never_follows_a_symlinked_ancestor() {
        let f = fixture();
        std::os::unix::fs::symlink(f.base.join("outside"), f.base.join("root/swapped")).unwrap();
        // A path checked as canonical whose ancestor became a symlink.
        let e = at::open_dir(&f.base.join("root/swapped")).unwrap_err();
        assert!(
            matches!(e.raw_os_error(), Some(libc::ELOOP | libc::ENOTDIR)),
            "a symlink is refused (Linux ELOOP, macOS ENOTDIR): {e}"
        );
        let e = at::parent(&f.base.join("root/swapped/secret")).unwrap_err();
        assert!(
            matches!(e.raw_os_error(), Some(libc::ELOOP | libc::ENOTDIR)),
            "a symlink is refused (Linux ELOOP, macOS ENOTDIR): {e}"
        );
        assert!(at::open_dir(&f.base.join("root/sub")).is_ok());
    }

    #[test]
    fn a_recursive_delete_never_takes_an_unreached_sensitive_subtree() {
        let f = fixture();
        std::fs::write(f.base.join("home/.ssh/id"), b"k").unwrap();
        let home = vec![Root {
            path: f.base.join("home"),
            access: Access::Write,
        }];
        let ctx = FsCtx {
            policy: &f.policy,
            roots: &home,
        };
        std::fs::create_dir_all(f.base.join("home/docs")).unwrap();
        let e = delete(
            &ctx,
            &p(json!({ "path": f.base.join("home/.ssh"), "recursive": true })),
        )
        .unwrap_err();
        assert!(e.to_string().contains("blocked"), "{e}");
        assert!(f.base.join("home/.ssh/id").exists());
        // A broader root that contains home: deleting home would take .ssh.
        let broad = vec![Root {
            path: f.base.clone(),
            access: Access::Write,
        }];
        let ctx = FsCtx {
            policy: &f.policy,
            roots: &broad,
        };
        let e = delete(
            &ctx,
            &p(json!({ "path": f.base.join("home"), "recursive": true })),
        )
        .unwrap_err();
        assert!(e.to_string().contains("blocked"), "{e}");
        assert!(f.base.join("home/.ssh/id").exists());
        assert_eq!(
            delete(
                &ctx,
                &p(json!({ "path": f.base.join("root"), "recursive": true }))
            )
            .unwrap()["deleted"],
            true
        );
    }

    #[test]
    fn the_filesystem_root_can_be_stat_and_listed() {
        let policy = PathPolicy::new(&[], None);
        let roots = vec![Root {
            path: PathBuf::from("/"),
            access: Access::Read,
        }];
        let ctx = FsCtx {
            policy: &policy,
            roots: &roots,
        };
        let st = stat(&ctx, &p(json!({ "path": "/" }))).unwrap();
        assert_eq!(st["type"], "directory");
        let l = list(&ctx, &p(json!({ "path": "/", "limit": 1000 }))).unwrap();
        assert!(!l["entries"].as_array().unwrap().is_empty());
    }
}
