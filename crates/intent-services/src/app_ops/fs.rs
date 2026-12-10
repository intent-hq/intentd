//! `app.fs.*` (PROTOCOL §5.60 M3): file access inside the granted roots.
//!
//! Every `path` resolves through [`super::paths::resolve`] (`realpath`),
//! must be inside a root of the needed access, and is never a blocked or
//! (unless the root is at or inside it) sensitive path. Every operation then
//! runs on directory handles opened from the file system root one component
//! at a time without following links ([`at`]: `openat(O_NOFOLLOW)` on Unix,
//! `NtCreateFile` relative to the parent handle with
//! `FILE_OPEN_REPARSE_POINT` on Windows), so a symlink swapped into the
//! path, at any depth, after the check is refused, never followed. All work
//! here is blocking: the caller runs it on a blocking thread.

use std::ffi::{OsStr, OsString};
use std::io::{Read as _, Seek as _, Write as _};
use std::path::{Path, PathBuf};

use base64::Engine as _;
use intent_core::apps::{app_invalid_params, app_refusal};
use intent_core::Error;
use serde_json::{json, Map, Value};

use super::paths::{
    check_access, outside_root, resolve, same_path, shown, Access, PathPolicy, Root,
};

#[cfg(unix)]
#[path = "fs/at_unix.rs"]
mod at;
#[cfg(windows)]
#[path = "fs/at_windows.rs"]
mod at;

pub(crate) const MAX_FS_BYTES: usize = 16 * 1024 * 1024;

type Io<T> = std::io::Result<T>;

/// The type of an entry, never a link's target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    File,
    Directory,
    Symlink,
    #[cfg_attr(
        windows,
        expect(dead_code, reason = "NTFS entries are files or directories")
    )]
    Other,
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Directory => "directory",
            Self::Symlink => "symlink",
            Self::Other => "other",
        }
    }
}

/// What `lstat` reports. Times are Unix seconds and nanoseconds.
#[derive(Debug, Clone, Copy)]
struct Stat {
    kind: Kind,
    size: u64,
    modified: Option<(i64, i64)>,
    created: Option<(i64, i64)>,
}

/// How [`at::open_in`] opens a file.
#[derive(Debug, Clone, Copy)]
enum Open {
    Read,
    /// Write; the name must not exist.
    CreateNew,
    /// Append-only write; created when missing.
    Append,
}

fn not_found() -> Error {
    app_refusal("file-not-found", "no such file or directory")
}

fn io_error(e: &std::io::Error) -> Error {
    match e.kind() {
        std::io::ErrorKind::NotFound => not_found(),
        std::io::ErrorKind::AlreadyExists => app_refusal("file-exists", "the path exists"),
        _ => {
            if at::is_link_error(e) {
                return app_invalid_params("a path component is a symlink");
            }
            app_invalid_params(format!("file system error: {e}"))
        }
    }
}

/// An ISO 8601 UTC time from Unix seconds and nanoseconds.
fn iso_ts(t: Option<(i64, i64)>) -> Value {
    let Some((secs, nsec)) = t else {
        return Value::Null;
    };
    chrono::DateTime::<chrono::Utc>::from_timestamp(secs, u32::try_from(nsec).unwrap_or(0))
        .map_or(Value::Null, |t| {
            json!(t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        })
}

fn path_str(p: &Path) -> String {
    shown(p)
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
fn lstat(p: &Path) -> Result<Stat, Error> {
    if p.parent().is_none() {
        // The file system root (a granted root) has no parent: stat its
        // own handle.
        let dir = at::open_dir(p).map_err(|e| io_error(&e))?;
        return at::stat_dir(&dir).map_err(|e| io_error(&e));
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
        "type": st.kind.as_str(),
        "sizeBytes": st.size,
        "modifiedAt": iso_ts(st.modified),
        "createdAt": iso_ts(st.created),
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
    if lstat(&p)?.kind != Kind::Directory {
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
                "type": st.kind.as_str(),
                "sizeBytes": st.size,
                "modifiedAt": iso_ts(st.modified),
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
    let mut file = at::open_in(&dir, name, Open::Read).map_err(|e| io_error(&e))?;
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
    if at::lstat_in(&dir, name).is_ok_and(|st| st.kind == Kind::Directory) {
        return Err(app_invalid_params("path is a directory"));
    }
    match mode {
        "create" => {
            let mut f = at::open_in(&dir, name, Open::CreateNew).map_err(|e| io_error(&e))?;
            f.write_all(&content).map_err(|e| io_error(&e))?;
        }
        "append" => {
            let mut f = at::open_in(&dir, name, Open::Append).map_err(|e| io_error(&e))?;
            f.write_all(&content).map_err(|e| io_error(&e))?;
        }
        _ => {
            let tmp = OsString::from(format!(
                ".intent-app-write-{}",
                uuid::Uuid::new_v4().simple()
            ));
            let result = (|| -> std::io::Result<()> {
                let mut f = at::open_in(&dir, &tmp, Open::CreateNew)?;
                f.write_all(&content)?;
                f.sync_all()?;
                // Windows renames only a closed file without sharing loss.
                drop(f);
                at::rename_in(&dir, &tmp, name)
            })();
            if let Err(e) = result {
                let _ = at::unlink_in(&dir, &tmp, false);
                return Err(io_error(&e));
            }
        }
    }
    let size = at::lstat_in(&dir, name).map_or(0, |st| st.size);
    Ok(json!({ "sizeBytes": size }))
}

pub(crate) fn mkdir(ctx: &FsCtx<'_>, params: &Map<String, Value>) -> Result<Value, Error> {
    let p = req_path(params)?;
    ctx.check(&p, Access::Write)?;
    let recursive = super::opt_bool(params, "recursive")?;
    match lstat(&p) {
        Ok(st) if st.kind == Kind::Directory => return Ok(json!({ "created": false })),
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
    if ctx.roots.iter().any(|r| same_path(&r.path, &p)) {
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
    if st.kind == Kind::Directory {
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
                Err(e) if at::is_not_empty(&e) => {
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
        let base = intent_core::canonicalize(dir.path()).unwrap();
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

    #[cfg(unix)]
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
        let f = fixture();
        // `/`, or the drive root of the temp directory on Windows.
        let fs_root = f.base.ancestors().last().unwrap().to_path_buf();
        let policy = PathPolicy::new(&[], None);
        let roots = vec![Root {
            path: fs_root.clone(),
            access: Access::Read,
        }];
        let ctx = FsCtx {
            policy: &policy,
            roots: &roots,
        };
        let st = stat(&ctx, &p(json!({ "path": fs_root }))).unwrap();
        assert_eq!(st["type"], "directory");
        let l = list(&ctx, &p(json!({ "path": fs_root, "limit": 1000 }))).unwrap();
        assert!(!l["entries"].as_array().unwrap().is_empty());
    }

    /// `mklink /J`: a junction needs no privilege, unlike a symlink.
    #[cfg(windows)]
    fn junction(link: &Path, target: &Path) {
        let out = std::process::Command::new("cmd.exe")
            .args(["/d", "/c", "mklink", "/J"])
            .arg(link)
            .arg(target)
            .output()
            .unwrap();
        assert!(out.status.success(), "mklink /J: {out:?}");
    }

    #[cfg(windows)]
    #[test]
    fn a_junction_escape_is_refused_for_every_call() {
        let f = fixture();
        let ctx = FsCtx {
            policy: &f.policy,
            roots: &f.roots,
        };
        junction(&f.base.join("root/esc"), &f.base.join("outside"));
        for (name, call) in [
            (
                "stat",
                stat as fn(&FsCtx<'_>, &Map<String, Value>) -> Result<Value, Error>,
            ),
            ("read", read),
        ] {
            let e = call(&ctx, &p(json!({ "path": f.base.join("root/esc/secret") }))).unwrap_err();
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
        let l = list(&ctx, &p(json!({ "path": f.base.join("root") }))).unwrap();
        assert!(l["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["name"] == "esc" && e["type"] == "symlink"));
        // A junction swapped in after the check is refused by the walk.
        let e = at::open_dir(&f.base.join("root/esc")).unwrap_err();
        assert!(at::is_link_error(&e), "{e}");
        let e = at::parent(&f.base.join("root/esc/secret")).unwrap_err();
        assert!(at::is_link_error(&e), "{e}");
        assert!(at::open_dir(&f.base.join("root/sub")).is_ok());
        // A recursive delete of a directory holding the junction removes the
        // link, never the target.
        std::fs::create_dir_all(f.base.join("root/tree")).unwrap();
        junction(&f.base.join("root/tree/j"), &f.base.join("outside"));
        assert_eq!(
            delete(
                &ctx,
                &p(json!({ "path": f.base.join("root/tree"), "recursive": true }))
            )
            .unwrap()["deleted"],
            true
        );
        assert_eq!(
            delete(&ctx, &p(json!({ "path": f.base.join("root/esc") }))).unwrap()["deleted"],
            true
        );
        assert!(f.base.join("outside/secret").exists());
    }

    /// A file symlink needs Developer Mode or the symlink privilege; the
    /// test is skipped (it passes) on a runner without either.
    #[cfg(windows)]
    #[test]
    fn a_file_symlink_is_never_followed() {
        let f = fixture();
        let ctx = FsCtx {
            policy: &f.policy,
            roots: &f.roots,
        };
        let link = f.base.join("root/file-link");
        if let Err(e) = std::os::windows::fs::symlink_file(f.base.join("outside/secret"), &link) {
            eprintln!("skipped: no symlink privilege: {e}");
            return;
        }
        let e = read(&ctx, &p(json!({ "path": link }))).unwrap_err();
        assert!(e.to_string().contains("outside-root"), "{e}");
        let (dir, name) = at::parent(&link).unwrap();
        let e = at::open_in(&dir, name, Open::Read).unwrap_err();
        assert!(at::is_link_error(&e), "{e}");
        let e = at::open_in(&dir, name, Open::Append).unwrap_err();
        assert!(at::is_link_error(&e), "{e}");
        assert_eq!(at::lstat_in(&dir, name).unwrap().kind, Kind::Symlink);
        assert_eq!(
            delete(&ctx, &p(json!({ "path": link }))).unwrap()["deleted"],
            true
        );
        assert!(f.base.join("outside/secret").exists());
    }

    #[cfg(windows)]
    #[test]
    fn windows_paths_compare_without_case_and_refuse_streams() {
        let f = fixture();
        let ctx = FsCtx {
            policy: &f.policy,
            roots: &f.roots,
        };
        let upper = f.base.join("ROOT").join("A.TXT");
        let r = read(&ctx, &p(json!({ "path": upper }))).unwrap();
        assert_eq!(r["contentBase64"], "aGVsbG8=");
        // A sensitive or root path in another letter case is still one.
        let e = write(
            &ctx,
            &p(json!({ "path": f.base.join("HOME/.SSH/x"), "contentBase64": "eA==" })),
        )
        .unwrap_err();
        assert!(e.to_string().contains("outside-root"), "{e}");
        assert!(delete(
            &ctx,
            &p(json!({ "path": f.base.join("ROOT"), "recursive": true }))
        )
        .is_err());
        for bad in [
            "a.txt:hidden",
            "a.txt::$DATA",
            "trail.",
            "trail ",
            "NUL",
            "com1.txt",
        ] {
            let e = read(&ctx, &p(json!({ "path": f.base.join("root").join(bad) }))).unwrap_err();
            assert!(e.to_string().contains("invalid"), "{bad}: {e}");
        }
        // Results use the drive-letter form, never `\\?\`.
        let st = stat(&ctx, &p(json!({ "path": f.base.join("root/a.txt") }))).unwrap();
        assert!(!st["path"].as_str().unwrap().starts_with(r"\\?\"), "{st}");
        assert!(st["createdAt"].is_string(), "{st}");
    }
}
