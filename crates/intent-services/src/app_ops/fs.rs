//! `app.fs.*` (PROTOCOL §5.60 M3): file access inside the granted roots.
//!
//! Every `path` resolves through [`super::paths::resolve`] (`realpath`),
//! must be inside a root of the needed access, and is never a blocked or
//! (unless the root is at or inside it) sensitive path. Opens use
//! `O_NOFOLLOW` on the resolved path, so a symlink swapped in after the
//! check is refused, not followed. All work here is blocking: the caller
//! runs it on a blocking thread.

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
            #[cfg(unix)]
            if e.raw_os_error() == Some(libc::ELOOP) {
                return app_invalid_params("the path is a symlink");
            }
            app_invalid_params(format!("file system error: {e}"))
        }
    }
}

fn iso(t: std::io::Result<std::time::SystemTime>) -> Value {
    t.ok().map_or(Value::Null, |t| {
        let dt: chrono::DateTime<chrono::Utc> = t.into();
        json!(dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
    })
}

fn kind(ft: std::fs::FileType) -> &'static str {
    if ft.is_symlink() {
        "symlink"
    } else if ft.is_dir() {
        "directory"
    } else if ft.is_file() {
        "file"
    } else {
        "other"
    }
}

#[cfg(unix)]
fn open_no_follow(opts: &mut std::fs::OpenOptions) -> &mut std::fs::OpenOptions {
    use std::os::unix::fs::OpenOptionsExt as _;
    opts.custom_flags(libc::O_NOFOLLOW)
}

#[cfg(not(unix))]
fn open_no_follow(opts: &mut std::fs::OpenOptions) -> &mut std::fs::OpenOptions {
    opts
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

pub(crate) fn stat(ctx: &FsCtx<'_>, params: &Map<String, Value>) -> Result<Value, Error> {
    let p = req_path(params)?;
    ctx.check(&p, Access::Read)?;
    let meta = std::fs::metadata(&p).map_err(|e| io_error(&e))?;
    Ok(json!({
        "path": path_str(&p),
        "type": kind(meta.file_type()),
        "sizeBytes": meta.len(),
        "modifiedAt": iso(meta.modified()),
        "createdAt": iso(meta.created()),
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
    let meta = std::fs::metadata(&p).map_err(|e| io_error(&e))?;
    if !meta.is_dir() {
        return Err(app_invalid_params("path is not a directory"));
    }
    let mut entries: Vec<(String, Value)> = Vec::new();
    for entry in std::fs::read_dir(&p).map_err(|e| io_error(&e))? {
        let Ok(entry) = entry else { continue };
        let name = entry.file_name().to_string_lossy().into_owned();
        if !include_hidden && name.starts_with('.') {
            continue;
        }
        let child = p.join(entry.file_name());
        // Blocked and sensitive subtrees are cut out of a broader root.
        if !ctx.policy.root_reaches(&root, &child) {
            continue;
        }
        if after
            .as_ref()
            .is_some_and(|a| name.as_bytes() <= a.as_bytes())
        {
            continue;
        }
        let Ok(m) = std::fs::symlink_metadata(&child) else {
            continue;
        };
        entries.push((
            name.clone(),
            json!({
                "name": name,
                "type": kind(m.file_type()),
                "sizeBytes": m.len(),
                "modifiedAt": iso(m.modified()),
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
    let mut file = open_no_follow(std::fs::OpenOptions::new().read(true))
        .open(&p)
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
    let create_parents = super::opt_bool(params, "createParents")?;
    let parent = p
        .parent()
        .ok_or_else(|| app_invalid_params("path has no parent"))?
        .to_path_buf();
    if !parent.is_dir() {
        if !create_parents {
            return Err(not_found());
        }
        std::fs::create_dir_all(&parent).map_err(|e| io_error(&e))?;
        // The created parents must still resolve inside the root.
        let canon = std::fs::canonicalize(&parent).map_err(|e| io_error(&e))?;
        ctx.check(
            &canon.join(p.file_name().unwrap_or_default()),
            Access::Write,
        )?;
    }
    if std::fs::symlink_metadata(&p).is_ok_and(|m| m.is_dir()) {
        return Err(app_invalid_params("path is a directory"));
    }
    match mode {
        "create" => {
            let mut f = open_no_follow(std::fs::OpenOptions::new().write(true).create_new(true))
                .open(&p)
                .map_err(|e| io_error(&e))?;
            f.write_all(&content).map_err(|e| io_error(&e))?;
        }
        "append" => {
            let mut f = open_no_follow(std::fs::OpenOptions::new().append(true).create(true))
                .open(&p)
                .map_err(|e| io_error(&e))?;
            f.write_all(&content).map_err(|e| io_error(&e))?;
        }
        "overwrite" => {
            let tmp = parent.join(format!(
                ".intent-app-write-{}",
                uuid::Uuid::new_v4().simple()
            ));
            let result = (|| -> std::io::Result<()> {
                let mut f =
                    open_no_follow(std::fs::OpenOptions::new().write(true).create_new(true))
                        .open(&tmp)?;
                f.write_all(&content)?;
                f.sync_all()?;
                std::fs::rename(&tmp, &p)
            })();
            if let Err(e) = result {
                let _ = std::fs::remove_file(&tmp);
                return Err(io_error(&e));
            }
        }
        _ => {
            return Err(app_invalid_params(
                "mode must be overwrite, create or append",
            ))
        }
    }
    let size = std::fs::symlink_metadata(&p).map_or(0, |m| m.len());
    Ok(json!({ "sizeBytes": size }))
}

pub(crate) fn mkdir(ctx: &FsCtx<'_>, params: &Map<String, Value>) -> Result<Value, Error> {
    let p = req_path(params)?;
    ctx.check(&p, Access::Write)?;
    let recursive = super::opt_bool(params, "recursive")?;
    match std::fs::symlink_metadata(&p) {
        Ok(m) if m.is_dir() => return Ok(json!({ "created": false })),
        Ok(_) => return Err(app_invalid_params("path exists and is not a directory")),
        Err(_) => {}
    }
    let r = if recursive {
        std::fs::create_dir_all(&p)
    } else {
        std::fs::create_dir(&p)
    };
    r.map_err(|e| io_error(&e))?;
    Ok(json!({ "created": true }))
}

pub(crate) fn delete(ctx: &FsCtx<'_>, params: &Map<String, Value>) -> Result<Value, Error> {
    // Resolve the parent and keep the last name as given: a delete acts on
    // the entry itself and never follows a symlink to its target.
    let raw = super::req_str(params, "path")?;
    let raw_path = Path::new(raw);
    let (Some(parent), Some(name)) = (raw_path.parent(), raw_path.file_name()) else {
        return Err(app_invalid_params("path has no parent"));
    };
    let parent = resolve(&parent.to_string_lossy())?;
    let p = parent.join(name);
    if super::paths::has_dot_segment(raw) {
        return Err(app_invalid_params("path segments must not be . or .."));
    }
    let root = check_access(ctx.policy, ctx.roots, &p, Access::Write)?
        .path
        .clone();
    if ctx.roots.iter().any(|r| r.path == p) {
        return Err(outside_root("outside-root", &p));
    }
    let recursive = super::opt_bool(params, "recursive")?;
    let Ok(meta) = std::fs::symlink_metadata(&p) else {
        return Ok(json!({ "deleted": false }));
    };
    if meta.is_dir() {
        // A recursive delete must not take a blocked or unreachable
        // sensitive subtree with it.
        if ctx.policy.touches_blocked(&p) {
            return Err(outside_root("blocked", &p));
        }
        if !ctx.policy.root_reaches(&root, &p) {
            return Err(outside_root("blocked", &p));
        }
        if recursive {
            std::fs::remove_dir_all(&p).map_err(|e| io_error(&e))?;
        } else {
            let empty = std::fs::read_dir(&p)
                .map_err(|e| io_error(&e))?
                .next()
                .is_none();
            if !empty {
                return Err(app_invalid_params(
                    "the directory is not empty; pass recursive: true",
                ));
            }
            std::fs::remove_dir(&p).map_err(|e| io_error(&e))?;
        }
    } else {
        std::fs::remove_file(&p).map_err(|e| io_error(&e))?;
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
}
