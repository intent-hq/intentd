//! Path rules of the M3 privileged capabilities (PROTOCOL §5.60 "Blocked
//! paths", "Path resolution"): which host paths an app can never reach,
//! which it reaches only through a root at or inside them, and how a
//! `path` / `cwd` param resolves to the one canonical path every check and
//! every open uses.

use std::path::{Component, Path, PathBuf};

use intent_core::apps::AppError;
use intent_core::Error;
use serde_json::json;

/// The longest `path` / `cwd` / fs entry, in bytes.
pub(crate) const MAX_PATH_BYTES: usize = 4096;

/// Home-relative sensitive paths (§5.60 "Blocked paths"). A broader root
/// never reaches them; only a root at or inside one does.
const SENSITIVE: &[&str] = &[
    ".ssh",
    ".aws",
    ".gnupg",
    ".kube",
    ".azure",
    ".docker",
    ".config/gcloud",
    ".netrc",
    ".git-credentials",
    ".npmrc",
    ".pypirc",
];

/// Windows sensitive paths under the home directory (§5.60 "Blocked
/// paths"): the Credential Manager, DPAPI and Vault stores.
#[cfg(windows)]
const SENSITIVE_WINDOWS: &[&str] = &[
    "AppData/Roaming/Microsoft/Credentials",
    "AppData/Roaming/Microsoft/Protect",
    "AppData/Roaming/Microsoft/Vault",
    "AppData/Local/Microsoft/Credentials",
    "AppData/Local/Microsoft/Vault",
];

/// `std::fs::canonicalize`, in the drive-letter form on Windows (`C:\…`,
/// not `\\?\C:\…`) whenever that form names the same path (§5.60
/// "Windows paths").
pub(crate) fn canonicalize(p: &Path) -> std::io::Result<PathBuf> {
    let c = std::fs::canonicalize(p)?;
    #[cfg(windows)]
    let c = dunce::simplified(&c).to_path_buf();
    Ok(c)
}

/// The form of `p` that path comparisons use: on Windows without the
/// `\\?\` prefix, with one separator and in lower case (NTFS names
/// compare case-insensitively); unchanged elsewhere.
#[cfg(windows)]
fn key(p: &Path) -> PathBuf {
    let s = dunce::simplified(p).to_string_lossy().replace('/', "\\");
    PathBuf::from(s.to_lowercase())
}

#[cfg(not(windows))]
fn key(p: &Path) -> std::borrow::Cow<'_, Path> {
    std::borrow::Cow::Borrowed(p)
}

/// `p` is `base` or inside it (component-wise; case-insensitive on
/// Windows).
pub(crate) fn within(p: &Path, base: &Path) -> bool {
    key(p).starts_with(key(base))
}

/// `a` and `b` name the same path (case-insensitive on Windows).
pub(crate) fn same_path(a: &Path, b: &Path) -> bool {
    key(a) == key(b)
}

/// A path as results and errors show it (the drive-letter form on
/// Windows).
pub(crate) fn shown(p: &Path) -> String {
    #[cfg(windows)]
    let p = dunce::simplified(p);
    p.to_string_lossy().into_owned()
}

/// `path-outside-root` with `reason` `"outside-root"` or `"blocked"`.
pub(crate) fn outside_root(reason: &str, path: &Path) -> Error {
    let shown = shown(path);
    AppError::params(
        "path-outside-root",
        format!("path outside the granted roots ({reason}): {shown}"),
        json!({ "reason": reason, "path": shown }),
    )
    .into_error()
}

/// The access a path needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    Read,
    Write,
}

/// A granted root: a canonical directory (or, for a session file grant, one
/// file) and its access.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Root {
    pub(crate) path: PathBuf,
    pub(crate) access: Access,
}

/// The daemon's blocked and sensitive paths. Built once per daemon.
#[derive(Debug, Clone)]
pub(crate) struct PathPolicy {
    /// Canonical where they exist, literal otherwise (a path that appears
    /// later is still refused by prefix).
    blocked: Vec<PathBuf>,
    sensitive: Vec<PathBuf>,
    home: Option<PathBuf>,
}

/// `p` canonicalized when it exists, else made absolute as given; both
/// forms are kept so a symlinked parent (macOS `/var` → `/private/var`)
/// cannot hide a blocked path.
fn both_forms(p: &Path) -> Vec<PathBuf> {
    let mut out = vec![p.to_path_buf()];
    if let Ok(c) = canonicalize(p) {
        if c != p {
            out.push(c);
        }
    } else if let Some((parent, name)) = p.parent().zip(p.file_name()) {
        if let Ok(c) = canonicalize(parent) {
            let joined = c.join(name);
            if joined != p {
                out.push(joined);
            }
        }
    }
    out
}

impl PathPolicy {
    /// The daemon's policy: `data_dir` (the app library, the database, the
    /// socket and pid file and every token file under it), the resolved
    /// config file, the `intentd` project directories of this user, and
    /// every path an `INTENTD_*_DIR` / `_PATH` / `_CONFIG` / `_FILE` /
    /// `_SOCKET` variable names.
    pub(crate) fn for_daemon(data_dir: Option<&Path>) -> Self {
        let mut blocked: Vec<PathBuf> = Vec::new();
        if let Some(d) = data_dir {
            blocked.push(d.to_path_buf());
        }
        if let Ok(config) = intent_core::config::resolve_config_path() {
            blocked.push(config);
        }
        if let Some(dirs) = directories::ProjectDirs::from("", "", "intentd") {
            blocked.push(dirs.data_dir().to_path_buf());
            blocked.push(dirs.data_local_dir().to_path_buf());
            blocked.push(dirs.config_dir().to_path_buf());
            blocked.push(dirs.cache_dir().to_path_buf());
            if let Some(state) = dirs.state_dir() {
                blocked.push(state.to_path_buf());
            }
            if let Some(runtime) = dirs.runtime_dir() {
                blocked.push(runtime.to_path_buf());
            }
        }
        for (key, value) in std::env::vars_os() {
            let key = key.to_string_lossy();
            let names_a_path = ["_DIR", "_PATH", "_CONFIG", "_FILE", "_SOCKET"]
                .iter()
                .any(|suffix| key.ends_with(suffix));
            if key.starts_with("INTENTD_") && names_a_path && !value.is_empty() {
                let p = PathBuf::from(&value);
                if p.is_absolute() {
                    blocked.push(p);
                }
            }
        }
        // The daemon's file secret store (`~/intent/.secrets.json`, its
        // legacy name, or the `INTENTD_SECRETS_FILE` override above).
        let home = home_dir();
        if let Some(h) = &home {
            blocked.push(h.join("intent/.secrets.json"));
            blocked.push(h.join("intent/secrets.json"));
        }
        Self::new(&blocked, home)
    }

    pub(crate) fn new(blocked: &[PathBuf], home: Option<PathBuf>) -> Self {
        let blocked = blocked
            .iter()
            .filter(|p| p.is_absolute())
            .flat_map(|p| both_forms(p))
            .collect();
        let mut sensitive: Vec<PathBuf> = Vec::new();
        if let Some(h) = &home {
            for rel in SENSITIVE {
                sensitive.extend(both_forms(&h.join(rel)));
            }
            if cfg!(target_os = "macos") {
                sensitive.extend(both_forms(&h.join("Library/Keychains")));
            }
            #[cfg(windows)]
            for rel in SENSITIVE_WINDOWS {
                sensitive.extend(both_forms(&h.join(rel)));
            }
        }
        Self {
            blocked,
            sensitive,
            home,
        }
    }

    /// This policy plus `extra` blocked paths (a session's
    /// `hostBlockedPaths`).
    pub(crate) fn with_blocked(&self, extra: &[PathBuf]) -> Self {
        let mut out = self.clone();
        out.blocked.extend(
            extra
                .iter()
                .filter(|p| p.is_absolute())
                .flat_map(|p| both_forms(p)),
        );
        out
    }

    pub(crate) fn home(&self) -> Option<&Path> {
        self.home.as_deref()
    }

    /// `p` is a blocked path or inside one.
    pub(crate) fn is_blocked(&self, p: &Path) -> bool {
        self.blocked.iter().any(|b| within(p, b))
    }

    /// `p` is a blocked path, inside one, or an ancestor of one.
    pub(crate) fn touches_blocked(&self, p: &Path) -> bool {
        self.blocked.iter().any(|b| within(p, b) || within(b, p))
    }

    /// `p` is a sensitive path or inside one.
    pub(crate) fn is_sensitive(&self, p: &Path) -> bool {
        self.sensitive.iter().any(|s| within(p, s))
    }

    /// Whether `p` contains a sensitive path that `root` does not reach
    /// (a recursive delete of `p` would remove it).
    pub(crate) fn cuts_sensitive(&self, root: &Path, p: &Path) -> bool {
        self.sensitive
            .iter()
            .any(|s| within(s, p) && !within(root, s))
    }

    /// Whether `root` reaches `p` (which is inside it): no blocked subtree,
    /// and no sensitive subtree unless the root itself is at or inside it.
    pub(crate) fn root_reaches(&self, root: &Path, p: &Path) -> bool {
        within(p, root)
            && !self.is_blocked(p)
            && self
                .sensitive
                .iter()
                .all(|s| !within(p, s) || within(root, s))
    }

    /// `~/x` → `<home>/x`; other entries unchanged.
    pub(crate) fn expand(&self, entry: &str) -> Option<PathBuf> {
        match entry.strip_prefix("~/") {
            Some(rest) => self.home.as_ref().map(|h| h.join(rest)),
            None => Some(PathBuf::from(entry)),
        }
    }

    /// An approval root or a session grant (§5.60 "Approving scopes",
    /// "Session path grants"): canonical, existing, and not a blocked path
    /// or inside one. `dir_only` (an approval root) also refuses a
    /// non-directory.
    pub(crate) fn canonical_root(&self, raw: &Path, dir_only: bool) -> Result<PathBuf, Error> {
        check_raw(raw)?;
        let canon = canonicalize(raw).map_err(|_| outside_root("outside-root", raw))?;
        if dir_only && !canon.is_dir() {
            return Err(outside_root("outside-root", &canon));
        }
        // A root that is or is inside a blocked path is refused; a root
        // that contains one stays valid and the blocked subtree is cut out
        // at call time.
        if self.is_blocked(&canon) {
            return Err(outside_root("blocked", &canon));
        }
        Ok(canon)
    }
}

fn home_dir() -> Option<PathBuf> {
    directories::BaseDirs::new().map(|b| b.home_dir().to_path_buf())
}

/// An absolute path of at most 4096 bytes without NUL (and on Windows
/// without a stream, trailing-dot or device-name segment).
fn check_raw(p: &Path) -> Result<(), Error> {
    let s = p.to_string_lossy();
    if !p.is_absolute() || s.len() > MAX_PATH_BYTES || s.contains('\0') {
        return Err(intent_core::apps::app_invalid_params(
            "path must be an absolute path of at most 4096 bytes without NUL",
        ));
    }
    #[cfg(windows)]
    for comp in p.components() {
        if let Component::Normal(name) = comp {
            if !is_plain_windows_name(&name.to_string_lossy()) {
                return Err(intent_core::apps::app_invalid_params(
                    "a path segment names a stream or a device, or ends with a dot or space",
                ));
            }
        }
    }
    Ok(())
}

/// A Windows name that Win32 does not reinterpret (§5.60 "Windows
/// paths"): no `:` (an alternate data stream), no trailing dot or space
/// (Win32 strips them), and not a reserved device name, with or without an
/// extension.
#[cfg(any(windows, test))]
fn is_plain_windows_name(name: &str) -> bool {
    if name.contains(':') || name.ends_with('.') || name.ends_with(' ') {
        return false;
    }
    let stem = name
        .split('.')
        .next()
        .unwrap_or("")
        .trim_end()
        .to_ascii_uppercase();
    let device = matches!(
        stem.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) || ((stem.starts_with("COM") || stem.starts_with("LPT"))
        && stem.len() == 4
        && stem.as_bytes()[3].is_ascii_digit());
    !device
}

/// Resolve a `path` / `cwd` param (§5.60 "Path resolution"): `realpath`
/// when it exists; else the nearest existing ancestor's `realpath` plus the
/// rest, whose segments must be plain names. Never touches the target.
pub(crate) fn resolve(raw: &str) -> Result<PathBuf, Error> {
    let p = Path::new(raw);
    check_raw(p)?;
    if has_dot_segment(raw) {
        return Err(intent_core::apps::app_invalid_params(
            "path segments must not be . or ..",
        ));
    }
    if let Ok(c) = canonicalize(p) {
        return Ok(c);
    }
    let mut rest: Vec<std::ffi::OsString> = Vec::new();
    let mut cur = p.to_path_buf();
    loop {
        let Some(name) = cur.file_name().map(std::ffi::OsStr::to_os_string) else {
            return Err(intent_core::apps::app_invalid_params(
                "path segments must not be . or ..",
            ));
        };
        rest.push(name);
        if !cur.pop() {
            return Err(outside_root("outside-root", p));
        }
        if let Ok(base) = canonicalize(&cur) {
            let mut out = base;
            for seg in rest.iter().rev() {
                let mut parts = Path::new(seg).components();
                if !matches!(
                    (parts.next(), parts.next()),
                    (Some(Component::Normal(_)), None)
                ) {
                    return Err(intent_core::apps::app_invalid_params(
                        "path segments must not be . or ..",
                    ));
                }
                out.push(seg);
            }
            return Ok(out);
        }
    }
}

/// Whether `raw` has a `.` or `..` segment (refused before resolution so a
/// lexical `..` never walks out of a missing directory).
pub(crate) fn has_dot_segment(raw: &str) -> bool {
    raw.split(['/', '\\']).any(|s| s == "." || s == "..")
}

/// Find the root in `roots` that grants `access` to the resolved `p`.
/// Read access needs a read root; write access needs a write root.
pub(crate) fn check_access<'a>(
    policy: &PathPolicy,
    roots: &'a [Root],
    p: &Path,
    access: Access,
) -> Result<&'a Root, Error> {
    if policy.is_blocked(p) {
        return Err(outside_root("blocked", p));
    }
    let mut best: Option<&Root> = None;
    for root in roots.iter().filter(|r| r.access == access) {
        if within(p, &root.path) {
            if !policy.root_reaches(&root.path, p) {
                continue;
            }
            best = Some(root);
            break;
        }
    }
    best.ok_or_else(|| {
        let reason = if roots.iter().any(|r| within(p, &r.path)) && policy.is_sensitive(p) {
            "blocked"
        } else {
            "outside-root"
        };
        outside_root(reason, p)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(dir: &Path) -> PathPolicy {
        PathPolicy::new(&[dir.join("data")], Some(dir.join("home")))
    }

    #[test]
    fn blocked_and_sensitive_paths_are_cut_out_of_broader_roots() {
        let dir = tempfile::tempdir().unwrap();
        let base = canonicalize(dir.path()).unwrap();
        std::fs::create_dir_all(base.join("data/apps")).unwrap();
        std::fs::create_dir_all(base.join("home/.ssh")).unwrap();
        std::fs::create_dir_all(base.join("home/docs")).unwrap();
        let p = policy(&base);
        let roots = vec![Root {
            path: base.clone(),
            access: Access::Read,
        }];
        assert!(check_access(&p, &roots, &base.join("home/docs/a"), Access::Read).is_ok());
        let e = check_access(&p, &roots, &base.join("data/apps/x"), Access::Read).unwrap_err();
        assert!(e.to_string().contains("blocked"), "{e}");
        assert!(check_access(&p, &roots, &base.join("home/.ssh/id"), Access::Read).is_err());
        // A write root does not give read access.
        assert!(check_access(&p, &roots, &base.join("home/docs/a"), Access::Write).is_err());
        // A root at the sensitive path reaches it.
        let ssh = vec![Root {
            path: base.join("home/.ssh"),
            access: Access::Read,
        }];
        assert!(check_access(&p, &ssh, &base.join("home/.ssh/id"), Access::Read).is_ok());
        // Approval roots: inside a blocked path is refused; a root that
        // contains one is valid (the blocked subtree is cut out).
        assert!(p.canonical_root(&base, true).is_ok());
        assert!(p.canonical_root(&base.join("data/apps"), true).is_err());
        assert!(p.canonical_root(&base.join("home/docs"), true).is_ok());
        assert!(p.canonical_root(&base.join("home/missing"), true).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_out_of_the_root_resolves_outside_it() {
        let dir = tempfile::tempdir().unwrap();
        let base = std::fs::canonicalize(dir.path()).unwrap();
        std::fs::create_dir_all(base.join("root")).unwrap();
        std::fs::create_dir_all(base.join("outside")).unwrap();
        std::fs::write(base.join("outside/secret"), b"s").unwrap();
        std::os::unix::fs::symlink(base.join("outside"), base.join("root/link")).unwrap();
        let p = PathPolicy::new(&[], None);
        let roots = vec![Root {
            path: base.join("root"),
            access: Access::Read,
        }];
        let resolved = resolve(base.join("root/link/secret").to_str().unwrap()).unwrap();
        assert_eq!(resolved, base.join("outside/secret"));
        let e = check_access(&p, &roots, &resolved, Access::Read).unwrap_err();
        assert!(e.to_string().contains("outside-root"), "{e}");
        // A missing leaf under a symlinked dir resolves through it too.
        let missing = resolve(base.join("root/link/new.txt").to_str().unwrap()).unwrap();
        assert_eq!(missing, base.join("outside/new.txt"));
        assert!(check_access(&p, &roots, &missing, Access::Read).is_err());
    }

    #[test]
    fn windows_names_that_win32_reinterprets_are_refused() {
        for ok in ["a.txt", ".ssh", "console", "COM10", "file name", "LPT"] {
            assert!(is_plain_windows_name(ok), "{ok}");
        }
        for bad in [
            "a.txt:s", "con.d", "a::$DATA", "dot.", "space ", "CON", "nul.txt", "Com1", "lpt9.log",
            "AUX .x",
        ] {
            assert!(!is_plain_windows_name(bad), "{bad}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_comparisons_ignore_case_and_the_verbatim_prefix() {
        assert!(within(
            Path::new(r"C:\Users\Me\.SSH\id"),
            Path::new(r"\\?\c:\users\me\.ssh")
        ));
        assert!(same_path(Path::new(r"C:/Data"), Path::new(r"c:\data")));
        assert!(!within(
            Path::new(r"C:\Users\Mex"),
            Path::new(r"C:\Users\Me")
        ));
        assert_eq!(shown(Path::new(r"\\?\C:\a")), r"C:\a");
        let home = PathBuf::from(r"C:\Users\Me");
        let p = PathPolicy::new(&[], Some(home.clone()));
        assert!(p.is_sensitive(&home.join(r"APPDATA\Roaming\Microsoft\Credentials\x")));
        assert!(p.is_sensitive(Path::new(r"c:\users\me\.ssh")));
        assert!(!p.is_sensitive(&home.join("AppData/Roaming/Code")));
    }

    #[test]
    fn resolve_refuses_relative_and_dot_segments() {
        assert!(resolve("relative/path").is_err());
        assert!(has_dot_segment("/a/../b"));
        assert!(!has_dot_segment("/a/b.c"));
    }
}
