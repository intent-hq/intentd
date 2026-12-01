//! Permission scopes of the M3 privileged capabilities (PROTOCOL §5.60
//! "Permission scopes", "Risk tiers", "Approving scopes").
//!
//! A manifest's `permissions.scopes` is parsed into [`Scopes`] (defaults
//! filled in). `app.approve`'s `grantedScopes` is checked against it into
//! the stored [`Scopes`] grant: a subset of the request, with fs entries as
//! canonical absolute paths. [`risk`] computes `App.risk` and the critical
//! flags the approval must acknowledge.

use std::collections::BTreeMap;
use std::path::PathBuf;

use intent_core::apps::{
    app_invalid_params, AppError, APP_FEATURE_EXEC, APP_FEATURE_FS_READ, APP_FEATURE_FS_WRITE,
    APP_FEATURE_NETWORK, APP_FEATURE_SECRETS, APP_LEVEL3_FEATURES,
};
use intent_core::Error;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use super::paths::{PathPolicy, MAX_PATH_BYTES};

/// The `$USER_PICK` fs entry: a folder the user picks in the host picker.
pub(crate) const USER_PICK: &str = "$USER_PICK";
/// The binding command entry for shell calls.
pub(crate) const SHELL_BINDING: &str = "$SHELL";
/// At most this many picked folders replace one `$USER_PICK` at approval.
const MAX_PICKS: usize = 8;
const HTTP_METHODS: &[&str] = &["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"];
const CWD_MODES: &[&str] = &["temp", "approved-dirs", "any"];

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Scopes {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) network: Option<NetworkScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) exec: Option<ExecScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) fs: Option<FsScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) secrets: Option<SecretsScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) open_external: Option<OpenExternalScope>,
}

impl Scopes {
    pub(crate) fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct NetworkScope {
    pub(crate) origins: Vec<String>,
    pub(crate) methods: Vec<String>,
    pub(crate) allow_private_net: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ExecScope {
    pub(crate) commands: Vec<String>,
    pub(crate) allow_shell: bool,
    pub(crate) cwd_mode: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FsScope {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) read: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) write: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SecretsScope {
    pub(crate) names: Vec<String>,
    #[serde(default)]
    pub(crate) bindings: BTreeMap<String, Binding>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Binding {
    pub(crate) origins: Vec<String>,
    pub(crate) commands: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OpenExternalScope {
    pub(crate) schemes: Vec<String>,
}

/// `executionPolicy` (§5.60 "Approving scopes").
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ExecutionPolicy {
    pub(crate) exec: String,
}

impl ExecutionPolicy {
    pub(crate) fn prompts(&self) -> bool {
        self.exec == "prompt-each-time"
    }
}

/// `App.risk`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct Risk {
    pub(crate) tier: &'static str,
    pub(crate) flags: Vec<&'static str>,
}

// ---------------------------------------------------------------------------
// Manifest
// ---------------------------------------------------------------------------

fn invalid_manifest(detail: impl Into<String>, field: &str) -> Error {
    let detail = detail.into();
    AppError::params(
        "invalid-manifest",
        format!("invalid manifest: {detail}"),
        json!({ "detail": detail, "field": field }),
    )
    .into_error()
}

fn keys(obj: &Map<String, Value>, allowed: &[&str], at: &str) -> Result<(), Error> {
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(invalid_manifest(
                format!("unknown key {key:?}"),
                &format!("{at}/{}", key.replace('~', "~0").replace('/', "~1")),
            ));
        }
    }
    Ok(())
}

fn object<'a>(v: &'a Value, field: &str) -> Result<&'a Map<String, Value>, Error> {
    v.as_object()
        .ok_or_else(|| invalid_manifest("must be an object", field))
}

/// A list of unique strings, `min..=max` entries, each checked by `item`.
fn string_list(
    obj: &Map<String, Value>,
    key: &str,
    at: &str,
    range: std::ops::RangeInclusive<usize>,
    item: impl Fn(&str) -> bool,
) -> Result<Option<Vec<String>>, Error> {
    let field = format!("{at}/{key}");
    let Some(v) = obj.get(key) else {
        return Ok(None);
    };
    let Some(items) = v.as_array() else {
        return Err(invalid_manifest(format!("{key} must be an array"), &field));
    };
    if !range.contains(&items.len()) {
        return Err(invalid_manifest(
            format!("{key} needs {}–{} entries", range.start(), range.end()),
            &field,
        ));
    }
    let mut out: Vec<String> = Vec::with_capacity(items.len());
    for (i, it) in items.iter().enumerate() {
        let at_i = format!("{field}/{i}");
        let Some(s) = it.as_str() else {
            return Err(invalid_manifest("an entry must be a string", &at_i));
        };
        if !item(s) {
            return Err(invalid_manifest(format!("invalid entry {s:?}"), &at_i));
        }
        if out.iter().any(|o| o == s) {
            return Err(invalid_manifest(format!("duplicate entry {s:?}"), &at_i));
        }
        out.push(s.to_owned());
    }
    Ok(Some(out))
}

fn bool_key(obj: &Map<String, Value>, key: &str, at: &str) -> Result<bool, Error> {
    match obj.get(key) {
        None => Ok(false),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(invalid_manifest(
            format!("{key} must be a boolean"),
            &format!("{at}/{key}"),
        )),
    }
}

/// `"*"` alone is checked by the caller; this is one origin entry. The
/// written form must also equal its WHATWG origin serialization (no
/// trailing dot, upper case, non-canonical IPv4 or IPv6 forms).
pub(crate) fn is_origin_pattern(s: &str) -> bool {
    if parse_origin(s, true).is_none() {
        return false;
    }
    let probe = s.replacen("://*.", "://x.", 1);
    reqwest::Url::parse(&probe).is_ok_and(|u| u.origin().ascii_serialization() == probe)
}

/// The platform-independent absolute path syntax (§5.60 "fs entry"):
/// `/…`, or a drive form `X:\…` / `X:/…`.
pub(crate) fn is_absolute_syntax(s: &str) -> bool {
    let b = s.as_bytes();
    s.starts_with('/')
        || (b.len() >= 3
            && b[0].is_ascii_alphabetic()
            && b[1] == b':'
            && matches!(b[2], b'\\' | b'/'))
}

/// An origin `scheme://host[:port]` (§5.60 "Origin"). `wildcard` allows a
/// leading `*.` label. Returns `(scheme, host, port)` with the port only
/// when written.
fn parse_origin(s: &str, wildcard: bool) -> Option<(&str, &str, Option<u16>)> {
    let (scheme, rest) = s.split_once("://")?;
    if scheme != "https" && scheme != "http" {
        return None;
    }
    if rest.is_empty() || rest.contains(['/', '?', '#', '@', '\\']) {
        return None;
    }
    let (host, port) = if let Some(v6) = rest.strip_prefix('[') {
        let (inner, after) = v6.split_once(']')?;
        inner.parse::<std::net::Ipv6Addr>().ok()?;
        let port = match after {
            "" => None,
            p => Some(p.strip_prefix(':')?),
        };
        (&rest[..inner.len() + 2], port)
    } else {
        match rest.rsplit_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (rest, None),
        }
    };
    let port = match port {
        None => None,
        Some(p) => {
            if p.is_empty() || p.starts_with('0') || !p.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let n: u16 = p.parse().ok()?;
            if n == 0 || (scheme == "https" && n == 443) || (scheme == "http" && n == 80) {
                return None;
            }
            Some(n)
        }
    };
    if host.is_empty() || host.len() > 253 {
        return None;
    }
    if !host.starts_with('[') && host.parse::<std::net::Ipv4Addr>().is_err() {
        let name = match host.strip_prefix("*.") {
            Some(rest) if wildcard => {
                // `*.` cannot be followed by a one-label public suffix.
                if !rest.contains('.') {
                    return None;
                }
                rest
            }
            _ => host,
        };
        let labels_ok = name.split('.').all(|l| {
            !l.is_empty()
                && l.len() <= 63
                && !l.starts_with('-')
                && !l.ends_with('-')
                && l.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        });
        // An all-digit last label is a malformed IPv4 address, not a name.
        let last_numeric = name
            .rsplit('.')
            .next()
            .is_some_and(|l| l.bytes().all(|b| b.is_ascii_digit()));
        if !labels_ok || last_numeric {
            return None;
        }
    }
    Some((scheme, host, port))
}

/// Whether origin pattern `pattern` (or `"*"`) matches the request origin
/// of `url`. `url` must be an absolute http(s) URL.
pub(crate) fn origin_matches(pattern: &str, url: &reqwest::Url) -> bool {
    if pattern == "*" {
        return true;
    }
    let Some((scheme, host, port)) = parse_origin(pattern, true) else {
        return false;
    };
    if url.scheme() != scheme {
        return false;
    }
    let url_port = url.port();
    if url_port != port {
        return false;
    }
    let Some(url_host) = url.host_str() else {
        return false;
    };
    match host.strip_prefix("*.") {
        Some(suffix) => url_host
            .strip_suffix(suffix)
            .is_some_and(|head| head.len() > 1 && head.ends_with('.')),
        None => {
            if host.starts_with('[') {
                host.trim_matches(['[', ']'])
                    .parse::<std::net::Ipv6Addr>()
                    .ok()
                    == url_host
                        .trim_matches(['[', ']'])
                        .parse::<std::net::Ipv6Addr>()
                        .ok()
            } else {
                url_host == host
            }
        }
    }
}

/// One `exec.commands` entry (§5.60 "Command"), `"*"` excluded.
pub(crate) fn is_command_entry(s: &str) -> bool {
    if s.contains('\0') {
        return false;
    }
    if is_absolute_syntax(s) {
        return s.len() <= MAX_PATH_BYTES;
    }
    is_program_name(s)
}

pub(crate) fn is_program_name(s: &str) -> bool {
    !s.is_empty()
        && s.chars().count() <= 255
        && s != "."
        && s != ".."
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'+' | b'-'))
}

/// One fs entry (§5.60 "fs entry"), `$USER_PICK` excluded.
fn is_fs_entry(s: &str) -> bool {
    s.len() <= MAX_PATH_BYTES
        && !s.contains('\0')
        && (s.starts_with("~/") || is_absolute_syntax(s))
        && !s.split(['/', '\\']).any(|seg| seg == "..")
}

fn star_alone(list: &[String], field: &str) -> Result<(), Error> {
    if list.len() > 1 && list.iter().any(|o| o == "*") {
        return Err(invalid_manifest("\"*\" must be the only entry", field));
    }
    Ok(())
}

/// Parse `permissions.scopes` (§5.60 "Permission scopes") against the
/// manifest's `level` and sorted `features`. Fills the defaults.
pub(crate) fn parse_manifest_scopes(
    perms: &Map<String, Value>,
    level: u8,
    features: &[String],
) -> Result<Scopes, Error> {
    const AT: &str = "/permissions/scopes";
    let has = |f: &str| features.iter().any(|x| x == f);
    let mut scopes = Scopes::default();
    let obj = match perms.get("scopes") {
        None => None,
        Some(v) => Some(object(v, AT)?),
    };
    let empty = Map::new();
    let obj = obj.unwrap_or(&empty);
    keys(
        obj,
        &["network", "exec", "fs", "secrets", "openExternal"],
        AT,
    )?;
    if level < 3 {
        if let Some(k) = obj.keys().find(|k| *k != "openExternal") {
            return Err(invalid_manifest(
                "a level 1 or 2 app may have only the openExternal scope",
                &format!("{AT}/{k}"),
            ));
        }
    }
    // Every dangerous feature needs its scope; every scope needs its feature.
    for (feature, key) in [
        (APP_FEATURE_NETWORK, "network"),
        (APP_FEATURE_EXEC, "exec"),
        (APP_FEATURE_SECRETS, "secrets"),
    ] {
        match (has(feature), obj.contains_key(key)) {
            (true, false) => {
                return Err(invalid_manifest(
                    format!("the {feature} feature needs scopes.{key}"),
                    AT,
                ))
            }
            (false, true) => {
                return Err(invalid_manifest(
                    format!("scopes.{key} needs the {feature} feature"),
                    &format!("{AT}/{key}"),
                ))
            }
            _ => {}
        }
    }
    if obj.contains_key("openExternal") && !has("openExternal") {
        return Err(invalid_manifest(
            "scopes.openExternal needs the openExternal feature",
            &format!("{AT}/openExternal"),
        ));
    }
    let (fs_read, fs_write) = (has(APP_FEATURE_FS_READ), has(APP_FEATURE_FS_WRITE));
    if (fs_read || fs_write) != obj.contains_key("fs") {
        return Err(invalid_manifest(
            if obj.contains_key("fs") {
                "scopes.fs needs the fsRead or fsWrite feature"
            } else {
                "the fsRead and fsWrite features need scopes.fs"
            },
            &if obj.contains_key("fs") {
                format!("{AT}/fs")
            } else {
                AT.to_owned()
            },
        ));
    }

    if let Some(v) = obj.get("network") {
        let at = format!("{AT}/network");
        let n = object(v, &at)?;
        keys(n, &["origins", "methods", "allowPrivateNet"], &at)?;
        let origins = string_list(n, "origins", &at, 1..=64, |s| {
            s == "*" || is_origin_pattern(s)
        })?
        .ok_or_else(|| invalid_manifest("origins is required", &format!("{at}/origins")))?;
        star_alone(&origins, &format!("{at}/origins"))?;
        let methods = string_list(n, "methods", &at, 1..=HTTP_METHODS.len(), |s| {
            HTTP_METHODS.contains(&s)
        })?
        .unwrap_or_else(|| vec!["GET".into(), "HEAD".into()]);
        scopes.network = Some(NetworkScope {
            origins,
            methods,
            allow_private_net: bool_key(n, "allowPrivateNet", &at)?,
        });
    }
    if let Some(v) = obj.get("exec") {
        let at = format!("{AT}/exec");
        let e = object(v, &at)?;
        keys(e, &["commands", "allowShell", "cwdMode"], &at)?;
        let commands = string_list(e, "commands", &at, 1..=64, |s| {
            s == "*" || is_command_entry(s)
        })?
        .ok_or_else(|| invalid_manifest("commands is required", &format!("{at}/commands")))?;
        star_alone(&commands, &format!("{at}/commands"))?;
        let cwd_mode = match e.get("cwdMode") {
            None => "temp".to_owned(),
            Some(Value::String(m)) if CWD_MODES.contains(&m.as_str()) => m.clone(),
            Some(_) => {
                return Err(invalid_manifest(
                    "cwdMode must be temp, approved-dirs or any",
                    &format!("{at}/cwdMode"),
                ))
            }
        };
        scopes.exec = Some(ExecScope {
            commands,
            allow_shell: bool_key(e, "allowShell", &at)?,
            cwd_mode,
        });
    }
    if let Some(v) = obj.get("fs") {
        let at = format!("{AT}/fs");
        let f = object(v, &at)?;
        keys(f, &["read", "write"], &at)?;
        let mut lists: [Option<Vec<String>>; 2] = [None, None];
        for (i, (key, needed)) in [("read", fs_read), ("write", fs_write)].iter().enumerate() {
            let field = format!("{at}/{key}");
            let list = string_list(f, key, &at, 1..=32, |s| s == USER_PICK || is_fs_entry(s))?;
            match (&list, needed) {
                (None, true) => {
                    return Err(invalid_manifest(format!("fs.{key} is required"), &field))
                }
                (Some(_), false) => {
                    return Err(invalid_manifest(
                        format!(
                            "fs.{key} needs the {} feature",
                            if *key == "read" { "fsRead" } else { "fsWrite" }
                        ),
                        &field,
                    ))
                }
                _ => {}
            }
            lists[i] = list;
        }
        let [read, write] = lists;
        scopes.fs = Some(FsScope { read, write });
    }
    if let Some(v) = obj.get("secrets") {
        let at = format!("{AT}/secrets");
        let s = object(v, &at)?;
        keys(s, &["names", "bindings"], &at)?;
        let names = string_list(s, "names", &at, 1..=16, |n| {
            crate::secret_requests::validate_secret_name(n).is_ok()
        })?
        .ok_or_else(|| invalid_manifest("names is required", &format!("{at}/names")))?;
        let mut bindings = BTreeMap::new();
        if let Some(b) = s.get("bindings") {
            let bat = format!("{at}/bindings");
            for (name, spec) in object(b, &bat)? {
                let nat = format!("{bat}/{name}");
                if !names.contains(name) {
                    return Err(invalid_manifest("a binding key must be in names", &nat));
                }
                let spec = object(spec, &nat)?;
                keys(spec, &["origins", "commands"], &nat)?;
                let net = scopes.network.as_ref();
                let exe = scopes.exec.as_ref();
                let origins = string_list(spec, "origins", &nat, 0..=64, |o| {
                    net.is_some_and(|n| n.origins.iter().any(|x| x == o))
                })?
                .unwrap_or_default();
                let commands = string_list(spec, "commands", &nat, 0..=65, |c| {
                    c == SHELL_BINDING || exe.is_some_and(|e| e.commands.iter().any(|x| x == c))
                })?
                .unwrap_or_default();
                bindings.insert(name.clone(), Binding { origins, commands });
            }
        }
        scopes.secrets = Some(SecretsScope { names, bindings });
    }
    if let Some(v) = obj.get("openExternal") {
        let at = format!("{AT}/openExternal");
        let o = object(v, &at)?;
        keys(o, &["schemes"], &at)?;
        let schemes = string_list(o, "schemes", &at, 1..=2, |s| s == "https" || s == "mailto")?
            .ok_or_else(|| invalid_manifest("schemes is required", &format!("{at}/schemes")))?;
        scopes.open_external = Some(OpenExternalScope { schemes });
    } else if has("openExternal") {
        // The default applied (`permissions.scopes` carries the defaults).
        scopes.open_external = Some(OpenExternalScope {
            schemes: vec!["https".into()],
        });
    }
    Ok(scopes)
}

// ---------------------------------------------------------------------------
// Risk
// ---------------------------------------------------------------------------

/// The critical flags (§5.60 "Risk tiers") of `scopes`, sorted.
pub(crate) fn critical_flags(scopes: &Scopes, policy: &PathPolicy) -> Vec<&'static str> {
    let mut flags = Vec::new();
    if let Some(n) = &scopes.network {
        if n.origins == ["*"] {
            flags.push("network-any-origin");
        }
        if n.allow_private_net {
            flags.push("network-private");
        }
    }
    if let Some(e) = &scopes.exec {
        if e.commands == ["*"] {
            flags.push("exec-any-command");
        }
        if e.allow_shell {
            flags.push("exec-shell");
        }
        if e.cwd_mode == "any" {
            flags.push("exec-cwd-any");
        }
    }
    if let Some(f) = &scopes.fs {
        let expanded = |list: &Option<Vec<String>>| -> Vec<PathBuf> {
            list.iter()
                .flatten()
                .filter(|e| *e != USER_PICK)
                .filter_map(|e| policy.expand(e))
                .collect()
        };
        let (read, write) = (expanded(&f.read), expanded(&f.write));
        let broad = write.iter().any(|p| {
            p.parent().is_none() || policy.home().is_some_and(|h| super::paths::within(h, p))
        });
        if broad {
            flags.push("fs-write-broad");
        }
        if read
            .iter()
            .chain(write.iter())
            .any(|p| policy.is_sensitive(p))
        {
            flags.push("fs-sensitive");
        }
    }
    flags.sort_unstable();
    flags
}

/// `App.risk` from the requested permissions.
pub(crate) fn risk(features: &[String], scopes: &Scopes, policy: &PathPolicy) -> Risk {
    let flags = critical_flags(scopes, policy);
    let level3_or_custom = features
        .iter()
        .any(|f| APP_LEVEL3_FEATURES.contains(&f.as_str()))
        || scopes
            .open_external
            .as_ref()
            .is_some_and(|o| o.schemes != ["https"]);
    Risk {
        tier: if !flags.is_empty() {
            "critical"
        } else if level3_or_custom {
            "scoped"
        } else {
            "standard"
        },
        flags,
    }
}

// ---------------------------------------------------------------------------
// Approval
// ---------------------------------------------------------------------------

fn grant_invalid(detail: impl Into<String>) -> Error {
    app_invalid_params(detail)
}

fn granted_strings(v: &Value, key: &str) -> Result<Vec<String>, Error> {
    let items = v
        .as_array()
        .ok_or_else(|| grant_invalid(format!("grantedScopes.{key} must be an array")))?;
    let mut out: Vec<String> = Vec::with_capacity(items.len());
    for it in items {
        let s = it
            .as_str()
            .ok_or_else(|| grant_invalid(format!("grantedScopes.{key} entries must be strings")))?;
        if out.iter().any(|o| o == s) {
            return Err(grant_invalid(format!(
                "grantedScopes.{key} has a duplicate"
            )));
        }
        out.push(s.to_owned());
    }
    Ok(out)
}

fn subset(
    granted: &Map<String, Value>,
    key: &str,
    requested: &[String],
    path: &str,
) -> Result<Option<Vec<String>>, Error> {
    let Some(v) = granted.get(key) else {
        return Ok(None);
    };
    let list = granted_strings(v, &format!("{path}.{key}"))?;
    if list.is_empty() {
        return Err(grant_invalid(format!(
            "grantedScopes.{path}.{key} must not be empty"
        )));
    }
    if !list.iter().all(|x| requested.contains(x)) {
        return Err(grant_invalid(format!(
            "grantedScopes.{path}.{key} must be a subset of the request"
        )));
    }
    Ok(Some(list))
}

fn flag(
    granted: &Map<String, Value>,
    key: &str,
    requested: bool,
    path: &str,
) -> Result<bool, Error> {
    match granted.get(key) {
        None => Ok(false),
        Some(Value::Bool(b)) => {
            if *b && !requested {
                Err(grant_invalid(format!(
                    "grantedScopes.{path}.{key} is true only when requested"
                )))
            } else {
                Ok(*b)
            }
        }
        Some(_) => Err(grant_invalid(format!(
            "grantedScopes.{path}.{key} must be a boolean"
        ))),
    }
}

fn granted_keys(m: &Map<String, Value>, allowed: &[&str], path: &str) -> Result<(), Error> {
    if let Some(k) = m.keys().find(|k| !allowed.contains(&k.as_str())) {
        return Err(grant_invalid(format!(
            "grantedScopes.{path}: unknown key {k:?}"
        )));
    }
    Ok(())
}

/// The bindings of a grant (§5.60 "Approving scopes" `secrets`): the
/// requested explicit bindings of granted names, restricted to the granted
/// origins and commands (`$SHELL` only with a granted shell).
fn restricted_bindings(
    requested: &SecretsScope,
    names: &[String],
    network: Option<&NetworkScope>,
    exec: Option<&ExecScope>,
) -> BTreeMap<String, Binding> {
    requested
        .bindings
        .iter()
        .filter(|(n, _)| names.contains(n))
        .map(|(n, b)| {
            let origins = b
                .origins
                .iter()
                .filter(|o| network.is_some_and(|g| g.origins.contains(o)))
                .cloned()
                .collect();
            let commands = b
                .commands
                .iter()
                .filter(|c| {
                    if *c == SHELL_BINDING {
                        exec.is_some_and(|g| g.allow_shell)
                    } else {
                        exec.is_some_and(|g| g.commands.contains(c))
                    }
                })
                .cloned()
                .collect();
            (n.clone(), Binding { origins, commands })
        })
        .collect()
}

/// The effective binding of a granted secret name: its explicit binding,
/// or every granted origin and command (never `$SHELL`).
pub(crate) fn effective_binding(grant: &Scopes, name: &str) -> Binding {
    if let Some(b) = grant.secrets.as_ref().and_then(|s| s.bindings.get(name)) {
        return b.clone();
    }
    Binding {
        origins: grant
            .network
            .as_ref()
            .map(|n| n.origins.clone())
            .unwrap_or_default(),
        commands: grant
            .exec
            .as_ref()
            .map(|e| e.commands.clone())
            .unwrap_or_default(),
    }
}

/// Check `app.approve`'s `grantedScopes` (raw param, or `None` when absent)
/// against the request for the granted `features`. Canonicalizes fs
/// entries. Returns the stored grant (`None` when nothing scoped is
/// granted).
pub(crate) fn check_grant(
    requested: &Scopes,
    features: &[String],
    raw: Option<&Value>,
    policy: &PathPolicy,
) -> Result<Option<Scopes>, Error> {
    let has = |f: &str| features.iter().any(|x| x == f);
    let empty = Map::new();
    let granted = match raw {
        None | Some(Value::Null) => &empty,
        Some(Value::Object(m)) => m,
        Some(_) => return Err(grant_invalid("grantedScopes must be an object")),
    };
    granted_keys(
        granted,
        &["network", "exec", "fs", "secrets", "openExternal"],
        "",
    )?;
    let needs = [
        ("network", has(APP_FEATURE_NETWORK)),
        ("exec", has(APP_FEATURE_EXEC)),
        ("fs", has(APP_FEATURE_FS_READ) || has(APP_FEATURE_FS_WRITE)),
        ("secrets", has(APP_FEATURE_SECRETS)),
        (
            "openExternal",
            has("openExternal") && granted.contains_key("openExternal"),
        ),
    ];
    for (key, needed) in needs {
        match (needed, granted.contains_key(key)) {
            (true, false) => {
                return Err(grant_invalid(format!(
                    "grantedScopes.{key} is required for the granted feature"
                )))
            }
            (false, true) => {
                return Err(grant_invalid(format!(
                    "grantedScopes.{key} names a feature that is not granted"
                )))
            }
            _ => {}
        }
    }
    let mut out = Scopes::default();
    if let Some(v) = granted.get("network") {
        let req = requested
            .network
            .as_ref()
            .ok_or_else(|| grant_invalid("grantedScopes.network was not requested"))?;
        let g = v
            .as_object()
            .ok_or_else(|| grant_invalid("grantedScopes.network must be an object"))?;
        granted_keys(g, &["origins", "methods", "allowPrivateNet"], "network")?;
        let origins = subset(g, "origins", &req.origins, "network")?
            .ok_or_else(|| grant_invalid("grantedScopes.network.origins is required"))?;
        let methods = subset(g, "methods", &req.methods, "network")?
            .ok_or_else(|| grant_invalid("grantedScopes.network.methods is required"))?;
        out.network = Some(NetworkScope {
            origins,
            methods,
            allow_private_net: flag(g, "allowPrivateNet", req.allow_private_net, "network")?,
        });
    }
    if let Some(v) = granted.get("exec") {
        let req = requested
            .exec
            .as_ref()
            .ok_or_else(|| grant_invalid("grantedScopes.exec was not requested"))?;
        let g = v
            .as_object()
            .ok_or_else(|| grant_invalid("grantedScopes.exec must be an object"))?;
        granted_keys(g, &["commands", "allowShell", "cwdMode"], "exec")?;
        let commands = subset(g, "commands", &req.commands, "exec")?
            .ok_or_else(|| grant_invalid("grantedScopes.exec.commands is required"))?;
        let rank = |m: &str| CWD_MODES.iter().position(|x| *x == m);
        let cwd_mode = match g.get("cwdMode") {
            None => "temp".to_owned(),
            Some(Value::String(m)) => {
                match (rank(m), rank(&req.cwd_mode)) {
                    (Some(a), Some(b)) if a <= b => m.clone(),
                    _ => return Err(grant_invalid(
                        "grantedScopes.exec.cwdMode must be the requested mode or a narrower one",
                    )),
                }
            }
            Some(_) => return Err(grant_invalid("grantedScopes.exec.cwdMode must be a string")),
        };
        out.exec = Some(ExecScope {
            commands,
            allow_shell: flag(g, "allowShell", req.allow_shell, "exec")?,
            cwd_mode,
        });
    }
    if let Some(v) = granted.get("fs") {
        let req = requested
            .fs
            .as_ref()
            .ok_or_else(|| grant_invalid("grantedScopes.fs was not requested"))?;
        let g = v
            .as_object()
            .ok_or_else(|| grant_invalid("grantedScopes.fs must be an object"))?;
        granted_keys(g, &["read", "write"], "fs")?;
        let mut lists: [Option<Vec<String>>; 2] = [None, None];
        for (i, (key, feature, requested_list)) in [
            ("read", APP_FEATURE_FS_READ, &req.read),
            ("write", APP_FEATURE_FS_WRITE, &req.write),
        ]
        .into_iter()
        .enumerate()
        {
            let given = match g.get(key) {
                None => None,
                Some(v) => Some(granted_strings(v, &format!("fs.{key}"))?),
            };
            let granted_feature = has(feature);
            match (&given, granted_feature) {
                (Some(_), false) => {
                    return Err(grant_invalid(format!(
                        "grantedScopes.fs.{key} needs the {feature} feature granted"
                    )))
                }
                (None, true) => {
                    return Err(grant_invalid(format!("grantedScopes.fs.{key} is required")))
                }
                (Some(list), true)
                    if list.is_empty()
                        && !requested_list.iter().flatten().any(|e| e == USER_PICK) =>
                {
                    return Err(grant_invalid(format!(
                        "grantedScopes.fs.{key} must not be empty"
                    )))
                }
                _ => {}
            }
            let Some(given) = given else { continue };
            let requested_list = requested_list.as_deref().unwrap_or_default();
            let literals: Vec<PathBuf> = requested_list
                .iter()
                .filter(|e| *e != USER_PICK)
                .filter_map(|e| policy.expand(e))
                .collect();
            let pick_allowed = requested_list.iter().any(|e| e == USER_PICK);
            let mut picks = 0usize;
            let mut canon_list: Vec<String> = Vec::with_capacity(given.len());
            for entry in &given {
                // A requested literal as written (`~/` expanded here), its
                // expanded form, or a picked folder.
                let written = requested_list.iter().any(|e| e != USER_PICK && e == entry);
                let expanded = if written {
                    policy.expand(entry).ok_or_else(|| {
                        grant_invalid("the daemon user has no home directory for ~/")
                    })?
                } else {
                    PathBuf::from(entry)
                };
                let p = expanded.as_path();
                if !p.is_absolute() {
                    return Err(grant_invalid(format!(
                        "grantedScopes.fs.{key} entries must be requested entries or absolute paths"
                    )));
                }
                if !written && !literals.iter().any(|l| l == p) {
                    if !pick_allowed {
                        return Err(grant_invalid(format!(
                            "grantedScopes.fs.{key} has a path outside the request"
                        )));
                    }
                    picks += 1;
                    if picks > MAX_PICKS {
                        return Err(grant_invalid(format!(
                            "grantedScopes.fs.{key} has more than {MAX_PICKS} picked folders"
                        )));
                    }
                }
                let canon = policy.canonical_root(p, true)?;
                let s = canon.to_string_lossy().into_owned();
                if !canon_list.contains(&s) {
                    canon_list.push(s);
                }
            }
            lists[i] = Some(canon_list);
        }
        let [read, write] = lists;
        out.fs = Some(FsScope { read, write });
    }
    if let Some(v) = granted.get("secrets") {
        let req = requested
            .secrets
            .as_ref()
            .ok_or_else(|| grant_invalid("grantedScopes.secrets was not requested"))?;
        let g = v
            .as_object()
            .ok_or_else(|| grant_invalid("grantedScopes.secrets must be an object"))?;
        granted_keys(g, &["names", "bindings"], "secrets")?;
        let names = subset(g, "names", &req.names, "secrets")?
            .ok_or_else(|| grant_invalid("grantedScopes.secrets.names is required"))?;
        let bindings = restricted_bindings(req, &names, out.network.as_ref(), out.exec.as_ref());
        if let Some(given) = g.get("bindings") {
            let given: BTreeMap<String, Binding> = serde_json::from_value(given.clone())
                .map_err(|_| grant_invalid("grantedScopes.secrets.bindings is malformed"))?;
            let norm =
                |m: &BTreeMap<String, Binding>| -> BTreeMap<String, (Vec<String>, Vec<String>)> {
                    m.iter()
                        .map(|(k, b)| {
                            let (mut o, mut c) = (b.origins.clone(), b.commands.clone());
                            o.sort();
                            c.sort();
                            (k.clone(), (o, c))
                        })
                        .collect()
                };
            if norm(&given) != norm(&bindings) {
                return Err(grant_invalid(
                    "grantedScopes.secrets.bindings must equal the requested bindings restricted to the grant",
                ));
            }
        }
        out.secrets = Some(SecretsScope { names, bindings });
    }
    if let Some(v) = granted.get("openExternal") {
        let default = OpenExternalScope {
            schemes: vec!["https".into()],
        };
        let req = requested.open_external.as_ref().unwrap_or(&default);
        let g = v
            .as_object()
            .ok_or_else(|| grant_invalid("grantedScopes.openExternal must be an object"))?;
        granted_keys(g, &["schemes"], "openExternal")?;
        let schemes = subset(g, "schemes", &req.schemes, "openExternal")?
            .ok_or_else(|| grant_invalid("grantedScopes.openExternal.schemes is required"))?;
        out.open_external = Some(OpenExternalScope { schemes });
    }
    Ok(if out.is_empty() { None } else { Some(out) })
}

/// Check `executionPolicy` for a grant; `None` unless exec is granted.
pub(crate) fn check_execution_policy(
    grant: Option<&Scopes>,
    raw: Option<&Value>,
) -> Result<Option<ExecutionPolicy>, Error> {
    let exec = grant.and_then(|g| g.exec.as_ref());
    match (exec, raw) {
        (None, None | Some(Value::Null)) => Ok(None),
        (None, Some(_)) => Err(grant_invalid(
            "executionPolicy is only allowed when exec is granted",
        )),
        (Some(e), None | Some(Value::Null)) => Ok(Some(ExecutionPolicy {
            exec: if e.commands == ["*"] || e.allow_shell {
                "prompt-each-time".into()
            } else {
                "auto".into()
            },
        })),
        (Some(_), Some(Value::Object(m))) => {
            if m.keys().any(|k| k != "exec") {
                return Err(grant_invalid("executionPolicy has an unknown key"));
            }
            match m.get("exec").and_then(Value::as_str) {
                Some(p @ ("auto" | "prompt-each-time")) => {
                    Ok(Some(ExecutionPolicy { exec: p.to_owned() }))
                }
                _ => Err(grant_invalid(
                    "executionPolicy.exec must be auto or prompt-each-time",
                )),
            }
        }
        (Some(_), Some(_)) => Err(grant_invalid("executionPolicy must be an object")),
    }
}

#[cfg(test)]
#[path = "scopes_tests.rs"]
mod tests;
