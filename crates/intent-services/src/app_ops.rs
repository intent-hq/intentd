//! Intent apps (PROTOCOL §5.60, Labs): the app library, approval per bundle
//! hash, app sessions and the app-principal methods.
//!
//! Inert unless used: nothing here runs until a client calls an `app.*`
//! method. The transport is the first line (the level allowlists at the
//! inbound chokepoint); every method here checks its caller again:
//!
//! - Library methods need the daemon administrator (owner wire caller,
//!   agent or daemon). `app.approve` and `app.session.open` are user-only:
//!   an agent gets `forbidden` / `user-only`.
//! - App-principal methods need [`Caller::App`] and a live session; every
//!   other caller gets `forbidden` / `app principal required`.
//!
//! Approval is bound to the bundle hash. A replace install with a new hash
//! resets approval to `pending` (granted scopes, execution policy, path
//! grants and provided secret values included) and ends the app's session;
//! a session opens only for an app approved for its installed hash.
//!
//! Level 3 (M3, [`privileged`]): the manifest requests scopes, the user
//! grants a subset at approval, and every privileged call is checked
//! against that grant and audited.

pub(crate) mod bundle;
pub(crate) mod exec;
pub(crate) mod fs;
pub(crate) mod network;
pub(crate) mod package;
#[cfg(test)]
mod package_tests;
pub(crate) mod paths;
pub(crate) mod privileged;
#[cfg(test)]
mod privileged_tests;
pub(crate) mod scopes;
pub(crate) mod secret_store;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine as _;
use intent_core::apps::{
    app_invalid_params, app_refusal, forbidden, AppAttachment, AppError, AppPrincipal,
    AppSessionEnd, APP_FEATURE_MODELS, APP_FEATURE_NOTIFICATIONS, APP_FEATURE_WORKSPACE_READ,
};
use intent_core::{
    current_caller, now_iso, Caller, Error, Result, WorkspaceId, WorkspaceListFilter,
    WorkspaceStatus, CHIEF_WORKSPACE_ID, HOME_RECORD_PREFIX,
};
use intent_store::{AppStorageWrite, NewEvent};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use self::bundle::{Manifest, Publisher, Signature, WindowSpec};
use self::paths::{PathPolicy, Root};
use self::scopes::{ExecutionPolicy, Scopes};
use crate::one_shot_acp::OneShotTools;
use crate::Services;

/// Per-app storage quota: key bytes plus serialized value bytes.
pub(crate) const STORAGE_QUOTA_BYTES: u64 = 10 * 1024 * 1024;
const STORAGE_VALUE_MAX_BYTES: usize = 256 * 1024;
const STORAGE_KEY_MAX_BYTES: usize = 256;
const NOTIFY_LIMIT: usize = 10;
const NOTIFY_WINDOW: Duration = Duration::from_secs(60);
const WORKSPACES_MAX_IN_FLIGHT: usize = 4;
const WORKSPACES_PER_MINUTE: usize = 60;
const WORKSPACES_WINDOW: Duration = Duration::from_secs(60);
const WORKSPACES_LIST_DEFAULT_LIMIT: u64 = 50;
const WORKSPACES_LIST_MAX_LIMIT: u64 = 200;
const COMPLETE_MAX_IN_FLIGHT: usize = 2;
const COMPLETE_DEFAULT_TIMEOUT_MS: u64 = 120_000;
/// Default `app.complete` timeout when web tools run: searches and fetches
/// add round trips to the turn.
const COMPLETE_WEB_DEFAULT_TIMEOUT_MS: u64 = 240_000;
/// Providers `app.complete` can use: a subset of the providers
/// `agent.completeOnce` serves (§5.32).
const ONE_SHOT_PROVIDERS: &[&str] = &["auggie", "claude-code", "codex", "pi"];

// ---------------------------------------------------------------------------
// Records
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Permissions {
    pub(crate) level: u8,
    pub(crate) features: Vec<String>,
    /// Requested scopes (M3); `{}` for records stored before M3.
    #[serde(default)]
    pub(crate) scopes: Scopes,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Approval {
    pub(crate) status: String,
    pub(crate) level: Option<u8>,
    pub(crate) features: Vec<String>,
    pub(crate) bundle_hash: Option<String>,
    pub(crate) approved_at: Option<String>,
    /// M3: the granted scopes (canonical paths), `null` when nothing scoped
    /// is granted. Absent in records stored before M3.
    #[serde(default)]
    pub(crate) granted_scopes: Option<Scopes>,
    /// M3: `{ exec }`, `null` unless exec is granted.
    #[serde(default)]
    pub(crate) execution_policy: Option<ExecutionPolicy>,
}

impl Approval {
    fn pending() -> Self {
        Self {
            status: "pending".into(),
            level: None,
            features: Vec::new(),
            bundle_hash: None,
            approved_at: None,
            granted_scopes: None,
            execution_policy: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Source {
    pub(crate) workspace_id: String,
    pub(crate) path: String,
}

/// The stored record; [`AppRecord::to_wire`] adds `open` and resolves a
/// vanished source to `null`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AppRecord {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) version: String,
    pub(crate) description: Option<String>,
    pub(crate) icon: Option<String>,
    pub(crate) entry: String,
    pub(crate) bundle_hash: String,
    pub(crate) file_count: u64,
    pub(crate) size_bytes: u64,
    pub(crate) permissions: Permissions,
    pub(crate) window: WindowSpec,
    pub(crate) approval: Approval,
    pub(crate) source: Option<Source>,
    pub(crate) installed_at: String,
    pub(crate) updated_at: String,
    /// Reserved (§5.60 "Publisher and signature"): stored, never verified.
    #[serde(default)]
    pub(crate) publisher: Option<Publisher>,
    #[serde(default)]
    pub(crate) update_url: Option<String>,
    #[serde(default)]
    pub(crate) signature: Option<Signature>,
    /// Bundle-relative path -> lowercase hex SHA-256 for object-backed app
    /// bundles (A7 §3.3). Stored in the app record; stripped in `to_wire`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) bundle_files: BTreeMap<String, String>,
}

impl AppRecord {
    fn to_wire(
        &self,
        open: bool,
        source_present: bool,
        policy: &PathPolicy,
        provided: &std::collections::BTreeSet<String>,
        persisted: &std::collections::BTreeSet<String>,
        requests: &BTreeMap<String, String>,
    ) -> Value {
        let mut v = serde_json::to_value(self).unwrap_or(Value::Null);
        if let Some(obj) = v.as_object_mut() {
            obj.remove("bundleFiles");
            if !source_present {
                obj.insert("source".into(), Value::Null);
            }
            obj.insert("open".into(), json!(open));
            obj.insert(
                "risk".into(),
                json!(scopes::risk(
                    &self.permissions.features,
                    &self.permissions.scopes,
                    policy
                )),
            );
            let names = self
                .approval
                .granted_scopes
                .as_ref()
                .and_then(|g| g.secrets.as_ref())
                .map(|s| s.names.clone())
                .unwrap_or_default();
            obj.insert(
                "secrets".into(),
                json!(names
                    .iter()
                    .map(|n| json!({
                        "name": n,
                        "provided": provided.contains(n),
                        "persisted": persisted.contains(n),
                        "requestId": requests.get(n),
                    }))
                    .collect::<Vec<_>>()),
            );
            // M1 never verifies: no client may show either as trust.
            if let Some(Value::Object(p)) = obj.get_mut("publisher") {
                p.insert("verified".into(), json!(false));
            }
            if let Some(Value::Object(sig)) = obj.get_mut("signature") {
                sig.insert("status".into(), json!("unverified"));
                sig.insert("verified".into(), json!(false));
            }
        }
        v
    }

    fn approved_for_installed_hash(&self) -> bool {
        self.approval.status == "approved"
            && self.approval.bundle_hash.as_deref() == Some(self.bundle_hash.as_str())
    }
}

// ---------------------------------------------------------------------------
// In-memory state
// ---------------------------------------------------------------------------

struct SessionEntry {
    principal: Arc<AppPrincipal>,
    token_hash: [u8; 32],
    /// The `AppSession` result without `token`.
    result: Value,
    end: tokio::sync::watch::Sender<bool>,
    /// M3: the approved grant and execution policy of this session.
    grant: Option<Arc<Scopes>>,
    exec_policy: Option<ExecutionPolicy>,
    /// Whether the manifest's `fs.read` / `fs.write` has `$USER_PICK`.
    pick_read: bool,
    pick_write: bool,
    /// Session-only path grants (`app.session.grantPath`).
    path_grants: Vec<Root>,
    /// Pending `app.secrets.request`s: `(name, requestId)`.
    secret_requests: Vec<(String, String)>,
    /// `app.session.open { hostBlockedPaths }`: the host's own state,
    /// blocked for this session only.
    host_blocked: Vec<PathBuf>,
}

#[derive(Default)]
struct Sessions {
    ids: HashMap<String, SessionEntry>,
    tokens: HashMap<[u8; 32], String>,
    apps_open: HashMap<String, String>,
    /// `(appId, names)` of pending secret requests that ended with their
    /// session, for `app:secrets-changed` once the lock is released.
    ended_requests: Vec<(String, Vec<String>)>,
}

impl Sessions {
    fn end(&mut self, session_id: &str, reason: AppSessionEnd) -> bool {
        let Some(entry) = self.ids.remove(session_id) else {
            return false;
        };
        self.tokens.remove(&entry.token_hash);
        if !entry.secret_requests.is_empty() {
            self.ended_requests.push((
                entry.principal.app_id.clone(),
                entry
                    .secret_requests
                    .iter()
                    .map(|(n, _)| n.clone())
                    .collect(),
            ));
        }
        if self
            .apps_open
            .get(&entry.principal.app_id)
            .map(String::as_str)
            == Some(session_id)
        {
            self.apps_open.remove(&entry.principal.app_id);
        }
        tracing::info!(
            app_id = %entry.principal.app_id,
            session_id,
            reason = ?reason,
            "app session ended"
        );
        let _ = entry.end.send(true);
        true
    }

    fn end_app(&mut self, app_id: &str, reason: AppSessionEnd) {
        if let Some(id) = self.apps_open.get(app_id).cloned() {
            self.end(&id, reason);
        }
    }
}

/// The daemon's Intent apps state. One per daemon; cloned `Services`
/// handles share it.
pub(crate) struct AppsState {
    /// Serializes every library mutation (install, uninstall, approve,
    /// revoke) so a check and its write never interleave with another.
    library: tokio::sync::Mutex<()>,
    /// Storage writes hold it shared and recheck their session under it;
    /// uninstall holds it exclusively while it ends the session and deletes
    /// the storage, so a write admitted before an uninstall can never land
    /// after it. In this process only: the store's storage write checks,
    /// inside its own write, that the app's record still grants the session
    /// ([`session_still_granted`]), which covers an uninstall, revoke or
    /// update committed by another process.
    storage_gate: tokio::sync::RwLock<()>,
    /// Test seam: parks a storage write after admission, before the gate.
    #[cfg(test)]
    storage_write_pause: Mutex<Option<Arc<intentd_test_support::PausePoint>>>,
    sessions: Mutex<Sessions>,
    notify: Mutex<HashMap<String, VecDeque<Instant>>>,
    in_flight: Mutex<HashMap<String, usize>>,
    /// M3: blocked and sensitive paths.
    policy: std::sync::RwLock<Arc<PathPolicy>>,
    /// M3: provided secret values per app (memory only).
    secrets: Mutex<HashMap<String, BTreeMap<String, zeroize::Zeroizing<String>>>>,
    /// M3: where secret values persist (the Login Keychain on macOS).
    secret_store: std::sync::RwLock<Arc<dyn secret_store::AppSecretStore>>,
    /// M3: serializes credential store writes and deletes (provide,
    /// drops, pending-delete retries, the sweep).
    secret_ops: tokio::sync::Mutex<()>,
    /// M3: the once-per-daemon credential store sweep.
    secret_sweep: tokio::sync::OnceCell<()>,
    /// M3: open app permission prompts by request id.
    prompts: Mutex<BTreeMap<String, privileged::PendingPrompt>>,
    /// M3: in-flight caps per `(kind, appId)`.
    slots: Mutex<HashMap<(&'static str, String), usize>>,
    /// M3: `app.network.fetch` starts per app in the rolling minute.
    fetch_starts: Mutex<HashMap<String, VecDeque<Instant>>>,
    /// M2: `app.workspaces.*` starts per app in the rolling minute.
    workspace_read_starts: Mutex<HashMap<String, VecDeque<Instant>>>,
    audit_seq: std::sync::atomic::AtomicU64,
    prompt_seq: std::sync::atomic::AtomicU64,
    /// Test seam: a shorter prompt timeout.
    #[cfg(test)]
    prompt_timeout: Mutex<Option<Duration>>,
}

impl AppsState {
    /// `data_dir` is blocked for every app (§5.60 "Blocked paths"); without
    /// one (tests) the library root itself is.
    pub(crate) fn new(root: &Path, data_dir: Option<&Path>) -> Self {
        let policy = PathPolicy::for_daemon(Some(data_dir.unwrap_or(root)));
        Self {
            policy: std::sync::RwLock::new(Arc::new(policy)),
            secrets: Mutex::new(HashMap::new()),
            secret_store: std::sync::RwLock::new(secret_store::platform_store()),
            secret_sweep: tokio::sync::OnceCell::new(),
            secret_ops: tokio::sync::Mutex::new(()),
            prompts: Mutex::new(BTreeMap::new()),
            slots: Mutex::new(HashMap::new()),
            fetch_starts: Mutex::new(HashMap::new()),
            workspace_read_starts: Mutex::new(HashMap::new()),
            audit_seq: std::sync::atomic::AtomicU64::new(0),
            prompt_seq: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            prompt_timeout: Mutex::new(None),
            library: tokio::sync::Mutex::new(()),
            storage_gate: tokio::sync::RwLock::new(()),
            #[cfg(test)]
            storage_write_pause: Mutex::new(None),
            sessions: Mutex::new(Sessions::default()),
            notify: Mutex::new(HashMap::new()),
            in_flight: Mutex::new(HashMap::new()),
        }
    }

    fn sessions(&self) -> std::sync::MutexGuard<'_, Sessions> {
        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn policy(&self) -> Arc<PathPolicy> {
        Arc::clone(
            &self
                .policy
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    pub(crate) fn secret_store(&self) -> Arc<dyn secret_store::AppSecretStore> {
        Arc::clone(
            &self
                .secret_store
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    #[cfg(test)]
    pub(crate) fn set_secret_store(&self, store: Arc<dyn secret_store::AppSecretStore>) {
        *self
            .secret_store
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = store;
    }

    #[cfg(all(test, unix))]
    pub(crate) fn set_policy(&self, policy: PathPolicy) {
        *self
            .policy
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(policy);
    }

    #[cfg(all(test, unix))]
    pub(crate) fn set_prompt_timeout(&self, d: Duration) {
        *self
            .prompt_timeout
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(d);
    }

    #[cfg_attr(
        not(test),
        expect(clippy::unused_self, reason = "reads a test seam in test builds")
    )]
    fn prompt_timeout(&self) -> Duration {
        #[cfg(test)]
        {
            let override_timeout = *self
                .prompt_timeout
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(d) = override_timeout {
                return d;
            }
        }
        privileged::PROMPT_TIMEOUT
    }

    fn secrets(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<String, BTreeMap<String, zeroize::Zeroizing<String>>>>
    {
        self.secrets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn prompts(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, privileged::PendingPrompt>> {
        self.prompts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn is_open(&self, app_id: &str) -> bool {
        self.sessions().apps_open.contains_key(app_id)
    }
}

/// Releases one `app.complete` in-flight slot on drop.
struct InFlight<'a> {
    state: &'a AppsState,
    app_id: String,
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        let mut map = self
            .state
            .in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(n) = map.get_mut(&self.app_id) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                map.remove(&self.app_id);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Caller checks and params
// ---------------------------------------------------------------------------

fn require_library_caller(method: &str) -> Result<()> {
    Services::require_administrator(method)
}

/// User-only (§5.60 "Roles"): the administrator over the wire, never an
/// agent (MCP or `ws.rpc`). Checked before the administrator gate so an
/// agent always learns the documented reason.
fn require_user(method: &str) -> Result<()> {
    if matches!(current_caller(), Some(Caller::Agent { .. })) {
        return Err(Error::Forbidden(forbidden::USER_ONLY.into()));
    }
    require_library_caller(method)
}

fn require_app_caller() -> Result<Arc<AppPrincipal>> {
    match current_caller() {
        Some(Caller::App(app)) => Ok(app),
        _ => Err(Error::Forbidden(forbidden::APP_PRINCIPAL_REQUIRED.into())),
    }
}

/// The bound app, re-checked against `apps`' live session table.
fn live_app_in(apps: &AppsState) -> Result<Arc<AppPrincipal>> {
    let app = require_app_caller()?;
    if apps.sessions().ids.contains_key(&app.session_id) {
        Ok(app)
    } else {
        Err(Error::Forbidden("app session ended".into()))
    }
}

/// Whether the stored app record (`record`, read inside a storage write)
/// still grants `app`'s session: the installed bundle is the one the
/// session opened, and it is approved for that bundle. An uninstall, revoke
/// or bundle update ends the session in the process that made it; this is
/// what refuses a session of another process that outlived it.
fn session_still_granted(app: &AppPrincipal, record: &str) -> bool {
    serde_json::from_str::<AppRecord>(record).is_ok_and(|record| {
        record.bundle_hash == app.bundle_hash && record.approved_for_installed_hash()
    })
}

fn require_feature(app: &AppPrincipal, feature: &str) -> Result<()> {
    if app.has_feature(feature) {
        Ok(())
    } else {
        Err(Error::Forbidden(forbidden::feature_not_approved(feature)))
    }
}

fn req_str<'a>(params: &'a Map<String, Value>, key: &str) -> Result<&'a str> {
    match params.get(key) {
        Some(Value::String(s)) => Ok(s),
        None | Some(Value::Null) => Err(app_invalid_params(format!("{key} is required"))),
        Some(_) => Err(app_invalid_params(format!("{key} must be a string"))),
    }
}

fn opt_str<'a>(params: &'a Map<String, Value>, key: &str) -> Result<Option<&'a str>> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(_) => Err(app_invalid_params(format!("{key} must be a string"))),
    }
}

/// `app.complete` `tools`: an allowlist of tool groups, where `"web"` (the
/// provider's web search and web fetch) is the only name. `None` when the
/// key is absent; `Some(OneShotTools::None)` for an empty list.
fn opt_complete_tools(params: &Map<String, Value>) -> Result<Option<OneShotTools>> {
    let items = match params.get("tools") {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Array(items)) if items.len() <= 8 => items,
        Some(_) => {
            return Err(app_invalid_params(
                "tools must be an array of tool names (\"web\")",
            ))
        }
    };
    let mut tools = OneShotTools::None;
    for item in items {
        match item.as_str() {
            Some("web") => tools = OneShotTools::Web,
            Some(other) => return Err(app_invalid_params(format!("unknown tool: {other}"))),
            None => return Err(app_invalid_params("tools must be an array of strings")),
        }
    }
    Ok(Some(tools))
}

fn opt_bool(params: &Map<String, Value>, key: &str) -> Result<bool> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(false),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(app_invalid_params(format!("{key} must be a boolean"))),
    }
}

fn opt_u64(params: &Map<String, Value>, key: &str) -> Result<Option<u64>> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .filter(|_| v.is_u64())
            .map(Some)
            .ok_or_else(|| app_invalid_params(format!("{key} must be a non-negative integer"))),
    }
}

fn upload_invalid(detail: &str) -> Error {
    AppError::params(
        "upload-invalid",
        format!("upload invalid: {detail}"),
        json!({ "detail": detail }),
    )
    .into_error()
}

/// A read bundle with its parsed manifest and signature.
type ValidatedBundle = (bundle::Bundle, Manifest, Option<Signature>);

/// Read `dir` as a bundle and parse its manifest and signature; the same
/// validation for a workspace directory and an unpacked package.
fn read_validated_bundle(dir: &Path) -> Result<ValidatedBundle> {
    let bundle = bundle::read_bundle_dir(dir)?;
    let manifest = bundle::parse_manifest(&bundle)?;
    let signature = bundle
        .signature
        .as_deref()
        .map(bundle::parse_signature)
        .transpose()?;
    Ok((bundle, manifest, signature))
}

/// `app.session.open`'s `hostBlockedPaths` (M3): at most 8 absolute paths
/// of at most 4096 bytes without NUL. intentd blocks them for the session
/// whether or not the host shares its machine: blocking a path that does
/// not exist here changes nothing, so this is the conservative reading.
fn host_blocked_paths(params: &Map<String, Value>) -> Result<Vec<PathBuf>> {
    let items = match params.get("hostBlockedPaths") {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(Value::Array(items)) => items,
        Some(_) => return Err(app_invalid_params("hostBlockedPaths must be an array")),
    };
    if items.len() > 8 {
        return Err(app_invalid_params(
            "hostBlockedPaths has more than 8 entries",
        ));
    }
    items
        .iter()
        .map(|v| match v.as_str() {
            Some(p)
                if scopes::is_absolute_syntax(p)
                    && p.len() <= paths::MAX_PATH_BYTES
                    && !p.contains('\0') =>
            {
                Ok(PathBuf::from(p))
            }
            _ => Err(app_invalid_params(
                "hostBlockedPaths entries must be absolute paths of at most 4096 bytes without NUL",
            )),
        })
        .collect()
}

/// The `app.approve` grant rules (§5.60 "Approving scopes") for `params`
/// (`level`, `features`, `grantedScopes?`, `executionPolicy?`) against the
/// record's request: the sorted granted features, the canonical grant and
/// the effective execution policy. Shared by `app.approve` and
/// `app.install { dryRun, previewGrant }`.
fn proposed_grant(
    record: &AppRecord,
    params: &Map<String, Value>,
    policy: &PathPolicy,
) -> Result<(Vec<String>, Option<Scopes>, Option<ExecutionPolicy>)> {
    let level = match params.get("level") {
        Some(v) if v.is_u64() => v.as_u64().unwrap_or(0),
        None | Some(Value::Null) => return Err(app_invalid_params("level is required")),
        Some(_) => return Err(app_invalid_params("level must be an integer")),
    };
    let mut features: Vec<String> = match params.get("features") {
        Some(Value::Array(items)) => items
            .iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| app_invalid_params("features must be strings"))
            })
            .collect::<Result<_>>()?,
        None | Some(Value::Null) => return Err(app_invalid_params("features is required")),
        Some(_) => return Err(app_invalid_params("features must be an array")),
    };
    features.sort();
    let before = features.len();
    features.dedup();
    if features.len() != before {
        return Err(app_invalid_params("features must be unique"));
    }

    if level == 3 && !intent_core::apps::APPS_PRIVILEGED {
        return Err(level_unavailable());
    }
    if level != u64::from(record.permissions.level) {
        return Err(app_invalid_params("level must equal permissions.level"));
    }
    if !features
        .iter()
        .all(|f| record.permissions.features.contains(f))
    {
        return Err(app_invalid_params(
            "features must be a subset of permissions.features",
        ));
    }
    let grant = scopes::check_grant(
        &record.permissions.scopes,
        &features,
        params.get("grantedScopes"),
        policy,
    )?;
    let execution_policy =
        scopes::check_execution_policy(grant.as_ref(), params.get("executionPolicy"))?;
    Ok((features, grant, execution_policy))
}

fn level_unavailable() -> Error {
    app_refusal(
        "level-unavailable",
        "full access (level 3) is not available on this daemon",
    )
}

fn app_not_found() -> Error {
    app_refusal("app-not-found", "app not found")
}

fn hash_mismatch(installed: &str) -> Error {
    AppError::params(
        "hash-mismatch",
        "the bundle hash does not match the installed bundle",
        json!({ "bundleHash": installed }),
    )
    .into_error()
}

fn path_not_found(detail: impl Into<String>) -> Error {
    let detail = detail.into();
    AppError::params(
        "path-not-found",
        format!("path not found: {detail}"),
        json!({ "detail": detail }),
    )
    .into_error()
}

fn rate_limited(retry_after_ms: u64) -> Error {
    AppError::service(
        "rate-limited",
        "rate limited",
        json!({ "retryAfterMs": retry_after_ms }),
    )
    .into_error()
}

fn token_hash(token: &str) -> [u8; 32] {
    Sha256::digest(token.as_bytes()).into()
}

/// `principal.me` on an app connection (§5.60 "The app principal").
pub(crate) fn app_principal_me(app: &AppPrincipal) -> Value {
    json!({
        "kind": "app",
        "id": format!("app:{}", app.app_id),
        "appId": app.app_id,
        "bundleHash": app.bundle_hash,
        "level": app.level,
        "features": app.features,
        "sessionId": app.session_id,
        "isAdministrator": false,
        "login": Value::Null,
        "displayName": app.name,
        "avatarUrl": Value::Null,
    })
}

fn storage_key(params: &Map<String, Value>) -> Result<String> {
    let Some(Value::String(key)) = params.get("key") else {
        return Err(app_refusal("invalid-key", "key must be a string"));
    };
    if key.is_empty()
        || key.len() > STORAGE_KEY_MAX_BYTES
        || key.chars().any(bundle::is_control_char)
    {
        return Err(app_refusal(
            "invalid-key",
            "key must be 1–256 UTF-8 bytes without control characters",
        ));
    }
    Ok(key.clone())
}

fn decode_cursor(cursor: &str) -> Result<String> {
    let bytes = (0..cursor.len())
        .step_by(2)
        .map(|i| {
            cursor
                .get(i..i + 2)
                .and_then(|h| u8::from_str_radix(h, 16).ok())
        })
        .collect::<Option<Vec<u8>>>()
        .filter(|b| !b.is_empty() && cursor.len().is_multiple_of(2))
        .ok_or_else(|| app_invalid_params("cursor is invalid"))?;
    String::from_utf8(bytes).map_err(|_| app_invalid_params("cursor is invalid"))
}

// ---------------------------------------------------------------------------
// Service methods
// ---------------------------------------------------------------------------

impl Services {
    /// `WorkspaceApi::app_call`: dispatch one router `app.*` method.
    pub(crate) async fn app_call_op(
        &self,
        method: &str,
        params: &Map<String, Value>,
    ) -> Result<Value> {
        match method {
            "app.install" => self.app_install(params).await,
            "app.uninstall" => self.app_uninstall(params).await,
            "app.list" => self.app_list().await,
            "app.get" => self.app_get(params).await,
            "app.approve" => self.app_approve(params).await,
            "app.revoke" => self.app_revoke(params).await,
            "app.readBundle" => self.app_read_bundle(params).await,
            "app.session.open" => self.app_session_open(params).await,
            "app.session.close" => self.app_session_close(params),
            "app.storage.get" => self.app_storage_get(params).await,
            "app.storage.set" => self.app_storage_set(params).await,
            "app.storage.delete" => self.app_storage_delete(params).await,
            "app.storage.list" => self.app_storage_list(params).await,
            "app.notify" => self.app_notify(params),
            "app.models.list" => self.app_models_list(),
            "app.complete" => self.app_complete(params).await,
            "app.workspaces.list" | "app.workspaces.get" => {
                self.app_workspaces_call(method, params).await
            }
            m if privileged::PRIVILEGED_APP_METHODS.contains(&m) => {
                self.app_privileged_call(m, params).await
            }
            "app.session.grantPath" => self.app_session_grant_path(params).await,
            "app.secrets.provide" => self.app_secrets_provide(params).await,
            "app.secrets.forget" => self.app_secrets_forget(params).await,
            "app.secrets.dismiss" => self.app_secrets_dismiss(params).await,
            "app.pendingPermissions" => self.app_pending_permissions(params).await,
            "app.respondPermission" => self.app_respond_permission(params).await,
            "app.audit.list" => self.app_audit_list(params).await,
            _ => Err(Error::NotFound(format!("method {method}"))),
        }
    }

    async fn load_app(&self, app_id: &str) -> Result<Option<AppRecord>> {
        match self.store.get_app_record(app_id).await? {
            None => Ok(None),
            Some(json) => serde_json::from_str(&json)
                .map(Some)
                .map_err(|e| Error::Internal(format!("app record {app_id} is unreadable: {e}"))),
        }
    }

    async fn save_app(&self, record: &AppRecord) -> Result<()> {
        let json = serde_json::to_string(record)
            .map_err(|e| Error::Internal(format!("app record encode failed: {e}")))?;
        self.store
            .put_app_record(&record.id, &json, &record.updated_at)
            .await
    }

    async fn source_present(&self, record: &AppRecord) -> bool {
        match &record.source {
            None => false,
            Some(s) => self
                .store
                .get_workspace(&WorkspaceId::from_string(s.workspace_id.clone()))
                .await
                .is_ok(),
        }
    }

    async fn app_wire(&self, record: &AppRecord) -> Value {
        let present = self.source_present(record).await;
        let (provided, persisted) = self.app_secret_state(&record.id).await.unwrap_or_default();
        record.to_wire(
            self.apps.is_open(&record.id),
            present,
            &self.apps.policy(),
            &provided,
            &persisted,
            &self.app_secret_requests(&record.id),
        )
    }

    async fn publish_app_event(&self, event_type: &str, data: Value) {
        let event = NewEvent {
            workspace_id: WorkspaceId::from_string(String::new()),
            timestamp: now_iso(),
            event_type: event_type.to_owned(),
            actor: crate::system_actor(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data,
        };
        crate::publish_event(self.event_bus.as_ref(), event).await;
    }

    async fn publish_approval_changed(&self, record: &AppRecord) {
        self.publish_app_event(
            intent_core::events::APP_APPROVAL_CHANGED,
            json!({
                "appId": record.id,
                "bundleHash": record.bundle_hash,
                "status": record.approval.status,
                "level": record.approval.level,
                "features": record.approval.features,
            }),
        )
        .await;
    }

    /// Resolve the install source directory inside the workspace root.
    async fn install_source(&self, workspace_id: &str, path: &str) -> Result<PathBuf> {
        let ws = self
            .store
            .get_workspace(&WorkspaceId::from_string(workspace_id.to_owned()))
            .await?;
        let root = crate::file_ops::workspace_root(&ws);
        if root.is_empty() {
            return Err(path_not_found("the workspace has no folder"));
        }
        let rel = path.trim().to_owned();
        if rel.starts_with('/') || rel.contains('\\') || rel.contains('\0') {
            return Err(path_not_found(
                "path must be relative to the workspace root",
            ));
        }
        let root = PathBuf::from(root);
        tokio::task::spawn_blocking(move || -> Result<PathBuf> {
            let canon_root = intent_core::canonicalize(&root)
                .map_err(|_| path_not_found("the workspace folder is missing"))?;
            let joined = if rel.is_empty() || rel == "." {
                canon_root.clone()
            } else {
                canon_root.join(&rel)
            };
            let canon = intent_core::canonicalize(&joined)
                .map_err(|_| path_not_found("the bundle directory does not exist"))?;
            if !intent_core::canonical_path_starts_with(&canon, &canon_root) {
                return Err(path_not_found("the path is outside the workspace root"));
            }
            if !canon.is_dir() {
                return Err(path_not_found("the path is not a directory"));
            }
            let manifest = std::fs::symlink_metadata(canon.join(bundle::MANIFEST_FILE))
                .map_err(|_| path_not_found("intent-app.json is missing"))?;
            if manifest.file_type().is_symlink() {
                return Err(AppError::params(
                    "invalid-bundle",
                    "invalid bundle: symlinks are not allowed",
                    json!({ "detail": "symlinks are not allowed", "path": bundle::MANIFEST_FILE }),
                )
                .into_error());
            }
            if !manifest.is_file() {
                return Err(path_not_found("intent-app.json is missing"));
            }
            Ok(canon)
        })
        .await
        .map_err(|e| Error::Internal(format!("install source task failed: {e}")))?
    }

    async fn app_install(&self, params: &Map<String, Value>) -> Result<Value> {
        require_library_caller("app.install")?;
        let replace = opt_bool(params, "replace")?;
        let dry_run = opt_bool(params, "dryRun")?;
        // M3 "Preview before install": a proposed grant checked against the
        // staged source; user-only, `dryRun` only.
        let preview = match params.get("previewGrant") {
            None | Some(Value::Null) => None,
            Some(Value::Object(m)) => {
                require_user("app.install")?;
                if !dry_run {
                    return Err(app_invalid_params("previewGrant needs dryRun: true"));
                }
                if let Some(k) = m.keys().find(|k| {
                    !matches!(
                        k.as_str(),
                        "level" | "features" | "grantedScopes" | "executionPolicy"
                    )
                }) {
                    return Err(app_invalid_params(format!(
                        "previewGrant: unknown key {k:?}"
                    )));
                }
                Some(m.clone())
            }
            Some(_) => return Err(app_invalid_params("previewGrant must be an object")),
        };
        let present = |key: &str| params.get(key).is_some_and(|v| !v.is_null());
        if present("uploadId") {
            if present("workspaceId") || present("path") {
                return Err(app_invalid_params(
                    "give exactly one source: workspaceId and path, or uploadId",
                ));
            }
            let upload_id = req_str(params, "uploadId")?.to_owned();
            return self
                .app_install_package(&upload_id, replace, dry_run, preview.as_ref())
                .await;
        }
        if present("path") && !present("workspaceId") {
            return Err(app_invalid_params("path needs workspaceId"));
        }
        let workspace_id = req_str(params, "workspaceId")?.to_owned();
        let path = req_str(params, "path")?.to_owned();
        if self.tenant_kind().is_cloud() {
            return Err(Error::CloudManaged(
                "app.install from a workspace path is not supported on a cloud tenant; upload an app package instead".to_owned(),
            ));
        }
        if self.app_bundles().is_object_backed() {
            return Err(Error::InvalidParams(
                "app.install from a workspace path is not supported in object storage mode; upload an app package instead".to_owned(),
            ));
        }
        self.require_head_execution("app.install from a workspace path")?;

        let dir = self.install_source(&workspace_id, &path).await?;
        let read = tokio::task::spawn_blocking(move || read_validated_bundle(&dir))
            .await
            .map_err(|e| Error::Internal(format!("bundle read task failed: {e}")))??;
        let source = Source { workspace_id, path };
        self.install_bundle(read, Some(source), replace, dry_run, preview.as_ref())
            .await
    }

    /// `app.install { uploadId }` (§5.60 "App packages"): user-only. Claims
    /// and verifies the `app-package` upload, unpacks it into a private
    /// scratch directory, and runs the same install as a workspace source.
    /// A successful install that is not `dryRun` ends the upload; a
    /// `dryRun` and every failure keep it for another try or an abort.
    async fn app_install_package(
        &self,
        upload_id: &str,
        replace: bool,
        dry_run: bool,
        preview: Option<&Map<String, Value>>,
    ) -> Result<Value> {
        require_user("app.install")?;
        let claim = self
            .app_package_upload_claim(upload_id)
            .await
            .map_err(|detail| upload_invalid(&detail))?;
        let crate::attachment_upload::AppPackageClaim {
            package: package_path,
            claim,
        } = claim;
        let scratch_base = self.configured_scratch_root().map(Path::to_path_buf);
        // The claim rides the unpack worker and comes back with its result,
        // so a cancelled request releases it only when the worker ends.
        let unpacked = tokio::task::spawn_blocking(move || {
            let read = (|| -> Result<ValidatedBundle> {
                // `tempdir` is created 0700 and deleted on drop, on every path.
                let scratch = if let Some(base) = scratch_base {
                    std::fs::create_dir_all(&base).map_err(|e| {
                        Error::Internal(format!("app package scratch dir failed: {e}"))
                    })?;
                    tempfile::Builder::new()
                        .prefix("intent-app-package-")
                        .tempdir_in(&base)
                } else {
                    tempfile::Builder::new()
                        .prefix("intent-app-package-")
                        .tempdir()
                }
                .map_err(|e| Error::Internal(format!("app package scratch dir failed: {e}")))?;
                package::unpack_package(&package_path, scratch.path())?;
                read_validated_bundle(scratch.path())
            })();
            (claim, read)
        })
        .await
        .map_err(|e| Error::Internal(format!("app package task failed: {e}")))?;
        let (_claim, read) = unpacked;
        let result = match read {
            Ok(read) => {
                self.install_bundle(read, None, replace, dry_run, preview)
                    .await
            }
            Err(e) => Err(e),
        };
        if result.is_ok() && !dry_run {
            self.app_package_upload_finish(upload_id).await;
        }
        result
    }

    /// The shared install path of both sources: library checks, record,
    /// files, sessions and events.
    async fn install_bundle(
        &self,
        read: ValidatedBundle,
        source: Option<Source>,
        replace: bool,
        dry_run: bool,
        preview: Option<&Map<String, Value>>,
    ) -> Result<Value> {
        let (bundle, manifest, signature) = read;
        if manifest.level == 3 && !intent_core::apps::APPS_PRIVILEGED {
            return Err(level_unavailable());
        }

        let _library = self.apps.library.lock().await;
        let existing = self.load_app(&manifest.id).await?;
        if existing.is_some() && !replace {
            return Err(app_refusal(
                "app-exists",
                "an app with this id is installed",
            ));
        }
        let now = now_iso();
        let approval_reset = existing
            .as_ref()
            .is_some_and(|old| old.bundle_hash != bundle.hash);
        let approval = match &existing {
            Some(old) if !approval_reset && !dry_run => old.approval.clone(),
            _ => Approval::pending(),
        };
        let bundle_files_map = if self.app_bundles().is_object_backed() {
            use sha2::Digest as _;
            bundle
                .files
                .iter()
                .map(|f| (f.path.clone(), bundle::hex(&sha2::Sha256::digest(&f.bytes))))
                .collect()
        } else {
            BTreeMap::new()
        };
        let record = AppRecord {
            id: manifest.id.clone(),
            name: manifest.name.clone(),
            version: manifest.version.clone(),
            description: manifest.description.clone(),
            icon: manifest.icon.clone(),
            entry: manifest.entry.clone(),
            bundle_hash: bundle.hash.clone(),
            file_count: bundle.files.len() as u64,
            size_bytes: bundle.size_bytes,
            permissions: Permissions {
                level: manifest.level,
                features: manifest.features.clone(),
                scopes: manifest.scopes.clone(),
            },
            window: manifest.window.clone(),
            approval,
            source,
            installed_at: existing
                .as_ref()
                .map_or_else(|| now.clone(), |old| old.installed_at.clone()),
            updated_at: now,
            publisher: manifest.publisher.clone(),
            update_url: manifest.update_url.clone(),
            signature,
            bundle_files: bundle_files_map,
        };
        let replaced = existing.is_some();
        if dry_run {
            // Validates and answers; stores, ends and publishes nothing.
            if let Some(pg) = preview {
                let policy = self.apps.policy();
                let (features, grant, execution_policy) = proposed_grant(&record, pg, &policy)?;
                let risk = scopes::risk(
                    &features,
                    grant.as_ref().unwrap_or(&Scopes::default()),
                    &policy,
                );
                let mut shown = record.clone();
                shown.approval = Approval {
                    status: "approved".into(),
                    level: Some(record.permissions.level),
                    features,
                    bundle_hash: Some(record.bundle_hash.clone()),
                    approved_at: Some(now_iso()),
                    granted_scopes: grant,
                    execution_policy,
                };
                return Ok(json!({
                    "app": shown.to_wire(
                        false,
                        true,
                        &policy,
                        &std::collections::BTreeSet::new(),
                        &std::collections::BTreeSet::new(),
                        &BTreeMap::new(),
                    ),
                    "replaced": replaced,
                    "approvalReset": approval_reset,
                    "dryRun": true,
                    "risk": risk,
                }));
            }
            return Ok(json!({
                "app": record.to_wire(
                    false,
                    true,
                    &self.apps.policy(),
                    &std::collections::BTreeSet::new(),
                    &std::collections::BTreeSet::new(),
                    &BTreeMap::new(),
                ),
                "replaced": replaced,
                "approvalReset": approval_reset,
                "dryRun": true,
            }));
        }

        // Write the files (from the bytes that were hashed) before the
        // record, so a record never names a missing bundle.
        let old_hash = existing
            .as_ref()
            .filter(|old| old.bundle_hash != record.bundle_hash)
            .map(|old| (old.id.clone(), old.bundle_hash.clone()));
        let bundle_files = bundle
            .files
            .into_iter()
            .map(|f| crate::storage_ports::AppBundleFile {
                path: f.path,
                bytes: f.bytes,
            })
            .collect();
        let is_new_hash = existing
            .as_ref()
            .is_none_or(|old| old.bundle_hash != record.bundle_hash);
        self.app_bundles()
            .write_bundle(&record.id, &record.bundle_hash, bundle_files)
            .await?;
        if let Err(err) = self.save_app(&record).await {
            if is_new_hash {
                self.app_bundles()
                    .delete_bundle(&record.id, &record.bundle_hash)
                    .await;
            }
            return Err(err);
        }
        if replaced {
            self.apps
                .sessions()
                .end_app(&record.id, AppSessionEnd::Updated);
            self.flush_app_notices();
        }
        if let Some((old_id, old_bundle_hash)) = old_hash {
            self.app_bundles()
                .delete_bundle(&old_id, &old_bundle_hash)
                .await;
        }
        tracing::info!(app_id = %record.id, bundle_hash = %record.bundle_hash, replaced, "app installed");
        self.publish_app_event(
            intent_core::events::APP_INSTALLED,
            json!({
                "appId": record.id,
                "version": record.version,
                "bundleHash": record.bundle_hash,
                "replaced": replaced,
            }),
        )
        .await;
        if approval_reset {
            // A new hash clears every grant of the old one: the session (and
            // with it the path grants, prompts and secret requests) ended
            // above; the provided secret values go too.
            self.app_drop_secrets(&record.id, None).await?;
            self.app_audit(
                &record.id,
                None,
                "approval-reset",
                "ok",
                None,
                &format!("new bundle {}", record.bundle_hash),
                None,
            )
            .await;
            self.publish_approval_changed(&record).await;
        }
        Ok(json!({
            "app": self.app_wire(&record).await,
            "replaced": replaced,
            "approvalReset": approval_reset,
            "dryRun": false,
        }))
    }

    async fn app_uninstall(&self, params: &Map<String, Value>) -> Result<Value> {
        require_library_caller("app.uninstall")?;
        let app_id = req_str(params, "appId")?.to_owned();
        let _library = self.apps.library.lock().await;
        let _storage = self.apps.storage_gate.write().await;
        self.apps
            .sessions()
            .end_app(&app_id, AppSessionEnd::Uninstalled);
        self.flush_app_notices();
        // Delete the credential store items first: their names come from
        // the index rows that `delete_app` removes.
        if self.load_app(&app_id).await?.is_some() {
            self.app_drop_secrets(&app_id, None).await?;
        }
        let removed = self.store.delete_app(&app_id).await?;
        if !removed {
            return Ok(json!({ "removed": false }));
        }
        self.app_bundles().delete_app(&app_id).await;
        tracing::info!(app_id = %app_id, "app uninstalled");
        self.publish_app_event(intent_core::events::APP_REMOVED, json!({ "appId": app_id }))
            .await;
        Ok(json!({ "removed": true }))
    }

    async fn app_list(&self) -> Result<Value> {
        require_library_caller("app.list")?;
        let mut records = Vec::new();
        for json in self.store.list_app_records().await? {
            let record: AppRecord = serde_json::from_str(&json)
                .map_err(|e| Error::Internal(format!("app record is unreadable: {e}")))?;
            records.push(record);
        }
        records.sort_by(|a, b| {
            a.name
                .to_lowercase()
                .cmp(&b.name.to_lowercase())
                .then_with(|| a.id.cmp(&b.id))
        });
        let mut apps = Vec::with_capacity(records.len());
        for record in &records {
            apps.push(self.app_wire(record).await);
        }
        Ok(json!({ "apps": apps }))
    }

    async fn app_get(&self, params: &Map<String, Value>) -> Result<Value> {
        require_library_caller("app.get")?;
        let app_id = req_str(params, "appId")?;
        let record = self.load_app(app_id).await?.ok_or_else(app_not_found)?;
        Ok(json!({ "app": self.app_wire(&record).await }))
    }

    async fn app_approve(&self, params: &Map<String, Value>) -> Result<Value> {
        require_user("app.approve")?;
        let app_id = req_str(params, "appId")?.to_owned();
        let bundle_hash = req_str(params, "bundleHash")?.to_owned();
        let _library = self.apps.library.lock().await;
        let mut record = self.load_app(&app_id).await?.ok_or_else(app_not_found)?;
        if bundle_hash != record.bundle_hash {
            return Err(hash_mismatch(&record.bundle_hash));
        }
        let policy = self.apps.policy();
        let (features, grant, execution_policy) = proposed_grant(&record, params, &policy)?;
        let risk_acknowledged = opt_bool(params, "riskAcknowledged")?;
        let dry_run = opt_bool(params, "dryRun")?;
        let level = record.permissions.level;
        if dry_run {
            // The would-be App and the risk of the proposed grant; the
            // acknowledgement check is skipped and nothing is stored, ended
            // or published.
            let risk = scopes::risk(
                &features,
                grant.as_ref().unwrap_or(&Scopes::default()),
                &policy,
            );
            let mut preview = record.clone();
            preview.approval = Approval {
                status: "approved".into(),
                level: Some(level),
                features,
                bundle_hash: Some(record.bundle_hash.clone()),
                approved_at: Some(now_iso()),
                granted_scopes: grant,
                execution_policy,
            };
            return Ok(json!({
                "app": self.app_wire(&preview).await,
                "dryRun": true,
                "risk": risk,
            }));
        }
        let flags = grant
            .as_ref()
            .map(|g| scopes::critical_flags(g, &policy))
            .unwrap_or_default();
        if !flags.is_empty() && !risk_acknowledged {
            return Err(privileged::risk_not_acknowledged(&flags));
        }
        if record.approved_for_installed_hash()
            && record.approval.level == Some(level)
            && record.approval.features == features
            && record.approval.granted_scopes == grant
            && record.approval.execution_policy == execution_policy
        {
            return Ok(json!({ "app": self.app_wire(&record).await }));
        }
        let grant_changed = record.approval.status == "approved"
            && (record.approval.features != features
                || record.approval.granted_scopes != grant
                || record.approval.execution_policy != execution_policy);
        let now = now_iso();
        let kept_names: Vec<String> = grant
            .as_ref()
            .and_then(|g| g.secrets.as_ref())
            .map(|s| s.names.clone())
            .unwrap_or_default();
        record.approval = Approval {
            status: "approved".into(),
            level: Some(level),
            features,
            bundle_hash: Some(record.bundle_hash.clone()),
            approved_at: Some(now.clone()),
            granted_scopes: grant,
            execution_policy,
        };
        record.updated_at = now;
        self.save_app(&record).await?;
        if grant_changed {
            self.apps
                .sessions()
                .end_app(&record.id, AppSessionEnd::Updated);
            self.flush_app_notices();
        }
        // A new approval that removes a secret name drops its value.
        self.app_drop_secrets(&record.id, Some(&kept_names)).await?;
        tracing::info!(app_id = %record.id, bundle_hash = %record.bundle_hash, "app approved");
        self.app_audit(
            &record.id,
            None,
            "approve",
            "ok",
            None,
            &format!(
                "level {level}, features [{}]",
                record.approval.features.join(", ")
            ),
            None,
        )
        .await;
        self.publish_approval_changed(&record).await;
        Ok(json!({ "app": self.app_wire(&record).await }))
    }

    async fn app_revoke(&self, params: &Map<String, Value>) -> Result<Value> {
        require_library_caller("app.revoke")?;
        let app_id = req_str(params, "appId")?.to_owned();
        let _library = self.apps.library.lock().await;
        let mut record = self.load_app(&app_id).await?.ok_or_else(app_not_found)?;
        self.apps
            .sessions()
            .end_app(&record.id, AppSessionEnd::Revoked);
        self.flush_app_notices();
        if record.approval.status != "approved" {
            return Ok(json!({ "app": self.app_wire(&record).await, "revoked": false }));
        }
        record.approval.status = "revoked".into();
        record.updated_at = now_iso();
        self.save_app(&record).await?;
        self.app_drop_secrets(&record.id, None).await?;
        tracing::info!(app_id = %record.id, "app approval revoked");
        self.app_audit(&record.id, None, "revoke", "ok", None, "", None)
            .await;
        self.publish_approval_changed(&record).await;
        Ok(json!({ "app": self.app_wire(&record).await, "revoked": true }))
    }

    async fn app_read_bundle(&self, params: &Map<String, Value>) -> Result<Value> {
        require_library_caller("app.readBundle")?;
        let app_id = req_str(params, "appId")?;
        let path = req_str(params, "path")?.to_owned();
        let expected = opt_str(params, "bundleHash")?;
        let record = self.load_app(app_id).await?.ok_or_else(app_not_found)?;
        if expected.is_some_and(|h| h != record.bundle_hash) {
            return Err(hash_mismatch(&record.bundle_hash));
        }
        let file_sha = record.bundle_files.get(&path).map(String::as_str);
        let bytes = self
            .app_bundles()
            .read_file(&record.id, &record.bundle_hash, &path, file_sha)
            .await?
            .ok_or_else(|| app_refusal("file-not-found", "no such file in the bundle"))?;
        Ok(json!({
            "path": path,
            "mimeType": bundle::mime_type(&path),
            "sizeBytes": bytes.len(),
            "contentBase64": base64::engine::general_purpose::STANDARD.encode(&bytes),
        }))
    }

    async fn app_session_open(&self, params: &Map<String, Value>) -> Result<Value> {
        require_user("app.session.open")?;
        let app_id = req_str(params, "appId")?.to_owned();
        let host_blocked = host_blocked_paths(params)?;
        let _library = self.apps.library.lock().await;
        let record = self.load_app(&app_id).await?.ok_or_else(app_not_found)?;
        if !record.approved_for_installed_hash() {
            return Err(app_refusal(
                "not-approved",
                "the app is not approved for its installed bundle",
            ));
        }
        let mut raw = [0u8; 32];
        getrandom::fill(&mut raw)
            .map_err(|e| Error::Internal(format!("session token generation failed: {e}")))?;
        let token = bundle::hex(&raw);
        let session_id = format!("as_{}", uuid::Uuid::new_v4().simple());
        let level = record.approval.level.unwrap_or(record.permissions.level);
        let principal = Arc::new(AppPrincipal {
            app_id: record.id.clone(),
            name: record.name.clone(),
            bundle_hash: record.bundle_hash.clone(),
            level,
            features: record.approval.features.clone(),
            session_id: session_id.clone(),
        });
        let result = json!({
            "sessionId": session_id,
            "appId": record.id,
            "bundleHash": record.bundle_hash,
            "level": level,
            "features": record.approval.features,
            "grantedScopes": record.approval.granted_scopes,
            "executionPolicy": record.approval.execution_policy,
            "entry": record.entry,
            "window": record.window,
        });
        let picks = |list: Option<&Vec<String>>| {
            list.is_some_and(|l| l.iter().any(|e| e == scopes::USER_PICK))
        };
        let req_fs = record.permissions.scopes.fs.as_ref();
        let (end, _) = tokio::sync::watch::channel(false);
        {
            let mut sessions = self.apps.sessions();
            // At most one session per app: a new open ends the old one.
            sessions.end_app(&record.id, AppSessionEnd::Closed);
            let hash = token_hash(&token);
            sessions.tokens.insert(hash, session_id.clone());
            sessions
                .apps_open
                .insert(record.id.clone(), session_id.clone());
            sessions.ids.insert(
                session_id.clone(),
                SessionEntry {
                    principal,
                    token_hash: hash,
                    result: result.clone(),
                    end,
                    grant: record.approval.granted_scopes.clone().map(Arc::new),
                    exec_policy: record.approval.execution_policy.clone(),
                    pick_read: picks(req_fs.and_then(|f| f.read.as_ref())),
                    pick_write: picks(req_fs.and_then(|f| f.write.as_ref())),
                    path_grants: Vec::new(),
                    secret_requests: Vec::new(),
                    host_blocked,
                },
            );
        }
        self.flush_app_notices();
        tracing::info!(app_id = %record.id, session_id = %session_id, "app session opened");
        let mut out = result;
        if let Some(obj) = out.as_object_mut() {
            obj.insert("token".into(), json!(token));
        }
        Ok(out)
    }

    fn app_session_close(&self, params: &Map<String, Value>) -> Result<Value> {
        require_library_caller("app.session.close")?;
        let session_id = req_str(params, "sessionId")?;
        let closed = self.apps.sessions().end(session_id, AppSessionEnd::Closed);
        self.flush_app_notices();
        Ok(json!({ "closed": closed }))
    }

    /// `app.session.attach`: the token's live session, with an end signal
    /// subscribed under the same lock that proves it is live, so an end
    /// after this returns is always observed.
    pub(crate) fn app_session_attach_op(&self, token: &str) -> Result<AppAttachment> {
        require_library_caller("app.session.attach")?;
        let invalid = || app_refusal("session-invalid", "the app session is unknown or ended");
        if token.len() != 64 || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(invalid());
        }
        let sessions = self.apps.sessions();
        let id = sessions
            .tokens
            .get(&token_hash(token))
            .ok_or_else(invalid)?;
        let entry = sessions.ids.get(id).ok_or_else(invalid)?;
        Ok(AppAttachment {
            principal: entry.principal.clone(),
            result: entry.result.clone(),
            ended: entry.end.subscribe(),
        })
    }

    /// End the sessions an administrator connection opened (it closed).
    pub(crate) fn app_sessions_end_op(&self, session_ids: &[String]) {
        {
            let mut sessions = self.apps.sessions();
            for id in session_ids {
                sessions.end(id, AppSessionEnd::Closed);
            }
        }
        self.flush_app_notices();
    }

    /// Publish `app:secrets-changed` for secret requests that ended with
    /// their session (§5.60 "Secrets": an ended request publishes it).
    fn flush_app_notices(&self) {
        let ended = std::mem::take(&mut self.apps.sessions().ended_requests);
        for (app_id, names) in ended {
            self.publish_app_transient(
                intent_core::events::APP_SECRETS_CHANGED,
                json!({ "appId": app_id, "names": names }),
            );
        }
    }

    /// The bound app, re-checked against the live session table: a call that
    /// raced its session's end is refused even before the transport closes
    /// the connection.
    fn live_app(&self) -> Result<Arc<AppPrincipal>> {
        live_app_in(&self.apps)
    }

    /// The apps state, for a storage write (`app.storage.set` / `delete`,
    /// request-safe): read under the accepted gate `app_session`. The
    /// session the call names is bound to the connection the call arrives
    /// on, so it is in this process's table; the storage gate orders the
    /// write with an uninstall in this process, and the store write's own
    /// installed check with one in any process. Every other access to the
    /// apps state still trips `apps`.
    fn storage_apps(&self) -> &AppsState {
        intent_core::request_scope::ProcessLocal::<Arc<AppsState>>::accepted_read(
            &self.apps,
            "app_session",
        )
    }

    /// Enter the storage gate for a write and recheck, under it, that the
    /// session is still live (an uninstall in between ended it).
    async fn storage_write_guard<'a>(
        apps: &'a AppsState,
        app: &AppPrincipal,
    ) -> Result<tokio::sync::RwLockReadGuard<'a, ()>> {
        #[cfg(test)]
        {
            let pause = apps
                .storage_write_pause
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(pause) = pause {
                pause.pause().await;
            }
        }
        let guard = apps.storage_gate.read().await;
        if apps.sessions().ids.contains_key(&app.session_id) {
            Ok(guard)
        } else {
            Err(Error::Forbidden("app session ended".into()))
        }
    }

    async fn app_storage_get(&self, params: &Map<String, Value>) -> Result<Value> {
        let app = self.live_app()?;
        let key = storage_key(params)?;
        match self.store.app_storage_get(&app.app_id, &key).await? {
            None => Ok(json!({ "found": false, "value": Value::Null })),
            Some(json) => {
                let value: Value = serde_json::from_str(&json)
                    .map_err(|e| Error::Internal(format!("app storage value unreadable: {e}")))?;
                Ok(json!({ "found": true, "value": value }))
            }
        }
    }

    async fn app_storage_set(&self, params: &Map<String, Value>) -> Result<Value> {
        let apps = self.storage_apps();
        let app = live_app_in(apps)?;
        let key = storage_key(params)?;
        let Some(value) = params.get("value") else {
            return Err(app_invalid_params("value is required"));
        };
        let encoded = serde_json::to_string(value)
            .map_err(|e| Error::Internal(format!("app storage encode failed: {e}")))?;
        if encoded.len() > STORAGE_VALUE_MAX_BYTES {
            return Err(app_refusal(
                "value-too-large",
                "the serialized value is larger than 256 KiB",
            ));
        }
        let size = (key.len() + encoded.len()) as u64;
        let _storage = Self::storage_write_guard(apps, &app).await?;
        match self
            .store
            .app_storage_set(
                &app.app_id,
                &key,
                &encoded,
                size,
                STORAGE_QUOTA_BYTES,
                &|record| session_still_granted(&app, record),
            )
            .await?
        {
            AppStorageWrite::Written { used_bytes } => Ok(json!({ "usedBytes": used_bytes })),
            AppStorageWrite::OverQuota { used_bytes } => Err(AppError::params(
                "quota-exceeded",
                "the app storage quota is exceeded",
                json!({ "limitBytes": STORAGE_QUOTA_BYTES, "usedBytes": used_bytes }),
            )
            .into_error()),
            // An uninstall, revoke or update (in any process) committed
            // first: it ended the session, as the session check would say.
            AppStorageWrite::NotGranted => Err(Error::Forbidden("app session ended".into())),
        }
    }

    async fn app_storage_delete(&self, params: &Map<String, Value>) -> Result<Value> {
        let apps = self.storage_apps();
        let app = live_app_in(apps)?;
        let key = storage_key(params)?;
        let _storage = Self::storage_write_guard(apps, &app).await?;
        let deleted = self
            .store
            .app_storage_delete(&app.app_id, &key, &|record| {
                session_still_granted(&app, record)
            })
            .await?
            .ok_or_else(|| Error::Forbidden("app session ended".into()))?;
        Ok(json!({ "deleted": deleted }))
    }

    async fn app_storage_list(&self, params: &Map<String, Value>) -> Result<Value> {
        let app = self.live_app()?;
        let prefix = opt_str(params, "prefix")?.unwrap_or("");
        let after = opt_str(params, "cursor")?.map(decode_cursor).transpose()?;
        let limit = opt_u64(params, "limit")?.unwrap_or(100);
        if !(1..=1000).contains(&limit) {
            return Err(app_invalid_params("limit must be 1–1000"));
        }
        let limit = u32::try_from(limit).unwrap_or(1000);
        let mut keys = self
            .store
            .app_storage_list(&app.app_id, prefix, after.as_deref(), limit + 1)
            .await?;
        let next_cursor = if keys.len() > limit as usize {
            keys.truncate(limit as usize);
            keys.last().map(|k| bundle::hex(k.as_bytes()))
        } else {
            None
        };
        Ok(json!({ "keys": keys, "nextCursor": next_cursor }))
    }

    fn app_notify(&self, params: &Map<String, Value>) -> Result<Value> {
        let app = self.live_app()?;
        require_feature(&app, APP_FEATURE_NOTIFICATIONS)?;
        let title = req_str(params, "title")?.trim();
        let title_len = title.chars().count();
        if title_len == 0 || title_len > 128 {
            return Err(app_invalid_params("title must be 1–128 chars"));
        }
        if opt_str(params, "body")?.is_some_and(|b| b.chars().count() > 1024) {
            return Err(app_invalid_params("body must be at most 1024 chars"));
        }
        if opt_str(params, "tag")?.is_some_and(|t| !(1..=64).contains(&t.chars().count())) {
            return Err(app_invalid_params("tag must be 1–64 chars"));
        }
        {
            let mut map = self
                .apps
                .notify
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let now = Instant::now();
            let window = map.entry(app.app_id.clone()).or_default();
            while window
                .front()
                .is_some_and(|t| now.duration_since(*t) >= NOTIFY_WINDOW)
            {
                window.pop_front();
            }
            if window.len() >= NOTIFY_LIMIT {
                let oldest = window.front().copied().unwrap_or(now);
                let wait = NOTIFY_WINDOW.saturating_sub(now.duration_since(oldest));
                return Err(rate_limited(
                    u64::try_from(wait.as_millis()).unwrap_or(u64::MAX).max(1),
                ));
            }
            window.push_back(now);
        }
        Ok(json!({ "notificationId": format!("an_{}", uuid::Uuid::new_v4().simple()) }))
    }

    /// The `AppModelProvider` rows and the default provider (§5.60).
    /// The `AppModelProvider` rows and the default provider (§5.60): every
    /// registered one-shot provider and every named profile of one, as the
    /// exact reference the shared one-shot route runs (a profile keeps its
    /// own account). `available` is the same readiness decision the route
    /// depends on: enabled, not refused by a cached sign-in verdict, and
    /// installed (adapter and CLI) — or, on an orchestrator, enabled only,
    /// since the call runs on a machine.
    fn app_model_providers(&self) -> (Option<String>, Vec<Value>) {
        let settings = self.effective_settings();
        let catalog = self.cached_models();
        let mut refs: Vec<(String, String)> = Vec::new();
        for id in ONE_SHOT_PROVIDERS {
            if intent_providers::find_provider(id).is_some() {
                refs.push((
                    (*id).to_owned(),
                    intent_providers::provider_config(id)
                        .display_name
                        .to_owned(),
                ));
            }
        }
        for meta in self.provider_profiles.profiles().unwrap_or_default().iter() {
            let base = meta.base_provider.as_str();
            if ONE_SHOT_PROVIDERS.contains(&base) && intent_providers::find_provider(base).is_some()
            {
                refs.push((
                    format!("{base}@{}", meta.id),
                    format!(
                        "{} ({})",
                        intent_providers::provider_config(base).display_name,
                        meta.name
                    ),
                ));
            }
        }
        let local = self.may_spawn_provider_locally();
        let mut providers = Vec::new();
        for (provider_ref, display) in &refs {
            let is_profile = intent_providers::split_profile_ref(provider_ref).is_some();
            // A profile, and a Default with saved overrides, runs with its
            // own overlay: the bare installation's sign-in verdict does not
            // apply to it (as for agent creation).
            let check_bare_verdict = !is_profile && !self.default_has_overrides(provider_ref);
            let is_auggie = intent_providers::base_provider_id(provider_ref) == "auggie";
            let method = "app.complete";
            let ready = if !local {
                crate::agent_ops::ensure_provider_enabled(
                    method,
                    provider_ref,
                    crate::provider_enablement::ProviderEnablement::of(&settings),
                )
            } else if is_auggie {
                // The auggie print route resolves its CLI itself
                // (`context.auggiePath` exclusively when set, else
                // discovery), so its readiness is that resolution.
                crate::agent_ops::ensure_provider_enabled(
                    method,
                    provider_ref,
                    crate::provider_enablement::ProviderEnablement::of(&settings),
                )
                .and_then(|()| {
                    if check_bare_verdict {
                        crate::agent_ops::ensure_provider_authenticated(
                            method,
                            provider_ref,
                            crate::provider_auth::cached_auth_verdict(provider_ref),
                        )
                    } else {
                        Ok(())
                    }
                })
                .and_then(|()| self.one_shot_auggie_bin().map(|_| ()))
            } else {
                crate::agent_ops::ensure_provider_available_checked(
                    method,
                    provider_ref,
                    &settings,
                    check_bare_verdict,
                )
            }
            .and_then(|()| self.ensure_provider_ref_selectable_in(provider_ref, &settings));
            let models: Vec<Value> = catalog
                .cached_catalog_rows(provider_ref)
                .unwrap_or_default()
                .into_iter()
                .map(|row| json!({ "id": row.id, "displayName": row.name }))
                .collect();
            // Web tools run on the local ACP route only; an orchestrator's
            // machine call runs without tools.
            let web_tools = local
                && crate::complete_ops::WEB_TOOL_PROVIDERS
                    .contains(&intent_providers::base_provider_id(provider_ref));
            providers.push(json!({
                "providerId": provider_ref,
                "displayName": display,
                "available": ready.is_ok(),
                "reason": ready.err().map(|e| e.to_string()),
                "defaultModel": catalog.cached_default_model(provider_ref),
                "models": models,
                "webTools": web_tools,
            }));
        }
        // The effective default as configured (a profile reference stays a
        // profile reference), when it is one of the rows.
        let default = crate::agent_session::derived_default_provider(&settings)
            .filter(|p| refs.iter().any(|(r, _)| r == p));
        (default, providers)
    }

    fn app_models_list(&self) -> Result<Value> {
        let app = self.live_app()?;
        require_feature(&app, APP_FEATURE_MODELS)?;
        let (default, providers) = self.app_model_providers();
        Ok(json!({ "defaultProvider": default, "providers": providers }))
    }

    async fn app_complete(&self, params: &Map<String, Value>) -> Result<Value> {
        let app = self.live_app()?;
        require_feature(&app, APP_FEATURE_MODELS)?;
        let prompt = req_str(params, "prompt")?;
        let prompt_len = prompt.chars().count();
        if prompt_len == 0 || prompt_len > 200_000 {
            return Err(app_invalid_params("prompt must be 1–200000 chars"));
        }
        let system = opt_str(params, "system")?;
        if system.is_some_and(|s| s.chars().count() > 50_000) {
            return Err(app_invalid_params("system must be at most 50000 chars"));
        }
        let reasoning_effort = opt_str(params, "reasoningEffort")?;
        let requested_tools = opt_complete_tools(params)?;
        let requested_timeout = opt_u64(params, "timeoutMs")?;
        if requested_timeout.is_some_and(|t| !(1000..=300_000).contains(&t)) {
            return Err(app_invalid_params("timeoutMs must be 1000–300000"));
        }
        let (default, providers) = self.app_model_providers();
        let (provider_id, model) = match resolve_app_route(
            opt_str(params, "provider")?,
            opt_str(params, "model")?,
            default.as_deref(),
            &providers,
        )? {
            AppRoute::Run { provider, model } => (provider, model),
            AppRoute::Unavailable(reason) => {
                return Ok(json!({ "available": false, "reason": reason }))
            }
        };
        // A provider without web tool support runs without tools; the
        // result's `tools` says what the call could use.
        let tools = match requested_tools {
            Some(OneShotTools::Web)
                if providers.iter().any(|p| {
                    p["providerId"].as_str() == Some(provider_id.as_str())
                        && p["webTools"] == json!(true)
                }) =>
            {
                OneShotTools::Web
            }
            _ => OneShotTools::None,
        };
        let timeout_ms = requested_timeout.unwrap_or(if tools == OneShotTools::Web {
            COMPLETE_WEB_DEFAULT_TIMEOUT_MS
        } else {
            COMPLETE_DEFAULT_TIMEOUT_MS
        });

        let _slot = {
            let mut map = self
                .apps
                .in_flight
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let n = map.entry(app.app_id.clone()).or_insert(0);
            if *n >= COMPLETE_MAX_IN_FLIGHT {
                return Err(rate_limited(1000));
            }
            *n += 1;
            InFlight {
                state: &self.apps,
                app_id: app.app_id.clone(),
            }
        };
        // No workspace: a private temporary directory, removed after.
        let cwd = tempfile::Builder::new()
            .prefix("intent-app-")
            .tempdir()
            .map_err(|e| Error::Internal(format!("app.complete temp dir failed: {e}")))?;
        tracing::info!(
            app_id = %app.app_id,
            provider = %provider_id,
            model = model.as_deref().unwrap_or(""),
            web_tools = tools == OneShotTools::Web,
            "app.complete"
        );
        // The call runs in its own task and the deadline is applied from
        // here: a provider step that blocks its thread (CLI discovery, a
        // stuck spawn) cannot hold the timeout back. On expiry the task is
        // aborted, which drops the provider child (`kill_on_drop`) and the
        // private cwd. The inner route keeps a longer deadline of its own.
        let inner_timeout = timeout_ms + 5_000;
        let svc = self.clone();
        let (run_provider, run_model) = (provider_id.clone(), model.clone());
        let (prompt, system, effort) = (
            prompt.to_owned(),
            system.map(str::to_owned),
            reasoning_effort.map(str::to_owned),
        );
        let task = intent_core::caller::spawn_with_current_caller(async move {
            let settings = svc.effective_settings();
            let effective = crate::agent_session::derived_default_provider(&settings);
            let result = Box::pin(svc.complete_once_on_route(
                &settings,
                effective.as_deref(),
                run_provider,
                run_model,
                None,
                effort.as_deref(),
                prompt,
                system,
                crate::complete_ops::CompleteOnceCwd::Private(cwd.path().to_path_buf()),
                Some(inner_timeout),
                inner_timeout,
                tools,
            ))
            .await;
            drop(cwd);
            result
        });
        let abort = task.abort_handle();
        let outcome = match tokio::time::timeout(Duration::from_millis(timeout_ms), task).await {
            Err(_) => {
                abort.abort();
                Err(())
            }
            Ok(Ok(result)) => Ok(result),
            Ok(Err(join)) => {
                return Err(Error::Internal(format!("app.complete task failed: {join}")))
            }
        };
        let timeout =
            || AppError::service("timeout", "the model call timed out", json!({})).into_error();
        let result = match outcome {
            Err(()) => return Err(timeout()),
            Ok(Err(e)) if e.to_string().contains("timed out") => return Err(timeout()),
            Ok(other) => other?,
        };
        if result.get("available") == Some(&json!(false)) {
            return Ok(json!({
                "available": false,
                "reason": result.get("reason").cloned().unwrap_or(Value::Null),
            }));
        }
        let text = result
            .get("text")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let model_used = result
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or(model)
            .unwrap_or_default();
        let mut reply = json!({
            "available": true,
            "text": text,
            "provider": provider_id,
            "model": model_used,
        });
        // Only a call that asked about tools gets the tool fields, so the
        // reply to every other call is unchanged.
        if requested_tools.is_some() {
            let tool_uses = result.get("toolUses").cloned().unwrap_or_else(|| json!([]));
            let names: Vec<&str> = tool_uses
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|u| u["name"].as_str())
                .collect();
            if !names.is_empty() {
                tracing::info!(
                    app_id = %app.app_id,
                    provider = %provider_id,
                    tool_uses = names.len(),
                    tools = ?names,
                    "app.complete tool use"
                );
            }
            reply["tools"] = if tools == OneShotTools::Web {
                json!(["web"])
            } else {
                json!([])
            };
            reply["toolUses"] = tool_uses;
        }
        Ok(reply)
    }

    fn admit_workspaces_start(&self, app_id: &str) -> Result<()> {
        let mut map = self
            .apps
            .workspace_read_starts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        let window = map.entry(app_id.to_owned()).or_default();
        while window
            .front()
            .is_some_and(|t| now.duration_since(*t) >= WORKSPACES_WINDOW)
        {
            window.pop_front();
        }
        if window.len() >= WORKSPACES_PER_MINUTE {
            let oldest = window.front().copied().unwrap_or(now);
            let wait = WORKSPACES_WINDOW.saturating_sub(now.duration_since(oldest));
            return Err(rate_limited(
                u64::try_from(wait.as_millis()).unwrap_or(u64::MAX).max(1),
            ));
        }
        window.push_back(now);
        Ok(())
    }

    async fn app_workspaces_call(
        &self,
        method: &str,
        params: &Map<String, Value>,
    ) -> Result<Value> {
        let app = self.live_app()?;
        let started = Instant::now();
        let result = self.app_workspaces_inner(&app, method, params).await;
        let (outcome, code) = match &result {
            Ok(_) => ("ok", None),
            Err(Error::Forbidden(_)) => ("denied", Some("forbidden".to_owned())),
            Err(Error::App(a)) => {
                let c = a.data_code().to_owned();
                ("error", Some(c))
            }
            Err(_) => ("error", Some("internal".to_owned())),
        };
        let summary = workspaces_audit_summary(method, params);
        self.app_audit(
            &app.app_id,
            Some(&app.session_id),
            method,
            outcome,
            code.as_deref(),
            &summary,
            Some(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)),
        )
        .await;
        result
    }

    async fn app_workspaces_inner(
        &self,
        app: &AppPrincipal,
        method: &str,
        params: &Map<String, Value>,
    ) -> Result<Value> {
        require_feature(app, APP_FEATURE_WORKSPACE_READ)?;
        let _slot = self.acquire_slot("workspaces", &app.app_id, WORKSPACES_MAX_IN_FLIGHT, 100)?;
        self.admit_workspaces_start(&app.app_id)?;
        match method {
            "app.workspaces.list" => self.app_workspaces_list(params).await,
            "app.workspaces.get" => self.app_workspaces_get(params).await,
            _ => Err(Error::NotFound(format!("method {method}"))),
        }
    }

    async fn app_workspaces_list(&self, params: &Map<String, Value>) -> Result<Value> {
        let include_archived = opt_bool(params, "includeArchived")?;
        let include_retired = opt_bool(params, "includeRetired")?;
        let limit = opt_u64(params, "limit")?.unwrap_or(WORKSPACES_LIST_DEFAULT_LIMIT);
        if !(1..=WORKSPACES_LIST_MAX_LIMIT).contains(&limit) {
            return Err(app_invalid_params(format!(
                "limit must be 1–{WORKSPACES_LIST_MAX_LIMIT}"
            )));
        }
        let limit = usize::try_from(limit).unwrap_or(200);
        let scope = json!(["app.workspaces.list", include_archived, include_retired]);
        let after = opt_str(params, "cursor")?
            .map(|token| {
                crate::pagination::decode_keyset_token(token, &scope)
                    .map_err(|e| app_invalid_params(e.to_string()))
            })
            .transpose()?;
        let filter = WorkspaceListFilter {
            include_archived,
            include_retired,
        };
        let mut rows = Vec::with_capacity(limit + 1);
        let mut cursor = after;
        let page_size = limit + 1;
        while rows.len() < page_size {
            let batch = self
                .store
                .list_workspaces_page(
                    filter,
                    cursor.as_ref().map(|(c, i)| (c.as_str(), i.as_str())),
                    page_size,
                )
                .await?;
            let exhausted = batch.len() < page_size;
            if let Some(last) = batch.last() {
                cursor = Some((last.created_at.clone(), last.id.0.clone()));
            }
            for ws in batch {
                if ws.status != WorkspaceStatus::Deleted {
                    rows.push(ws);
                    if rows.len() == page_size {
                        break;
                    }
                }
            }
            if exhausted {
                break;
            }
        }
        let has_more = rows.len() > limit;
        rows.truncate(limit);
        let next_cursor = if has_more {
            rows.last()
                .map(|ws| crate::pagination::encode_keyset_token(&scope, &ws.created_at, &ws.id.0))
        } else {
            None
        };
        let workspaces: Vec<Value> = rows.iter().map(app_workspace_wire).collect();
        Ok(json!({
            "workspaces": workspaces,
            "nextCursor": next_cursor,
        }))
    }

    async fn app_workspaces_get(&self, params: &Map<String, Value>) -> Result<Value> {
        let workspace_id = req_str(params, "workspaceId")?;
        if workspace_id.is_empty() {
            return Err(app_invalid_params("workspaceId must be a non-empty string"));
        }
        if workspace_id == CHIEF_WORKSPACE_ID || workspace_id.starts_with(HOME_RECORD_PREFIX) {
            return Err(app_refusal(
                "not-found",
                format!("workspace not found: {workspace_id}"),
            ));
        }
        match self
            .store
            .get_workspace(&WorkspaceId::from_string(workspace_id.to_owned()))
            .await
        {
            Ok(ws) if ws.status != WorkspaceStatus::Deleted => {
                Ok(json!({ "workspace": app_workspace_wire(&ws) }))
            }
            Ok(_) | Err(Error::NotFound(_)) => Err(app_refusal(
                "not-found",
                format!("workspace not found: {workspace_id}"),
            )),
            Err(e) => Err(e),
        }
    }
}

fn workspaces_audit_summary(method: &str, params: &Map<String, Value>) -> String {
    match method {
        "app.workspaces.list" => {
            let include_archived = params
                .get("includeArchived")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let include_retired = params
                .get("includeRetired")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let limit = params
                .get("limit")
                .and_then(Value::as_u64)
                .unwrap_or(WORKSPACES_LIST_DEFAULT_LIMIT);
            format!(
                "includeArchived={include_archived} includeRetired={include_retired} limit={limit}"
            )
        }
        "app.workspaces.get" => params
            .get("workspaceId")
            .and_then(Value::as_str)
            .map(|id| format!("workspaceId={id}"))
            .unwrap_or_default(),
        _ => String::new(),
    }
}

fn app_workspace_wire(ws: &intent_core::Workspace) -> Value {
    let trimmed_title = ws.title.trim();
    let has_title = !trimmed_title.is_empty() && trimmed_title != ws.id.as_str();
    let title = if trimmed_title.is_empty() {
        ws.id.as_str()
    } else {
        trimmed_title
    };
    let status_message = ws
        .status_message
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or(Value::Null, |s| Value::String(s.to_owned()));
    let worktree_path = if ws.is_remote || ws.status == WorkspaceStatus::Retired {
        None
    } else {
        [
            ws.worktree_path.as_deref(),
            ws.path.as_deref(),
            ws.repository_path.as_deref(),
        ]
        .into_iter()
        .flatten()
        .find(|p| !p.is_empty())
    };
    let archived = ws.archived
        || matches!(
            ws.status,
            WorkspaceStatus::Archived | WorkspaceStatus::Retired
        );
    json!({
        "id": ws.id.as_str(),
        "title": title,
        "hasTitle": has_title,
        "status": ws.status,
        "archived": archived,
        "statusMessage": status_message,
        "branch": ws.branch,
        "repositoryName": ws.repository_name,
        "worktreePath": worktree_path,
        "createdAt": ws.created_at,
        "updatedAt": ws.updated_at,
        "lastActivity": ws.last_activity,
        "tags": ws.tags,
    })
}

/// The route `app.complete` runs on (§5.60 "explicit provider routing").
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum AppRoute {
    Run {
        provider: String,
        model: Option<String>,
    },
    Unavailable(String),
}

/// Choose the provider and model for `app.complete`: an explicit `provider`
/// is used as given (the default never overrides it) and must be listed;
/// `model` resolves against that provider only, else its `defaultModel`.
/// No provider at all, or an unavailable one, is the typed unavailable
/// result.
pub(crate) fn resolve_app_route(
    provider: Option<&str>,
    model: Option<&str>,
    default: Option<&str>,
    providers: &[Value],
) -> Result<AppRoute> {
    let Some(provider_id) = provider.or(default) else {
        return Ok(AppRoute::Unavailable(
            "No default model provider is set.".into(),
        ));
    };
    let Some(row) = providers
        .iter()
        .find(|p| p["providerId"].as_str() == Some(provider_id))
    else {
        return Err(app_refusal("provider-unknown", "unknown provider"));
    };
    let model = match model {
        Some(m) => {
            let known = row["models"]
                .as_array()
                .is_some_and(|ms| ms.iter().any(|x| x["id"].as_str() == Some(m)));
            if !known {
                return Err(app_refusal("model-unknown", "unknown model"));
            }
            Some(m.to_owned())
        }
        None => row["defaultModel"].as_str().map(str::to_owned),
    };
    if row["available"] == json!(false) {
        return Ok(AppRoute::Unavailable(
            row["reason"]
                .as_str()
                .unwrap_or("The provider is not available.")
                .to_owned(),
        ));
    }
    Ok(AppRoute::Run {
        provider: provider_id.to_owned(),
        model,
    })
}

/// The default library root for a `Services` without a configured data dir
/// (tests): a per-instance temporary directory, never shared.
pub(crate) fn default_apps_root() -> PathBuf {
    std::env::temp_dir().join(format!("intentd-apps-{}", uuid::Uuid::new_v4().simple()))
}

/// `<data dir>/apps`.
pub(crate) fn apps_root(data_dir: &Path) -> PathBuf {
    data_dir.join("apps")
}
