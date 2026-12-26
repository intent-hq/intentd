//! The M3 privileged app methods (PROTOCOL §5.60 "Privileged capabilities
//! (M3)"): dispatch, caps, the audit log, secrets, permission prompts and
//! session path grants. The capabilities themselves live in
//! [`super::network`], [`super::exec`] and [`super::fs`].
//!
//! Every privileged app call runs on the bound app principal of a live
//! session and checks its feature, then its granted scope; it is audited
//! whether it was allowed or refused. Secret values are memory-only and
//! appear in no result, log, event or audit row.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use intent_core::apps::{
    app_invalid_params, app_refusal, AppError, AppPrincipal, APP_FEATURE_EXEC, APP_FEATURE_FS_READ,
    APP_FEATURE_FS_WRITE, APP_FEATURE_NETWORK, APP_FEATURE_SECRETS,
};
use intent_core::{now_iso, Error, Result, WorkspaceId};
use intent_store::NewEvent;
use serde_json::{json, Map, Value};

use super::fs;
use super::paths::{Access, Root};
use super::scopes::{effective_binding, ExecutionPolicy, Scopes, USER_PICK};
use super::{
    exec, network, opt_str, req_str, require_feature, require_library_caller, require_user,
};
use crate::Services;

const FETCH_MAX_IN_FLIGHT: usize = 4;
const FETCH_PER_MINUTE: usize = 60;
const EXEC_MAX_IN_FLIGHT: usize = 2;
const FS_MAX_IN_FLIGHT: usize = 8;
const MAX_PATH_GRANTS: usize = 64;
const MAX_SECRET_REQUESTS: usize = 4;
const MAX_SECRET_BYTES: usize = 8192;
/// An unanswered prompt ends after 5 minutes.
pub(crate) const PROMPT_TIMEOUT: Duration = Duration::from_secs(5 * 60);
const AUDIT_KEEP_DAYS: i64 = 30;
const AUDIT_MAX_ROWS: u32 = 10_000;
const AUDIT_SUMMARY_CHARS: usize = 1024;
const PROMPT_DESCRIPTION_CHARS: usize = 2048;

/// The M3 app-principal methods (the level 3 additions).
pub(crate) const PRIVILEGED_APP_METHODS: &[&str] = &[
    "app.exec.run",
    "app.fs.delete",
    "app.fs.list",
    "app.fs.mkdir",
    "app.fs.read",
    "app.fs.stat",
    "app.fs.write",
    "app.network.fetch",
    "app.secrets.list",
    "app.secrets.request",
];

/// An open app permission prompt (memory only).
pub(crate) struct PendingPrompt {
    pub(crate) app_id: String,
    pub(crate) session_id: String,
    pub(crate) request: Value,
    pub(crate) tx: tokio::sync::oneshot::Sender<bool>,
}

/// What a privileged call of one session may use, read under the session
/// lock.
pub(crate) struct SessionView {
    pub(crate) grant: Arc<Scopes>,
    /// The daemon policy plus the session's `hostBlockedPaths`.
    pub(crate) paths: Arc<super::paths::PathPolicy>,
    pub(crate) policy: Option<ExecutionPolicy>,
    pub(crate) roots: Vec<Root>,
    pub(crate) ended: tokio::sync::watch::Receiver<bool>,
}

/// Releases one in-flight slot on drop.
pub(crate) struct Slot {
    state: Arc<super::AppsState>,
    key: (&'static str, String),
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut map = self
            .state
            .slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(n) = map.get_mut(&self.key) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                map.remove(&self.key);
            }
        }
    }
}

fn denied_code(code: &str) -> bool {
    matches!(
        code,
        "scope-denied"
            | "private-network-blocked"
            | "path-outside-root"
            | "secret-not-bound"
            | "user-denied"
            | "risk-not-acknowledged"
    )
}

fn user_denied() -> Error {
    app_refusal("user-denied", "the user did not allow the command")
}

fn session_invalid() -> Error {
    app_refusal("session-invalid", "the app session is unknown or ended")
}

fn not_approved() -> Error {
    app_refusal(
        "not-approved",
        "the app is not approved for its installed bundle",
    )
}

fn clip(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_owned()
    } else {
        s.chars().take(max.saturating_sub(1)).chain(['…']).collect()
    }
}

/// Wait until a session end signal fires (or its sender is gone).
pub(crate) async fn wait_ended(mut rx: tokio::sync::watch::Receiver<bool>) {
    loop {
        if *rx.borrow_and_update() {
            return;
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

/// The command line a prompt and an audit row show.
fn command_line(command: &str, args: &[String]) -> String {
    let mut out = command.to_owned();
    for a in args {
        out.push(' ');
        out.push_str(a);
    }
    out
}

/// The audit summary of a privileged call, before redaction.
fn call_summary(method: &str, params: &Map<String, Value>) -> String {
    let s = |k: &str| params.get(k).and_then(Value::as_str).unwrap_or("");
    match method {
        "app.network.fetch" => format!(
            "{} {}",
            params
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or("GET"),
            network::audit_url(s("url"))
        ),
        "app.exec.run" => {
            let args: Vec<String> = params
                .get("args")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default();
            command_line(s("command"), &args)
        }
        "app.secrets.request" => s("name").to_owned(),
        m if m.starts_with("app.fs.") => s("path").to_owned(),
        _ => String::new(),
    }
}

/// The critical flags of a session path grant: `fs-sensitive` when the
/// resolved path is or is inside a sensitive path, `fs-write-broad` for a
/// write grant of the home directory, an ancestor of it, or `/`. Sorted.
pub(crate) fn grant_flags(
    policy: &super::paths::PathPolicy,
    canon: &std::path::Path,
    access: Access,
) -> Vec<&'static str> {
    let mut flags = Vec::new();
    if policy.is_sensitive(canon) {
        flags.push("fs-sensitive");
    }
    let broad = canon.parent().is_none()
        || policy
            .home()
            .is_some_and(|h| super::paths::within(h, canon));
    if access == Access::Write && broad {
        flags.push("fs-write-broad");
    }
    flags.sort_unstable();
    flags
}

/// `-32602 risk-not-acknowledged { flags }`.
pub(crate) fn risk_not_acknowledged(flags: &[&str]) -> Error {
    AppError::params(
        "risk-not-acknowledged",
        "the granted scopes have critical flags: riskAcknowledged must be true",
        json!({ "flags": flags }),
    )
    .into_error()
}

/// The grant a fetch runs under: an Intent cloud tenant never reaches the
/// shared server's loopback, link-local or private network, so its
/// `allowPrivateNet` is ignored (A0 §6.8, like `/tunnel`).
pub(super) fn cloud_network_grant(
    kind: intent_core::TenantKind,
    grant: &Arc<Scopes>,
) -> Arc<Scopes> {
    match grant.network.as_ref() {
        Some(n) if kind.is_cloud() && n.allow_private_net => {
            let mut narrowed = Scopes::clone(grant);
            if let Some(n) = narrowed.network.as_mut() {
                n.allow_private_net = false;
            }
            Arc::new(narrowed)
        }
        _ => Arc::clone(grant),
    }
}

impl Services {
    // -----------------------------------------------------------------------
    // Shared helpers
    // -----------------------------------------------------------------------

    /// The values of `app_id` cached in memory (a copy). Enough for
    /// redaction of audit summaries: an app never reads a value, so it
    /// cannot put one into its params.
    pub(crate) fn app_memory_secret_values(
        &self,
        app_id: &str,
    ) -> BTreeMap<String, zeroize::Zeroizing<String>> {
        self.apps.secrets().get(app_id).cloned().unwrap_or_default()
    }

    /// The names of `app_id` whose value is in the credential store.
    async fn app_persisted_names(&self, app_id: &str) -> Result<BTreeSet<String>> {
        self.app_secret_sweep_once().await;
        Ok(self
            .store
            .app_secret_index_list()
            .await?
            .into_iter()
            .filter(|(a, _)| a == app_id)
            .map(|(_, n)| n)
            .collect())
    }

    /// `(provided, persisted)` names of `app_id`.
    pub(crate) async fn app_secret_state(
        &self,
        app_id: &str,
    ) -> Result<(BTreeSet<String>, BTreeSet<String>)> {
        let persisted = self.app_persisted_names(app_id).await?;
        let mut provided: BTreeSet<String> = self
            .apps
            .secrets()
            .get(app_id)
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default();
        provided.extend(persisted.iter().cloned());
        Ok((provided, persisted))
    }

    /// Every provided value of `app_id`: the memory cache, plus persisted
    /// values read from the store (and cached). A persisted value that
    /// cannot be read is no longer provided: its index row goes and
    /// `app:secrets-changed` is published.
    pub(crate) async fn app_secret_values(
        &self,
        app_id: &str,
    ) -> Result<BTreeMap<String, zeroize::Zeroizing<String>>> {
        // The sweep takes `secret_ops` itself: run it first. Then hold the
        // lock over the name selection, the store read and the cache update,
        // so a delete in between cannot be undone by a stale read.
        self.app_secret_sweep_once().await;
        let _ops = self.apps.secret_ops.lock().await;
        let mut values = self.app_memory_secret_values(app_id);
        let persisted: Vec<String> = self
            .store
            .app_secret_index_list()
            .await?
            .into_iter()
            .filter(|(a, _)| a == app_id)
            .map(|(_, n)| n)
            .collect();
        let missing: Vec<String> = persisted
            .into_iter()
            .filter(|n| !values.contains_key(n))
            .collect();
        if missing.is_empty() {
            return Ok(values);
        }
        self.retry_pending_deletes().await;
        let store = self.apps.secret_store();
        let app = app_id.to_owned();
        let names = missing.clone();
        let read = tokio::task::spawn_blocking(move || {
            names
                .into_iter()
                .map(|n| {
                    let v = store.get(&app, &n);
                    (n, v)
                })
                .collect::<Vec<_>>()
        })
        .await
        .map_err(|e| Error::Internal(format!("app secret read task failed: {e}")))?;
        let mut lost = Vec::new();
        for (name, result) in read {
            if let Ok(Some(v)) = result {
                self.apps
                    .secrets()
                    .entry(app_id.to_owned())
                    .or_default()
                    .insert(name.clone(), v.clone());
                values.insert(name, v);
            } else {
                tracing::warn!(app_id, name = %name, "app secret could not be read from the credential store");
                self.store
                    .app_secret_index_delete(app_id, Some(&name))
                    .await?;
                lost.push(name);
            }
        }
        if !lost.is_empty() {
            self.publish_app_transient(
                intent_core::events::APP_SECRETS_CHANGED,
                json!({ "appId": app_id, "names": lost }),
            );
        }
        Ok(values)
    }

    /// The pending secret requests of `app_id`'s open session: name →
    /// requestId.
    pub(crate) fn app_secret_requests(&self, app_id: &str) -> BTreeMap<String, String> {
        let sessions = self.apps.sessions();
        sessions
            .apps_open
            .get(app_id)
            .and_then(|sid| sessions.ids.get(sid))
            .map(|e| e.secret_requests.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Delete `items` from the credential store (blocking thread); each
    /// item with whether the store confirmed the delete.
    async fn store_delete(&self, items: Vec<(String, String)>) -> Vec<((String, String), bool)> {
        if items.is_empty() {
            return Vec::new();
        }
        let store = self.apps.secret_store();
        tokio::task::spawn_blocking(move || {
            items
                .into_iter()
                .map(|(app, name)| {
                    let ok = match store.delete(&app, &name) {
                        Ok(()) => true,
                        Err(e) => {
                            tracing::warn!(app_id = %app, name = %name, error = %e.0, "app secret delete did not finish");
                            false
                        }
                    };
                    ((app, name), ok)
                })
                .collect()
        })
        .await
        .unwrap_or_default()
    }

    /// Delete store items through the durable pending-delete marker
    /// (§5.60 "Deletes that cannot finish"): mark first, then delete, and
    /// remove the row only after the store confirms. The caller holds
    /// `secret_ops`.
    ///
    /// Fail-closed: when a marker cannot be written the store delete is
    /// still tried, and if that does not finish either the call fails
    /// (neither a durable marker nor a confirmed delete exists).
    async fn mark_and_delete(&self, items: Vec<(String, String)>) -> Result<()> {
        let mut unmarked: BTreeSet<(String, String)> = BTreeSet::new();
        let mut mark_error = None;
        for (app, name) in &items {
            if let Err(e) = self.store.app_secret_index_mark_pending(app, name).await {
                tracing::warn!(app_id = %app, error = %e, "app secret delete marker failed");
                unmarked.insert((app.clone(), name.clone()));
                mark_error = Some(e);
            }
        }
        for ((app, name), ok) in self.store_delete(items).await {
            if ok {
                self.store
                    .app_secret_index_delete(&app, Some(&name))
                    .await?;
            } else if unmarked.contains(&(app, name)) {
                return Err(mark_error.take().unwrap_or_else(|| {
                    Error::Internal("app secret delete could not be recorded".into())
                }));
            }
        }
        Ok(())
    }

    /// Retry every pending delete. The caller holds `secret_ops`.
    async fn retry_pending_deletes(&self) {
        let pending = self
            .store
            .app_secret_index_pending()
            .await
            .unwrap_or_default();
        for ((app, name), ok) in self.store_delete(pending).await {
            if ok {
                let _ = self.store.app_secret_index_delete(&app, Some(&name)).await;
            }
        }
    }

    /// Delete provided values of `app_id` (all, or those not in `keep`):
    /// the memory copy at once, the credential store item through a
    /// pending-delete marker. Publishes `app:secrets-changed` for the
    /// dropped names and returns how many were dropped (a name already
    /// marked counts as dropped).
    ///
    /// # Errors
    ///
    /// A delete that the store did not finish and that could not be
    /// recorded as pending (the memory copy is gone either way).
    pub(crate) async fn app_drop_secrets(
        &self,
        app_id: &str,
        keep: Option<&[String]>,
    ) -> Result<usize> {
        let keep_it = |n: &String| keep.is_some_and(|k| k.contains(n));
        // The sweep takes `secret_ops` itself: run it before holding it.
        self.app_secret_sweep_once().await;
        let _ops = self.apps.secret_ops.lock().await;
        self.retry_pending_deletes().await;
        let persisted = self.app_persisted_names(app_id).await.unwrap_or_default();
        let pending: BTreeSet<String> = self
            .store
            .app_secret_index_pending()
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|(a, _)| a == app_id)
            .map(|(_, n)| n)
            .collect();
        let mut dropped: BTreeSet<String> = persisted
            .iter()
            .chain(pending.iter())
            .filter(|n| !keep_it(n))
            .cloned()
            .collect();
        {
            let mut map = self.apps.secrets();
            if let Some(values) = map.get_mut(app_id) {
                let names: Vec<String> = values.keys().filter(|n| !keep_it(n)).cloned().collect();
                for n in names {
                    values.remove(&n);
                    dropped.insert(n);
                }
                if values.is_empty() {
                    map.remove(app_id);
                }
            }
        }
        let in_store: Vec<(String, String)> = persisted
            .iter()
            .filter(|n| dropped.contains(*n))
            .map(|n| (app_id.to_owned(), n.clone()))
            .collect();
        let deleted = self.mark_and_delete(in_store).await;
        if !dropped.is_empty() {
            self.publish_app_transient(
                intent_core::events::APP_SECRETS_CHANGED,
                json!({ "appId": app_id, "names": dropped }),
            );
        }
        deleted.map(|()| dropped.len())
    }

    /// Once per daemon: retry pending deletes, then delete credential store
    /// items and index rows whose app is uninstalled, not approved for its
    /// installed hash, or does not grant the name (for example after a crash
    /// during an uninstall).
    pub(crate) async fn app_secret_sweep_once(&self) {
        self.apps
            .secret_sweep
            .get_or_init(|| async {
                let keep = |rec: Option<&super::AppRecord>, name: &str| {
                    rec.is_some_and(|r| {
                        r.approved_for_installed_hash()
                            && r.approval
                                .granted_scopes
                                .as_ref()
                                .and_then(|g| g.secrets.as_ref())
                                .is_some_and(|s| s.names.iter().any(|n| n == name))
                    })
                };
                let _ops = self.apps.secret_ops.lock().await;
                self.retry_pending_deletes().await;
                let store = self.apps.secret_store();
                let listed = tokio::task::spawn_blocking(move || store.list()).await;
                let items: Vec<(String, String)> = match listed {
                    Ok(Ok(items)) => items,
                    _ => Vec::new(),
                };
                let index = self.store.app_secret_index_list().await.unwrap_or_default();
                let mut stale: BTreeSet<(String, String)> = BTreeSet::new();
                for (app, name) in items.into_iter().chain(index) {
                    let rec = self.load_app(&app).await.ok().flatten();
                    if !keep(rec.as_ref(), &name) {
                        stale.insert((app, name));
                    }
                }
                if let Err(e) = self.mark_and_delete(stale.into_iter().collect()).await {
                    tracing::warn!(error = %e, "app secret sweep could not finish a delete");
                }
            })
            .await;
    }

    /// Publish a daemon-global event that is not persisted (§5.60 "Events":
    /// the M3 prompt and secret events).
    pub(crate) fn publish_app_transient(&self, event_type: &str, data: Value) {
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
        let _ = crate::publish_event_transient(self.event_bus.as_ref(), &event);
    }

    /// Append one audit row (§5.60 "Audit log"). Never fails the call.
    #[expect(
        clippy::too_many_arguments,
        reason = "one argument per AppAuditEntry field"
    )]
    pub(crate) async fn app_audit(
        &self,
        app_id: &str,
        session_id: Option<&str>,
        action: &str,
        outcome: &str,
        code: Option<&str>,
        summary: &str,
        duration_ms: Option<u64>,
    ) {
        let now = chrono::Utc::now();
        let ms = u64::try_from(now.timestamp_millis()).unwrap_or(0);
        let seq = self.apps.audit_seq.fetch_add(1, Ordering::Relaxed) & 0xffff_ffff;
        let id = format!("aud_{ms:012x}{seq:08x}");
        let at = now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let secrets = self.app_memory_secret_values(app_id);
        let summary = clip(&exec::redact(summary, &secrets), AUDIT_SUMMARY_CHARS);
        let entry = json!({
            "id": id,
            "appId": app_id,
            "at": at,
            "sessionId": session_id,
            "action": action,
            "outcome": outcome,
            "code": code,
            "summary": summary,
            "durationMs": duration_ms,
        });
        let keep_from = (now - chrono::Duration::days(AUDIT_KEEP_DAYS))
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        if let Err(e) = self
            .store
            .app_audit_append(
                app_id,
                &id,
                &at,
                &entry.to_string(),
                &keep_from,
                AUDIT_MAX_ROWS,
            )
            .await
        {
            tracing::warn!(app_id, error = %e, "app audit append failed");
        }
    }

    pub(crate) fn acquire_slot(
        &self,
        kind: &'static str,
        app_id: &str,
        max: usize,
        retry_after_ms: u64,
    ) -> Result<Slot> {
        let mut map = self
            .apps
            .slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (kind, app_id.to_owned());
        let n = map.entry(key.clone()).or_insert(0);
        if *n >= max {
            return Err(super::rate_limited(retry_after_ms));
        }
        *n += 1;
        Ok(Slot {
            state: Arc::clone(&self.apps),
            key,
        })
    }

    fn admit_fetch_start(&self, app_id: &str) -> Result<()> {
        let mut map = self
            .apps
            .fetch_starts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        let window = map.entry(app_id.to_owned()).or_default();
        while window
            .front()
            .is_some_and(|t| now.duration_since(*t) >= Duration::from_secs(60))
        {
            window.pop_front();
        }
        if window.len() >= FETCH_PER_MINUTE {
            let oldest = window.front().copied().unwrap_or(now);
            let wait = Duration::from_secs(60).saturating_sub(now.duration_since(oldest));
            return Err(super::rate_limited(
                u64::try_from(wait.as_millis()).unwrap_or(u64::MAX).max(1),
            ));
        }
        window.push_back(now);
        Ok(())
    }

    /// The grant, policy, roots and end signal of the caller's session.
    fn session_view(&self, app: &AppPrincipal) -> Result<SessionView> {
        let sessions = self.apps.sessions();
        let entry = sessions
            .ids
            .get(&app.session_id)
            .ok_or_else(|| Error::Forbidden("app session ended".into()))?;
        let grant = entry.grant.clone().unwrap_or_default();
        let mut roots: Vec<Root> = Vec::new();
        if let Some(fs) = &grant.fs {
            for (list, access) in [(&fs.read, Access::Read), (&fs.write, Access::Write)] {
                for p in list.iter().flatten() {
                    roots.push(Root {
                        path: p.into(),
                        access,
                    });
                }
            }
        }
        roots.extend(entry.path_grants.iter().cloned());
        let paths = if entry.host_blocked.is_empty() {
            self.apps.policy()
        } else {
            Arc::new(self.apps.policy().with_blocked(&entry.host_blocked))
        };
        Ok(SessionView {
            grant,
            paths,
            policy: entry.exec_policy.clone(),
            roots,
            ended: entry.end.subscribe(),
        })
    }

    // -----------------------------------------------------------------------
    // Dispatch
    // -----------------------------------------------------------------------

    /// Run one privileged app-principal method and audit it.
    pub(crate) async fn app_privileged_call(
        &self,
        method: &str,
        params: &Map<String, Value>,
    ) -> Result<Value> {
        let app = self.live_app()?;
        let started = Instant::now();
        let result = self.app_privileged_inner(&app, method, params).await;
        let (outcome, code) = match &result {
            Ok(_) => ("ok", None),
            Err(Error::Forbidden(_)) => ("denied", Some("forbidden".to_owned())),
            Err(Error::App(a)) => {
                let c = a.data_code().to_owned();
                (if denied_code(&c) { "denied" } else { "error" }, Some(c))
            }
            Err(_) => ("error", Some("internal".to_owned())),
        };
        let summary = call_summary(method, params);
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

    async fn app_privileged_inner(
        &self,
        app: &AppPrincipal,
        method: &str,
        params: &Map<String, Value>,
    ) -> Result<Value> {
        // An Intent cloud tenant runs no app process and touches no file on
        // the shared server (A0 §6.8), whatever the app's grant says.
        if method == "app.exec.run" || method.starts_with("app.fs.") {
            self.require_head_execution(method)?;
        }
        match method {
            "app.network.fetch" => self.app_network_fetch(app, params).await,
            "app.exec.run" => self.app_exec_run(app, params).await,
            "app.fs.stat" | "app.fs.list" | "app.fs.read" => {
                require_feature(app, APP_FEATURE_FS_READ)?;
                self.app_fs(app, method, params).await
            }
            "app.fs.write" | "app.fs.mkdir" | "app.fs.delete" => {
                require_feature(app, APP_FEATURE_FS_WRITE)?;
                self.app_fs(app, method, params).await
            }
            "app.secrets.list" => self.app_secrets_list(app).await,
            "app.secrets.request" => self.app_secrets_request(app, params).await,
            _ => Err(Error::NotFound(format!("method {method}"))),
        }
    }

    // -----------------------------------------------------------------------
    // Capabilities
    // -----------------------------------------------------------------------

    async fn app_network_fetch(
        &self,
        app: &AppPrincipal,
        params: &Map<String, Value>,
    ) -> Result<Value> {
        require_feature(app, APP_FEATURE_NETWORK)?;
        let view = self.session_view(app)?;
        let req = network::parse_request(params)?;
        let _slot = self.acquire_slot("fetch", &app.app_id, FETCH_MAX_IN_FLIGHT, 1000)?;
        self.admit_fetch_start(&app.app_id)?;
        let secrets = self.app_secret_values(&app.app_id).await?;
        let timeout = Duration::from_millis(req.timeout_ms);
        let app_id = app.app_id.clone();
        let grant = cloud_network_grant(self.tenant_kind(), &view.grant);
        let egress_policy = self.egress_policy();
        let call = network::run_with_egress(&app_id, req, &grant, &secrets, &egress_policy);
        tokio::select! {
            r = tokio::time::timeout(timeout, call) => match r {
                Ok(r) => r,
                Err(_) => Err(AppError::service("timeout", "the request timed out", json!({})).into_error()),
            },
            () = wait_ended(view.ended) => Err(Error::Forbidden("app session ended".into())),
        }
    }

    async fn app_exec_run(&self, app: &AppPrincipal, params: &Map<String, Value>) -> Result<Value> {
        require_feature(app, APP_FEATURE_EXEC)?;
        let view = self.session_view(app)?;
        let req = exec::parse_request(params)?;
        let entry = exec::check_scope(&view.grant, &req)?;
        let cwd_mode = view
            .grant
            .exec
            .as_ref()
            .map_or("temp", |e| e.cwd_mode.as_str())
            .to_owned();
        let policy = Arc::clone(&view.paths);
        let cwd = match (cwd_mode.as_str(), &req.cwd) {
            ("temp", Some(_)) => {
                return Err(network::scope_denied(
                    "cwd needs cwdMode approved-dirs or any",
                ))
            }
            (_, None) => None,
            (mode, Some(raw)) => {
                let resolved = super::paths::resolve(raw)?;
                if !resolved.is_dir() {
                    return Err(app_invalid_params("cwd is not an existing directory"));
                }
                if mode == "approved-dirs" {
                    super::paths::check_access(&policy, &view.roots, &resolved, Access::Read)
                        .or_else(|_| {
                            super::paths::check_access(
                                &policy,
                                &view.roots,
                                &resolved,
                                Access::Write,
                            )
                        })?;
                } else if policy.is_blocked(&resolved) {
                    return Err(super::paths::outside_root("blocked", &resolved));
                }
                Some(resolved)
            }
        };
        let secrets = self.app_secret_values(&app.app_id).await?;
        let secret_env = exec::secret_env_values(&view.grant, &entry, &req.secret_env, &secrets)?;
        let _slot = self.acquire_slot("exec", &app.app_id, EXEC_MAX_IN_FLIGHT, 1000)?;
        let temp = match &cwd {
            Some(_) => None,
            None => Some(
                tempfile::Builder::new()
                    .prefix("intent-app-exec-")
                    .tempdir()
                    .map_err(|e| Error::Internal(format!("app.exec.run temp dir failed: {e}")))?,
            ),
        };
        let run_dir = cwd
            .clone()
            .or_else(|| temp.as_ref().map(|t| t.path().to_path_buf()))
            .unwrap_or_default();
        let prepared = exec::prepare(&req, run_dir.clone(), secret_env)?;
        if view.policy.as_ref().is_some_and(ExecutionPolicy::prompts) {
            let mut description = if req.shell {
                format!("{} {}", exec::SHELL_PREFIX, req.command)
            } else {
                command_line(&req.command, &req.args)
            };
            let _ = write!(description, " (cwd {})", run_dir.display());
            if !req.secret_env.is_empty() {
                let names: Vec<&str> = req.secret_env.iter().map(|(_, s)| s.as_str()).collect();
                let _ = write!(description, " secrets: {}", names.join(", "));
            }
            let description = clip(
                &exec::redact(&description, &secrets),
                PROMPT_DESCRIPTION_CHARS,
            );
            self.app_prompt(app, view.ended.clone(), description)
                .await?;
        }
        let out = exec::run(&req, prepared, &secrets, wait_ended(view.ended)).await;
        drop(temp);
        out
    }

    async fn app_fs(
        &self,
        app: &AppPrincipal,
        method: &str,
        params: &Map<String, Value>,
    ) -> Result<Value> {
        let view = self.session_view(app)?;
        let _slot = self.acquire_slot("fs", &app.app_id, FS_MAX_IN_FLIGHT, 100)?;
        let policy = Arc::clone(&view.paths);
        let method = method.to_owned();
        let params = params.clone();
        tokio::task::spawn_blocking(move || {
            let ctx = fs::FsCtx {
                policy: &policy,
                roots: &view.roots,
            };
            match method.as_str() {
                "app.fs.stat" => fs::stat(&ctx, &params),
                "app.fs.list" => fs::list(&ctx, &params),
                "app.fs.read" => fs::read(&ctx, &params),
                "app.fs.write" => fs::write(&ctx, &params),
                "app.fs.mkdir" => fs::mkdir(&ctx, &params),
                "app.fs.delete" => fs::delete(&ctx, &params),
                m => Err(Error::NotFound(format!("method {m}"))),
            }
        })
        .await
        .map_err(|e| Error::Internal(format!("app.fs task failed: {e}")))?
    }

    // -----------------------------------------------------------------------
    // Prompts
    // -----------------------------------------------------------------------

    async fn app_prompt(
        &self,
        app: &AppPrincipal,
        ended: tokio::sync::watch::Receiver<bool>,
        description: String,
    ) -> Result<()> {
        let now_ms = u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(0);
        let n = self.apps.prompt_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let request_id = format!("aperm_{now_ms}_{n}");
        let request = json!({
            "requestId": request_id,
            "appId": app.app_id,
            "sessionId": app.session_id,
            "title": "Run command",
            "description": description,
            "options": [
                { "id": "allow_once", "label": "Allow", "description": null, "destructive": false, "kind": "allow_once" },
                { "id": "reject_once", "label": "Deny", "description": null, "destructive": true, "kind": "reject_once" }
            ],
            "agentName": null,
            "riskLevel": "high",
            "timestamp": now_ms,
        });
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.apps.prompts().insert(
            request_id.clone(),
            PendingPrompt {
                app_id: app.app_id.clone(),
                session_id: app.session_id.clone(),
                request: request.clone(),
                tx,
            },
        );
        self.publish_app_transient(intent_core::events::APP_PERMISSION_REQUEST, request);
        let timeout = self.apps.prompt_timeout();
        let allowed = tokio::select! {
            r = rx => r.unwrap_or(false),
            () = tokio::time::sleep(timeout) => false,
            () = wait_ended(ended) => false,
        };
        self.apps.prompts().remove(&request_id);
        self.publish_app_transient(
            intent_core::events::APP_PERMISSION_RESOLVED,
            json!({
                "appId": app.app_id,
                "requestId": request_id,
                "outcome": if allowed { "allowed" } else { "denied" },
            }),
        );
        if allowed {
            Ok(())
        } else {
            Err(user_denied())
        }
    }

    /// `app.pendingPermissions` (administrator).
    pub(crate) async fn app_pending_permissions(
        &self,
        params: &Map<String, Value>,
    ) -> Result<Value> {
        require_library_caller("app.pendingPermissions")?;
        let app_id = opt_str(params, "appId")?;
        if let Some(id) = app_id {
            self.load_app(id).await?.ok_or_else(super::app_not_found)?;
        }
        let mut requests: Vec<Value> = self
            .apps
            .prompts()
            .values()
            .filter(|p| app_id.is_none_or(|a| a == p.app_id))
            .map(|p| p.request.clone())
            .collect();
        requests.sort_by(|a, b| {
            a["timestamp"]
                .as_u64()
                .cmp(&b["timestamp"].as_u64())
                .then_with(|| a["requestId"].as_str().cmp(&b["requestId"].as_str()))
        });
        Ok(json!({ "requests": requests }))
    }

    /// `app.respondPermission` (user-only).
    pub(crate) async fn app_respond_permission(
        &self,
        params: &Map<String, Value>,
    ) -> Result<Value> {
        require_user("app.respondPermission")?;
        let request_id = req_str(params, "requestId")?.to_owned();
        let outcome = params
            .get("outcome")
            .and_then(Value::as_object)
            .ok_or_else(|| app_invalid_params("outcome must be an object"))?;
        let allowed = match outcome.get("outcome").and_then(Value::as_str) {
            Some("cancelled") => false,
            Some("selected") => match outcome.get("optionId").and_then(Value::as_str) {
                Some("allow_once") => true,
                Some("reject_once") => false,
                _ => return Err(app_invalid_params("outcome.optionId is not an option")),
            },
            _ => {
                return Err(app_invalid_params(
                    "outcome.outcome must be selected or cancelled",
                ))
            }
        };
        let Some(prompt) = self.apps.prompts().remove(&request_id) else {
            return Ok(json!({ "resolved": false }));
        };
        let resolved = prompt.tx.send(allowed).is_ok();
        if resolved {
            self.app_audit(
                &prompt.app_id,
                Some(&prompt.session_id),
                "prompt-answer",
                if allowed { "ok" } else { "denied" },
                None,
                prompt.request["description"].as_str().unwrap_or(""),
                None,
            )
            .await;
        }
        Ok(json!({ "resolved": resolved }))
    }

    // -----------------------------------------------------------------------
    // Secrets
    // -----------------------------------------------------------------------

    async fn app_secrets_list(&self, app: &AppPrincipal) -> Result<Value> {
        require_feature(app, APP_FEATURE_SECRETS)?;
        let view = self.session_view(app)?;
        let (provided, persisted) = self.app_secret_state(&app.app_id).await?;
        let names = view
            .grant
            .secrets
            .as_ref()
            .map(|s| s.names.clone())
            .unwrap_or_default();
        let secrets: Vec<Value> = names
            .iter()
            .map(|n| {
                let b = effective_binding(&view.grant, n);
                json!({
                    "name": n,
                    "provided": provided.contains(n),
                    "persisted": persisted.contains(n),
                    "origins": b.origins,
                    "commands": b.commands,
                })
            })
            .collect();
        Ok(json!({ "secrets": secrets }))
    }

    async fn app_secrets_request(
        &self,
        app: &AppPrincipal,
        params: &Map<String, Value>,
    ) -> Result<Value> {
        require_feature(app, APP_FEATURE_SECRETS)?;
        let name = req_str(params, "name")?.to_owned();
        let reason = opt_str(params, "reason")?.map(str::to_owned);
        if reason.as_ref().is_some_and(|r| r.chars().count() > 280) {
            return Err(app_invalid_params("reason must be at most 280 chars"));
        }
        let view = self.session_view(app)?;
        let granted = view
            .grant
            .secrets
            .as_ref()
            .is_some_and(|s| s.names.contains(&name));
        if !granted {
            return Err(network::secret_not_bound(&name));
        }
        if self.app_secret_state(&app.app_id).await?.0.contains(&name) {
            return Ok(json!({ "provided": true, "requestId": null }));
        }
        let (request_id, created) = {
            let mut sessions = self.apps.sessions();
            let entry = sessions
                .ids
                .get_mut(&app.session_id)
                .ok_or_else(|| Error::Forbidden("app session ended".into()))?;
            if let Some((_, id)) = entry.secret_requests.iter().find(|(n, _)| *n == name) {
                (id.clone(), false)
            } else {
                if entry.secret_requests.len() >= MAX_SECRET_REQUESTS {
                    return Err(super::rate_limited(1000));
                }
                let id = format!("asreq_{}", uuid::Uuid::new_v4().simple());
                entry.secret_requests.push((name.clone(), id.clone()));
                (id, true)
            }
        };
        if created {
            self.publish_app_transient(
                intent_core::events::APP_SECRET_REQUESTED,
                json!({ "appId": app.app_id, "requestId": request_id, "name": name, "reason": reason }),
            );
            // A new request changes the name's `requestId`.
            self.publish_app_transient(
                intent_core::events::APP_SECRETS_CHANGED,
                json!({ "appId": app.app_id, "names": [name] }),
            );
        }
        Ok(json!({ "provided": false, "requestId": request_id }))
    }

    /// `app.secrets.provide` (user-only).
    pub(crate) async fn app_secrets_provide(&self, params: &Map<String, Value>) -> Result<Value> {
        require_user("app.secrets.provide")?;
        let app_id = req_str(params, "appId")?.to_owned();
        let name = req_str(params, "name")?.to_owned();
        let value = match params.get("value") {
            Some(Value::String(v)) => zeroize::Zeroizing::new(v.clone()),
            _ => return Err(app_invalid_params("value must be a string")),
        };
        if value.is_empty() || value.len() > MAX_SECRET_BYTES || value.contains('\0') {
            return Err(app_invalid_params(
                "value must be 1–8192 UTF-8 bytes without NUL",
            ));
        }
        let _request_id = opt_str(params, "requestId")?;
        let library = self.apps.library.lock().await;
        let record = self
            .load_app(&app_id)
            .await?
            .ok_or_else(super::app_not_found)?;
        if !record.approved_for_installed_hash() {
            return Err(not_approved());
        }
        let granted = record
            .approval
            .granted_scopes
            .as_ref()
            .and_then(|g| g.secrets.as_ref())
            .is_some_and(|s| s.names.contains(&name));
        if !granted {
            return Err(network::secret_not_bound(&name));
        }
        let (was_provided, was_persisted) = {
            let (p, q) = self.app_secret_state(&app_id).await?;
            (p.contains(&name), q.contains(&name))
        };
        // The credential store first; when it is unavailable the value
        // stays in memory only (`persisted: false`). A pending delete of the
        // old item is retried first; the new item replaces it, so its marker
        // clears only once a new item is written.
        let ops = self.apps.secret_ops.lock().await;
        self.retry_pending_deletes().await;
        let store = self.apps.secret_store();
        let put = {
            let (app, n, v) = (app_id.clone(), name.clone(), value.clone());
            tokio::task::spawn_blocking(move || store.put(&app, &n, &v))
                .await
                .map_err(|e| Error::Internal(format!("app secret store task failed: {e}")))?
        };
        let persisted = match put {
            Ok(()) => {
                self.store.app_secret_index_put(&app_id, &name).await?;
                true
            }
            Err(e) => {
                tracing::info!(app_id = %app_id, name = %name, reason = %e.0, "app secret kept in memory only");
                // An older stored value must not outlive this one: delete it
                // through the marker (a marked item is never read again).
                if was_persisted {
                    self.store
                        .app_secret_index_mark_pending(&app_id, &name)
                        .await?;
                }
                false
            }
        };
        drop(ops);
        self.apps
            .secrets()
            .entry(app_id.clone())
            .or_default()
            .insert(name.clone(), value);
        let had_request = {
            let mut sessions = self.apps.sessions();
            let sid = sessions.apps_open.get(&app_id).cloned();
            sid.and_then(|sid| sessions.ids.get_mut(&sid))
                .is_some_and(|entry| {
                    let before = entry.secret_requests.len();
                    entry.secret_requests.retain(|(n, _)| *n != name);
                    entry.secret_requests.len() != before
                })
        };
        drop(library);
        // Published when `provided`, `persisted` or `requestId` changed.
        if !was_provided || had_request || was_persisted != persisted {
            self.publish_app_transient(
                intent_core::events::APP_SECRETS_CHANGED,
                json!({ "appId": app_id, "names": [name] }),
            );
        }
        self.app_audit(&app_id, None, "secret-provide", "ok", None, &name, None)
            .await;
        Ok(json!({ "provided": true, "persisted": persisted }))
    }

    /// `app.secrets.dismiss` (administrator): the user closed the masked
    /// input without a value.
    pub(crate) async fn app_secrets_dismiss(&self, params: &Map<String, Value>) -> Result<Value> {
        require_library_caller("app.secrets.dismiss")?;
        let app_id = req_str(params, "appId")?.to_owned();
        let request_id = req_str(params, "requestId")?.to_owned();
        self.load_app(&app_id)
            .await?
            .ok_or_else(super::app_not_found)?;
        let dismissed = {
            let mut sessions = self.apps.sessions();
            let sid = sessions.apps_open.get(&app_id).cloned();
            sid.and_then(|sid| sessions.ids.get_mut(&sid))
                .and_then(|entry| {
                    let i = entry
                        .secret_requests
                        .iter()
                        .position(|(_, id)| *id == request_id)?;
                    Some(entry.secret_requests.remove(i).0)
                })
        };
        if let Some(name) = &dismissed {
            self.publish_app_transient(
                intent_core::events::APP_SECRETS_CHANGED,
                json!({ "appId": app_id, "names": [name] }),
            );
        }
        Ok(json!({ "dismissed": dismissed.is_some() }))
    }

    /// `app.secrets.forget` (administrator).
    pub(crate) async fn app_secrets_forget(&self, params: &Map<String, Value>) -> Result<Value> {
        require_library_caller("app.secrets.forget")?;
        let app_id = req_str(params, "appId")?.to_owned();
        let name = opt_str(params, "name")?.map(str::to_owned);
        self.load_app(&app_id)
            .await?
            .ok_or_else(super::app_not_found)?;
        let keep: Option<Vec<String>> = match &name {
            Some(n) => Some(
                self.app_secret_state(&app_id)
                    .await?
                    .0
                    .into_iter()
                    .filter(|x| x != n)
                    .collect(),
            ),
            None => None,
        };
        let forgotten = self.app_drop_secrets(&app_id, keep.as_deref()).await?;
        self.app_audit(
            &app_id,
            None,
            "secret-forget",
            "ok",
            None,
            name.as_deref().unwrap_or("*"),
            None,
        )
        .await;
        Ok(json!({ "forgotten": forgotten }))
    }

    // -----------------------------------------------------------------------
    // Path grants and audit list
    // -----------------------------------------------------------------------

    /// `app.session.grantPath` (user-only).
    pub(crate) async fn app_session_grant_path(
        &self,
        params: &Map<String, Value>,
    ) -> Result<Value> {
        self.require_head_execution("app.session.grantPath")?;
        require_user("app.session.grantPath")?;
        let session_id = req_str(params, "sessionId")?.to_owned();
        let raw = req_str(params, "path")?.to_owned();
        let access = match req_str(params, "access")? {
            "read" => Access::Read,
            "write" => Access::Write,
            _ => return Err(app_invalid_params("access must be read or write")),
        };
        let risk_acknowledged = super::opt_bool(params, "riskAcknowledged")?;
        let (app_id, allowed, host_blocked) = {
            let sessions = self.apps.sessions();
            let entry = sessions.ids.get(&session_id).ok_or_else(session_invalid)?;
            let feature = match access {
                Access::Read => APP_FEATURE_FS_READ,
                Access::Write => APP_FEATURE_FS_WRITE,
            };
            let pick = match access {
                Access::Read => entry.pick_read,
                Access::Write => entry.pick_write,
            };
            (
                entry.principal.app_id.clone(),
                entry.principal.has_feature(feature) && pick,
                entry.host_blocked.clone(),
            )
        };
        let result = if allowed {
            let policy = Arc::new(self.apps.policy().with_blocked(&host_blocked));
            let path = std::path::PathBuf::from(&raw);
            let check = Arc::clone(&policy);
            let canon = tokio::task::spawn_blocking(move || check.canonical_root(&path, false))
                .await
                .map_err(|e| Error::Internal(format!("grant path task failed: {e}")))?;
            // The critical flags of an approval root apply to a session grant
            // too (§5.60 "Session path grants").
            let canon = canon.and_then(|canon| {
                let flags = grant_flags(&policy, &canon, access);
                if flags.is_empty() || risk_acknowledged {
                    Ok(canon)
                } else {
                    Err(risk_not_acknowledged(&flags))
                }
            });
            match canon {
                Ok(canon) => {
                    let mut sessions = self.apps.sessions();
                    match sessions.ids.get_mut(&session_id) {
                        None => Err(session_invalid()),
                        Some(entry) if entry.path_grants.len() >= MAX_PATH_GRANTS => {
                            Err(app_invalid_params("a session has at most 64 path grants"))
                        }
                        Some(entry) => {
                            let root = Root {
                                path: canon.clone(),
                                access,
                            };
                            if !entry.path_grants.contains(&root) {
                                entry.path_grants.push(root);
                            }
                            Ok(json!({ "path": super::paths::shown(&canon) }))
                        }
                    }
                }
                Err(e) => Err(e),
            }
        } else {
            Err(network::scope_denied(format!(
                "{} picks are not granted ({USER_PICK})",
                if access == Access::Read {
                    "read"
                } else {
                    "write"
                }
            )))
        };
        let (outcome, code) = match &result {
            Ok(_) => ("ok", None),
            Err(Error::App(a)) => ("denied", Some(a.data_code().to_owned())),
            Err(_) => ("error", None),
        };
        self.app_audit(
            &app_id,
            Some(&session_id),
            "grant-path",
            outcome,
            code.as_deref(),
            &raw,
            None,
        )
        .await;
        result
    }

    /// `app.audit.list` (administrator; agents may call it).
    pub(crate) async fn app_audit_list(&self, params: &Map<String, Value>) -> Result<Value> {
        require_library_caller("app.audit.list")?;
        let app_id = req_str(params, "appId")?;
        self.load_app(app_id)
            .await?
            .ok_or_else(super::app_not_found)?;
        let cursor = opt_str(params, "cursor")?;
        if cursor.is_some_and(|c| !c.starts_with("aud_") || c.len() != 24) {
            return Err(app_invalid_params("cursor is invalid"));
        }
        let limit = super::opt_u64(params, "limit")?.unwrap_or(100);
        if !(1..=500).contains(&limit) {
            return Err(app_invalid_params("limit must be 1–500"));
        }
        let limit = u32::try_from(limit).unwrap_or(500);
        let mut rows = self.store.app_audit_list(app_id, cursor, limit + 1).await?;
        let next = if rows.len() > limit as usize {
            rows.truncate(limit as usize);
            rows.last().map(|(id, _)| id.clone())
        } else {
            None
        };
        let entries: Vec<Value> = rows
            .iter()
            .filter_map(|(_, j)| serde_json::from_str(j).ok())
            .collect();
        Ok(json!({ "entries": entries, "nextCursor": next }))
    }
}
