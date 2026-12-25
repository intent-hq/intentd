//! Provider-generic forge auth (`sourceControl.authStatus` / `connect` /
//! `cancelAuth` / `revoke` / `getUser`, PROTOCOL §5.27 "Provider-generic auth
//! — `sourceControl.*`", v10.5): param parsing, the GitLab device-grant slot +
//! poll loop, the GitLab credential probe with proactive / 401-triggered
//! refresh, and the wire DTOs. The `github.*` auth quintet is served as
//! aliases of these with `provider: "github"` pinned (see `lib.rs`); the
//! GitHub device flow itself stays in [`crate::github_auth_ops`].
//!
//! 🔒 Tokens, device codes and refresh tokens never cross this module's
//! boundary: the engine (`intent_sourcecontrol::gitlab_auth`) persists them
//! straight into the file-backed secret store (an authorized device grant
//! travels only as the opaque `GitlabGrant` this module commits or drops),
//! and every DTO here carries only user-facing codes, derived identity and
//! connection state.

use std::collections::HashSet;
use std::sync::Arc;

use intent_core::events::SOURCE_CONTROL_AUTH_CHANGED;
use intent_core::{now_iso, Error, FileSecretStore, IdentityProofErrorKind, Result, WorkspaceId};
use intent_sourcecontrol::gitlab_auth::{
    stored_credential, validate_pat_with_egress, GitlabWriteObserver,
};
use intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT as GITLAB_SECRET_ACCOUNT;
use intent_sourcecontrol::identity_proof::provider::{CreatedProof, ProofProvider};
use intent_sourcecontrol::ExposeSecret as _;
use intent_sourcecontrol::{
    GitlabDeviceFlow, GitlabExchange, GitlabHost, GitlabUser, StoredCredential, UserIdentity,
};
use intent_store::NewEvent;
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::events::EventBus;
use crate::github_auth_ops::{self, FlowPhase, FlowSlot, MAX_CONSECUTIVE_POLL_ERRORS};
use crate::{publish_event, system_actor};

pub(crate) mod checkout;
mod probe_owner;
pub(crate) mod repository_owner;
use crate::repository_credentials::RepositoryMutationKind;
pub(crate) use repository_owner::GitlabCredentialGate;
use repository_owner::{GitlabCredentialGuard, RepositoryWrite};

#[cfg(test)]
mod refresh_lease_tests;
#[cfg(test)]
mod repository_owner_tests;
#[cfg(test)]
pub(crate) mod startup_tests;

/// Env override for the origin GitLab API / OAuth calls go to — the
/// spawned-daemon test seam (consulted only when
/// `sourceControl.gitlab.apiBaseUrl` is unset; same loopback-only cleartext
/// rule as the GitHub login override, enforced by `GitlabHost::parse`).
pub(crate) const GITLAB_API_BASE_URI_ENV: &str = "INTENTD_GITLAB_API_BASE_URI";

/// Env var the GitLab resolution chain falls back to when nothing is stored.
pub(crate) const GITLAB_TOKEN_ENV: &str = "GITLAB_TOKEN";

/// Secret-store marker written next to `sourceControl.github.token` when the
/// GitHub device flow authorized, so `sourceControl.authStatus` can report
/// `method: "device"` for it; a token without the marker (settings.update
/// PAT, pre-10.5) reports `"pat"`. Deleted with the token on revoke.
pub(crate) const GITHUB_TOKEN_METHOD_ACCOUNT: &str = "sourceControl.github.tokenMethod";

/// The `host` every GitHub auth result reports.
pub(crate) const GITHUB_HOST: &str = "github.com";

/// `provider` param of every `sourceControl.*` method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Provider {
    Github,
    Gitlab,
}

impl Provider {
    /// Parse the wire `provider`; anything but `github` / `gitlab` → `-32602`.
    pub(crate) fn parse(raw: &str) -> Result<Self> {
        match raw.trim() {
            "github" => Ok(Self::Github),
            "gitlab" => Ok(Self::Gitlab),
            other => Err(Error::InvalidParams(format!(
                "provider must be \"github\" or \"gitlab\" (got {other:?})"
            ))),
        }
    }

    pub(crate) fn as_wire(self) -> &'static str {
        match self {
            Self::Github => "github",
            Self::Gitlab => "gitlab",
        }
    }
}

/// A validated `(provider, host)` target. `host` is gitlab-only; the GitHub
/// side has no instance selection in v10.5.
#[derive(Debug, Clone)]
pub(crate) enum Target {
    Github,
    /// Whether `host` is the bound instance (`sourceControl.gitlab.host`) —
    /// the only host whose stored token applies — is deliberately NOT
    /// snapshotted here: handlers re-read it (`Services::gitlab_host_is_bound`)
    /// at the moment they act, under the [`GitlabCredentialGate`].
    Gitlab {
        host: GitlabHost,
    },
}

/// Validate the wire `host` for gitlab: a bare `host[:port]` — no scheme, no
/// path, no credentials (`-32602` otherwise) — normalized by
/// [`GitlabHost::parse`] (lowercase, `https://`).
pub(crate) fn parse_gitlab_host(raw: &str) -> Result<GitlabHost> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(Error::InvalidParams("host must not be empty".to_string()));
    }
    if trimmed.contains("://")
        || trimmed.contains('/')
        || trimmed.contains('@')
        || trimmed.contains('?')
        || trimmed.contains('#')
        || trimmed.chars().any(char::is_whitespace)
    {
        return Err(Error::InvalidParams(format!(
            "host must be a bare host[:port] without scheme or path (got {trimmed:?})"
        )));
    }
    GitlabHost::parse(trimmed).map_err(|e| Error::InvalidParams(format!("invalid host: {e}")))
}

/// Resolve the `(provider, host)` target of a `sourceControl.*` call.
/// `configured_host` is `sourceControl.gitlab.host` (the default and the
/// bound instance); `api_origin` is the optional origin override applied to
/// the bound host only (`sourceControl.gitlab.apiBaseUrl`, else the env
/// seam) — it never changes the reported host.
pub(crate) fn resolve_target(
    provider: Provider,
    host: Option<&str>,
    configured_host: &str,
    api_origin: Option<&str>,
) -> Result<Target> {
    let host = host.map(str::trim).filter(|h| !h.is_empty());
    match provider {
        Provider::Github => match host {
            Some(h) => Err(Error::InvalidParams(format!(
                "host is only accepted for provider \"gitlab\" (got {h:?})"
            ))),
            None => Ok(Target::Github),
        },
        Provider::Gitlab => {
            let bound_host = parse_gitlab_host(configured_host).map_err(|e| {
                Error::Internal(format!("sourceControl.gitlab.host is invalid: {e}"))
            })?;
            let mut resolved = match host {
                Some(h) => parse_gitlab_host(h)?,
                None => bound_host.clone(),
            };
            if resolved.host() == bound_host.host() {
                if let Some(origin) = api_origin.map(str::trim).filter(|o| !o.is_empty()) {
                    resolved = resolved.with_api_origin(origin).map_err(|e| {
                        Error::Internal(format!("gitlab api origin override rejected: {e}"))
                    })?;
                }
            }
            Ok(Target::Gitlab { host: resolved })
        }
    }
}

/// The GitLab device-grant slot: the single in-flight (or last-terminal)
/// flow, tagged with the instance it targets so `cancelAuth` / `revoke` /
/// `authStatus` act on exactly `(gitlab, host)`.
pub(crate) struct GitlabFlowSlot {
    pub(crate) host: String,
    pub(crate) slot: FlowSlot,
}

/// Ownership reserved before awaiting the upstream startup response. A late
/// response may install a flow only while this intent is still current.
pub(crate) struct GitlabStartupIntent {
    pub(crate) host: String,
    id: u64,
}

/// Shared GitLab auth state: the flow slot plus the hosts that reported the
/// device grant unsupported (404 / `unauthorized_client`), which flips
/// `deviceGrantSupported` to `false` until the daemon restarts.
#[derive(Default)]
pub(crate) struct GitlabAuthState {
    pub(crate) flow: Option<GitlabFlowSlot>,
    pub(crate) starting: Option<GitlabStartupIntent>,
    pending_pat: Option<(String, std::sync::Weak<RepositoryWrite>)>,
    pub(crate) unsupported_hosts: HashSet<String>,
    #[cfg(test)]
    pub(crate) persistence_test_lease: Option<intent_sourcecontrol::gitlab_auth::PersistenceLease>,
    #[cfg(test)]
    pub(crate) before_terminal_publish: Option<(
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    #[cfg(test)]
    pub(crate) revoke_gate_polled: Option<tokio::sync::oneshot::Sender<bool>>,
}

pub(crate) type GitlabAuthStateHandle = Arc<tokio::sync::Mutex<GitlabAuthState>>;

pub(crate) fn new_gitlab_state() -> GitlabAuthStateHandle {
    Arc::new(tokio::sync::Mutex::new(GitlabAuthState::default()))
}

/// Serialises every mutation of the stored GitLab credential pair — token
/// refresh (rotation), PAT persist, the device completion's commit, revoke /
/// expiry deletion — and every credential read a probe makes, so that two
/// concurrent probes never race a rotation (the instance accepts a refresh
/// token once; a second exchange with the consumed one is `invalid_grant`
/// and would disconnect a live connection) and a stale device completion
/// never overwrites or deletes a newer connection.
///
/// The contract every credential mutation follows (the daemon holds ONE
/// credential, for ONE bound host, so any path that acted on state read
/// before it waited here has already caused a lost or leaked credential):
///
/// 1. take this gate;
/// 2. inside the hold, re-read what the action is conditioned on — the host
///    binding (`Services::gitlab_host_is_bound`, never a resolve-time
///    snapshot) and the generation it was started for: the device
///    completion's slot residency (`flow_id`), a refresh / disconnect's
///    stored access token (still the one it read / the instance rejected);
/// 3. act only while that still holds — otherwise a no-op with no store
///    write, no binding change and no event;
/// 4. store write, slot / binding update and `sourceControl:auth-changed`
///    ride the same hold, so subscribers observe events in store order.
///
/// | path | gate | re-read under the hold | acts only if |
/// |---|---|---|---|
/// | PAT connect (`gitlab_connect_pat`) | yes | — (a user action: it *sets* the binding) | always; supersedes any pending flow |
/// | device completion (`run_gitlab_poll_loop`) | yes, across the exchange | slot residency | still resident after the exchange |
/// | `cancelAuth` | no — slot only, never the store, no event | slot host + phase | a pending flow for that host |
/// | `revoke` | yes | binding, stored credential | host bound now and something stored |
/// | proactive / 401 refresh (`probe_gitlab`) | yes, across the exchange | binding, stored pair | bound and the stored token is the one it read |
/// | proactive refresh on the proof token read (`stored_proof_token`) | yes, across the exchange | binding, stored pair | bound and a device grant is near / past expiry |
/// | disconnect on failed refresh | yes | binding, stored token | bound and the stored token is the rejected one |
///
/// Held across the device poll's token exchange and the refresh exchange but
/// never across the ordinary `GET /api/v4/user` status probe. Account verification
/// of a newly issued grant/refresh stays inside the same owner hold. Lock order: this gate
/// first, the [`GitlabAuthStateHandle`] slot lock only ever nested inside it.
pub(crate) fn new_gitlab_credential_gate(store: intent_store::Store) -> GitlabCredentialGate {
    GitlabCredentialGate::new().with_refresh_leases(store)
}

/// Build a `sourceControl:auth-changed { provider, host, status }` event —
/// global like `settings:changed` (empty workspace id); never a token.
pub(crate) fn auth_changed_event(provider: Provider, host: &str, status: &str) -> NewEvent {
    NewEvent {
        workspace_id: WorkspaceId::from_string(String::new()),
        timestamp: now_iso(),
        event_type: SOURCE_CONTROL_AUTH_CHANGED.to_string(),
        actor: system_actor(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: json!({ "provider": provider.as_wire(), "host": host, "status": status }),
    }
}

/// Publish the transition for `(provider, host)`: GitHub transitions emit
/// the unchanged `github:auth-changed { status }` first, then every provider
/// emits `sourceControl:auth-changed`.
pub(crate) async fn publish_auth_changed(
    bus: Option<&EventBus>,
    provider: Provider,
    host: &str,
    status: &str,
) {
    if provider == Provider::Github {
        publish_event(bus, github_auth_ops::auth_changed_event(status)).await;
    }
    publish_event(bus, auth_changed_event(provider, host, status)).await;
}

/// True iff this task's flow is still the resident slot for `host`.
async fn is_resident(state: &GitlabAuthStateHandle, flow_id: u64) -> bool {
    let guard = state.lock().await;
    matches!(guard.flow.as_ref(), Some(f) if f.slot.flow_id == flow_id)
}

/// The daemon-owned GitLab poll loop `sourceControl.connect` spawns — the
/// gitlab twin of [`github_auth_ops::run_poll_loop`] (same cooperative
/// cancellation: the task exits at its next tick once cancel / revoke / a
/// newer connect replaced the slot). On an authorized exchange the grant is
/// committed to the store only if this flow is **still** the resident slot;
/// then the slot is cleared, the host is bound (`sourceControl.gitlab.host`)
/// and `sourceControl:auth-changed` is emitted. A completion whose slot was
/// cancelled or replaced while its exchange was in flight drops the grant
/// uncommitted — the store (a PAT connected before the flow, a newer
/// connection) is left exactly as it was.
///
/// Every exchange runs under the [`GitlabCredentialGate`]: the residency
/// check, the exchange, the residency re-check and the commit + slot clear +
/// bind are one atomic step against a PAT connect, revoke or refresh on the
/// same store.
#[expect(clippy::too_many_arguments)]
pub(crate) async fn run_gitlab_poll_loop(
    state: GitlabAuthStateHandle,
    shutdown: Arc<crate::delivery_tasks::DeliveryTasks>,
    secrets: Arc<crate::settings::AsyncSecretStore>,
    bus: Option<EventBus>,
    registry: Option<Arc<crate::SettingsRegistry>>,
    gate: GitlabCredentialGate,
    flow_id: u64,
    target: GitlabHost,
    mut flow: GitlabDeviceFlow,
    deadline: Instant,
    write: Option<Arc<RepositoryWrite>>,
    egress_policy: intent_core::EgressPolicy,
) {
    let host = target.host().to_string();
    let mut consecutive_errors: u32 = 0;
    let phase: FlowPhase = loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break FlowPhase::Expired;
        }
        // Stop idle polling promptly, but never drop an admitted exchange or
        // persistence continuation in response to the shutdown signal.
        tokio::select! {
            biased;
            () = shutdown.closed() => return,
            () = tokio::time::sleep(github_auth_ops::poll_sleep(flow.interval_secs()).min(remaining)) => {}
        }
        let credential_guard = gate.lock().await;
        let gate_lease = credential_guard.lease();
        if !is_resident(&state, flow_id).await {
            tracing::info!(host, "gitlab device grant superseded; poll loop stopped");
            return;
        }
        if Instant::now() >= deadline {
            break FlowPhase::Expired;
        }
        if let Some(write) = &write {
            if let Err(error) = write.check_prepared_connect() {
                tracing::warn!(%error, host, "gitlab device writer retired before exchange");
                break FlowPhase::Error;
            }
        }
        match flow.exchange_once().await {
            Ok(GitlabExchange::Pending) => consecutive_errors = 0,
            Ok(GitlabExchange::Authorized(grant)) => {
                if !is_resident(&state, flow_id).await {
                    tracing::info!(
                        host,
                        "gitlab device grant superseded before verification; discarded"
                    );
                    return;
                }
                if let Some(write) = &write {
                    if write.check_prepared_connect().is_err() {
                        break FlowPhase::Error;
                    }
                    let user = match grant.verify_with_egress(&target, &egress_policy).await {
                        Ok((user, _)) => user,
                        Err(error) => {
                            tracing::warn!(%error, host, "gitlab device account verification failed");
                            break FlowPhase::Error;
                        }
                    };
                    write.verified_user(Some(user));
                }
                let mut guard = state.clone().lock_owned().await;
                if !matches!(guard.flow.as_ref(), Some(f) if f.slot.flow_id == flow_id) {
                    drop(grant);
                    tracing::info!(
                        host,
                        "gitlab device grant superseded before commit; discarded"
                    );
                    return;
                }
                let operation = secrets.settled_operation(Arc::new(tokio::sync::Notify::new()));
                let worker_secrets = operation.clone();
                let lease: intent_sourcecontrol::gitlab_auth::PersistenceLease = {
                    #[cfg(test)]
                    let lease = Arc::new((gate_lease.clone(), guard.persistence_test_lease.take()));
                    #[cfg(not(test))]
                    let lease = gate_lease.clone();
                    lease
                };
                let worker_write = write.clone();
                // The original supervisor retains physical leases through the
                // persistence worker. It keeps the logical write after releasing
                // those leases to await an outstanding native retirement.
                let worker = intent_core::spawn_daemon(async move {
                    worker_secrets
                        .persist_gitlab_grant_observed(
                            grant,
                            lease,
                            worker_write.map(|write| write as Arc<dyn GitlabWriteObserver>),
                        )
                        .await?;
                    guard.flow = None;
                    drop(guard);
                    Ok::<(), Error>(())
                });
                let mut committed = worker.await;
                #[cfg(test)]
                if committed.is_err() {
                    operation.gitlab_poll_worker_failed.notify_one();
                }
                let _publication_gate = if let Some(write) = write
                    .as_ref()
                    .filter(|write| write.native_retirement_pending())
                {
                    operation.finish_operation().await;
                    let source = operation.paired_gitlab_source();
                    let completed = match &source {
                        Ok(store) => {
                            write
                                .completed_source(store.clone(), gate_lease.clone())
                                .await
                        }
                        Err(_) => Err(Error::Internal(
                            "original paired GitLab source unavailable".into(),
                        )),
                    };
                    drop(gate_lease);
                    drop(credential_guard);
                    if let Err(error) = write.join_native_retirement().await {
                        if matches!(&committed, Ok(Ok(()))) {
                            committed = Ok(Err(error));
                        }
                    }
                    let guard = gate.lock().await;
                    let current = match source {
                        Ok(store) => {
                            write
                                .check_completed_source(completed, store, guard.lease())
                                .await
                        }
                        Err(error) => Err(error),
                    };
                    if let Err(error) = current {
                        if matches!(&committed, Ok(Ok(()))) {
                            committed = Ok(Err(error));
                        }
                    }
                    Some(guard)
                } else {
                    None
                };
                if matches!(&committed, Ok(Ok(()))) {
                    let registry = registry.clone();
                    let worker_bus = bus.clone();
                    let worker_host = host.clone();
                    let write = write.clone();
                    // Preserve the existing worker-panic boundary for the
                    // settings/event tail, still owned by this supervisor.
                    committed = intent_core::spawn_daemon(async move {
                        let bound = bind_gitlab_host_owned(
                            registry.as_deref(),
                            &worker_host,
                            write.as_deref(),
                        );
                        if let Some(write) = &write {
                            write.confirm_publication(bound);
                            if write.has_prepared_connect() && !bound {
                                return Err(Error::Internal(
                                    "GitLab connection publication unavailable".into(),
                                ));
                            }
                        }
                        publish_auth_changed(
                            worker_bus.as_ref(),
                            Provider::Gitlab,
                            &worker_host,
                            "authorized",
                        )
                        .await;
                        Ok::<(), Error>(())
                    })
                    .await;
                }
                operation.finish_operation().await;
                match committed {
                    Ok(Ok(())) => return,
                    Ok(Err(error)) => {
                        tracing::warn!(%error, host, "could not persist gitlab device grant");
                        break FlowPhase::Error;
                    }
                    Err(error) => {
                        tracing::warn!(%error, host, "gitlab grant worker failed; outcome unknown after write settlement");
                        let mut guard = state.lock().await;
                        if matches!(guard.flow.as_ref(), Some(f) if f.slot.flow_id == flow_id) {
                            guard.flow = None;
                        }
                        return;
                    }
                }
            }
            Ok(GitlabExchange::Expired) => break FlowPhase::Expired,
            Ok(GitlabExchange::Denied) => break FlowPhase::Denied,
            Err(e) => {
                consecutive_errors += 1;
                tracing::warn!(
                    error = %e,
                    consecutive_errors,
                    host,
                    "gitlab device-grant poll failed"
                );
                if consecutive_errors >= MAX_CONSECUTIVE_POLL_ERRORS {
                    break FlowPhase::Error;
                }
            }
        }
    };
    // Iteration ownership has ended. Reacquire before checking residency and
    // retain ownership through the terminal event, so a newer PAT/revoke either
    // supersedes this flow or publishes after this outcome.
    let _terminal_gate = gate.lock().await;
    {
        let mut guard = state.lock().await;
        match guard.flow.as_mut() {
            Some(f) if f.slot.flow_id == flow_id => f.slot.phase = phase,
            _ => return,
        }
    }
    #[cfg(test)]
    {
        let seam = state.lock().await.before_terminal_publish.take();
        if let Some((entered, release)) = seam {
            let _ = entered.send(());
            let _ = release.await;
        }
    }
    let status = phase.as_wire();
    tracing::info!(status, host, "gitlab device grant finished");
    publish_auth_changed(bus.as_ref(), Provider::Gitlab, &host, status).await;
}

/// Persist `host` as `sourceControl.gitlab.host` (the bound instance) after a
/// successful connect. Fail-soft: a pinned key or a missing registry
/// (read-only wiring) only logs — the credential is already stored.
pub(crate) fn bind_gitlab_host_owned(
    registry: Option<&crate::SettingsRegistry>,
    host: &str,
    write: Option<&RepositoryWrite>,
) -> bool {
    let Some(registry) = registry else {
        return false;
    };
    if let Some(write) = write.filter(|write| write.has_prepared_connect()) {
        return write.publish_connect(registry).is_ok();
    }
    if registry
        .get("sourceControl.gitlab.host")
        .and_then(|v| v.as_str().map(str::to_string))
        == Some(host.to_string())
    {
        return true;
    }
    if let Err(e) = registry.apply_with_repository_write(
        &[("sourceControl.gitlab.host".to_string(), json!(host))],
        None,
        write,
    ) {
        tracing::warn!(error = %e, host, "could not persist sourceControl.gitlab.host");
        return false;
    }
    registry
        .get("sourceControl.gitlab.host")
        .and_then(|value| value.as_str().map(str::to_owned))
        .as_deref()
        == Some(host)
}

/// Where the GitLab credential probe landed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ProbeOutcome {
    /// No credential resolves for the host (or a device credential whose
    /// refresh failed was just cleared).
    NotConfigured,
    /// The host accepted the credential; `method` is its provenance.
    Configured {
        user: GitlabUser,
        method: &'static str,
    },
    /// The host rejected the credential in use.
    Rejected,
}

/// The stored GitLab access token, `None` when the slot is absent / blank.
async fn stored_access_token(store: &FileSecretStore) -> Result<Option<String>> {
    let store = store.clone();
    let loaded = tokio::task::spawn_blocking(move || store.load(GITLAB_SECRET_ACCOUNT))
        .await
        .map_err(|e| Error::Internal(format!("secret-store read task failed: {e}")))?
        .map_err(|e| Error::Internal(format!("could not read gitlab token: {e}")))?;
    Ok(loaded.filter(|t| !t.trim().is_empty()))
}

/// Read the GitLab access token for a probe of the **bound** instance: the
/// stored slot, then `GITLAB_TOKEN`. Every credential the daemon holds —
/// stored or environment — belongs to the bound instance only, so callers
/// never resolve one for another host (see [`probe_gitlab`]). The
/// `GITLAB_TOKEN` fallback applies only when `host_credentials` (never for an
/// orchestrator tenant: [`intent_core::SecretStore::allows_host_credentials`]).
/// Returns the token with its provenance; `None` when nothing resolves.
async fn load_gitlab_token(
    store: &FileSecretStore,
    credential: StoredCredential,
    host_credentials: bool,
) -> Result<Option<(String, &'static str)>> {
    if credential != StoredCredential::None {
        if let Some(token) = stored_access_token(store).await? {
            let method = match credential {
                StoredCredential::Device { .. } => "device",
                _ => "pat",
            };
            return Ok(Some((token, method)));
        }
    }
    if !host_credentials {
        return Ok(None);
    }
    Ok(std::env::var(GITLAB_TOKEN_ENV)
        .ok()
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
        .map(|t| (t, "env")))
}

/// Clear a device-grant connection whose access token can no longer be
/// renewed, and tell subscribers (`status: "expired"`). The caller holds the
/// [`GitlabCredentialGate`].
#[expect(
    clippy::too_many_arguments,
    reason = "retain the original credential owner and both gate references through completion"
)]
async fn disconnect_gitlab(
    store: FileSecretStore,
    secrets: &crate::settings::AsyncSecretStore,
    bus: Option<&EventBus>,
    host: &str,
    guard: GitlabCredentialGuard,
    gate: &GitlabCredentialGate,
    retained: &probe_owner::RetainedGate,
    write: Option<Arc<RepositoryWrite>>,
) -> Result<()> {
    let deletion = revoke_owned(store.clone(), secrets, &guard, write.clone()).await;
    let completion =
        probe_owner::complete_native_phase(gate, &store, retained, guard, write.as_deref()).await;
    deletion?;
    let _guard = completion?;
    publish_auth_changed(bus, Provider::Gitlab, host, "expired").await;
    Ok(())
}

pub(crate) async fn revoke_owned(
    store: FileSecretStore,
    secrets: &crate::settings::AsyncSecretStore,
    guard: &GitlabCredentialGuard,
    write: Option<Arc<RepositoryWrite>>,
) -> Result<()> {
    if let Some(write) = &write {
        write.deleting().map_err(crate::pr_ops::map_sc_err)?;
    }
    secrets
        .revoke_gitlab_token_observed(
            store,
            guard.lease(),
            write.map(|write| write as Arc<dyn GitlabWriteObserver>),
        )
        .await
}

/// [`disconnect_gitlab`] only if `host` is still the bound instance and the
/// stored access token is still `rejected` — a peer probe that rotated the
/// pair in the meantime holds a credential the instance never saw fail, and
/// that connection stays; a host that lost the binding no longer owns the
/// stored credential.
#[expect(
    clippy::too_many_arguments,
    reason = "keep the retained lease explicit alongside the existing credential phase inputs"
)]
async fn disconnect_gitlab_if_current(
    secrets: &crate::settings::AsyncSecretStore,
    retained: &probe_owner::RetainedGate,
    store: FileSecretStore,
    bound: &(dyn Fn() -> bool + Sync),
    gate: &GitlabCredentialGate,
    bus: Option<&EventBus>,
    host: &GitlabHost,
    rejected: &str,
    receipt: &repository_owner::GitlabSourceRead,
) -> Result<()> {
    let credential_guard = probe_owner::acquire(gate, retained).await;
    if bound()
        && gate
            .source_receipt_current(receipt, host, &store, &credential_guard, Some(rejected))
            .await?
        && stored_access_token(&store).await?.as_deref() == Some(rejected)
    {
        let write = gate
            .reserve(host, RepositoryMutationKind::Disconnect)
            .map_err(crate::pr_ops::map_sc_err)?;
        disconnect_gitlab(
            store,
            secrets,
            bus,
            host.host(),
            credential_guard,
            gate,
            retained,
            write,
        )
        .await?;
    }
    retained.lock().unwrap().take();
    Ok(())
}

/// The proactive half of the device-grant refresh policy, shared by
/// [`probe_gitlab`] and the identity-proof token read: classify the stored
/// credential and, when it is a device grant whose recorded expiry is near /
/// past, refresh it and re-classify. Returns the credential to use plus
/// whether a refresh happened; `None` when the refresh was refused
/// (`invalid_grant` / no client id) — the connection has been cleared
/// ([`disconnect_gitlab`], `status: "expired"`) and nothing is usable. A
/// transient refresh failure keeps the stored pair. A PAT / absent
/// credential is never refreshed. The caller holds the
/// [`GitlabCredentialGate`] and has checked the binding.
#[expect(
    clippy::too_many_arguments,
    reason = "retain exact credential guard and supervisor lease across native completion"
)]
async fn refresh_stored_credential_if_needed(
    secrets: &crate::settings::AsyncSecretStore,
    host: &GitlabHost,
    client_id: Option<&str>,
    store: &FileSecretStore,
    bus: Option<&EventBus>,
    gate: &GitlabCredentialGate,
    mut guard: GitlabCredentialGuard,
    retained: &probe_owner::RetainedGate,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<(Option<(StoredCredential, bool)>, GitlabCredentialGuard)> {
    if !gate
        .original_source_current(host, store, &guard, None)
        .await?
    {
        return Ok((None, guard));
    }
    let mut credential = stored_credential(store.clone())
        .await
        .map_err(crate::pr_ops::map_sc_err)?;
    let mut refreshed = false;
    if credential.needs_refresh() {
        let write = gate
            .reserve(host, RepositoryMutationKind::Refresh)
            .map_err(crate::pr_ops::map_sc_err)?;
        let result = try_refresh(
            host,
            client_id,
            store.clone(),
            secrets,
            &guard,
            write.clone(),
            egress_policy,
        )
        .await;
        // Failed refresh deletion uses the same original mutation. Its event
        // follows the retained native join, never merely the secret-store write.
        let deletion = if matches!(&result, Err(RefreshFailure::Unrecoverable)) {
            Some(revoke_owned(store.clone(), secrets, &guard, write.clone()).await)
        } else {
            None
        };
        let completion =
            probe_owner::complete_native_phase(gate, store, retained, guard, write.as_deref())
                .await;
        // Preserve original persistence/local error information after driving
        // retirement, without inventing a successful completion from it.
        match result {
            Err(RefreshFailure::Persistence(error)) => return Err(error),
            Err(RefreshFailure::Local(error)) => return Err(crate::pr_ops::map_sc_err(error)),
            _ => {}
        }
        if let Some(Err(error)) = deletion {
            return Err(error);
        }
        guard = completion?;
        match result {
            Ok(()) => {
                refreshed = true;
                credential = stored_credential(store.clone())
                    .await
                    .map_err(crate::pr_ops::map_sc_err)?;
            }
            Err(RefreshFailure::Unrecoverable) => {
                publish_auth_changed(bus, Provider::Gitlab, host.host(), "expired").await;
                return Ok((None, guard));
            }
            Err(RefreshFailure::Transient) => {}
            Err(RefreshFailure::Local(_) | RefreshFailure::Persistence(_)) => {
                unreachable!("original error returned above")
            }
        }
    }
    Ok((Some((credential, refreshed)), guard))
}

/// Probe the credential in use for `host` against `GET /api/v4/user`, running
/// the device-grant refresh policy around it: a stored device credential is
/// refreshed **proactively** when its recorded expiry is near / past, and
/// **once more on a 401** before the credential is declared rejected. A
/// refresh the instance refuses (`invalid_grant`) clears the connection
/// (`sourceControl:auth-changed { status: "expired" }`) and reports
/// [`ProbeOutcome::NotConfigured`]; a transport failure during refresh keeps
/// the stored pair and falls through to the probe. PAT / env credentials are
/// never refreshed.
///
/// An **unbound** host (not the configured instance) never resolves a
/// credential — stored or `GITLAB_TOKEN` — and is answered
/// [`ProbeOutcome::NotConfigured`] without a request, so a typo'd / switched
/// host never receives the bound instance's secret. `bound` is evaluated
/// under `gate` right before every credential read (not once up front): a
/// probe that waited on the gate re-reads the binding it may have lost in
/// the meantime, so the binding check and the read it guards are one atomic
/// step against every gated writer.
///
/// Both refresh paths run under `gate` and re-read the stored pair first: a
/// concurrent probe may already have rotated it, in which case this one just
/// uses the rotated token instead of replaying the consumed refresh token
/// (which the instance would refuse, disconnecting a live connection). A
/// disconnect only happens while the stored token is still the one rejected.
///
/// # Errors
///
/// Rate limiting and non-auth forge failures propagate (mapped like the
/// other `github.*` methods); a rejected credential is an outcome, not an
/// error.
pub(crate) async fn probe_gitlab(
    services: &crate::Services,
    host: &GitlabHost,
) -> Result<ProbeOutcome> {
    match services.owned_gitlab_probe(host.clone(), false).await? {
        probe_owner::Reply::Probe(result) => Ok(result),
        probe_owner::Reply::Token(_) => unreachable!("probe response"),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "keep the retained lease explicit alongside the existing credential phase inputs"
)]
async fn probe_gitlab_owned(
    secrets: &crate::settings::AsyncSecretStore,
    retained: &probe_owner::RetainedGate,
    host: &GitlabHost,
    bound: &(dyn Fn() -> bool + Sync),
    client_id: Option<&str>,
    store: FileSecretStore,
    gate: &GitlabCredentialGate,
    bus: Option<&EventBus>,
    host_credentials: bool,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<ProbeOutcome> {
    if let Some(reason) =
        secrets.forge_quarantine_reason(crate::settings::ForgeCredentialGroup::Gitlab)
    {
        if !bound() {
            return Ok(ProbeOutcome::NotConfigured);
        }
        tracing::warn!(%reason, host = host.host(), "refusing quarantined GitLab credential during probe");
        return Ok(ProbeOutcome::Rejected);
    }
    let (token, method, refreshed, receipt) = {
        let credential_guard = probe_owner::acquire(gate, retained).await;
        if !bound() {
            return Ok(ProbeOutcome::NotConfigured);
        }
        if let Some(reason) =
            secrets.forge_quarantine_reason(crate::settings::ForgeCredentialGroup::Gitlab)
        {
            tracing::warn!(%reason, host = host.host(), "refusing quarantined GitLab credential during probe");
            return Ok(ProbeOutcome::Rejected);
        }
        let (refreshed_credential, credential_guard) = refresh_stored_credential_if_needed(
            secrets,
            host,
            client_id,
            &store,
            bus,
            gate,
            credential_guard,
            retained,
            egress_policy,
        )
        .await?;
        let Some((credential, refreshed)) = refreshed_credential else {
            return Ok(ProbeOutcome::NotConfigured);
        };
        let Some((token, method)) = load_gitlab_token(&store, credential, host_credentials).await?
        else {
            return Ok(ProbeOutcome::NotConfigured);
        };
        let Some(receipt) = gate
            .capture_original_source(
                host,
                &store,
                &credential_guard,
                (method != "env").then_some(token.as_str()),
            )
            .await?
        else {
            return Ok(ProbeOutcome::NotConfigured);
        };
        (token, method, refreshed, receipt)
    };
    retained.lock().unwrap().take();
    let response = validate_pat_with_egress(host, &token, egress_policy).await;
    {
        let guard = gate.lock().await;
        if !bound()
            || !gate
                .source_receipt_current(
                    &receipt,
                    host,
                    &store,
                    &guard,
                    (method != "env").then_some(token.as_str()),
                )
                .await?
        {
            return Ok(ProbeOutcome::NotConfigured);
        }
    }
    match response {
        Ok(user) => return Ok(ProbeOutcome::Configured { user, method }),
        Err(intent_sourcecontrol::Error::Auth(_)) if method == "device" && !refreshed => {}
        Err(intent_sourcecontrol::Error::Auth(_)) => return Ok(ProbeOutcome::Rejected),
        Err(e) => return Err(crate::pr_ops::map_sc_err(e)),
    }
    // 401 on the original device credential: one refresh, one retry. An
    // intervening replacement belongs to its own request, never this retry.
    let (token, method, retry_receipt) = {
        let mut credential_guard = probe_owner::acquire(gate, retained).await;
        if !bound() {
            return Ok(ProbeOutcome::NotConfigured);
        }
        if let Some(reason) =
            secrets.forge_quarantine_reason(crate::settings::ForgeCredentialGroup::Gitlab)
        {
            tracing::warn!(%reason, host = host.host(), "refusing quarantined GitLab credential during 401-retry refresh");
            return Ok(ProbeOutcome::Rejected);
        }
        if !gate
            .source_receipt_current(
                &receipt,
                host,
                &store,
                &credential_guard,
                (method != "env").then_some(token.as_str()),
            )
            .await?
        {
            return Ok(ProbeOutcome::NotConfigured);
        }
        if stored_access_token(&store).await?.as_deref() == Some(token.as_str()) {
            let write = gate
                .reserve(host, RepositoryMutationKind::Refresh)
                .map_err(crate::pr_ops::map_sc_err)?;
            let result = try_refresh(
                host,
                client_id,
                store.clone(),
                secrets,
                &credential_guard,
                write.clone(),
                egress_policy,
            )
            .await;
            let deletion = if matches!(&result, Err(RefreshFailure::Unrecoverable)) {
                Some(revoke_owned(store.clone(), secrets, &credential_guard, write.clone()).await)
            } else {
                None
            };
            let completion = probe_owner::complete_native_phase(
                gate,
                &store,
                retained,
                credential_guard,
                write.as_deref(),
            )
            .await;
            match result {
                Err(RefreshFailure::Local(error)) => return Err(crate::pr_ops::map_sc_err(error)),
                Err(RefreshFailure::Persistence(error)) => return Err(error),
                _ => {}
            }
            if let Some(Err(error)) = deletion {
                return Err(error);
            }
            credential_guard = completion?;
            match result {
                Ok(()) => {}
                Err(RefreshFailure::Unrecoverable) => {
                    publish_auth_changed(bus, Provider::Gitlab, host.host(), "expired").await;
                    return Ok(ProbeOutcome::NotConfigured);
                }
                Err(RefreshFailure::Transient) => return Ok(ProbeOutcome::Rejected),
                Err(RefreshFailure::Local(_) | RefreshFailure::Persistence(_)) => {
                    unreachable!("original error returned above")
                }
            }
        }
        if !bound() {
            return Ok(ProbeOutcome::NotConfigured);
        }
        let credential = stored_credential(store.clone())
            .await
            .map_err(crate::pr_ops::map_sc_err)?;
        let Some((token, method)) = load_gitlab_token(&store, credential, host_credentials).await?
        else {
            return Ok(ProbeOutcome::NotConfigured);
        };
        let Some(retry_receipt) = gate
            .capture_original_source(
                host,
                &store,
                &credential_guard,
                (method != "env").then_some(token.as_str()),
            )
            .await?
        else {
            return Ok(ProbeOutcome::NotConfigured);
        };
        (token, method, retry_receipt)
    };
    retained.lock().unwrap().take();
    let response = validate_pat_with_egress(host, &token, egress_policy).await;
    {
        let guard = gate.lock().await;
        if !bound()
            || !gate
                .source_receipt_current(
                    &retry_receipt,
                    host,
                    &store,
                    &guard,
                    (method != "env").then_some(token.as_str()),
                )
                .await?
        {
            return Ok(ProbeOutcome::NotConfigured);
        }
    }
    match response {
        Ok(user) => Ok(ProbeOutcome::Configured { user, method }),
        Err(intent_sourcecontrol::Error::Auth(_)) => {
            disconnect_gitlab_if_current(
                secrets,
                retained,
                store,
                bound,
                gate,
                bus,
                host,
                &token,
                &retry_receipt,
            )
            .await?;
            Ok(ProbeOutcome::NotConfigured)
        }
        Err(e) => Err(crate::pr_ops::map_sc_err(e)),
    }
}

enum RefreshFailure {
    Persistence(Error),
    /// Original local ownership failed; never retry with the old credential or
    /// turn this into an upstream rejection/disconnect.
    Local(intent_sourcecontrol::Error),
    /// The instance refused the refresh token (or none is stored / no client
    /// id can run the exchange): the connection cannot be renewed.
    Unrecoverable,
    /// Transport / instance failure: the stored pair may still be good.
    Transient,
}

/// How long a refresh waits for another process's refresh of the same host
/// (the `"gitlab-credential-refresh"` lease) before it gives up as a
/// transient failure. A crashed holder's lease lapses within
/// [`crate::work_leases::WORK_LEASE_TTL`].
const REFRESH_LEASE_WAIT: std::time::Duration = std::time::Duration::from_secs(10);
/// The pause between tries for a held refresh lease.
const REFRESH_LEASE_RETRY: std::time::Duration = std::time::Duration::from_millis(100);

/// Refresh the stored GitLab pair of `host`, under the credential gate
/// (`guard`) in this process and, across the tenant's processes, under the
/// host's refresh lease (`"gitlab-credential-refresh"`). GitLab rotates the
/// refresh token on every exchange, so two processes exchanging the same
/// one would leave one of them with `invalid_grant`. The lease is taken
/// before the refresh token is read and kept through the exchange and the
/// persist; a held lease is waited for, then the token that refresh stored
/// is the one exchanged. The persist's store writes guard the lease, and
/// the stored refresh token must still be the one read before the exchange
/// (see `refresh_under_lease`).
async fn try_refresh(
    host: &GitlabHost,
    client_id: Option<&str>,
    store: FileSecretStore,
    secrets: &crate::settings::AsyncSecretStore,
    guard: &GitlabCredentialGuard,
    write: Option<Arc<RepositoryWrite>>,
    egress_policy: &intent_core::EgressPolicy,
) -> std::result::Result<(), RefreshFailure> {
    let Some(leases) = guard.refresh_leases() else {
        return refresh_under_lease(host, client_id, store, secrets, guard, write, egress_policy)
            .await;
    };
    let lease = take_refresh_lease(leases, host).await?;
    let result = lease
        .guard_writes(refresh_under_lease(
            host,
            client_id,
            store,
            secrets,
            guard,
            write,
            egress_policy,
        ))
        .await;
    lease.release(leases).await;
    result
}

/// The host's refresh lease, waiting up to [`REFRESH_LEASE_WAIT`] while
/// another process holds it.
async fn take_refresh_lease(
    leases: &intent_store::Store,
    host: &GitlabHost,
) -> std::result::Result<intent_store::LeaseKeeper, RefreshFailure> {
    let deadline = Instant::now() + REFRESH_LEASE_WAIT;
    loop {
        match intent_store::LeaseKeeper::acquire(
            leases,
            crate::work_leases::GITLAB_REFRESH_SCOPE,
            host.host(),
            crate::work_leases::WORK_LEASE_TTL,
        )
        .await
        {
            Ok(Some(lease)) => return Ok(lease),
            Ok(None) if Instant::now() < deadline => {
                tokio::time::sleep(REFRESH_LEASE_RETRY).await;
            }
            Ok(None) => {
                tracing::warn!(
                    host = host.host(),
                    "gitlab token refresh: another process kept refreshing; try again later"
                );
                return Err(RefreshFailure::Transient);
            }
            Err(error) => {
                tracing::warn!(host = host.host(), %error, "gitlab token refresh: no refresh lease");
                return Err(RefreshFailure::Transient);
            }
        }
    }
}

/// The stored refresh token; `Err(())` when the store cannot be read.
async fn stored_refresh_token(store: &FileSecretStore) -> std::result::Result<Option<String>, ()> {
    let store = store.clone();
    match tokio::task::spawn_blocking(move || {
        store.load(intent_sourcecontrol::gitlab_token::REFRESH_SECRET_ACCOUNT)
    })
    .await
    {
        Ok(Ok(token)) => Ok(token),
        _ => Err(()),
    }
}

/// Whether the stored refresh token is still `before` (an unreadable store
/// counts as changed).
async fn refresh_token_unchanged(store: &FileSecretStore, before: Option<&str>) -> bool {
    matches!(stored_refresh_token(store).await, Ok(now) if now.as_deref() == before)
}

async fn refresh_under_lease(
    host: &GitlabHost,
    client_id: Option<&str>,
    store: FileSecretStore,
    secrets: &crate::settings::AsyncSecretStore,
    guard: &GitlabCredentialGuard,
    write: Option<Arc<RepositoryWrite>>,
    egress_policy: &intent_core::EgressPolicy,
) -> std::result::Result<(), RefreshFailure> {
    // The pair's version: the refresh token stored now, under the lease.
    let store_before = store.clone();
    let before = stored_refresh_token(&store).await;
    #[cfg(test)]
    let before = if refresh_lease_tests::FAIL_VERSION_READ
        .try_with(|()| ())
        .is_ok()
    {
        Err(())
    } else {
        before
    };
    // Without the version nothing can tell a later persist apart from a
    // peer's: never exchange (and so consume) the token then.
    let Ok(before) = before else {
        tracing::warn!(
            host = host.host(),
            "gitlab token refresh: the stored refresh token could not be read; not refreshing"
        );
        return Err(RefreshFailure::Transient);
    };
    #[cfg(test)]
    if let Ok(hook) = refresh_lease_tests::AFTER_VERSION_READ.try_with(Arc::clone) {
        hook();
    }
    // The token exchanged is exactly the version: the owner's attested
    // operand must equal it, and the legacy path exchanges it as read. A
    // pair a peer stored after the version read is never consumed here.
    let refresh_operand = if let Some(write) = &write {
        let operand = write
            .refresh_operand(&store, guard.lease())
            .await
            .map_err(RefreshFailure::Local)?;
        if before.as_deref() != Some(operand.expose_secret()) {
            tracing::warn!(
                host = host.host(),
                "gitlab token refresh: the stored pair changed before the exchange; keeping it"
            );
            return Err(RefreshFailure::Transient);
        }
        Some(operand)
    } else {
        None
    };
    let Some(client_id) = client_id else {
        tracing::warn!(
            host = host.host(),
            "gitlab token refresh needs an oauth client id"
        );
        return Err(RefreshFailure::Unrecoverable);
    };
    let result = if let Some(write) = &write {
        // The exchange can rotate upstream state, so retirement precedes it.
        write.begin().map_err(RefreshFailure::Local)?;
        intent_sourcecontrol::gitlab_auth::refresh_grant_observed_with_egress(
            host,
            client_id,
            store,
            write.clone(),
            refresh_operand.ok_or(RefreshFailure::Local(
                intent_sourcecontrol::Error::AdmissionRetired,
            ))?,
            egress_policy,
        )
        .await
    } else if let Some(token) = &before {
        intent_sourcecontrol::gitlab_auth::refresh_grant_with_operand_and_egress(
            host,
            client_id,
            store,
            intent_sourcecontrol::SecretString::from(token.clone()),
            egress_policy,
        )
        .await
    } else {
        Err(intent_sourcecontrol::Error::Auth(format!(
            "no gitlab refresh token stored for {}",
            host.host()
        )))
    };
    if result.is_err() {
        if let Some(write) = &write {
            // An upstream failure can precede the persistence callback. Recheck
            // the already-begun original owner before any legacy fallback.
            write.begin().map_err(RefreshFailure::Local)?;
        }
    }
    // The version check: the stored refresh token must still be the one read
    // before the exchange. Under the refresh lease only a writer that is not
    // refreshing (a connect or disconnect in another process) or a lost lease
    // moves it; the stored pair then stands and this grant is dropped unwritten.
    if result.is_ok() && !refresh_token_unchanged(&store_before, before.as_deref()).await {
        if let Some(write) = &write {
            write.begin().map_err(RefreshFailure::Local)?;
        }
        tracing::warn!(
            host = host.host(),
            "gitlab token refresh: the stored pair changed during the exchange; keeping it"
        );
        return Err(RefreshFailure::Transient);
    }
    match result {
        Ok(grant) => {
            secrets
                .persist_gitlab_grant_observed(
                    grant,
                    guard.lease(),
                    write.map(|write| write as Arc<dyn GitlabWriteObserver>),
                )
                .await
                .map_err(RefreshFailure::Persistence)?;
            tracing::info!(host = host.host(), "gitlab access token refreshed");
            Ok(())
        }
        Err(
            error @ (intent_sourcecontrol::Error::AdmissionRetired
            | intent_sourcecontrol::Error::AdmissionUnavailable(_)),
        ) => Err(RefreshFailure::Local(error)),
        // A refused refresh token that is no longer the stored one was
        // rotated by another refresh: the stored pair is the live one.
        Err(e @ intent_sourcecontrol::Error::Auth(_))
            if !refresh_token_unchanged(&store_before, before.as_deref()).await =>
        {
            tracing::warn!(error = %e, host = host.host(), "gitlab token refresh refused a rotated token; keeping the stored pair");
            Err(RefreshFailure::Transient)
        }
        Err(
            e @ (intent_sourcecontrol::Error::Auth(_) | intent_sourcecontrol::Error::Config(_)),
        ) => {
            tracing::warn!(error = %e, host = host.host(), "gitlab token refresh refused");
            Err(RefreshFailure::Unrecoverable)
        }
        Err(e) => {
            tracing::warn!(error = %e, host = host.host(), "gitlab token refresh failed");
            Err(RefreshFailure::Transient)
        }
    }
}

/// `SourceControlUser` (§5.27): `{ id: string, login, displayName?, avatarUrl? }`
/// — optional fields omitted, never null. Never carries a token.
pub(crate) fn source_control_user(
    id: &str,
    login: &str,
    display_name: Option<&str>,
    avatar_url: Option<&str>,
) -> Value {
    let mut user = json!({ "id": id, "login": login });
    if let Some(name) = display_name.filter(|n| !n.is_empty()) {
        user["displayName"] = json!(name);
    }
    if let Some(url) = avatar_url.filter(|u| !u.is_empty()) {
        user["avatarUrl"] = json!(url);
    }
    user
}

pub(crate) fn gitlab_user_to_wire(user: &GitlabUser) -> Value {
    source_control_user(
        &user.id.to_string(),
        &user.username,
        user.name.as_deref(),
        user.avatar_url.as_deref(),
    )
}

pub(crate) fn github_user_to_wire(user: &UserIdentity) -> Value {
    source_control_user(
        &user.id.map_or_else(String::new, |id| id.to_string()),
        &user.login,
        user.name.as_deref(),
        user.avatar_url.as_deref(),
    )
}

/// The `sourceControl.authStatus` result: the `github.authStatus` shape
/// (`base`, from [`github_auth_ops::auth_status_to_wire`]) plus the additive
/// `provider` / `host` / `method` / `user?` / `deviceGrantSupported` fields.
/// `user` is present iff configured; `method` is `null` when not configured.
pub(crate) fn auth_status_to_wire(
    mut base: Value,
    provider: Provider,
    host: &str,
    method: Option<&str>,
    user: Option<Value>,
    device_grant_supported: bool,
) -> Value {
    base["provider"] = json!(provider.as_wire());
    base["host"] = json!(host);
    base["method"] = method.map_or(Value::Null, |m| json!(m));
    if let Some(user) = user {
        base["user"] = user;
    }
    base["deviceGrantSupported"] = json!(device_grant_supported);
    base
}

/// The `sourceControl.connect { method: "pat" }` success payload.
pub(crate) fn pat_connect_response() -> Value {
    json!({ "ok": true, "method": "pat" })
}

impl crate::Services {
    /// Resolve an explicit HTTPS logical root without treating an API transport
    /// override as identity. An omitted root retains the existing configured root.
    pub(crate) fn resolve_source_control_target_for_instance(
        &self,
        provider: &str,
        host: Option<&str>,
        instance_base_url: Option<&str>,
    ) -> Result<Target> {
        let Some(root) = instance_base_url else {
            return self.resolve_source_control_target(provider, host);
        };
        if Provider::parse(provider)? != Provider::Gitlab {
            return Err(Error::InvalidParams(
                "instanceBaseUrl is only accepted for GitLab".into(),
            ));
        }
        let instance = intent_sourcecontrol::GitlabInstance::parse(root)
            .map_err(|_| Error::InvalidParams("invalid HTTPS GitLab instanceBaseUrl".into()))?;
        let mut target = GitlabHost::parse(instance.as_str()).map_err(crate::pr_ops::map_sc_err)?;
        if let Some(host) = host {
            if parse_gitlab_host(host)?.host() != target.host() {
                return Err(Error::InvalidParams(
                    "GitLab host and instanceBaseUrl must name the same authority".into(),
                ));
            }
        }
        let config = self.effective_settings().source_control.gitlab;
        if parse_gitlab_host(&config.host).is_ok_and(|bound| bound.host() == target.host()) {
            let env = self.gitlab_api_base_override();
            if let Some(endpoint) = config
                .api_base_url
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .or(env.as_deref())
            {
                target = target
                    .with_api_origin(endpoint)
                    .map_err(crate::pr_ops::map_sc_err)?;
            }
        }
        Ok(Target::Gitlab { host: target })
    }

    /// Test-isolation backstop for the forge lookups that never bind a
    /// repository credential (invite pins and account search, collaboration
    /// connect): a GitLab target still on its own origin (no settings or env
    /// transport applied, e.g. gitlab.com while another instance is bound)
    /// moves to this `Services`' own GitLab base. That base is `None` in
    /// production, so this is the identity there. The repository-credential
    /// connect path does not use it: its fixture descriptors approve the
    /// transport.
    pub(crate) fn isolate_gitlab_target(&self, target: Target) -> Result<Target> {
        match (target, self.gitlab_api_base_uri.as_deref()) {
            (Target::Gitlab { host }, Some(base))
                if !base.trim().is_empty() && host.base_url() == host.logical_base_url() =>
            {
                Ok(Target::Gitlab {
                    host: host
                        .with_api_origin(base)
                        .map_err(crate::pr_ops::map_sc_err)?,
                })
            }
            (target, _) => Ok(target),
        }
    }

    /// Parse + resolve the `(provider, host)` of a `sourceControl.*` call
    /// against the effective `sourceControl.gitlab.*` settings.
    pub(crate) fn resolve_source_control_target(
        &self,
        provider: &str,
        host: Option<&str>,
    ) -> Result<Target> {
        let provider = Provider::parse(provider)?;
        let gitlab = self.effective_settings().source_control.gitlab;
        let env_origin = self.gitlab_api_base_override();
        let api_origin = gitlab
            .api_base_url
            .as_deref()
            .map(str::trim)
            .filter(|o| !o.is_empty())
            .or(env_origin.as_deref());
        let target = resolve_target(provider, host, &gitlab.host, api_origin)?;
        if let Target::Gitlab { host: resolved } = &target {
            if gitlab.instance_base_url.is_some()
                && parse_gitlab_host(&gitlab.host)
                    .is_ok_and(|bound| bound.host() == resolved.host())
            {
                let instance = repository_owner::logical_instance(&gitlab)?;
                let mut root =
                    GitlabHost::parse(instance.as_str()).map_err(crate::pr_ops::map_sc_err)?;
                if let Some(endpoint) = api_origin {
                    root = root
                        .with_api_origin(endpoint)
                        .map_err(crate::pr_ops::map_sc_err)?;
                }
                return Ok(Target::Gitlab { host: root });
            }
        }
        Ok(target)
    }

    /// Whether `host` is the bound instance (`sourceControl.gitlab.host`)
    /// **right now** — re-read from the effective settings on every call so a
    /// probe that waited on the [`GitlabCredentialGate`] sees a rebind that
    /// landed while it waited. An unparsable configured host binds nothing.
    pub(crate) fn gitlab_host_is_bound(&self, host: &GitlabHost) -> bool {
        self.gitlab_host_is_configured(host)
            && self.gitlab_credential_gate.source_host_matches(host)
    }

    /// Configuration matching selects a fresh collaboration endpoint/client;
    /// it grants no access to repository credentials or their retired source.
    pub(crate) fn gitlab_host_is_configured(&self, host: &GitlabHost) -> bool {
        parse_gitlab_host(&self.effective_settings().source_control.gitlab.host)
            .is_ok_and(|bound| bound.host() == host.host())
    }

    /// The identity-proof provider of a `(provider, host)` target
    /// (`sourceControl.identityProof.*`, protocol 10.8): the GitHub gist
    /// proof against the same API host the reconnect guard uses, or the
    /// GitLab snippet proof on the resolved instance.
    pub(crate) fn proof_provider(&self, target: &Target) -> ProofProvider {
        match target {
            Target::Github => ProofProvider::Github {
                api_base_url: crate::invite_ops::resolve_api_base_uri(
                    self.github_api_base_uri.as_deref(),
                ),
            },
            Target::Gitlab { host } => ProofProvider::Gitlab { host: host.clone() },
        }
    }

    /// The **stored** credential the guest half signs a proof with. Only the
    /// stored token counts for either provider — never the env / `gh`
    /// fallbacks — so the proof is always made with the account the user
    /// signed in with; for GitLab the token applies to the bound instance
    /// only, so a `host` that is not bound is `gitlab-not-connected` like an
    /// absent token. A GitLab device grant goes through the same proactive
    /// refresh step as [`probe_gitlab`]
    /// ([`refresh_stored_credential_if_needed`]): an expired access token
    /// with a valid refresh token yields the rotated one, a PAT is returned
    /// as is, and a refresh the instance refuses clears the connection and
    /// is `gitlab-not-connected`. Read under the [`GitlabCredentialGate`] so
    /// a rebind, revoke or peer refresh in flight is not raced.
    pub(crate) async fn stored_proof_token(&self, target: &Target) -> Result<String> {
        match target {
            Target::Github => github_auth_ops::load_stored_token(&self.secrets).await,
            Target::Gitlab { host } => match self.owned_gitlab_probe(host.clone(), true).await? {
                probe_owner::Reply::Token(token) => Ok(token),
                probe_owner::Reply::Probe(_) => unreachable!("proof response"),
            },
        }
    }

    /// Host half: the daemon's own GitLab credential for `host` — the
    /// stored slot, then `GITLAB_TOKEN` (never for an orchestrator tenant) —
    /// when `host` is the bound instance;
    /// `None` otherwise (every credential the daemon holds belongs to the
    /// bound instance only). What `invite.prove` and the pin lookup send so
    /// an instance that restricts anonymous reads still answers the host
    /// that is connected to it. Read under the [`GitlabCredentialGate`].
    pub async fn own_gitlab_token(&self, host: &GitlabHost) -> Option<String> {
        if let Some(reason) = self
            .secrets
            .forge_quarantine_reason(crate::settings::ForgeCredentialGroup::Gitlab)
        {
            tracing::warn!(%reason, host = host.host(), "refusing quarantined GitLab credential");
            return None;
        }
        let gate = self.gitlab_credential_gate.lock().await;
        if !self.gitlab_host_is_bound(host) {
            return None;
        }
        if let Some(reason) = self
            .secrets
            .forge_quarantine_reason(crate::settings::ForgeCredentialGroup::Gitlab)
        {
            tracing::warn!(%reason, host = host.host(), "refusing quarantined GitLab credential");
            return None;
        }
        let stored = stored_access_token(&self.gitlab_secret_store).await;
        if !self
            .gitlab_credential_gate
            .original_source_current(
                host,
                &self.gitlab_secret_store,
                &gate,
                stored.as_ref().ok().and_then(|token| token.as_deref()),
            )
            .await
            .ok()?
        {
            return None;
        }
        match stored {
            Ok(Some(token)) => Some(token),
            Ok(None) if !self.secret_source().allows_host_credentials() => None,
            Ok(None) => std::env::var(GITLAB_TOKEN_ENV)
                .ok()
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty()),
            Err(e) => {
                tracing::debug!(error = %e, host = host.host(), "gitlab token read failed");
                None
            }
        }
    }

    /// Guest half of `sourceControl.identityProof.create` (and its
    /// `github.identityProof.create` alias): validate the proof lines,
    /// resolve the target, and publish `nonce` with the stored token.
    /// 🔒 Returns the proof id and the owner identity only, never the token.
    pub(crate) async fn identity_proof_create(
        &self,
        provider: &str,
        host: Option<&str>,
        nonce: &str,
        host_label: &str,
    ) -> Result<(ProofProvider, CreatedProof)> {
        let nonce = github_auth_ops::proof_line_param("nonce", nonce)?;
        let host_label = github_auth_ops::proof_line_param("hostLabel", host_label)?;
        let kind = Provider::parse(provider)?;
        let target = self.resolve_source_control_target(provider, host)?;
        let proof = self.proof_provider(&target);
        let token = self.stored_proof_token(&target).await?;
        let egress_policy = self.egress_policy();
        let created = proof
            .create_with_egress(&token, &nonce, &host_label, &egress_policy)
            .await
            .map_err(|e| github_auth_ops::map_identity_proof_err_for(kind, e))?;
        Ok((proof, created))
    }

    /// Guest half of `sourceControl.identityProof.delete` (and its
    /// `github.identityProof.delete` alias): the id is shape-checked as
    /// `id_param` (`-32602`) before any credential is read; the engine then
    /// reads the proof back and refuses anything that is not an Intent proof.
    pub(crate) async fn identity_proof_delete(
        &self,
        provider: &str,
        host: Option<&str>,
        id_param: &str,
        proof_id: &str,
    ) -> Result<()> {
        let kind = Provider::parse(provider)?;
        let target = self.resolve_source_control_target(provider, host)?;
        let proof = self.proof_provider(&target);
        let proof_id = proof_id.trim();
        if !proof.valid_proof_id(proof_id) {
            return Err(Error::InvalidParams(match kind {
                Provider::Github => {
                    format!("{id_param} must be a non-empty alphanumeric gist id")
                }
                Provider::Gitlab => format!("{id_param} must be a numeric snippet id"),
            }));
        }
        let token = self.stored_proof_token(&target).await?;
        let egress_policy = self.egress_policy();
        proof
            .delete_with_egress(&token, proof_id, &egress_policy)
            .await
            .map_err(|e| github_auth_ops::map_identity_proof_err_for(kind, e))
    }

    /// The OAuth client id the GitLab device grant uses for `host`
    /// (`sourceControl.gitlab.oauthClientId`, else the compiled gitlab.com id).
    pub(crate) fn gitlab_client_id(&self, host: &GitlabHost) -> Option<String> {
        let configured = self
            .effective_settings()
            .source_control
            .gitlab
            .oauth_client_id;
        intent_sourcecontrol::gitlab_auth::resolve_client_id(&configured, host)
    }

    /// Provenance of the GitHub credential in use: `"device"` when the
    /// device-flow marker sits next to the stored token, `"pat"` for a stored
    /// token without it, `"env"` when nothing is stored (env / `gh` fallback).
    pub(crate) async fn github_credential_method(&self) -> &'static str {
        let stored = self
            .secrets
            .load(github_auth_ops::SECRET_ACCOUNT)
            .await
            .ok()
            .flatten()
            .is_some_and(|t| !t.trim().is_empty());
        if !stored {
            return "env";
        }
        let marker = self
            .secrets
            .load(GITHUB_TOKEN_METHOD_ACCOUNT)
            .await
            .ok()
            .flatten();
        match marker.as_deref() {
            Some("device") => "device",
            _ => "pat",
        }
    }

    /// `sourceControl.connect { provider: "gitlab", method: "pat" }`: validate
    /// the token against `host`, persist it, bind the host, abort any pending
    /// device flow and emit `authorized`. A rejected token stores nothing and
    /// surfaces as `source-control-unauthorized`.
    ///
    /// Persist, slot clear, bind and event ride one hold of the
    /// [`GitlabCredentialGate`], so a device completion cannot land between
    /// them (it either finished before, and the PAT replaces its pair, or it
    /// finds its slot gone and exchanges nothing) and the event order matches
    /// the store order. The slot is cleared whatever host the flow targets:
    /// the daemon holds one credential for one bound host, so a flow started
    /// before this connection — for this instance or another — would, on
    /// completion, overwrite the PAT and re-bind; it is superseded the same
    /// way a newer device connect supersedes it.
    pub(crate) async fn gitlab_connect_pat(
        &self,
        mut host: GitlabHost,
        token: String,
    ) -> Result<Value> {
        let egress_policy = self.egress_policy();
        if egress_policy.is_restricted() {
            intent_sourcecontrol::egress_http::validate_admission_url(
                host.base_url(),
                &egress_policy,
            )
            .await
            .map_err(|e| self.refuse_egress_url("sourceControl.connect", e))?;
            intent_sourcecontrol::egress_http::validate_admission_url(
                &host.api_base(),
                &egress_policy,
            )
            .await
            .map_err(|e| self.refuse_egress_url("sourceControl.connect", e))?;
        }
        let write = self
            .gitlab_credential_gate
            .prepare_connect(self.settings_registry.as_deref(), &mut host)?;
        if let Some(write) = &write {
            self.gitlab_auth.lock().await.pending_pat =
                Some((host.logical_base_url().into(), Arc::downgrade(write)));
        }
        let result = async {
            // Re-validate after `prepare_connect`, which can rewrite `host`
            // with a stored `sourceControl.gitlab.apiBaseUrl` override.
            if egress_policy.is_restricted() {
                intent_sourcecontrol::egress_http::validate_admission_url(
                    host.base_url(),
                    &egress_policy,
                )
                .await
                .map_err(|e| self.refuse_egress_url("sourceControl.connect", e))?;
                intent_sourcecontrol::egress_http::validate_admission_url(
                    &host.api_base(),
                    &egress_policy,
                )
                .await
                .map_err(|e| self.refuse_egress_url("sourceControl.connect", e))?;
            }
            let validated = validate_pat_with_egress(&host, &token, &egress_policy).await;
            if let Some(write) = &write {
                write.check_preflight().map_err(crate::pr_ops::map_sc_err)?;
            }
            let user = match validated {
                Ok(user) => user,
                Err(intent_sourcecontrol::Error::Auth(_)) => {
                    return Err(Error::SourceControlUnauthorized {
                        provider: Provider::Gitlab.as_wire().to_string(),
                        host: host.host().to_string(),
                    });
                }
                Err(error) => return Err(crate::pr_ops::map_sc_err(error)),
            };
            if let Some(write) = &write {
                write.verified_user(Some(user));
            }
            self.owned_direct_secret_mutation(crate::direct_secret_ops::Mutation::GitlabPat(
                host,
                intent_sourcecontrol::SecretString::from(token),
                write.clone(),
            ))
            .await
        }
        .await;
        if let Some(write) = &write {
            let mut state = self.gitlab_auth.lock().await;
            if state
                .pending_pat
                .as_ref()
                .is_some_and(|(_, pending)| pending.ptr_eq(&Arc::downgrade(write)))
            {
                state.pending_pat = None;
            }
        }
        result
    }

    /// Cancel only the selected full logical instance. A prepared PAT can be
    /// retired before its first effect; a begun persistence owner remains settled.
    pub(crate) async fn gitlab_cancel_auth(&self, host: &GitlabHost) -> Result<Value> {
        let mut state = self.gitlab_auth.lock().await;
        let starting = state
            .starting
            .as_ref()
            .is_some_and(|s| s.host == host.logical_base_url());
        let device = state.flow.as_ref().is_some_and(|f| {
            f.host == host.logical_base_url() && f.slot.phase == FlowPhase::Pending
        });
        let pat = state
            .pending_pat
            .as_ref()
            .filter(|(root, _)| root == host.logical_base_url())
            .and_then(|(_, write)| write.upgrade())
            .is_some_and(|write| write.cancel_preflight());
        if starting {
            state.starting = None;
        }
        if device {
            state.flow = None;
        }
        if pat {
            state.pending_pat = None;
        }
        Ok(json!({"ok":true,"cancelled":starting || device || pat}))
    }

    pub(crate) async fn gitlab_pat_with_owner(
        &self,
        host: GitlabHost,
        token: intent_sourcecontrol::SecretString,
        guard: &GitlabCredentialGuard,
        write: Option<Arc<RepositoryWrite>>,
    ) -> Result<crate::direct_secret_ops::Completion> {
        self.secrets
            .persist_gitlab_pat_observed(
                (*self.gitlab_secret_store).clone(),
                token,
                guard.lease(),
                write
                    .clone()
                    .map(|write| write as Arc<dyn GitlabWriteObserver>),
            )
            .await
            .map_err(|error| {
                crate::pr_ops::map_sc_err(intent_sourcecontrol::Error::Api(format!(
                    "could not persist gitlab token: {error}"
                )))
            })?;
        {
            let mut state = self.gitlab_auth.lock().await;
            state.flow = None;
            state.starting = None;
        }
        Ok(crate::direct_secret_ops::Completion::GitlabPat(host, write))
    }

    pub(crate) async fn publish_gitlab_pat(
        &self,
        host: GitlabHost,
        write: Option<Arc<RepositoryWrite>>,
    ) -> Result<Value> {
        let bound = crate::source_control_auth_ops::bind_gitlab_host_owned(
            self.settings_registry.as_deref(),
            host.host(),
            write.as_deref(),
        );
        if let Some(write) = &write {
            write.confirm_publication(bound);
            if write.has_prepared_connect() && !bound {
                return Err(Error::Internal(
                    "GitLab connection publication unavailable".into(),
                ));
            }
        }
        crate::source_control_auth_ops::publish_auth_changed(
            self.event_bus.as_ref(),
            crate::source_control_auth_ops::Provider::Gitlab,
            host.host(),
            "authorized",
        )
        .await;
        Ok(crate::source_control_auth_ops::pat_connect_response())
    }

    pub(crate) async fn gitlab_revoke_with_owner(
        &self,
        host: intent_sourcecontrol::gitlab_auth::GitlabHost,
        guard: &GitlabCredentialGuard,
        write: crate::direct_secret_ops::RevokeWrite,
    ) -> Result<crate::direct_secret_ops::Completion> {
        {
            let mut state = self.gitlab_auth.lock().await;
            if state
                .flow
                .as_ref()
                .is_some_and(|flow| flow.host == host.logical_base_url())
            {
                state.flow = None;
            }
            if state
                .starting
                .as_ref()
                .is_some_and(|intent| intent.host == host.logical_base_url())
            {
                state.starting = None;
            }
        }
        // Resolve binding and stored presence under the supervisor's primary
        // credential gate. Revoking another instance is still an exact no-op.
        if self.gitlab_host_is_bound(&host) {
            let quarantined = self
                .secrets
                .is_forge_quarantined(crate::settings::ForgeCredentialGroup::Gitlab);
            if !quarantined
                && !self
                    .gitlab_credential_gate
                    .original_source_current(&host, &self.gitlab_secret_store, guard, None)
                    .await?
            {
                return Ok(crate::direct_secret_ops::Completion::Done(
                    json!({"ok":true}),
                ));
            }
            let stored = intent_sourcecontrol::gitlab_auth::stored_credential(
                (*self.gitlab_secret_store).clone(),
            )
            .await
            .map_err(crate::pr_ops::map_sc_err)?;
            if quarantined || stored != intent_sourcecontrol::StoredCredential::None {
                let Some(write) = write else {
                    return Ok(crate::direct_secret_ops::Completion::Done(
                        json!({"ok":true}),
                    ));
                };
                let write = write.map_err(crate::pr_ops::map_sc_err)?;
                crate::source_control_auth_ops::revoke_owned(
                    (*self.gitlab_secret_store).clone(),
                    &self.secrets,
                    guard,
                    write.clone(),
                )
                .await?;
                return Ok(crate::direct_secret_ops::Completion::GitlabRevoke(
                    host, write,
                ));
            }
        }
        Ok(crate::direct_secret_ops::Completion::Done(
            json!({"ok":true}),
        ))
    }

    /// Capture this request's original disconnect before it awaits the owner.
    pub(crate) async fn gitlab_revoke_owned(&self, host: GitlabHost) -> Result<Value> {
        let write = self.gitlab_host_is_bound(&host).then(|| {
            self.gitlab_credential_gate
                .reserve(&host, RepositoryMutationKind::Disconnect)
        });
        self.owned_direct_secret_mutation(crate::direct_secret_ops::Mutation::GitlabRevoke(
            host, write,
        ))
        .await
    }

    /// `sourceControl.connect { provider: "gitlab" }` (device grant): the
    /// gitlab twin of `github.connect` — idempotent while a flow for `host`
    /// is live, replaces a terminal / other-host slot, and spawns the poll
    /// loop. A host that cannot run the grant → `device-grant-unsupported`.
    pub(crate) async fn gitlab_connect_device(&self, mut host: GitlabHost) -> Result<Value> {
        let egress_policy = self.egress_policy();
        if egress_policy.is_restricted() {
            intent_sourcecontrol::egress_http::validate_admission_url(
                host.base_url(),
                &egress_policy,
            )
            .await
            .map_err(|e| self.refuse_egress_url("sourceControl.connect", e))?;
            intent_sourcecontrol::egress_http::validate_admission_url(
                &host.api_base(),
                &egress_policy,
            )
            .await
            .map_err(|e| self.refuse_egress_url("sourceControl.connect", e))?;
        }
        let authority = host.host().to_string();
        let unsupported = || Error::DeviceGrantUnsupported {
            provider: Provider::Gitlab.as_wire().to_string(),
            host: authority.clone(),
        };
        let (flow_id, client_id, write) = {
            let mut guard = self.gitlab_auth.lock().await;
            if self.settings_tasks.is_closed() || self.store_tasks.is_closed() {
                return Err(Error::Internal("daemon is shutting down".into()));
            }
            if let Some(f) = guard.flow.as_ref() {
                if f.host == host.logical_base_url() && f.slot.is_live() {
                    return Ok(github_auth_ops::connect_response(&f.slot));
                }
            }
            guard.flow = None;
            guard.starting = None;
            if guard.unsupported_hosts.contains(host.logical_base_url()) {
                return Err(unsupported());
            }
            let Some(client_id) = self.gitlab_client_id(&host) else {
                return Err(unsupported());
            };
            let write = self
                .gitlab_credential_gate
                .prepare_connect(self.settings_registry.as_deref(), &mut host)?;
            let flow_id = github_auth_ops::next_flow_id();
            guard.starting = Some(GitlabStartupIntent {
                host: host.logical_base_url().to_string(),
                id: flow_id,
            });
            (flow_id, client_id, write)
        };
        // Re-validate after `prepare_connect`, which can rewrite `host` with a
        // stored `sourceControl.gitlab.apiBaseUrl` override. Clear our startup
        // slot if admission refuses so no stale `starting` marker remains.
        if egress_policy.is_restricted() {
            let post_check = async {
                intent_sourcecontrol::egress_http::validate_admission_url(
                    host.base_url(),
                    &egress_policy,
                )
                .await
                .map_err(|e| self.refuse_egress_url("sourceControl.connect", e))?;
                intent_sourcecontrol::egress_http::validate_admission_url(
                    &host.api_base(),
                    &egress_policy,
                )
                .await
                .map_err(|e| self.refuse_egress_url("sourceControl.connect", e))?;
                Ok::<(), Error>(())
            }
            .await;
            if let Err(err) = post_check {
                let mut guard = self.gitlab_auth.lock().await;
                if matches!(guard.starting.as_ref(), Some(s) if s.id == flow_id) {
                    guard.starting = None;
                }
                return Err(err);
            }
        }
        let started = intent_sourcecontrol::gitlab_auth::start_device_grant_with_store_and_egress(
            &host,
            &client_id,
            (*self.gitlab_secret_store).clone(),
            egress_policy.clone(),
        )
        .await;
        let mut guard = self.gitlab_auth.lock().await;
        if self.settings_tasks.is_closed() {
            if matches!(guard.starting.as_ref(), Some(s) if s.id == flow_id) {
                guard.starting = None;
            }
            return Err(Error::Internal("daemon is shutting down".into()));
        }
        if !matches!(guard.starting.as_ref(), Some(s) if s.id == flow_id) {
            // Keep same-host reuse when a concurrent request already installed
            // its live flow, but never resurrect a superseded startup.
            if let Some(f) = guard.flow.as_ref() {
                if f.host == host.logical_base_url() && f.slot.is_live() {
                    return Ok(github_auth_ops::connect_response(&f.slot));
                }
            }
            return Err(Error::Internal(
                "GitLab device authorization was cancelled or superseded".to_string(),
            ));
        }
        guard.starting = None;
        let (auth, flow) = match started {
            Ok(pair) => pair,
            Err(intent_sourcecontrol::Error::DeviceGrantUnsupported(reason)) => {
                tracing::warn!(
                    host = host.host(),
                    reason,
                    "gitlab device grant unsupported"
                );
                guard
                    .unsupported_hosts
                    .insert(host.logical_base_url().to_string());
                return Err(unsupported());
            }
            Err(e) => return Err(crate::pr_ops::map_sc_err(e)),
        };
        if let Some(write) = &write {
            write.check_prepared_connect()?;
        }
        let deadline = Instant::now() + std::time::Duration::from_secs(auth.expires_in);
        // Registration and publication share the state lock with shutdown's
        // cancellation, so shutdown sees every poll admitted across its fence.
        let _poll = self
            .store_tasks
            .spawn_draining(run_gitlab_poll_loop(
                (*self.gitlab_auth).clone(),
                (*self.settings_tasks).clone(),
                (*self.secrets).clone(),
                self.event_bus.clone(),
                (*self.settings_registry).clone(),
                (*self.gitlab_credential_gate).clone(),
                flow_id,
                host.clone(),
                flow,
                deadline,
                write,
                egress_policy,
            ))
            .ok_or_else(|| Error::Internal("daemon is shutting down".into()))?;
        let slot = FlowSlot {
            flow_id,
            user_code: auth.user_code,
            verification_uri: auth
                .verification_uri_complete
                .unwrap_or(auth.verification_uri),
            interval: auth.interval,
            deadline,
            phase: FlowPhase::Pending,
        };
        let resp = github_auth_ops::connect_response(&slot);
        guard.flow = Some(GitlabFlowSlot {
            host: host.logical_base_url().to_string(),
            slot,
        });
        tracing::info!(host = host.host(), "gitlab device grant started");
        Ok(resp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_parses_the_two_forges_only() {
        assert_eq!(Provider::parse("github").unwrap(), Provider::Github);
        assert_eq!(Provider::parse(" gitlab ").unwrap(), Provider::Gitlab);
        for bad in ["", "GitHub", "bitbucket"] {
            assert!(
                matches!(Provider::parse(bad), Err(Error::InvalidParams(_))),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn gitlab_host_must_be_bare() {
        assert_eq!(
            parse_gitlab_host("GitLab.Acme.internal:8443")
                .unwrap()
                .host(),
            "gitlab.acme.internal:8443"
        );
        for bad in [
            "",
            "https://gitlab.com",
            "gitlab.com/",
            "gitlab.com/gitlab",
            "user@gitlab.com",
            "gitlab.com?x=1",
            "git lab.com",
        ] {
            assert!(
                matches!(parse_gitlab_host(bad), Err(Error::InvalidParams(_))),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn target_resolution_binds_and_overrides_the_configured_host_only() {
        assert!(matches!(
            resolve_target(Provider::Github, None, "gitlab.com", None).unwrap(),
            Target::Github
        ));
        assert!(matches!(
            resolve_target(Provider::Github, Some("github.com"), "gitlab.com", None),
            Err(Error::InvalidParams(_))
        ));
        assert!(matches!(
            resolve_target(Provider::Github, Some("  "), "gitlab.com", None).unwrap(),
            Target::Github
        ));

        let origin = Some("http://127.0.0.1:4321");
        match resolve_target(Provider::Gitlab, None, "gitlab.com", origin).unwrap() {
            Target::Gitlab { host } => {
                assert_eq!(host.host(), "gitlab.com");
                assert_eq!(host.base_url(), "http://127.0.0.1:4321");
            }
            Target::Github => panic!("expected a gitlab target"),
        }
        match resolve_target(
            Provider::Gitlab,
            Some("gitlab.acme.internal"),
            "gitlab.com",
            origin,
        )
        .unwrap()
        {
            Target::Gitlab { host } => {
                // Another instance is not the bound one: no origin override.
                assert_eq!(host.base_url(), "https://gitlab.acme.internal");
            }
            Target::Github => panic!("expected a gitlab target"),
        }
        assert!(matches!(
            resolve_target(
                Provider::Gitlab,
                None,
                "gitlab.com",
                Some("http://evil.example")
            ),
            Err(Error::Internal(_))
        ));
        assert!(matches!(
            resolve_target(Provider::Gitlab, Some("https://x"), "gitlab.com", None),
            Err(Error::InvalidParams(_))
        ));
    }

    #[test]
    fn source_control_user_omits_absent_optionals() {
        let user = gitlab_user_to_wire(&GitlabUser {
            id: 42,
            username: "octocat".into(),
            name: None,
            avatar_url: Some(String::new()),
        });
        assert_eq!(user, json!({ "id": "42", "login": "octocat" }));
        let user = github_user_to_wire(&UserIdentity {
            login: "octocat".into(),
            id: Some(583_231),
            name: Some("The Octocat".into()),
            avatar_url: Some("https://avatars.example/u/1".into()),
            html_url: Some("https://github.com/octocat".into()),
        });
        assert_eq!(
            user,
            json!({
                "id": "583231", "login": "octocat", "displayName": "The Octocat",
                "avatarUrl": "https://avatars.example/u/1"
            })
        );
        assert!(user.get("htmlUrl").is_none());
    }

    #[test]
    fn auth_status_additive_fields_extend_the_legacy_shape_only() {
        let base = github_auth_ops::auth_status_to_wire(true, None);
        let mut full = auth_status_to_wire(
            base.clone(),
            Provider::Gitlab,
            "gitlab.com",
            Some("device"),
            Some(json!({ "id": "1", "login": "u" })),
            true,
        );
        assert_eq!(full["provider"], "gitlab");
        assert_eq!(full["host"], "gitlab.com");
        assert_eq!(full["method"], "device");
        assert_eq!(full["user"]["login"], "u");
        assert_eq!(full["deviceGrantSupported"], true);
        let obj = full.as_object_mut().unwrap();
        for key in ["provider", "host", "method", "user", "deviceGrantSupported"] {
            obj.remove(key);
        }
        assert_eq!(
            full, base,
            "the legacy github.authStatus shape is untouched"
        );

        let unconfigured =
            auth_status_to_wire(base, Provider::Github, GITHUB_HOST, None, None, true);
        assert_eq!(unconfigured["method"], Value::Null);
        assert!(unconfigured.get("user").is_none());
    }

    #[test]
    fn auth_changed_event_is_global_and_carries_only_the_transition() {
        let ev = auth_changed_event(Provider::Gitlab, "gitlab.com", "authorized");
        assert_eq!(ev.event_type, "sourceControl:auth-changed");
        assert!(ev.workspace_id.as_str().is_empty());
        assert_eq!(
            ev.data,
            json!({ "provider": "gitlab", "host": "gitlab.com", "status": "authorized" })
        );
    }
}
