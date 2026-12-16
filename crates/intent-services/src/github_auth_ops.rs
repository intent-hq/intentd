//! State + pure DTO glue for the `github.connect` / `github.cancelAuth` /
//! `github.revoke` device-flow wire surface (PROTOCOL §5.27). The daemon owns
//! the flow: `github.connect` starts it and spawns a background poll task;
//! terminal transitions land here as a [`FlowPhase`] and are broadcast as
//! `github:auth-changed`. The engine (`intent_sourcecontrol::device_flow`)
//! keeps the `device_code` / access token private — this module only ever
//! sees the user-facing codes, so nothing sensitive can cross the wire.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use intent_core::events::GITHUB_AUTH_CHANGED;
use intent_core::{now_iso, Error, IdentityProofErrorKind, Result, WorkspaceId};
use intent_sourcecontrol::identity_proof::IdentityProofError;
use intent_sourcecontrol::{DeviceFlow, PollStatus};
use intent_store::NewEvent;
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::events::EventBus;
use crate::system_actor;

#[cfg(test)]
pub(crate) mod credential_tests;

/// Secret-store account the device flow persists the token under — the first
/// slot of the existing resolution chain (`intent_sourcecontrol::token`).
pub(crate) const SECRET_ACCOUNT: &str = intent_sourcecontrol::token::SECRET_ACCOUNT;

/// Env override for the GitHub login host the device flow talks to — the
/// spawned-daemon test seam (e2e points it at a local mock).
pub(crate) const LOGIN_BASE_URI_ENV: &str = "INTENTD_GITHUB_LOGIN_BASE_URI";

/// Consecutive poll errors tolerated before the flow is marked [`FlowPhase::Error`]
/// (transient network blips must not kill a 15-minute flow).
pub(crate) const MAX_CONSECUTIVE_POLL_ERRORS: u32 = 3;

/// Where the in-flight (or most recently finished) device flow stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FlowPhase {
    /// Waiting for the user to enter the code; the poll task is live.
    Pending,
    /// The codes expired before the user authorized; restart to retry.
    Expired,
    /// The user denied the authorization request.
    Denied,
    /// Polling failed repeatedly (network / non-retryable API error).
    Error,
    /// The user authorized as a *different* GitHub account while other
    /// principals or open invites depend on the cached primary identity
    /// (multiplayer w4): the new token was discarded before persistence and
    /// the previously stored credential is untouched.
    IdentityLocked,
}

impl FlowPhase {
    /// Wire string for `deviceFlow.status` and `github:auth-changed`.
    pub(crate) fn as_wire(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Expired => "expired",
            Self::Denied => "denied",
            Self::Error => "error",
            Self::IdentityLocked => "identity-locked",
        }
    }
}

/// The single in-flight / last-terminal device-flow slot. Holds only the
/// user-facing codes (never `device_code` or the token).
///
/// Cancellation is **cooperative**: cancel/revoke/connect-replace remove or
/// replace the slot, and the background poll task exits at its next tick when
/// its generation is no longer resident. No `abort()` — a hard abort could
/// land while the engine's non-cancellable `spawn_blocking` token write is in
/// flight, leaving a token on disk that a revoke meant to prevent; the
/// cooperative task instead reconciles (deletes) such a write itself.
pub(crate) struct FlowSlot {
    /// Generation guard: a poll task only polls/mutates while its own flow
    /// is still the resident one (cancel/revoke/a newer `connect` orphan it).
    pub(crate) flow_id: u64,
    pub(crate) user_code: String,
    pub(crate) verification_uri: String,
    /// FE polling hint, captured at start. A `slow_down` grows the engine's
    /// live cadence but not this snapshot, so the hint can understate the
    /// real interval — harmless, the poll loop reads the engine each tick.
    pub(crate) interval: u64,
    /// When the codes expire (`start` + `expires_in`).
    pub(crate) deadline: Instant,
    pub(crate) phase: FlowPhase,
}

impl FlowSlot {
    /// The opaque wire `flowId` (§5.27): the generation rendered as a
    /// decimal string. `github.connect` returns it and `github.cancelAuth
    /// { flowId }` must echo it to cancel this flow — it is never the device
    /// code and carries nothing sensitive.
    pub(crate) fn wire_id(&self) -> String {
        self.flow_id.to_string()
    }

    /// Seconds until the codes expire (0 when already past the deadline).
    pub(crate) fn remaining_secs(&self) -> u64 {
        self.deadline
            .saturating_duration_since(Instant::now())
            .as_secs()
    }

    /// True iff the flow is pending *and* its codes have not expired.
    pub(crate) fn is_live(&self) -> bool {
        self.phase == FlowPhase::Pending && self.remaining_secs() > 0
    }
}

/// Shared single-flow state: at most one device flow exists at a time.
pub(crate) type FlowState = Arc<tokio::sync::Mutex<Option<FlowSlot>>>;

/// The existing identity lease also owns credential persistence. Its guard
/// travels into the engine's blocking write, so timeout/cancellation cannot
/// release ownership while that write can still land.
pub(crate) struct CredentialOwner {
    settings_tasks: Arc<crate::delivery_tasks::DeliveryTasks>,
    secrets: Arc<crate::settings::AsyncSecretStore>,
    generation: Arc<AtomicU64>,
    // The supervisor owns this guard through receipt finalization, including
    // an algorithm panic with an outstanding provenance/orphan mutation.
    finalization_guard: std::sync::Mutex<Option<tokio::sync::OwnedMutexGuard<u64>>>,
}

impl CredentialOwner {
    pub(crate) fn new(
        secrets: &crate::settings::AsyncSecretStore,
        settings_tasks: Arc<crate::delivery_tasks::DeliveryTasks>,
    ) -> Self {
        Self {
            settings_tasks,
            secrets: Arc::new(secrets.settled_operation(Arc::new(tokio::sync::Notify::new()))),
            generation: Arc::new(AtomicU64::new(0)),
            finalization_guard: std::sync::Mutex::new(None),
        }
    }

    pub(crate) fn identity_guard(
        &self,
        identity: intent_sourcecontrol::device_flow::IdentityGuard,
        state: FlowState,
        flow_id: u64,
    ) -> intent_sourcecontrol::device_flow::IdentityGuard {
        let secrets = self.secrets.clone();
        let generation = self.generation.clone();
        Arc::new(move |client| {
            let identity = identity.clone();
            let secrets = secrets.clone();
            let generation = generation.clone();
            let state = state.clone();
            Box::pin(async move {
                // Identity transition -> credential -> short flow-state lock.
                let identity_lease = identity(client).await?;
                let mut credential = secrets.github_mutation().await.map_err(|e| e.to_string())?;
                if !is_resident(&state, flow_id).await {
                    return Err("GitHub authorization was cancelled or replaced".into());
                }
                *credential += 1;
                generation.store(*credential, Ordering::SeqCst);
                let lease: intent_sourcecontrol::device_flow::IdentityLease =
                    Box::new((identity_lease, credential));
                Ok(lease)
            })
        })
    }
}

/// Mint a process-unique flow id (generation guard for [`FlowSlot`]).
pub(crate) fn next_flow_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// Build a `github:auth-changed { status }` event. Global like
/// `settings:changed` (empty workspace id) so subscribers that omit a
/// `workspaceId` filter still receive it. Carries only the transition —
/// never a token or code.
pub(crate) fn auth_changed_event(status: &str) -> NewEvent {
    NewEvent {
        workspace_id: WorkspaceId::from_string(String::new()),
        timestamp: now_iso(),
        event_type: GITHUB_AUTH_CHANGED.to_string(),
        actor: system_actor(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: json!({ "status": status }),
    }
}

/// True iff this task's flow is still the resident slot.
async fn is_resident(state: &FlowState, flow_id: u64) -> bool {
    let slot = state.lock().await;
    matches!(slot.as_ref(), Some(s) if s.flow_id == flow_id)
}

/// The daemon-owned poll loop `github.connect` spawns: polls GitHub at the
/// engine's cadence until a terminal transition, then updates the slot (iff
/// its generation still matches — cancel/revoke/a newer `connect` orphan this
/// task) and emits `github:auth-changed`. On `Authorized` the engine has
/// already persisted the token, so the slot is cleared and
/// `github.authStatus` reflects the configured token from then on. If the
/// flow was orphaned while the authorizing poll was in flight, the persisted
/// token is deleted again (see [`FlowSlot`] on cooperative cancellation).
///
/// `sync_gh` opts the authorized transition into the best-effort gh CLI token
/// sync ([`intent_sourcecontrol::gh_sync`]); `github.connect` sets it only
/// when the flow targets the production login host, so mock-host tests never
/// spawn a real `gh` (or feed it a mock token). The sync runs as a detached
/// task after the slot update + event emit — fail-soft, it can never fail or
/// delay the device flow.
pub(crate) async fn run_poll_loop(
    state: FlowState,
    bus: Option<EventBus>,
    owner: CredentialOwner,
    flow_id: u64,
    flow: DeviceFlow,
    deadline: Instant,
    sync_gh: bool,
) {
    let owner = Arc::new(owner);
    let persistence = {
        let secrets = owner.secrets.clone();
        Arc::new(move |grant, lease| {
            let secrets = secrets.clone();
            Box::pin(async move {
                secrets
                    .persist_github_grant(grant, lease)
                    .await
                    .map_err(|error| {
                        intent_sourcecontrol::Error::Api(format!(
                            "could not persist github token: {error}"
                        ))
                    })
            })
                as std::pin::Pin<
                    Box<dyn std::future::Future<Output = intent_sourcecontrol::Result<()>> + Send>,
                >
        }) as intent_sourcecontrol::device_flow::GrantPersistence
    };
    let worker = intent_core::spawn_daemon({
        let owner = owner.clone();
        let state = state.clone();
        async move {
            run_poll_algorithm(
                state,
                bus,
                owner,
                flow_id,
                flow.with_persistence(persistence),
                deadline,
                sync_gh,
            )
            .await;
        }
    });
    let result = worker.await;
    #[cfg(test)]
    if result.is_err() {
        owner.secrets.github_poll_worker_failed.notify_one();
    }
    owner.secrets.finish_operation().await;
    if let Err(error) = result {
        owner.secrets.quarantine_forge_credential(
            crate::settings::ForgeCredentialGroup::Github,
            format!("GitHub poll worker failed: {error}"),
        );
        tracing::warn!(%error, "GitHub poll worker failed; credential state may be unknown");
        // Do not synthesize an authorize/failure event from a worker panic.
        // Physical completion is now known, but skipped reconciliation is not.
        let mut slot = state.lock().await;
        if slot.as_ref().is_some_and(|slot| slot.flow_id == flow_id) {
            *slot = None;
        }
    }
}

async fn run_poll_algorithm(
    state: FlowState,
    bus: Option<EventBus>,
    owner: Arc<CredentialOwner>,
    flow_id: u64,
    mut flow: DeviceFlow,
    deadline: Instant,
    sync_gh: bool,
) {
    let secrets = &owner.secrets;
    let mut consecutive_errors: u32 = 0;
    // `None` = authorized (slot cleared); `Some(phase)` = terminal failure.
    let outcome: Option<FlowPhase> = loop {
        // Sleep the engine cadence, capped at the deadline so a grown
        // (`slow_down`) interval can never delay the expiry transition.
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            // GitHub kept answering pending past `expires_in`; expire locally
            // so the loop cannot poll forever.
            break Some(FlowPhase::Expired);
        }
        let sleep = tokio::time::sleep(poll_sleep(flow.interval_secs()).min(remaining));
        #[cfg(test)]
        let sleep = {
            let mut sleep = Box::pin(sleep);
            std::future::poll_fn(move |cx| {
                let result = std::future::Future::poll(sleep.as_mut(), cx);
                if result.is_pending() {
                    let pending = secrets.github_poll_sleep_pending.lock().unwrap().take();
                    if let Some(pending) = pending {
                        let _ = pending.send(());
                    }
                }
                result
            })
        };
        // Stop only idle recurrence. An exchange or credential write already
        // entered below still runs through the supervisor's receipt settlement.
        tokio::select! {
            biased;
            () = owner.settings_tasks.closed() => return,
            () = sleep => {}
        }
        // Cooperative cancellation: stop before touching the network once
        // cancel/revoke/a newer connect removed or replaced the slot.
        if !is_resident(&state, flow_id).await {
            return;
        }
        if Instant::now() >= deadline {
            break Some(FlowPhase::Expired);
        }
        match flow.poll_once().await {
            Ok(PollStatus::Pending) => consecutive_errors = 0,
            Ok(PollStatus::Authorized) => break None,
            Ok(PollStatus::Expired) => break Some(FlowPhase::Expired),
            Ok(PollStatus::Denied) => break Some(FlowPhase::Denied),
            Ok(PollStatus::Refused) => break Some(FlowPhase::IdentityLocked),
            Err(e) => {
                consecutive_errors += 1;
                tracing::warn!(
                    error = %e,
                    consecutive_errors,
                    "github device-flow poll failed"
                );
                if consecutive_errors >= MAX_CONSECUTIVE_POLL_ERRORS {
                    break Some(FlowPhase::Error);
                }
            }
        }
    };
    // Serialize the provenance marker, orphan cleanup and auth notification
    // with revoke/settings. A newer owner invalidates this completion before
    // it can delete the newer credential or announce an obsolete authorize.
    if outcome.is_none() {
        let guard = match secrets.github_mutation().await {
            Ok(guard) => guard,
            Err(error) => {
                tracing::warn!(%error, "could not finalize GitHub credential ownership");
                // This poller is exiting with unknown credential state. Retire
                // only its resident flow so callers can start a new attempt;
                // credentials and any replacement flow belong to another owner.
                let mut slot = state.lock().await;
                if let Some(slot) = slot.as_mut().filter(|slot| slot.flow_id == flow_id) {
                    slot.phase = FlowPhase::Error;
                }
                return;
            }
        };
        if *guard != owner.generation.load(Ordering::SeqCst) {
            let mut slot = state.lock().await;
            if slot.as_ref().is_some_and(|s| s.flow_id == flow_id) {
                *slot = None;
            }
            return;
        }
        *owner.finalization_guard.lock().unwrap() = Some(guard);
    }
    {
        let mut slot = state.lock().await;
        match slot.as_mut() {
            // Only touch the slot while this task's flow is still resident.
            Some(s) if s.flow_id == flow_id => match outcome {
                None => *slot = None,
                Some(phase) => s.phase = phase,
            },
            _ => {
                // Orphaned while the last poll was in flight. If that poll
                // authorized, the engine persisted a token a concurrent
                // cancel/revoke meant to prevent — reconcile by deleting it.
                if outcome.is_none() {
                    if let Err(e) = delete_stored_token(secrets).await {
                        tracing::warn!(
                            error = %e,
                            "could not delete github token after orphaned authorize"
                        );
                    }
                }
                return;
            }
        }
    }
    if outcome.is_none() {
        // Provenance marker for `sourceControl.authStatus.method` — fail-soft,
        // the token itself is already persisted.
        if let Err(e) = secrets
            .store(
                crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT,
                "device",
            )
            .await
        {
            tracing::warn!(error = %e, "could not record the github token provenance");
        }
    }
    let status = outcome.map_or("authorized", FlowPhase::as_wire);
    tracing::info!(status, "github device flow finished");
    crate::source_control_auth_ops::publish_auth_changed(
        bus.as_ref(),
        crate::source_control_auth_ops::Provider::Github,
        crate::source_control_auth_ops::GITHUB_HOST,
        status,
    )
    .await;
    if outcome.is_none() && sync_gh {
        // Best-effort gh CLI sync: loads the token back from the secret store
        // (it never leaves the engine) and pipes it to `gh` via stdin only.
        // Reads the file this Services instance persists into (production:
        // the daemon default; tests: their isolated store), never a fresh
        // home-default store; an injected non-file store has nothing to sync.
        if let Ok(store) = secrets.paired_gitlab_source() {
            intent_core::spawn_daemon(intent_sourcecontrol::gh_sync::sync_token_to_gh(store));
        }
    }
}

/// Delete the stored `sourceControl.github.token` (and its device-flow
/// provenance marker) through the services secret-store seam
/// (cache-coherent with `settings.*`, test-injectable).
pub(crate) async fn delete_stored_token(secrets: &crate::settings::AsyncSecretStore) -> Result<()> {
    let group = crate::settings::ForgeCredentialGroup::Github;
    secrets.settle_forge_group(group).await?;
    let mut expected_gen = secrets.forge_quarantine_generation(group);
    let (token_result, token_timeout_gen) = secrets.delete_tracked(SECRET_ACCOUNT).await;
    if let Some(gen) = token_timeout_gen {
        expected_gen = gen;
    }
    token_result?;
    intent_sourcecontrol::cache_scope::invalidate_authorization();
    let (marker_result, marker_timeout_gen) = secrets
        .delete_tracked(crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT)
        .await;
    if let Some(gen) = marker_timeout_gen {
        expected_gen = gen;
    }
    if let Err(err) = marker_result {
        secrets.quarantine_forge_credential(
            group,
            format!("GitHub token provenance delete failed after token delete: {err}"),
        );
        return Err(err);
    }
    secrets.clear_forge_quarantine_if_generation(group, expected_gen);
    Ok(())
}

/// Load the stored `sourceControl.github.token` for the gist identity proof
/// (`github.identityProof.*`). Only the **stored** device-flow token counts —
/// the env / `gh` fallbacks of the resolution chain are deliberately not
/// consulted, so the proof is always made with the account the user signed
/// in with. An absent, blank, or quarantined token is
/// [`IdentityProofErrorKind::NotConnected`].
pub(crate) async fn load_stored_token(
    secrets: &crate::settings::AsyncSecretStore,
) -> Result<String> {
    if let Some(reason) =
        secrets.forge_quarantine_reason(crate::settings::ForgeCredentialGroup::Github)
    {
        tracing::warn!(%reason, "refusing quarantined GitHub credential for identity proof");
        return Err(Error::IdentityProof(IdentityProofErrorKind::NotConnected));
    }
    secrets
        .load(SECRET_ACCOUNT)
        .await?
        .filter(|t| !t.trim().is_empty())
        .ok_or(Error::IdentityProof(IdentityProofErrorKind::NotConnected))
}

/// Map an engine identity-proof failure onto the bounded wire codes of
/// `provider`: a token the forge rejects is reported like no token
/// (`<provider>-not-connected` — the remedy is the same sign-in), a missing
/// scope is `<provider>-scope-missing`, a transport failure
/// `<provider>-unreachable`; a proof id that names a gist / snippet other
/// than an Intent proof is a caller error (`-32602`, nothing deleted); the
/// host-half outcomes map onto `-32004` (no such proof) and the typed
/// `identity-unverifiable`; a forge rate limit (any cause the
/// source-control layer classifies as [`Error::RateLimited`]: REST primary
/// 403 / 429, secondary-limit 403s, GraphQL `RATE_LIMIT`) keeps that class
/// via [`crate::pr_ops::map_sc_err`] — `-32603` with
/// `data.code = "rate-limited"`, never `<provider>-not-connected`, because a
/// fresh sign-in does not help (intent-hq/intent#5627); any other forge
/// error stays a plain `-32603` with its message.
pub(crate) fn map_identity_proof_err_for(
    provider: crate::source_control_auth_ops::Provider,
    e: IdentityProofError,
) -> Error {
    use crate::source_control_auth_ops::Provider;
    match e {
        IdentityProofError::ScopeMissing { .. } => Error::IdentityProof(match provider {
            Provider::Github => IdentityProofErrorKind::ScopeMissing,
            Provider::Gitlab => IdentityProofErrorKind::GitlabScopeMissing,
        }),
        IdentityProofError::NotProofGist { gist_id } => Error::InvalidParams(format!(
            "gistId {gist_id:?} does not name an Intent identity-proof gist (nothing deleted)"
        )),
        IdentityProofError::NotProofSnippet { snippet_id } => Error::InvalidParams(format!(
            "proofId {snippet_id:?} does not name an Intent identity-proof snippet (nothing deleted)"
        )),
        IdentityProofError::NotFound { proof_id } => {
            Error::NotFound(format!("identity proof {proof_id:?} not found"))
        }
        IdentityProofError::Unverifiable { host } => Error::IdentityUnverifiable { host },
        IdentityProofError::Unauthorized(_) => Error::IdentityProof(match provider {
            Provider::Github => IdentityProofErrorKind::NotConnected,
            Provider::Gitlab => IdentityProofErrorKind::GitlabNotConnected,
        }),
        IdentityProofError::Unreachable(_) => Error::IdentityProof(match provider {
            Provider::Github => IdentityProofErrorKind::Unreachable,
            Provider::Gitlab => IdentityProofErrorKind::GitlabUnreachable,
        }),
        IdentityProofError::Other(other) => crate::pr_ops::map_sc_err(other),
    }
}

/// Validate a `github.identityProof.create` param that becomes a line of the
/// proof gist: trimmed, non-empty, and free of control characters (a newline
/// would break the two-line proof format the host verifies).
pub(crate) fn proof_line_param(name: &str, value: &str) -> Result<String> {
    let value = value.trim();
    if value.is_empty() {
        return Err(Error::InvalidParams(format!("{name} must be non-empty")));
    }
    if value.chars().any(char::is_control) {
        return Err(Error::InvalidParams(format!(
            "{name} must not contain control characters"
        )));
    }
    Ok(value.to_string())
}

/// Resolve the login host. The builder override wins over the env override
/// (the env is only consulted when no builder override is set); the winning
/// candidate is then safety-checked — an unsafe value falls back directly to
/// the `github.com` default, it does NOT fall through to the other override.
/// 🔒 Cleartext `http://` overrides are only honored for loopback hosts (the
/// hermetic-test seam); anything else would hand the access token to an
/// unencrypted non-local endpoint.
pub(crate) fn resolve_login_base_uri(override_uri: Option<&str>) -> String {
    override_uri
        .map(str::to_string)
        .or_else(|| {
            std::env::var(LOGIN_BASE_URI_ENV)
                .ok()
                .filter(|s| !s.trim().is_empty())
        })
        .filter(|uri| {
            if is_safe_login_base_uri(uri) {
                true
            } else {
                tracing::warn!(
                    uri,
                    "ignoring github login base-uri override: must be https:// \
                     or cleartext http:// on a loopback host"
                );
                false
            }
        })
        .unwrap_or_else(|| intent_sourcecontrol::device_flow::DEFAULT_LOGIN_BASE_URI.to_string())
}

/// True iff `base_uri` is the production github.com login host — the shared
/// gate for gh CLI side effects (login sync on authorize, logout on revoke):
/// a mock-host flow (test seam) stores a token gh cannot use, and touching
/// `gh` from it would reach the host's real login state from tests. Trailing
/// slashes are insignificant ("<https://github.com>/" is the same host), so
/// normalize before comparing.
pub(crate) fn is_production_login_host(base_uri: &str) -> bool {
    base_uri.trim_end_matches('/')
        == intent_sourcecontrol::device_flow::DEFAULT_LOGIN_BASE_URI.trim_end_matches('/')
}

/// True iff `uri` is `https://…` or a cleartext `http://` pointing at a
/// loopback host (`127.0.0.1`, `localhost`, `[::1]`).
pub(crate) fn is_safe_login_base_uri(uri: &str) -> bool {
    if uri.starts_with("https://") {
        return true;
    }
    let Some(rest) = uri.strip_prefix("http://") else {
        return false;
    };
    let authority = rest.split('/').next().unwrap_or_default();
    let host = authority.strip_prefix("[::1]").map_or_else(
        || authority.split(':').next().unwrap_or_default(),
        |_| "::1",
    );
    matches!(host, "127.0.0.1" | "localhost" | "::1")
}

/// Poll cadence floor: the engine's interval comes from the server and a
/// mock returning `0` must not turn the poll loop into a busy spin.
pub(crate) fn poll_sleep(interval_secs: u64) -> Duration {
    Duration::from_secs(interval_secs.max(1))
}

/// The `github.connect` success payload (§5.27): the user-facing codes plus
/// the remaining validity window. Identical shape whether the flow was just
/// started or an existing pending flow was returned.
pub(crate) fn connect_response(slot: &FlowSlot) -> Value {
    json!({
        "ok": true,
        "flowId": slot.wire_id(),
        "userCode": slot.user_code,
        "verificationUri": slot.verification_uri,
        "expiresIn": slot.remaining_secs(),
        "interval": slot.interval,
    })
}

/// The `deviceFlow` object embedded in `github.authStatus` (§5.27).
pub(crate) fn flow_to_wire(slot: &FlowSlot) -> Value {
    json!({
        "status": slot.phase.as_wire(),
        "userCode": slot.user_code,
        "verificationUri": slot.verification_uri,
        "expiresIn": slot.remaining_secs(),
        "interval": slot.interval,
    })
}

/// Build the `github.authStatus` result (§5.27). `deviceFlow` is `null` when
/// no flow is in flight; `oauthUrl` carries the verification URI while a flow
/// is live so existing FE consumers can link to it. Never carries a token.
pub(crate) fn auth_status_to_wire(is_configured: bool, slot: Option<&FlowSlot>) -> Value {
    let oauth_url = slot
        .filter(|s| s.is_live())
        .map(|s| s.verification_uri.clone())
        .unwrap_or_default();
    json!({
        "isConfigured": is_configured,
        "oauthUrl": oauth_url,
        "configuredButNeedsUpdate": false,
        "updatedScopes": "",
        "deviceFlow": slot.map_or(Value::Null, flow_to_wire),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn slot(phase: FlowPhase, remaining: Duration) -> FlowSlot {
        FlowSlot {
            flow_id: 1,
            user_code: "ABCD-1234".into(),
            verification_uri: "https://github.com/login/device".into(),
            interval: 5,
            deadline: Instant::now() + remaining,
            phase,
        }
    }

    #[test]
    fn pending_slot_within_deadline_is_live() {
        assert!(slot(FlowPhase::Pending, Duration::from_secs(60)).is_live());
        assert!(!slot(FlowPhase::Pending, Duration::ZERO).is_live());
        assert!(!slot(FlowPhase::Expired, Duration::from_secs(60)).is_live());
        assert!(!slot(FlowPhase::Denied, Duration::from_secs(60)).is_live());
        assert!(!slot(FlowPhase::Error, Duration::from_secs(60)).is_live());
    }

    #[test]
    fn connect_response_carries_codes_and_remaining_window() {
        let v = connect_response(&slot(FlowPhase::Pending, Duration::from_secs(120)));
        assert_eq!(v["ok"], true);
        assert_eq!(v["flowId"], "1");
        assert_eq!(v["userCode"], "ABCD-1234");
        assert_eq!(v["verificationUri"], "https://github.com/login/device");
        assert_eq!(v["interval"], 5);
        let remaining = v["expiresIn"].as_u64().expect("expiresIn");
        assert!(remaining > 0 && remaining <= 120);
        // Nothing sensitive on the wire.
        assert!(v.get("deviceCode").is_none());
        assert!(v.get("accessToken").is_none());
    }

    #[test]
    fn auth_status_without_flow_matches_the_legacy_shape() {
        let v = auth_status_to_wire(true, None);
        assert_eq!(v["isConfigured"], true);
        assert_eq!(v["oauthUrl"], "");
        assert_eq!(v["configuredButNeedsUpdate"], false);
        assert_eq!(v["updatedScopes"], "");
        assert_eq!(v["deviceFlow"], Value::Null);
    }

    #[test]
    fn auth_status_with_pending_flow_carries_device_flow_and_oauth_url() {
        let s = slot(FlowPhase::Pending, Duration::from_secs(60));
        let v = auth_status_to_wire(false, Some(&s));
        assert_eq!(v["oauthUrl"], "https://github.com/login/device");
        assert_eq!(v["deviceFlow"]["status"], "pending");
        assert_eq!(v["deviceFlow"]["userCode"], "ABCD-1234");
        assert!(v["deviceFlow"]["expiresIn"].as_u64().unwrap() <= 60);
    }

    #[test]
    fn auth_status_with_terminal_flow_keeps_oauth_url_empty() {
        let s = slot(FlowPhase::Denied, Duration::from_secs(60));
        let v = auth_status_to_wire(false, Some(&s));
        assert_eq!(v["oauthUrl"], "");
        assert_eq!(v["deviceFlow"]["status"], "denied");
    }

    #[test]
    fn phase_wire_strings() {
        assert_eq!(FlowPhase::Pending.as_wire(), "pending");
        assert_eq!(FlowPhase::Expired.as_wire(), "expired");
        assert_eq!(FlowPhase::Denied.as_wire(), "denied");
        assert_eq!(FlowPhase::Error.as_wire(), "error");
        assert_eq!(FlowPhase::IdentityLocked.as_wire(), "identity-locked");
    }

    #[test]
    fn login_base_uri_resolution_prefers_override() {
        assert_eq!(
            resolve_login_base_uri(Some("http://127.0.0.1:9")),
            "http://127.0.0.1:9"
        );
        // Without an override, resolution falls through to env/default — the
        // env branch is exercised by the spawned-daemon e2e (process-global
        // env vars are racy inside a multi-threaded test binary).
    }

    #[test]
    fn cleartext_override_is_only_honored_for_loopback_hosts() {
        // 🔒 A non-loopback http:// override would hand the token to an
        // unencrypted endpoint — it falls back to the production default.
        assert_eq!(
            resolve_login_base_uri(Some("http://evil.example.com")),
            intent_sourcecontrol::device_flow::DEFAULT_LOGIN_BASE_URI
        );
        assert!(is_safe_login_base_uri("https://github.example.com"));
        assert!(is_safe_login_base_uri("http://127.0.0.1:8080"));
        assert!(is_safe_login_base_uri("http://localhost:8080/path"));
        assert!(is_safe_login_base_uri("http://[::1]:8080"));
        assert!(!is_safe_login_base_uri("http://10.0.0.5:8080"));
        assert!(!is_safe_login_base_uri("http://localhost.evil.com"));
        assert!(!is_safe_login_base_uri("ftp://127.0.0.1"));
    }

    #[test]
    fn poll_sleep_floors_at_one_second() {
        assert_eq!(poll_sleep(0), Duration::from_secs(1));
        assert_eq!(poll_sleep(5), Duration::from_secs(5));
    }

    #[test]
    fn identity_proof_errors_map_onto_bounded_codes() {
        let map_identity_proof_err = |e: IdentityProofError| {
            map_identity_proof_err_for(crate::source_control_auth_ops::Provider::Github, e)
        };
        let cases = [
            (
                IdentityProofError::ScopeMissing {
                    granted: "repo".into(),
                },
                "github-scope-missing",
            ),
            (
                IdentityProofError::Unauthorized("Bad credentials".into()),
                "github-not-connected",
            ),
            (
                IdentityProofError::Unreachable("connect refused".into()),
                "github-unreachable",
            ),
        ];
        for (input, code) in cases {
            let err = map_identity_proof_err(input);
            assert_eq!(err.code(), -32603, "{code}");
            assert!(
                matches!(err, Error::IdentityProof(kind) if kind.as_str() == code),
                "{code}: {err:?}"
            );
        }
        let not_proof = map_identity_proof_err(IdentityProofError::NotProofGist {
            gist_id: "abc".into(),
        });
        assert_eq!(not_proof.code(), -32602, "{not_proof:?}");
        assert!(
            matches!(&not_proof, Error::InvalidParams(msg) if msg.contains("\"abc\"") && msg.contains("nothing deleted")),
            "{not_proof:?}"
        );
        let other = map_identity_proof_err(IdentityProofError::Other(
            intent_sourcecontrol::Error::Api("500: boom".into()),
        ));
        assert!(matches!(other, Error::Internal(_)), "{other:?}");
        let limited = map_identity_proof_err(IdentityProofError::Other(
            intent_sourcecontrol::Error::RateLimited("slow down".into()),
        ));
        assert!(matches!(limited, Error::RateLimited(_)), "{limited:?}");
    }

    #[test]
    fn gitlab_identity_proof_errors_map_onto_their_own_codes() {
        use crate::source_control_auth_ops::Provider;
        let cases = [
            (
                IdentityProofError::ScopeMissing {
                    granted: "insufficient_scope".into(),
                },
                "gitlab-scope-missing",
            ),
            (
                IdentityProofError::Unauthorized("401".into()),
                "gitlab-not-connected",
            ),
            (
                IdentityProofError::Unreachable("connect refused".into()),
                "gitlab-unreachable",
            ),
        ];
        for (input, code) in cases {
            let err = map_identity_proof_err_for(Provider::Gitlab, input);
            assert_eq!(err.code(), -32603, "{code}");
            assert!(
                matches!(err, Error::IdentityProof(kind) if kind.as_str() == code),
                "{code}: {err:?}"
            );
        }
        let not_proof = map_identity_proof_err_for(
            Provider::Gitlab,
            IdentityProofError::NotProofSnippet {
                snippet_id: "77".into(),
            },
        );
        assert_eq!(not_proof.code(), -32602, "{not_proof:?}");
        assert!(
            matches!(&not_proof, Error::InvalidParams(msg) if msg.contains("proofId \"77\"") && msg.contains("nothing deleted")),
            "{not_proof:?}"
        );
        let missing = map_identity_proof_err_for(
            Provider::Gitlab,
            IdentityProofError::NotFound {
                proof_id: "78".into(),
            },
        );
        assert!(matches!(missing, Error::NotFound(_)), "{missing:?}");
        let unverifiable = map_identity_proof_err_for(
            Provider::Gitlab,
            IdentityProofError::Unverifiable {
                host: "gitlab.example".into(),
            },
        );
        assert_eq!(unverifiable.code(), -32603);
        assert_eq!(
            unverifiable.to_string(),
            "cannot verify identity on gitlab.example"
        );
        assert!(
            matches!(&unverifiable, Error::IdentityUnverifiable { host } if host == "gitlab.example"),
            "{unverifiable:?}"
        );
    }

    #[test]
    fn proof_line_params_are_trimmed_single_lines() {
        assert_eq!(proof_line_param("nonce", "  abc ").unwrap(), "abc");
        assert_eq!(
            proof_line_param("hostLabel", "Clement's Mac Studio").unwrap(),
            "Clement's Mac Studio"
        );
        for bad in ["", "   ", "a\nb", "tab\there"] {
            let err = proof_line_param("nonce", bad).expect_err(bad);
            assert!(matches!(err, Error::InvalidParams(_)), "{bad:?}: {err:?}");
        }
    }
}
