//! Method routing on a replica (stage D): which methods a tenant served
//! without its lease (`WorkspaceApi::is_replica`) runs, and the refusal of
//! every other one. See `docs/ARCHITECTURE.md` (monorepo), "Replica mode",
//! and protocol §9 (`owner-required`).
//!
//! A replica holds no owner state (agents, machine links, PTYs, app
//! sessions, hook timers), so it serves only:
//! - request-safe router methods ([`crate::request_role`]), in its request
//!   scope, except [`REPLICA_REFUSED_REQUEST_SAFE`];
//! - read-only router methods proven to read only the store
//!   ([`REPLICA_READS`]; the orchestrator's `replica_reads_touch_only_the_store`
//!   runs every one on a replica);
//! - the methods outside the router listed in [`REPLICA_OUTSIDE_ROUTER`].
//!
//! Everything else, unknown names included, is refused before any handler
//! runs, with `-32003` and `data = { code: "owner-required", method,
//! leaseHolder, retryable: true }`. The gate sits in the connection
//! (`conn::process_captured_frame`, after the collaborator allowlist, and
//! in front of `app.session.attach`), in the router (`gated_dispatch`,
//! before the retired-workspace gate and home routing, which only the
//! owner can reach), and on the `/invite` endpoint. The golden
//! `tests/goldens/replica_methods.txt` freezes every client-callable
//! method's decision.

use serde_json::{json, Map, Value};

use crate::request_role::{self, RequestLabel};

/// What a replica does with one call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaDecision {
    /// Served here, inside the replica's request-write scope
    /// (`WorkspaceApi::replica_scope`), so any write is a request write and
    /// any process-local gate it reaches is counted as an error.
    Local,
    /// Served here, outside the scope: it touches only this process's own
    /// per-connection state (a stream's registration: the event bus starts a
    /// task per subscription, which the tripwire would count) or state that
    /// is per process by decision (presence), and writes nothing.
    LocalUnscoped,
    /// Forwarded to the resource holder when `INTENTD_SERVER_FORWARDING=1`;
    /// refused with `-32003` (`owner-required`) when forwarding is off.
    Forward,
    /// Refused with `owner-required` before any handler runs.
    Refuse,
}

impl ReplicaDecision {
    /// The golden's spelling.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::LocalUnscoped => "local-unscoped",
            Self::Forward => "forward",
            Self::Refuse => "refuse",
        }
    }
}

/// Non-unary methods that remain refused on a replica even when
/// `INTENTD_SERVER_FORWARDING=1`. Empty since P3b (all channels, streams, and
/// `/tunnel` are forwarded when forwarding is enabled).
pub const REPLICA_NON_UNARY_REFUSED: &[&str] = &[];

/// Request-safe router methods a replica still refuses, and why.
pub const REPLICA_REFUSED_REQUEST_SAFE: &[(&str, &str)] = &[
    (
        "app.storage.delete",
        "checks the calling app's session in this process's session table; a replica opens \
         no app session (`app.session.open` is owner-only, `app.session.attach` is refused), \
         so the call could only fail with \"app session ended\"",
    ),
    (
        "app.storage.set",
        "checks the calling app's session in this process's session table; a replica opens \
         no app session (`app.session.open` is owner-only, `app.session.attach` is refused), \
         so the call could only fail with \"app session ended\"",
    ),
];

/// Read-only router methods a replica serves, in its scope: each reads only
/// the store (no owner memory, no disk, no machine link) and hands no work
/// to the owner. The orchestrator's `replica_reads_touch_only_the_store`
/// runs every one on a replica `Services` and fails on any write, owner-only
/// store work or process-local gate. A read-only method off this list is
/// refused; one can move here with that proof.
pub const REPLICA_READS: &[(&str, &str)] = &[
    ("app.audit.list", "the app's audit rows"),
    ("comment.getThread", "comment rows"),
    ("comment.list", "comment rows"),
    ("discussion.conversations", "discussion rows"),
    ("discussion.list", "discussion rows"),
    (
        "discussion.recipients",
        "the workspace's members and agent sessions",
    ),
    ("event.query", "durable event rows"),
    ("event.workspaceSummary", "durable event rows"),
    ("host.invite.list", "host invite rows"),
    ("host.members.list", "host member rows"),
    ("note.get", "note rows"),
    ("note.getVersion", "note version rows"),
    ("note.lineAttribution.load", "stored line attribution"),
    ("note.listTasks", "the note's checklist rows"),
    ("note.listVersions", "note version rows"),
    ("prMonitor.list", "PR monitor rows"),
    ("system.capabilities", "feature flags fixed at start"),
    ("task.get", "task note rows"),
    ("task.getMyTask", "task note and agent link rows"),
    ("task.list", "task note rows"),
    ("task.listAgentLinks", "task-agent link rows"),
    (
        "workspace.findByPullRequest",
        "workspace and pull request rows",
    ),
    ("workspace.getContext", "the workspace's context rows"),
    ("workspace.getUiContext", "the workspace's UI context row"),
    ("workspace.invite.list", "workspace invite rows"),
];

/// Read-only router methods a replica serves outside its scope because the
/// state they read is per process by decision (user decision, 2026-12-03):
/// presence is this process's connections only, like its events.
pub const REPLICA_PROCESS_READS: &[(&str, &str)] = &[(
    "presence.snapshot",
    "this process's presence table: a replica's clients see that replica's presence",
)];

/// Every method outside the router a replica serves (fast paths and
/// subscription channels), with its decision and why. Every other fast path
/// is refused: `host.*` (runs processes on this host, or needs the owner's
/// listener), `browser.*`, `agent.workers.subscribe`, `backends.report` and
/// `app.session.attach` (connection-affine to the agent runtime or app
/// sessions, which live in the owner), `server.*`, `pairing.*`,
/// `system.gitCredential`, `system.requestUpdate` (credentials, the token,
/// listener and tunnel state), `invite.*` (the `/invite` challenge flow
/// lives in one process), `workspace.invite.create` and `host.invite.create`
/// (the link names the owner's listener).
///
/// `chat.subscribe` is refused (it is not on this list). Its history
/// recipient (`BroadcastEvent::HistoryChanged`) is a
/// process-local bus lane: serving it here first needs that lane carried
/// across processes, with this process re-checking authority itself (see
/// the event fabric's "Local-only lanes"). `events.subscribe` is served,
/// but builds no monitor recipient on a Postgres tenant (no native
/// repository wire), so the process-local `BroadcastEvent::Monitor` lane
/// misses no client here.
pub const REPLICA_OUTSIDE_ROUTER: &[(&str, ReplicaDecision, &str)] = &[
    (
        "chat.unsubscribe",
        ReplicaDecision::LocalUnscoped,
        "drops this connection's subscription",
    ),
    (
        "client.hello",
        ReplicaDecision::Local,
        "every connection needs it; the client row is a request write, the reverse registry \
         entry is this process's (no agent runs here to call back)",
    ),
    (
        "comment.subscribe",
        ReplicaDecision::LocalUnscoped,
        "this process's event bus; the snapshot is `comment.list`, a replica read",
    ),
    (
        "comment.unsubscribe",
        ReplicaDecision::LocalUnscoped,
        "drops this connection's subscription",
    ),
    (
        "drafts.clear",
        ReplicaDecision::Local,
        "a request-safe store write (`request_role::REQUEST_SAFE_FAST_PATHS`)",
    ),
    ("drafts.get", ReplicaDecision::Local, "a store read"),
    (
        "drafts.set",
        ReplicaDecision::Local,
        "a request-safe store write (`request_role::REQUEST_SAFE_FAST_PATHS`)",
    ),
    (
        "events.fence",
        ReplicaDecision::LocalUnscoped,
        "this connection's own recovery fence (stream bookkeeping)",
    ),
    (
        "events.subscribe",
        ReplicaDecision::LocalUnscoped,
        "this process's event bus (events are request-reply only: a replica's clients see \
         its own events; durable rows stay in `event.query`)",
    ),
    (
        "events.unsubscribe",
        ReplicaDecision::LocalUnscoped,
        "drops this connection's subscription",
    ),
    (
        "note.presence.subscribe",
        ReplicaDecision::LocalUnscoped,
        "presence is per process by decision",
    ),
    (
        "note.presence.unsubscribe",
        ReplicaDecision::LocalUnscoped,
        "drops this connection's subscription",
    ),
    (
        "note.presence.update",
        ReplicaDecision::LocalUnscoped,
        "presence is per process by decision",
    ),
    (
        "note.subscribe",
        ReplicaDecision::LocalUnscoped,
        "this process's event bus; the snapshot is `note.list` (request-safe)",
    ),
    (
        "note.unsubscribe",
        ReplicaDecision::LocalUnscoped,
        "drops this connection's subscription",
    ),
    (
        "presence.focus.subscribe",
        ReplicaDecision::LocalUnscoped,
        "presence is per process by decision",
    ),
    (
        "presence.focus.unsubscribe",
        ReplicaDecision::LocalUnscoped,
        "drops this connection's subscription",
    ),
    (
        "presence.update",
        ReplicaDecision::LocalUnscoped,
        "presence is per process by decision",
    ),
    (
        "system.shutdown",
        ReplicaDecision::Local,
        "local socket only; stops this process",
    ),
    (
        "system.startupStatus",
        ReplicaDecision::Local,
        "describes this process",
    ),
    (
        "system.status",
        ReplicaDecision::Local,
        "describes this process",
    ),
    (
        "task.subscribe",
        ReplicaDecision::LocalUnscoped,
        "this process's event bus; the snapshot is `note.list` (request-safe)",
    ),
    (
        "task.unsubscribe",
        ReplicaDecision::LocalUnscoped,
        "drops this connection's subscription",
    ),
    (
        "workspace.unsubscribe",
        ReplicaDecision::LocalUnscoped,
        "drops this connection's subscription",
    ),
];

/// The channel forms of the two methods that are also router methods
/// (`agent.subscribe` without `eventTypes`, `agent.unsubscribe` without
/// `workspaceId`): the agent channel's snapshot is the owner's live agent
/// list, so it is refused; dropping a subscription is local.
const AGENT_CHANNEL: &[(&str, ReplicaDecision)] = &[
    ("agent.subscribe", ReplicaDecision::Refuse),
    ("agent.unsubscribe", ReplicaDecision::LocalUnscoped),
];

fn listed(list: &[(&str, &str)], method: &str) -> bool {
    list.iter().any(|(m, _)| *m == method)
}

/// A router method's decision for a call with `params`; `None` when the
/// router does not serve `method`.
fn router_decision(method: &str, params: &Map<String, Value>) -> Option<ReplicaDecision> {
    Some(match request_role::label(method)? {
        RequestLabel::RequestSafe
            if !listed(REPLICA_REFUSED_REQUEST_SAFE, method)
                && request_role::request_safe_call(method, params) =>
        {
            ReplicaDecision::Local
        }
        RequestLabel::ReadOnly if listed(REPLICA_READS, method) => ReplicaDecision::Local,
        RequestLabel::ReadOnly if listed(REPLICA_PROCESS_READS, method) => {
            ReplicaDecision::LocalUnscoped
        }
        _ => ReplicaDecision::Refuse,
    })
}

/// The decision of a call of `method` (canonicalised) with `params` when
/// forwarding is disabled (`INTENTD_SERVER_FORWARDING=0`, the default).
/// `channel` says the connection classified the frame as a subscription
/// channel (`subscriptions::classify`), which only matters for the two
/// names that are also router methods. Unknown names are refused.
#[must_use]
pub fn call_decision(method: &str, params: &Map<String, Value>, channel: bool) -> ReplicaDecision {
    call_decision_with_forwarding(method, params, channel, false)
}

/// The decision of a call of `method` (canonicalised) with `params`, accounting
/// for whether `INTENTD_SERVER_FORWARDING` is enabled.
///
/// When `forwarding` is `true`, every refused unary method and the 5 channels
/// return [`ReplicaDecision::Forward`]; the 3 streams remain
/// [`ReplicaDecision::Refuse`] until P3b.
#[must_use]
pub fn call_decision_with_forwarding(
    method: &str,
    params: &Map<String, Value>,
    channel: bool,
    forwarding: bool,
) -> ReplicaDecision {
    let method = crate::catalog::canonical_method(method);
    if channel {
        if let Some((_, decision)) = AGENT_CHANNEL.iter().find(|(m, _)| *m == method) {
            if forwarding && *decision == ReplicaDecision::Refuse {
                return ReplicaDecision::Forward;
            }
            return *decision;
        }
    }
    let base = if let Some(decision) = router_decision(method, params) {
        decision
    } else {
        REPLICA_OUTSIDE_ROUTER
            .iter()
            .find(|(m, _, _)| *m == method)
            .map_or(ReplicaDecision::Refuse, |(_, decision, _)| *decision)
    };
    if forwarding && base == ReplicaDecision::Refuse && !REPLICA_NON_UNARY_REFUSED.contains(&method)
    {
        ReplicaDecision::Forward
    } else {
        base
    }
}

/// The decision for `method` with forwarding disabled.
#[must_use]
pub fn method_decision(method: &str) -> ReplicaDecision {
    call_decision(method, &Map::new(), false)
}

/// The decision for `method` as the golden records it when forwarding is on:
/// `local`, `local-unscoped`, `forward` (for unary methods forwarded when
/// `INTENTD_SERVER_FORWARDING=1`, refused when off), or `refuse` (non-unary
/// channels/streams).
#[must_use]
pub fn method_decision_with_forwarding(method: &str, forwarding: bool) -> ReplicaDecision {
    call_decision_with_forwarding(method, &Map::new(), false, forwarding)
}

/// The refusal of `method` on a replica whose lease watcher last read
/// `lease_holder`: `-32003`, the message, and `data`.
#[must_use]
pub fn refusal(method: &str, lease_holder: Option<&str>) -> (i32, String, Value) {
    let method = crate::catalog::canonical_method(method);
    let instance = lease_holder.map_or_else(String::new, |holder| format!(", instance {holder}"));
    (
        crate::catalog::FORBIDDEN_ERROR_CODE,
        format!(
            "{method} runs only on the tenant's lease holder{instance}; this process is a \
             replica and ran nothing"
        ),
        json!({
            "code": "owner-required",
            "method": method,
            "leaseHolder": lease_holder,
            "retryable": true,
        }),
    )
}

/// How often a replica re-checks the credential of a WSS connection that
/// sends no frames ([`credential_valid`]), so a revoked or removed
/// principal's streams stop within this long.
pub(crate) const CREDENTIAL_RECHECK: std::time::Duration = std::time::Duration::from_secs(2);

/// Whether a replica may keep serving a connection admitted with
/// `credential` as `caller`. The owner closes such connections through its
/// in-process revocation feed and its token-rotation watch, which a replica
/// does not receive, so a replica checks before each frame and, on WSS, on a
/// timer ([`CREDENTIAL_RECHECK`]):
/// - a per-principal credential must still be active, and the principal
///   must still have the host role it was admitted with (a host-member
///   removal does not revoke the credential, but the owner closes the
///   removed member's connections);
/// - the legacy token must still be the tenant's token (a rotation on the
///   owner; seen once this process's token cache expires).
///
/// Local sockets carry no wire credential. A failed read counts as invalid:
/// the connection closes and the client reconnects through admission.
pub(crate) async fn credential_valid(
    api: &dyn intent_core::WorkspaceApi,
    credential: Option<&intent_core::caller::WireCredential>,
    caller: Option<&intent_core::Caller>,
) -> bool {
    use intent_core::caller::WireCredential;
    let Some(credential) = credential else {
        return true;
    };
    let (principal, valid) = match credential {
        WireCredential::Legacy {
            principal_id,
            authority,
        } => (principal_id, authority.authorize().await.map(|_lease| true)),
        WireCredential::Cloud {
            principal_id,
            session,
        } => {
            let Some(intent_core::Caller::Wire { host_role, .. }) = caller else {
                return false;
            };
            (
                principal_id,
                api.cloud_credential_current(principal_id.clone(), session.clone(), *host_role)
                    .await,
            )
        }
        WireCredential::Principal {
            principal_id,
            token_hash,
        } => {
            let Some(intent_core::Caller::Wire { host_role, .. }) = caller else {
                return false;
            };
            (
                principal_id,
                api.replica_credential_current(
                    principal_id.clone(),
                    token_hash.clone(),
                    *host_role,
                )
                .await,
            )
        }
    };
    match valid {
        Ok(true) => true,
        Ok(false) => {
            tracing::info!(
                principal = %principal,
                "replica: the connection's credential was revoked or its host role changed; closing it"
            );
            false
        }
        Err(error) => {
            tracing::warn!(
                principal = %principal,
                %error,
                "replica: the connection's credential could not be checked; closing it"
            );
            false
        }
    }
}

/// Re-check a connection's credential every [`CREDENTIAL_RECHECK`] in a
/// task of its own ([`credential_valid`]), so the connection loop's traffic
/// can never cancel a check half-way (a busy listener would otherwise never
/// be closed). The receiver resolves once the credential is invalid; the
/// task ends when the returned guard drops.
pub(crate) fn watch_credential(
    api: std::sync::Arc<dyn intent_core::WorkspaceApi>,
    credential: Option<intent_core::caller::WireCredential>,
    caller: Option<intent_core::Caller>,
) -> (tokio::sync::oneshot::Receiver<()>, AbortOnDrop) {
    let (lost, receiver) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let mut interval = tokio::time::interval_at(
            tokio::time::Instant::now() + CREDENTIAL_RECHECK,
            CREDENTIAL_RECHECK,
        );
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            if !credential_valid(api.as_ref(), credential.as_ref(), caller.as_ref()).await {
                let _ = lost.send(());
                return;
            }
        }
    });
    (receiver, AbortOnDrop(task.abort_handle()))
}

/// Aborts a task when dropped.
pub(crate) struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// [`credential_valid`] for the frame being processed (its task-local
/// credential and caller).
pub(crate) async fn credential_current(api: &dyn intent_core::WorkspaceApi) -> bool {
    let credential = intent_core::caller::current_wire_credential();
    let caller = crate::context::current_caller();
    credential_valid(api, credential.as_ref(), caller.as_ref()).await
}

/// The decision for `method` in `const` contexts (matching [`method_decision`]:
/// empty params, non-channel, forwarding disabled).
#[must_use]
pub(crate) const fn const_method_decision(method: &str) -> ReplicaDecision {
    if let Some(label) = request_role::const_label(method) {
        return match label {
            RequestLabel::RequestSafe
                if crate::policy_assert::find_sorted_pair(REPLICA_REFUSED_REQUEST_SAFE, method)
                    .is_none() =>
            {
                ReplicaDecision::Local
            }
            RequestLabel::ReadOnly
                if crate::policy_assert::find_sorted_pair(REPLICA_READS, method).is_some() =>
            {
                ReplicaDecision::Local
            }
            RequestLabel::ReadOnly
                if crate::policy_assert::find_sorted_pair(REPLICA_PROCESS_READS, method)
                    .is_some() =>
            {
                ReplicaDecision::LocalUnscoped
            }
            _ => ReplicaDecision::Refuse,
        };
    }
    match crate::policy_assert::find_sorted_triple(REPLICA_OUTSIDE_ROUTER, method) {
        Some(idx) => REPLICA_OUTSIDE_ROUTER[idx].1,
        None => ReplicaDecision::Refuse,
    }
}

const fn pairs_have_request_label(list: &[(&str, &str)], expected: RequestLabel) -> bool {
    let mut i = 0;
    while i < list.len() {
        let matched = matches!(
            (request_role::const_label(list[i].0), expected),
            (Some(RequestLabel::RequestSafe), RequestLabel::RequestSafe)
                | (Some(RequestLabel::OwnerOnly), RequestLabel::OwnerOnly)
                | (Some(RequestLabel::ReadOnly), RequestLabel::ReadOnly)
        );
        if !matched {
            return false;
        }
        i += 1;
    }
    true
}

const fn outside_router_entries_valid() -> bool {
    let mut i = 0;
    while i < REPLICA_OUTSIDE_ROUTER.len() {
        let (method, decision, _) = REPLICA_OUTSIDE_ROUTER[i];
        if !crate::catalog::is_client_callable(method)
            || request_role::const_label(method).is_some()
            || matches!(decision, ReplicaDecision::Refuse)
        {
            return false;
        }
        i += 1;
    }
    true
}

const fn non_unary_refused_valid() -> bool {
    let mut i = 0;
    while i < REPLICA_NON_UNARY_REFUSED.len() {
        if !crate::catalog::is_client_callable(REPLICA_NON_UNARY_REFUSED[i]) {
            return false;
        }
        i += 1;
    }
    true
}

const _: () = {
    use crate::policy_assert::{
        all_notes_non_blank, all_triple_notes_non_blank, is_strictly_sorted,
        is_strictly_sorted_pairs, is_strictly_sorted_triples, pairs_disjoint_sorted,
    };

    assert!(
        is_strictly_sorted_pairs(REPLICA_REFUSED_REQUEST_SAFE)
            && all_notes_non_blank(REPLICA_REFUSED_REQUEST_SAFE),
        "replica_gate.rs: REPLICA_REFUSED_REQUEST_SAFE must be strictly sorted with non-blank reasons"
    );
    assert!(
        pairs_have_request_label(REPLICA_REFUSED_REQUEST_SAFE, RequestLabel::RequestSafe),
        "replica_gate.rs: every REPLICA_REFUSED_REQUEST_SAFE entry must be labelled RequestSafe"
    );
    assert!(
        is_strictly_sorted_pairs(REPLICA_READS) && all_notes_non_blank(REPLICA_READS),
        "replica_gate.rs: REPLICA_READS must be strictly sorted with non-blank reasons"
    );
    assert!(
        pairs_have_request_label(REPLICA_READS, RequestLabel::ReadOnly),
        "replica_gate.rs: every REPLICA_READS entry must be labelled ReadOnly"
    );
    assert!(
        is_strictly_sorted_pairs(REPLICA_PROCESS_READS)
            && all_notes_non_blank(REPLICA_PROCESS_READS),
        "replica_gate.rs: REPLICA_PROCESS_READS must be strictly sorted with non-blank reasons"
    );
    assert!(
        pairs_have_request_label(REPLICA_PROCESS_READS, RequestLabel::ReadOnly),
        "replica_gate.rs: every REPLICA_PROCESS_READS entry must be labelled ReadOnly"
    );
    assert!(
        pairs_disjoint_sorted(REPLICA_READS, REPLICA_PROCESS_READS),
        "replica_gate.rs: REPLICA_READS and REPLICA_PROCESS_READS must not overlap"
    );
    assert!(
        is_strictly_sorted_triples(REPLICA_OUTSIDE_ROUTER)
            && all_triple_notes_non_blank(REPLICA_OUTSIDE_ROUTER),
        "replica_gate.rs: REPLICA_OUTSIDE_ROUTER must be strictly sorted with non-blank reasons"
    );
    assert!(
        outside_router_entries_valid(),
        "replica_gate.rs: REPLICA_OUTSIDE_ROUTER must only list non-router client-callable served methods"
    );
    assert!(
        is_strictly_sorted(REPLICA_NON_UNARY_REFUSED) && non_unary_refused_valid(),
        "replica_gate.rs: REPLICA_NON_UNARY_REFUSED must be strictly sorted client-callable methods"
    );
};

#[cfg(test)]
mod tests;
