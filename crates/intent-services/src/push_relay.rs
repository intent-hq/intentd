//! Push relay publisher (the relay lives in `intent-hq/intent-push`).
//!
//! intentd signs facts about each workspace with its own Ed25519 key and
//! sends them to the relay, which keeps the iOS Live Activity current and
//! sends alerts while the app is closed. `push.createLink` mints the
//! one-time token the phone uses to link itself to this daemon.

mod client;
mod proof;
mod state;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use intent_core::events::{
    AGENT_ATTENTION_REQUESTED, AGENT_DELETED, AGENT_IDLE, AGENT_RENAMED, AGENT_STARTED,
    AGENT_STATUS_CHANGED, AGENT_UPDATED, PRESENCE_CHANGED, SETTINGS_CHANGED,
    WORKSPACE_ACTIVITY_CHANGED, WORKSPACE_ATTENTION_CHANGED, WORKSPACE_CREATED, WORKSPACE_DELETED,
    WORKSPACE_DISPLAY_STATUS_CHANGED, WORKSPACE_UPDATED,
};
use intent_core::{
    AgentId, Caller, Error, HostRole, PrincipalId, Result, WorkspaceActivity, WorkspaceApi as _,
    WorkspaceId, WorkspaceListFilter,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::presence::Desk;
use crate::{EventBus, Services, SubscriptionFilter};
use client::{LinkCounts, RelayClient, RelayError};
use proof::DaemonKey;
use state::{
    AttentionTrigger, DesktopActivity, IdleAgent, Notice, NoticeKind, Pending, PendingEvents,
    RecentAttention, Settled, WorkspaceState,
};

const KEY_ACCOUNT: &str = "push.relay.daemonKey";
const STATE_ACCOUNT: &str = "push.relay.state";
/// The relay keeps at most this many workspace rows per daemon.
const MAX_WORKSPACES: usize = 500;
const IDLE_RECHECK: Duration = Duration::from_secs(30);
const MAX_BACKOFF: Duration = Duration::from_secs(300);

/// The per-tenant lease scope that keeps at most one push publisher running.
pub use crate::work_leases::PUSH_PUBLISHER_LEASE_SCOPE;
/// The lease key for [`PUSH_PUBLISHER_LEASE_SCOPE`] (one per tenant).
pub const PUSH_PUBLISHER_LEASE_KEY: &str = "";
/// TTL of the `push-publisher` lease (`LeaseKeeper` renews at half TTL).
pub const PUSH_PUBLISHER_LEASE_TTL: Duration = crate::work_leases::WORK_LEASE_TTL;
/// How often a standby push publisher retries acquiring the lease.
pub const PUSH_PUBLISHER_LEASE_RETRY: Duration = Duration::from_secs(30);

const EVENT_TYPES: &[&str] = &[
    WORKSPACE_CREATED,
    WORKSPACE_UPDATED,
    WORKSPACE_DELETED,
    WORKSPACE_ACTIVITY_CHANGED,
    WORKSPACE_ATTENTION_CHANGED,
    WORKSPACE_DISPLAY_STATUS_CHANGED,
    AGENT_ATTENTION_REQUESTED,
    AGENT_IDLE,
    AGENT_STARTED,
    AGENT_STATUS_CHANGED,
    AGENT_RENAMED,
    AGENT_DELETED,
    AGENT_UPDATED,
    SETTINGS_CHANGED,
    PRESENCE_CHANGED,
];

/// Link bookkeeping kept in the secret store next to the key.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Persisted {
    /// The relay origin `POST /v1/daemons` last succeeded against.
    registered_relay: Option<String>,
    /// Subjects with a link minted at the relay.
    links: BTreeSet<String>,
    /// The principal behind each linked subject, so links can be checked
    /// against host membership when a revocation event was missed.
    principals: BTreeMap<String, String>,
    /// Subjects whose relay revocation has not succeeded yet.
    pending_revocations: BTreeSet<String>,
}

/// Runtime state shared by every `Services` clone.
#[derive(Default)]
pub(crate) struct PushRelay {
    key: tokio::sync::Mutex<Option<Arc<DaemonKey>>>,
    persisted: tokio::sync::Mutex<Option<Persisted>>,
    wake: tokio::sync::Notify,
    /// The relay reported no linked phone and no unused link token. Cleared
    /// by `push.createLink`, the only way a phone can link to this daemon.
    dormant: AtomicBool,
    /// The publisher is online and sending updates.
    publishing: AtomicBool,
    /// In-memory hint that `Persisted::pending_revocations` has at least one
    /// unconfirmed unlink to retry even while `push.relayEnabled` is off.
    /// Synchronized from persisted state once at disabled startup (and under
    /// the `persisted` mutex on revocation updates/flushes) so idle tenants
    /// perform zero steady-state secret/DB reads once checked.
    pending_revocations: AtomicBool,
    /// The relay's answer to the last publish.
    last_counts: std::sync::Mutex<Option<LinkCounts>>,
    #[cfg(any(test, feature = "test-hooks"))]
    url: std::sync::Mutex<Option<String>>,
    #[cfg(any(test, feature = "test-hooks"))]
    lease_ttl: std::sync::Mutex<Option<Duration>>,
    #[cfg(any(test, feature = "test-hooks"))]
    lease_retry: std::sync::Mutex<Option<Duration>>,
    #[cfg(any(test, feature = "test-hooks"))]
    lease_loss: std::sync::Mutex<Option<Arc<intent_store::LeaseLoss>>>,
}

/// `subject` for a principal: the relay stores it so the daemon can revoke
/// every device a person linked, without learning device ids.
fn subject_for(principal: &PrincipalId) -> String {
    proof::sha256_b64(format!("intent-push-subject:{principal}").as_bytes())
}

fn relay_failure(e: &RelayError) -> Error {
    Error::Internal(format!("push relay request failed: {e}"))
}

fn next_backoff(current: Duration) -> Duration {
    (current * 2).clamp(Duration::from_secs(1), MAX_BACKOFF)
}

impl Services {
    #[cfg_attr(not(any(test, feature = "test-hooks")), expect(clippy::unused_self))]
    fn push_relay_url(&self) -> String {
        #[cfg(any(test, feature = "test-hooks"))]
        {
            let url = self.push_relay.url.lock().unwrap().clone();
            if let Some(url) = url {
                return url;
            }
        }
        client::relay_url()
    }

    #[cfg_attr(not(any(test, feature = "test-hooks")), expect(clippy::unused_self))]
    fn push_publisher_lease_ttl(&self) -> Duration {
        #[cfg(any(test, feature = "test-hooks"))]
        {
            let ttl = *self.push_relay.lease_ttl.lock().unwrap();
            if let Some(ttl) = ttl {
                return ttl;
            }
        }
        PUSH_PUBLISHER_LEASE_TTL
    }

    #[cfg_attr(not(any(test, feature = "test-hooks")), expect(clippy::unused_self))]
    fn push_publisher_lease_retry(&self) -> Duration {
        #[cfg(any(test, feature = "test-hooks"))]
        {
            let retry = *self.push_relay.lease_retry.lock().unwrap();
            if let Some(retry) = retry {
                return retry;
            }
        }
        PUSH_PUBLISHER_LEASE_RETRY
    }

    /// Test seam: route push relay requests to a local fake relay.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn set_push_relay_url_for_test(&self, url: impl Into<String>) {
        *self.push_relay.url.lock().unwrap() = Some(url.into());
    }

    /// Test seam: override the `push-publisher` lease TTL and standby retry
    /// interval so tests do not wait 30 s.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn set_push_publisher_lease_timing_for_test(&self, ttl: Duration, retry: Duration) {
        *self.push_relay.lease_ttl.lock().unwrap() = Some(ttl);
        *self.push_relay.lease_retry.lock().unwrap() = Some(retry);
    }

    /// Test seam: the [`intent_store::LeaseLoss`] for the currently held
    /// `push-publisher` lease, if this process holds it.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    #[must_use]
    pub fn push_publisher_lease_loss_for_test(&self) -> Option<Arc<intent_store::LeaseLoss>> {
        self.push_relay.lease_loss.lock().unwrap().clone()
    }

    /// Test seam: whether this process's push publisher is currently online
    /// and publishing.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    #[must_use]
    pub fn is_push_publishing_for_test(&self) -> bool {
        self.push_relay.publishing.load(Ordering::Relaxed)
    }

    fn push_relay_enabled(&self) -> bool {
        self.effective_settings().push.relay_enabled
    }

    async fn push_key(&self) -> Result<Arc<DaemonKey>> {
        let mut slot = self.push_relay.key.lock().await;
        if let Some(key) = slot.as_ref() {
            return Ok(key.clone());
        }
        let stored = self.secrets.load_fresh(KEY_ACCOUNT).await?;
        let stored = stored.as_deref().and_then(|s| {
            use base64::Engine as _;
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(s)
                .ok()
        });
        let seed = if let Some(seed) = stored {
            seed
        } else {
            let seed = DaemonKey::generate_seed();
            self.secrets.store(KEY_ACCOUNT, &proof::b64(&seed)).await?;
            seed.to_vec()
        };
        let key = DaemonKey::from_seed(&seed)
            .ok_or_else(|| Error::Internal("the push relay key is invalid".into()))?;
        let key = Arc::new(key);
        *slot = Some(key.clone());
        Ok(key)
    }

    /// Read-modify-write of the link bookkeeping; persists only on change.
    async fn push_persisted<R>(&self, f: impl FnOnce(&mut Persisted) -> R) -> Result<R> {
        let mut slot = self.push_relay.persisted.lock().await;
        if slot.is_none() {
            let raw = self.secrets.load_fresh(STATE_ACCOUNT).await?;
            *slot = Some(
                raw.and_then(|s| serde_json::from_str(&s).ok())
                    .unwrap_or_default(),
            );
        }
        let current = slot.get_or_insert_with(Persisted::default);
        let mut next = current.clone();
        let out = f(&mut next);
        if next != *current {
            let text = serde_json::to_string(&next)
                .map_err(|e| Error::Internal(format!("push relay state: {e}")))?;
            self.secrets.store(STATE_ACCOUNT, &text).await?;
            *current = next;
        }
        Ok(out)
    }

    /// Whether a linked person is at a computer with Intent open.
    async fn push_desk(&self) -> Desk {
        let principals = self
            .push_persisted(|p| {
                p.principals
                    .iter()
                    .filter(|(subject, _)| p.links.contains(*subject))
                    .map(|(_, id)| PrincipalId::from(id.as_str()))
                    .collect::<HashSet<_>>()
            })
            .await
            .unwrap_or_default();
        self.presence_desk(&principals)
    }

    async fn push_ensure_registered(
        &self,
        client: &RelayClient,
        key: &DaemonKey,
        force: bool,
    ) -> std::result::Result<(), RelayError> {
        let base = client.base.clone();
        let local = |e: Error| RelayError::Network(e.to_string());
        if !force
            && self
                .push_persisted(|p| p.registered_relay.as_deref() == Some(base.as_str()))
                .await
                .map_err(local)?
        {
            return Ok(());
        }
        client.register(key).await?;
        self.push_persisted(|p| p.registered_relay = Some(base))
            .await
            .map_err(local)
    }

    /// Run `op` against a registered daemon. When the relay no longer knows
    /// this daemon (`unknown_signer`), register again and retry once.
    async fn push_call<T, F, Fut>(
        &self,
        client: &RelayClient,
        key: &DaemonKey,
        op: F,
    ) -> std::result::Result<T, RelayError>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = std::result::Result<T, RelayError>>,
    {
        self.push_ensure_registered(client, key, false).await?;
        match op().await {
            Err(e) if e.is_unknown_signer() => {
                self.push_ensure_registered(client, key, true).await?;
                op().await
            }
            other => other,
        }
    }

    /// The caller's principal and link subject. Owner and host members only:
    /// a link shows every ordinary workspace on this machine, which is what
    /// members can already see; guests see only the workspaces they were
    /// invited to.
    async fn push_caller(&self, what: &str) -> Result<(PrincipalId, String)> {
        match intent_core::current_caller() {
            Some(Caller::Wire { principal_id, .. }) => {
                self.require_host_execution(what).await?;
                let subject = subject_for(&principal_id);
                Ok((principal_id, subject))
            }
            _ => Err(Error::Forbidden(format!(
                "{what} is for people, not agents"
            ))),
        }
    }

    /// `push.createLink` → `{linkToken, expiresAt, daemonId, relayUrl}`.
    pub(crate) async fn push_create_link_op(&self) -> Result<Value> {
        let (principal_id, subject) = self.push_caller("push.createLink").await?;
        if !self.push_relay_enabled() {
            return Err(Error::InvalidParams(
                "the push relay is off (setting push.relayEnabled)".into(),
            ));
        }
        let key = self.push_key().await?;
        let client = RelayClient::new(self.push_relay_url());
        let (link_token, expires_at) = self
            .push_call(&client, &key, || client.create_link(&key, &subject))
            .await
            .map_err(|e| relay_failure(&e))?;
        self.push_persisted(|p| {
            p.pending_revocations.remove(&subject);
            p.principals
                .insert(subject.clone(), principal_id.as_str().to_string());
            p.links.insert(subject)
        })
        .await?;
        self.push_relay.dormant.store(false, Ordering::Relaxed);
        self.push_relay.wake.notify_one();
        Ok(json!({
            "linkToken": link_token,
            "expiresAt": expires_at,
            "daemonId": key.daemon_id(),
            "relayUrl": client.base,
        }))
    }

    /// `push.revokeLink` → `{revoked}`; `false` means the relay was not
    /// reached and the daemon keeps retrying.
    pub(crate) async fn push_revoke_link_op(&self) -> Result<Value> {
        let (_, subject) = self.push_caller("push.revokeLink").await?;
        let revoked = self.push_queue_revocation(subject).await?;
        if !revoked {
            self.push_relay.wake.notify_one();
        }
        Ok(json!({ "revoked": revoked }))
    }

    /// `push.status` → `{enabled, relayUrl, daemonId, linked, linkedDevices, publishing}`.
    pub(crate) async fn push_status_op(&self) -> Result<Value> {
        let (_, subject) = self.push_caller("push.status").await?;
        let enabled = self.push_relay_enabled();
        let linked = self.push_persisted(|p| p.links.contains(&subject)).await?;
        let daemon_id = if enabled || linked {
            Some(self.push_key().await?.daemon_id())
        } else {
            None
        };
        let linked_devices = self
            .push_relay
            .last_counts
            .lock()
            .unwrap()
            .map(|c| c.linked_devices);
        Ok(json!({
            "enabled": enabled,
            "relayUrl": self.push_relay_url(),
            "daemonId": daemon_id,
            "linked": linked,
            "linkedDevices": linked_devices,
            "publishing": enabled && self.push_relay.publishing.load(Ordering::Relaxed),
        }))
    }

    /// Synchronize the in-memory `pending_revocations` hint from persisted
    /// state under the `persisted` lock so concurrent `push_queue_revocation`
    /// updates cannot be clobbered. Performs zero secret-store I/O once
    /// `persisted` is cached.
    async fn push_sync_pending_revocations(&self) -> Result<bool> {
        self.push_persisted(|p| {
            let has_pending = !p.pending_revocations.is_empty();
            self.push_relay
                .pending_revocations
                .store(has_pending, Ordering::Release);
            has_pending
        })
        .await
    }

    /// Queue `subject` for revocation and try once now. Returns whether the
    /// relay confirmed it.
    async fn push_queue_revocation(&self, subject: String) -> Result<bool> {
        let registered = self
            .push_persisted(|p| {
                p.principals.remove(&subject);
                let known = p.links.remove(&subject) || p.pending_revocations.contains(&subject);
                if known && p.registered_relay.is_some() {
                    p.pending_revocations.insert(subject);
                    self.push_relay
                        .pending_revocations
                        .store(true, Ordering::Release);
                }
                p.registered_relay.is_some()
            })
            .await?;
        if !registered {
            return Ok(true);
        }
        let flushed = self.push_flush_revocations().await;
        if !flushed {
            self.push_relay
                .pending_revocations
                .store(true, Ordering::Release);
        }
        Ok(flushed)
    }

    /// Queue revocation for every link whose principal lost host access.
    /// Covers revocation events the publisher missed (lag, restarts).
    async fn push_reconcile_links(&self) {
        let Ok(linked) = self
            .push_persisted(|p| {
                p.principals
                    .iter()
                    .filter(|(subject, _)| p.links.contains(*subject))
                    .map(|(s, id)| (s.clone(), id.clone()))
                    .collect::<Vec<_>>()
            })
            .await
        else {
            return;
        };
        for (subject, principal_id) in linked {
            let role = self
                .store
                .get_host_role(&PrincipalId::from(principal_id.as_str()))
                .await;
            if matches!(role, Ok(HostRole::Guest)) {
                let _ = self.push_queue_revocation(subject).await;
            }
        }
    }

    /// Retry every pending revocation; `true` when none remain.
    async fn push_flush_revocations(&self) -> bool {
        let Ok((pending, registered)) = self
            .push_persisted(|p| {
                let pending = p.pending_revocations.clone();
                if pending.is_empty() {
                    self.push_relay
                        .pending_revocations
                        .store(false, Ordering::Release);
                }
                (pending, p.registered_relay.clone())
            })
            .await
        else {
            return false;
        };
        if pending.is_empty() {
            return true;
        }
        let Some(base) = registered else {
            return self
                .push_persisted(|p| p.pending_revocations.clear())
                .await
                .is_ok()
                && self
                    .push_sync_pending_revocations()
                    .await
                    .is_ok_and(|has_pending| !has_pending);
        };
        let Ok(key) = self.push_key().await else {
            self.push_relay
                .pending_revocations
                .store(true, Ordering::Release);
            return false;
        };
        let client = RelayClient::new(base);
        let mut all = true;
        for subject in pending {
            match self
                .push_call(&client, &key, || client.revoke_link(&key, &subject))
                .await
            {
                Ok(()) => {
                    if self
                        .push_persisted(|p| p.pending_revocations.remove(&subject))
                        .await
                        .is_err()
                    {
                        all = false;
                    }
                }
                Err(e) => {
                    all = false;
                    tracing::debug!(error = %e, "push relay link revocation will retry");
                }
            }
        }
        if all {
            if let Ok(has_pending) = self.push_sync_pending_revocations().await {
                !has_pending
            } else {
                self.push_relay
                    .pending_revocations
                    .store(true, Ordering::Release);
                false
            }
        } else {
            self.push_relay
                .pending_revocations
                .store(true, Ordering::Release);
            false
        }
    }

    /// Spawn the publisher. It stays idle without acquiring the per-tenant
    /// `push-publisher` lease while `push.relayEnabled` is off, acquires the
    /// lease when enabled, releases it on disable or clean shutdown, and
    /// publishes only while holding the lease and a link exists. Refused on a
    /// replica ([`Self::refuse_owner_start`]).
    #[must_use]
    pub fn spawn_push_publisher(&self) -> tokio::task::JoinHandle<()> {
        if self.refuse_owner_start("spawn_push_publisher") {
            return intent_core::spawn_daemon(async {});
        }
        let Some(bus) = self.event_bus.clone() else {
            return intent_core::spawn_daemon(async {});
        };
        let services = self.clone();
        intent_core::spawn_daemon(async move { services.push_publisher_loop(&bus).await })
    }

    /// Wait until `push.relayEnabled` is true without holding a lease.
    /// Returns `false` if settings shutdown closed the loop first.
    ///
    /// Performs one persisted-state check on entry (retrying with exponential
    /// backoff if the secret-store read fails transiently) so failed
    /// revocations persisted before a restart are restored and flushed without
    /// acquiring the `push-publisher` lease. Once checked with nothing
    /// pending, an idle tenant runs zero timers and zero DB/secret reads.
    async fn wait_for_push_relay_enabled(
        &self,
        settings_rx: &mut Option<tokio::sync::watch::Receiver<crate::SettingsChanged>>,
    ) -> bool {
        let mut persisted_checked = false;
        let mut retry: Option<(Instant, Duration)> = None;
        loop {
            if let Some(rx) = settings_rx.as_mut() {
                let _ = rx.borrow_and_update();
            }
            if self.settings_tasks.is_closed() {
                return false;
            }
            if self.push_relay_enabled() {
                return true;
            }
            if !persisted_checked && retry.is_none() {
                let checked = tokio::select! {
                    biased;
                    () = self.settings_tasks.closed() => return false,
                    res = self.push_sync_pending_revocations() => res,
                };
                match checked {
                    Ok(_) => persisted_checked = true,
                    Err(e) => {
                        tracing::debug!(
                            error = %e,
                            "push relay persisted state read failed while disabled; will retry"
                        );
                        retry = Some((
                            Instant::now() + Duration::from_secs(1),
                            Duration::from_secs(1),
                        ));
                    }
                }
                if self.settings_tasks.is_closed() {
                    return false;
                }
                if self.push_relay_enabled() {
                    return true;
                }
            }
            if persisted_checked
                && self.push_relay.pending_revocations.load(Ordering::Acquire)
                && retry.is_none()
            {
                let done = tokio::select! {
                    biased;
                    () = self.settings_tasks.closed() => return false,
                    done = self.push_flush_revocations() => done,
                };
                if !done {
                    retry = Some((
                        Instant::now() + Duration::from_secs(1),
                        Duration::from_secs(1),
                    ));
                }
                if self.settings_tasks.is_closed() {
                    return false;
                }
                if self.push_relay_enabled() {
                    return true;
                }
            }
            tokio::select! {
                biased;
                () = self.settings_tasks.closed() => return false,
                res = wait_settings_changed(settings_rx) => {
                    if res.is_err() {
                        *settings_rx = None;
                    }
                }
                () = self.push_relay.wake.notified() => {}
                () = async {
                    match retry {
                        Some((at, _)) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
            if self.settings_tasks.is_closed() {
                return false;
            }
            if self.push_relay_enabled() {
                return true;
            }
            if let Some((at, backoff)) = retry {
                if Instant::now() >= at {
                    if !persisted_checked {
                        let checked = tokio::select! {
                            biased;
                            () = self.settings_tasks.closed() => return false,
                            res = self.push_sync_pending_revocations() => res,
                        };
                        match checked {
                            Ok(_) => {
                                persisted_checked = true;
                                retry = None;
                            }
                            Err(e) => {
                                tracing::debug!(
                                    error = %e,
                                    "push relay persisted state retry failed while disabled"
                                );
                                let backoff = next_backoff(backoff);
                                retry = Some((Instant::now() + backoff, backoff));
                            }
                        }
                    } else if tokio::select! {
                        biased;
                        () = self.settings_tasks.closed() => return false,
                        done = self.push_flush_revocations() => done,
                    } {
                        retry = None;
                    } else {
                        let backoff = next_backoff(backoff);
                        retry = Some((Instant::now() + backoff, backoff));
                    }
                }
            }
        }
    }

    /// Wait up to `retry` before retrying lease acquisition, returning early if
    /// `push.relayEnabled` turns off or `false` on shutdown.
    async fn wait_push_lease_retry_or_disabled(
        &self,
        retry: Duration,
        settings_rx: &mut Option<tokio::sync::watch::Receiver<crate::SettingsChanged>>,
    ) -> bool {
        let deadline = Instant::now() + retry;
        loop {
            if let Some(rx) = settings_rx.as_mut() {
                let _ = rx.borrow_and_update();
            }
            if self.settings_tasks.is_closed() {
                return false;
            }
            if !self.push_relay_enabled() {
                return true;
            }
            tokio::select! {
                biased;
                () = self.settings_tasks.closed() => return false,
                () = tokio::time::sleep_until(deadline) => return true,
                res = wait_settings_changed(settings_rx) => {
                    if res.is_err() {
                        *settings_rx = None;
                    }
                }
            }
        }
    }

    async fn push_publisher_loop(&self, bus: &EventBus) {
        let ttl = self.push_publisher_lease_ttl();
        let retry = self.push_publisher_lease_retry();
        let mut settings_rx = self.settings_registry().map(|r| r.subscribe());
        loop {
            if !self.wait_for_push_relay_enabled(&mut settings_rx).await {
                break;
            }
            let keeper = match intent_store::LeaseKeeper::acquire(
                &self.store,
                PUSH_PUBLISHER_LEASE_SCOPE,
                PUSH_PUBLISHER_LEASE_KEY,
                ttl,
            )
            .await
            {
                Ok(Some(keeper)) => keeper,
                Ok(None) => {
                    self.push_relay.publishing.store(false, Ordering::Relaxed);
                    tracing::debug!(
                        scope = PUSH_PUBLISHER_LEASE_SCOPE,
                        "push publisher lease held by another process; retrying"
                    );
                    if !self
                        .wait_push_lease_retry_or_disabled(retry, &mut settings_rx)
                        .await
                    {
                        break;
                    }
                    continue;
                }
                Err(e) => {
                    self.push_relay.publishing.store(false, Ordering::Relaxed);
                    tracing::debug!(
                        scope = PUSH_PUBLISHER_LEASE_SCOPE,
                        error = %e,
                        "push publisher lease acquire failed; retrying"
                    );
                    if !self
                        .wait_push_lease_retry_or_disabled(retry, &mut settings_rx)
                        .await
                    {
                        break;
                    }
                    continue;
                }
            };

            if self.settings_tasks.is_closed() {
                keeper.release(&self.store).await;
                break;
            }
            if !self.push_relay_enabled() {
                keeper.release(&self.store).await;
                continue;
            }

            #[cfg(any(test, feature = "test-hooks"))]
            {
                let loss = Arc::new(keeper.loss_for_tests(&self.store));
                *self.push_relay.lease_loss.lock().unwrap() = Some(loss);
            }

            let fence = keeper.fence();
            // Clear any cached link bookkeeping and dormant flag before
            // starting a fresh lease session so links created or revoked by a
            // previous holder are read from the secret store and published.
            *self.push_relay.persisted.lock().await = None;
            self.push_relay.dormant.store(false, Ordering::Relaxed);
            let stop = keeper
                .guard_writes(self.run_push_publisher_under_lease(bus, &fence, &mut settings_rx))
                .await;

            self.push_relay.publishing.store(false, Ordering::Relaxed);
            #[cfg(any(test, feature = "test-hooks"))]
            {
                *self.push_relay.lease_loss.lock().unwrap() = None;
            }

            match stop {
                PublisherStop::Shutdown => {
                    keeper.release(&self.store).await;
                    break;
                }
                PublisherStop::Disabled => {
                    *self.push_relay.persisted.lock().await = None;
                    keeper.release(&self.store).await;
                }
                PublisherStop::LeaseLost => {
                    tracing::info!(
                        scope = PUSH_PUBLISHER_LEASE_SCOPE,
                        reason = fence.reason().as_deref().unwrap_or("unknown"),
                        "push publisher lost its lease; stepping down"
                    );
                    *self.push_relay.persisted.lock().await = None;
                    drop(keeper);
                    if !self
                        .wait_push_lease_retry_or_disabled(retry, &mut settings_rx)
                        .await
                    {
                        break;
                    }
                }
            }
        }
    }

    async fn stop_push_publisher_disabled(
        &self,
        publisher: &mut Publisher,
        fence: &intent_store::LeaseFence,
    ) -> PublisherStop {
        if publisher.online {
            match self.under_push_lease(fence, self.push_clear_all()).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::debug!(error = %e, "push relay clear on disable failed");
                }
                Err(stop) => return stop,
            }
        }
        publisher.go_offline(Duration::ZERO);
        publisher.desktop = DesktopActivity::default();
        self.push_relay.publishing.store(false, Ordering::Relaxed);
        PublisherStop::Disabled
    }

    async fn under_push_lease<T>(
        &self,
        fence: &intent_store::LeaseFence,
        fut: impl std::future::Future<Output = T>,
    ) -> std::result::Result<T, PublisherStop> {
        if self.settings_tasks.is_closed() {
            return Err(PublisherStop::Shutdown);
        }
        if fence.is_fired() {
            return Err(PublisherStop::LeaseLost);
        }
        tokio::select! {
            biased;
            () = self.settings_tasks.closed() => Err(PublisherStop::Shutdown),
            () = fence.fired() => Err(PublisherStop::LeaseLost),
            out = fut => Ok(out),
        }
    }

    async fn run_push_publisher_under_lease(
        &self,
        bus: &EventBus,
        fence: &intent_store::LeaseFence,
        settings_rx: &mut Option<tokio::sync::watch::Receiver<crate::SettingsChanged>>,
    ) -> PublisherStop {
        let mut sub = bus.subscribe(SubscriptionFilter {
            event_types: EVENT_TYPES.iter().map(|t| (*t).to_string()).collect(),
            ..Default::default()
        });
        let mut revocations = Some(self.principal_revocations.subscribe());
        let mut publisher = Publisher::default();
        let mut revocation_retry: Option<(Instant, Duration)> = None;
        if let Err(stop) = self
            .under_push_lease(fence, self.push_reconcile_links())
            .await
        {
            return stop;
        }
        match self
            .under_push_lease(fence, self.push_flush_revocations())
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                revocation_retry = Some((
                    Instant::now() + Duration::from_secs(1),
                    Duration::from_secs(1),
                ));
            }
            Err(stop) => return stop,
        }
        loop {
            if let Some(rx) = settings_rx.as_mut() {
                let _ = rx.borrow_and_update();
            }
            if self.settings_tasks.is_closed() {
                return PublisherStop::Shutdown;
            }
            if fence.is_fired() {
                return PublisherStop::LeaseLost;
            }
            if !self.push_relay_enabled() {
                return self
                    .stop_push_publisher_disabled(&mut publisher, fence)
                    .await;
            }
            let (has_links, has_pending) = self
                .push_persisted(|p| (!p.links.is_empty(), !p.pending_revocations.is_empty()))
                .await
                .unwrap_or((false, false));
            if has_pending {
                self.push_relay
                    .pending_revocations
                    .store(true, Ordering::Relaxed);
                if revocation_retry.is_none() {
                    revocation_retry = Some((
                        Instant::now() + Duration::from_secs(1),
                        Duration::from_secs(1),
                    ));
                }
            }
            // Re-check enabled after `push_persisted` awaited so a concurrent
            // disable does not clear `publisher.online` before `push_clear_all`.
            if !self.push_relay_enabled() {
                return self
                    .stop_push_publisher_disabled(&mut publisher, fence)
                    .await;
            }
            let active = !self.push_relay.dormant.load(Ordering::Relaxed) && has_links;
            if !active && publisher.online {
                publisher.go_offline(Duration::ZERO);
            }
            self.push_relay
                .publishing
                .store(active && publisher.online, Ordering::Relaxed);
            let now = Instant::now();
            let mut wake = now + IDLE_RECHECK;
            if active {
                let due = if publisher.online {
                    publisher.pending.next_due()
                } else {
                    Some(publisher.next_sync.unwrap_or(now))
                };
                if let Some(due) = due {
                    wake = wake.min(due);
                }
            }
            if let Some((at, _)) = revocation_retry {
                wake = wake.min(at);
            }
            if let Some(at) = publisher.desktop.expires_at().filter(|_| active) {
                wake = wake.min(at);
            }
            tokio::select! {
                biased;
                () = self.settings_tasks.closed() => return PublisherStop::Shutdown,
                () = fence.fired() => return PublisherStop::LeaseLost,
                res = wait_settings_changed(settings_rx) => {
                    if res.is_err() {
                        *settings_rx = None;
                    }
                }
                events = sub.recv() => {
                    let Some(events) = events else { return PublisherStop::Shutdown };
                    if active && publisher.online {
                        for event in events.iter().filter(|e| e.event_type != PRESENCE_CHANGED) {
                            publisher.note(event, Instant::now());
                        }
                    }
                }
                revoked = async {
                    match revocations.as_mut() {
                        Some(rx) => rx.recv().await,
                        None => std::future::pending().await,
                    }
                } => match revoked {
                    Ok(r) => {
                        let subject = subject_for(&r.principal_id);
                        match self
                            .under_push_lease(fence, self.push_queue_revocation(subject))
                            .await
                        {
                            Ok(Ok(true)) => {}
                            Ok(Ok(false) | Err(_)) => {
                                revocation_retry.get_or_insert((
                                    Instant::now() + Duration::from_secs(1),
                                    Duration::from_secs(1),
                                ));
                            }
                            Err(stop) => return stop,
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        if let Err(stop) = self
                            .under_push_lease(fence, self.push_reconcile_links())
                            .await
                        {
                            return stop;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => revocations = None,
                },
                () = self.push_relay.wake.notified() => {}
                () = tokio::time::sleep_until(wake) => {}
            }
            if !self.push_relay_enabled() {
                return self
                    .stop_push_publisher_disabled(&mut publisher, fence)
                    .await;
            }
            if let Some((at, backoff)) = revocation_retry {
                if Instant::now() >= at {
                    match self
                        .under_push_lease(fence, self.push_flush_revocations())
                        .await
                    {
                        Ok(true) => revocation_retry = None,
                        Ok(false) => {
                            let backoff = next_backoff(backoff);
                            revocation_retry = Some((Instant::now() + backoff, backoff));
                        }
                        Err(stop) => return stop,
                    }
                }
            }
            // Re-read enabled/dormant/links after waking so disabling or
            // pausing the relay takes effect immediately.
            let has_links_now = self
                .push_persisted(|p| !p.links.is_empty())
                .await
                .unwrap_or(has_links);
            if !self.push_relay_enabled() {
                return self
                    .stop_push_publisher_disabled(&mut publisher, fence)
                    .await;
            }
            let active = !self.push_relay.dormant.load(Ordering::Relaxed) && has_links_now;
            if !active {
                publisher.go_offline(Duration::ZERO);
                publisher.desktop = DesktopActivity::default();
                self.push_relay.publishing.store(false, Ordering::Relaxed);
                continue;
            }
            let desk = self.push_desk().await;
            if publisher.desktop.observe(desk, Instant::now()) && publisher.online {
                publisher.republish_running(Instant::now());
            }
            if !publisher.online {
                if publisher.next_sync.is_none_or(|at| Instant::now() >= at) {
                    match self
                        .under_push_lease(fence, self.push_sync_all(&mut publisher))
                        .await
                    {
                        Ok(Ok(())) => {
                            publisher.online = true;
                            self.push_relay.publishing.store(true, Ordering::Relaxed);
                        }
                        Ok(Err(e)) => {
                            tracing::debug!(error = %e, "push relay full publish failed");
                            publisher.go_offline(next_backoff(publisher.backoff));
                        }
                        Err(stop) => return stop,
                    }
                }
                continue;
            }
            for (workspace, events) in publisher.pending.take_due(Instant::now()) {
                if !self.push_relay_enabled() {
                    return self
                        .stop_push_publisher_disabled(&mut publisher, fence)
                        .await;
                }
                match self
                    .under_push_lease(
                        fence,
                        self.push_publish_one(&mut publisher, &workspace, &events),
                    )
                    .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        tracing::debug!(error = %e, workspace = %workspace.0, "push relay publish failed");
                        if e.is_transient() {
                            publisher.go_offline(next_backoff(publisher.backoff));
                            break;
                        }
                    }
                    Err(stop) => return stop,
                }
            }
        }
    }

    /// `PUT /v1/daemons/:id/workspaces`: replaces every row, so rows that
    /// vanished while offline go too. Never carries notices.
    async fn push_sync_all(
        &self,
        publisher: &mut Publisher,
    ) -> std::result::Result<(), RelayError> {
        let key = self
            .push_key()
            .await
            .map_err(|e| RelayError::Network(e.to_string()))?;
        let client = RelayClient::new(self.push_relay_url());
        let mut rows = self
            .list_workspaces(WorkspaceListFilter::ACTIVE)
            .await
            .map_err(|e| RelayError::Network(e.to_string()))?;
        rows.retain(state::is_published);
        rows.sort_by(|a, b| b.last_activity.cmp(&a.last_activity));
        rows.truncate(MAX_WORKSPACES);
        let now = intent_core::now_iso();
        let mut states = BTreeMap::new();
        for ws in &rows {
            let agents = if ws.activity == WorkspaceActivity::AgentRunning {
                self.agent_list(ws.id.clone()).await.unwrap_or_default()
            } else {
                Vec::new()
            };
            let mut state = state::build_state(ws, &agents, &now);
            state.desktop_active = publisher.desktop.active();
            let turn_in_flight = state.running && self.agent_turn_in_flight(&ws.id);
            let was_running = publisher.sent.get(&ws.id).is_some_and(|s| s.running);
            let run = if turn_in_flight {
                state::WorkspaceRun::InFlight
            } else if state.running {
                state::WorkspaceRun::Grace {
                    was_running,
                    noticed: false,
                }
            } else {
                state::WorkspaceRun::Idle
            };
            state.running = publisher.settled.running(&ws.id, run);
            states.insert(ws.id.0.clone(), state);
        }
        let counts = self
            .push_call(&client, &key, || client.put_all(&key, &states))
            .await?;
        self.push_note_link_counts(counts);
        publisher.sent = states
            .into_iter()
            .map(|(id, s)| (WorkspaceId::from(id.as_str()), s))
            .collect();
        publisher.backoff = Duration::ZERO;
        Ok(())
    }

    async fn push_publish_one(
        &self,
        publisher: &mut Publisher,
        workspace: &WorkspaceId,
        events: &PendingEvents,
    ) -> std::result::Result<(), RelayError> {
        let key = self
            .push_key()
            .await
            .map_err(|e| RelayError::Network(e.to_string()))?;
        let client = RelayClient::new(self.push_relay_url());
        let ws = match self.get_workspace(workspace.clone()).await {
            Ok(ws) if state::is_published(&ws) => ws,
            Ok(_) | Err(Error::NotFound(_)) => {
                if publisher.sent.remove(workspace).is_some() {
                    let counts = self
                        .push_call(&client, &key, || {
                            client.put_workspace(&key, &workspace.0, None)
                        })
                        .await?;
                    self.push_note_link_counts(counts);
                }
                return Ok(());
            }
            Err(e) => return Err(RelayError::Network(e.to_string())),
        };
        let agents = self.agent_list(workspace.clone()).await.ok();
        let now = intent_core::now_iso();
        let mut next = state::build_state(&ws, agents.as_deref().unwrap_or_default(), &now);
        next.desktop_active = publisher.desktop.active();
        let now_instant = Instant::now();
        let suppressed_idle = publisher.recent_attention.active_ids(now_instant);
        let notice = agents
            .as_deref()
            .and_then(|rows| state::choose_notice(events, rows, &suppressed_idle));
        if let Some((NoticeKind::NeedsAttention, ref who)) = notice {
            publisher
                .recent_attention
                .record(who.id.clone(), now_instant);
        }
        let turn_in_flight = next.running && self.agent_turn_in_flight(workspace);
        let was_running = publisher.sent.get(workspace).is_some_and(|s| s.running);
        let run = if turn_in_flight {
            state::WorkspaceRun::InFlight
        } else if next.running {
            state::WorkspaceRun::Grace {
                was_running,
                noticed: notice.is_some(),
            }
        } else {
            state::WorkspaceRun::Idle
        };
        next.running = publisher.settled.running(workspace, run);
        if notice.is_none() && publisher.sent.get(workspace) == Some(&next) {
            return Ok(());
        }
        let plain = next.clone();
        next.notice = notice.map(|(kind, agent)| Notice {
            id: uuid::Uuid::new_v4().to_string(),
            kind,
            agent_id: Some(agent.id.0),
            agent_name: agent.name,
            at: now,
        });
        let counts = self
            .push_call(&client, &key, || {
                client.put_workspace(&key, &workspace.0, Some(&next))
            })
            .await?;
        self.push_note_link_counts(counts);
        publisher.sent.insert(workspace.clone(), plain);
        Ok(())
    }

    /// Turning the relay off removes this machine's rows, so phones end
    /// their Live Activities instead of showing stale rows.
    async fn push_clear_all(&self) -> std::result::Result<(), RelayError> {
        let key = self
            .push_key()
            .await
            .map_err(|e| RelayError::Network(e.to_string()))?;
        let client = RelayClient::new(self.push_relay_url());
        let empty = BTreeMap::new();
        self.push_call(&client, &key, || client.put_all(&key, &empty))
            .await
            .map(|_| ())
    }

    /// Pauses publishing once the relay has nobody to deliver to.
    fn push_note_link_counts(&self, counts: Option<LinkCounts>) {
        if counts.is_some() {
            *self.push_relay.last_counts.lock().unwrap() = counts;
        }
        if counts.is_some_and(LinkCounts::is_empty)
            && !self.push_relay.dormant.swap(true, Ordering::Relaxed)
        {
            tracing::info!(
                "push relay: no phone is linked; publishing paused until push.createLink"
            );
        }
    }
}

async fn wait_settings_changed(
    settings_rx: &mut Option<tokio::sync::watch::Receiver<crate::SettingsChanged>>,
) -> std::result::Result<(), tokio::sync::watch::error::RecvError> {
    match settings_rx.as_mut() {
        Some(rx) => rx.changed().await,
        None => std::future::pending().await,
    }
}

/// Why a held-lease publishing session ended.
enum PublisherStop {
    /// The daemon/tenant is shutting down cleanly: release the lease at once.
    Shutdown,
    /// `push.relayEnabled` was turned off: release the lease and park until
    /// re-enabled.
    Disabled,
    /// The `push-publisher` lease was lost: step down and retry acquire later.
    LeaseLost,
}

/// Publisher loop state.
#[derive(Default)]
struct Publisher {
    online: bool,
    next_sync: Option<Instant>,
    backoff: Duration,
    pending: Pending,
    /// Agents that just emitted a question/blocker/discussion notice, so a
    /// paired turn-end idle does not emit a duplicate `Done` notice.
    recent_attention: RecentAttention,
    /// Last published state per workspace, without its notice.
    sent: HashMap<WorkspaceId, WorkspaceState>,
    settled: Settled,
    desktop: DesktopActivity,
}

impl Publisher {
    fn go_offline(&mut self, backoff: Duration) {
        self.online = false;
        self.backoff = backoff;
        self.next_sync = Some(Instant::now() + backoff);
        self.pending.clear();
    }

    /// Publish every running workspace again, so the relay sees the new
    /// `desktopActive`. Idle rows get it with their next change, and the
    /// phone only reads it on running rows and notices.
    fn republish_running(&mut self, now: Instant) {
        for (workspace, state) in &self.sent {
            if state.running {
                self.pending.note(workspace.clone(), now, None, None);
            }
        }
    }

    fn note(&mut self, event: &intent_core::Event, now: Instant) {
        let data = &event.data;
        if event.event_type == AGENT_UPDATED {
            if data.get("dismissedQuestionsMessageId").is_none() {
                if let (Some(id), Some(message_id)) = (
                    data.get("agentId").and_then(Value::as_str),
                    data.get("pendingQuestionsMessageId")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty()),
                ) {
                    self.pending.note(
                        event.workspace_id.clone(),
                        now,
                        None,
                        Some(AttentionTrigger::Question {
                            id: AgentId::from(id),
                            message_id: message_id.to_string(),
                        }),
                    );
                    return;
                }
            }
            if data
                .get("notificationsMuted")
                .and_then(Value::as_bool)
                .is_some()
            {
                self.pending
                    .note(event.workspace_id.clone(), now, None, None);
            }
            return;
        }
        if event.event_type == AGENT_ATTENTION_REQUESTED {
            let kind = data.get("kind").and_then(Value::as_str);
            if !matches!(kind, Some("blocker" | "discussion")) {
                return;
            }
            if data
                .get("notificationsMuted")
                .and_then(Value::as_bool)
                .unwrap_or(false)
                || data
                    .get("isBackground")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                || data
                    .get("parentAgentId")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
            {
                return;
            }
            if let Some(id) = data.get("agentId").and_then(Value::as_str) {
                self.pending.note(
                    event.workspace_id.clone(),
                    now,
                    None,
                    Some(AttentionTrigger::Request {
                        id: AgentId::from(id),
                        name: data
                            .get("agentName")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                    }),
                );
            }
            return;
        }
        let idle = if event.event_type == AGENT_IDLE && !skip_idle_event_fast_path(data) {
            data.get("agentId")
                .and_then(Value::as_str)
                .map(|id| IdleAgent {
                    id: AgentId::from(id),
                    name: data
                        .get("agentName")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                })
        } else {
            None
        };
        self.pending
            .note(event.workspace_id.clone(), now, idle, None);
    }
}

fn non_empty_array(data: &Value, key: &str) -> bool {
    data.get(key)
        .and_then(Value::as_array)
        .is_some_and(|items| !items.is_empty())
}

fn skip_idle_event_fast_path(data: &Value) -> bool {
    data.get("workspaceArchived")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || data
            .get("isBackground")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        || data
            .get("notificationsMuted")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        || data
            .get("parentAgentId")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
        || data
            .get("isWaitingForOtherAgents")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        || non_empty_array(data, "waitingForAgentIds")
        || non_empty_array(data, "waitingOnHooks")
        || non_empty_array(data, "waitingOnPrMonitors")
        || non_empty_array(data, "waitingOnScriptMonitors")
}
