//! Cluster-wide reverse RPC forwarding over `/internal/forward` (router phase 2 / P4).
//!
//! Server-only (`intentd-server`; never linked into desktop `intentd`).
//! Active only when `INTENTD_SERVER_FORWARDING=1`.
//!
//! - Receiving side ([`handle_reverse_call_envelope`]): looks up the target
//!   `(connection_epoch, client_id)` in the local [`intent_transport::PrimaryReverseRegistry`],
//!   re-checks reverse-call authority (admin vs workspace-scoped member
//!   `browser.exec`; non-admin members NEVER receive `desktop.control` or
//!   unscoped calls), and dispatches locally without forwarding again (one-hop).
//! - Cluster bridge ([`ClusterReverseRegistry`], Postgres only): syncs local
//!   hello'd desktop connections to `desktop_connection` (30 s TTL, 10 s
//!   batched renewal, delete on close/shutdown), queries live remote rows,
//!   resolves `instance_id` via `live_server_process`, and sends
//!   `ForwardKind::ReverseCall` over [`PeerLinkPool`].

use std::time::Duration;

use intent_core::ClientId;
use intent_transport::RemoteReverseError;

use super::envelope::{ForwardEnvelope, ForwardReply};
use super::server::ForwardTargetLookup;

/// Handle one incoming `ForwardKind::ReverseCall` frame on `/internal/forward`.
///
/// Runs on any mounted tenant (holder or replica) that owns the target desktop
/// WebSocket. Never forwards to a third process (one-hop rule).
pub async fn handle_reverse_call_envelope(
    envelope: ForwardEnvelope,
    targets: &dyn ForwardTargetLookup,
) -> ForwardReply {
    let Some(target) = targets.lookup_forward_target(&envelope.tenant_id) else {
        return ForwardReply::ReverseTargetGone;
    };
    let Some(desktop) = envelope.desktop else {
        return ForwardReply::ReverseTargetGone;
    };
    let Some(reverse) = target.ws.reverse_registry() else {
        return ForwardReply::ReverseTargetGone;
    };
    let timeout = Duration::from_millis(envelope.deadline_ms.max(1));
    match reverse
        .dispatch_local_to_epoch(
            &desktop.connection_epoch,
            &ClientId(desktop.client_id),
            &desktop.principal_id,
            &envelope.method,
            envelope.params,
            timeout,
        )
        .await
    {
        Ok(value) => ForwardReply::ReverseOk(value),
        Err(RemoteReverseError::TargetGone) => ForwardReply::ReverseTargetGone,
        Err(RemoteReverseError::Reverse(err)) => ForwardReply::ReverseErr {
            code: err.code,
            message: err.message,
            data: err.data,
            timed_out: err.timed_out,
        },
    }
}

#[cfg(feature = "postgres")]
mod pg_bridge {
    use std::collections::{HashMap, HashSet, VecDeque};
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::{Arc, Mutex, PoisonError, RwLock};
    use std::time::Duration;

    use intent_core::{BoxFuture, ClientId, HostRole, PrincipalId};
    use intent_store::postgres::{
        live_server_process, DesktopConnectionRow, DesktopConnectionUpsert, PgPool,
        DESKTOP_CONNECTION_RENEW_INTERVAL, DESKTOP_CONNECTION_TTL,
    };
    use intent_store::Store;
    use intent_transport::{
        ClusterReverseBridge, LocalDesktopEntry, RemoteDesktopEntry, RemoteReverseError,
        ReverseError,
    };
    use serde_json::Value;
    use tokio::sync::mpsc;

    use super::super::client::{PeerLinkPool, PeerTarget, ReverseCallSendError};
    use super::super::envelope::{
        ForwardEnvelope, ForwardKind, ForwardReply, ForwardedCaller, ForwardedDesktopConnection,
    };

    const DEFAULT_REMOTE_CACHE_REFRESH: Duration = Duration::from_secs(2);
    const MAX_REMOVED_EPOCH_TOMBSTONES: usize = 1024;

    #[derive(Default)]
    struct LocalEpochState {
        live: HashMap<String, LocalDesktopEntry>,
        removed_set: HashSet<String>,
        removed_order: VecDeque<String>,
    }

    impl LocalEpochState {
        fn record_removed(&mut self, epoch: String) {
            self.live.remove(&epoch);
            if self.removed_set.insert(epoch.clone()) {
                self.removed_order.push_back(epoch);
                if self.removed_order.len() > MAX_REMOVED_EPOCH_TOMBSTONES {
                    if let Some(oldest) = self.removed_order.pop_front() {
                        self.removed_set.remove(&oldest);
                    }
                }
            }
        }

        fn insert_if_not_removed(&mut self, entry: LocalDesktopEntry) -> bool {
            if self.removed_set.contains(&entry.connection_epoch) {
                return false;
            }
            self.live.insert(entry.connection_epoch.clone(), entry);
            true
        }
    }

    enum LocalWriteOp {
        Upsert(LocalDesktopEntry),
        Delete(String),
    }

    fn host_role_as_str(role: HostRole) -> &'static str {
        match role {
            HostRole::Owner => "owner",
            HostRole::Member => "member",
            HostRole::Guest => "guest",
        }
    }

    fn parse_host_role(raw: &str) -> HostRole {
        match raw {
            "owner" => HostRole::Owner,
            "member" => HostRole::Member,
            _ => HostRole::Guest,
        }
    }

    fn row_to_remote(row: DesktopConnectionRow) -> RemoteDesktopEntry {
        RemoteDesktopEntry {
            connection_epoch: row.connection_epoch,
            client_id: ClientId(row.client_id),
            principal_id: PrincipalId(row.principal_id),
            host_role: parse_host_role(&row.host_role),
            instance_id: row.instance_id,
            device_name: row.device_name,
            capabilities: row.capabilities_json,
            hello_seq: u64::try_from(row.hello_seq).unwrap_or(0),
            connected_at: row.connected_at,
        }
    }

    /// Postgres + `/internal/forward` implementation of [`ClusterReverseBridge`]
    /// for one mounted tenant (holder or replica).
    pub struct ClusterReverseRegistry {
        tenant_id: String,
        instance_id: String,
        store: Store,
        pool: PgPool,
        peer_pool: Arc<PeerLinkPool>,
        ttl: Duration,
        local_epochs: Mutex<LocalEpochState>,
        remote_cache: RwLock<Vec<RemoteDesktopEntry>>,
        write_tx: mpsc::UnboundedSender<LocalWriteOp>,
        tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    }

    impl ClusterReverseRegistry {
        /// Start a [`ClusterReverseRegistry`] with default P0 §6 timings (30 s
        /// TTL, 10 s batched renewal, 2 s sync-cache refresh).
        #[must_use]
        pub fn start(
            tenant_id: String,
            instance_id: String,
            store: Store,
            pool: PgPool,
            peer_pool: Arc<PeerLinkPool>,
        ) -> Arc<Self> {
            Self::start_with_timings(
                tenant_id,
                instance_id,
                store,
                pool,
                peer_pool,
                DESKTOP_CONNECTION_TTL,
                DESKTOP_CONNECTION_RENEW_INTERVAL,
                DEFAULT_REMOTE_CACHE_REFRESH,
            )
        }

        /// Start a [`ClusterReverseRegistry`] with explicit timings (for tests).
        #[must_use]
        #[expect(clippy::too_many_arguments)]
        pub fn start_with_timings(
            tenant_id: String,
            instance_id: String,
            store: Store,
            pool: PgPool,
            peer_pool: Arc<PeerLinkPool>,
            ttl: Duration,
            renew_interval: Duration,
            cache_refresh_interval: Duration,
        ) -> Arc<Self> {
            let (write_tx, write_rx) = mpsc::unbounded_channel();
            let registry = Arc::new(Self {
                tenant_id,
                instance_id,
                store,
                pool,
                peer_pool,
                ttl,
                local_epochs: Mutex::new(LocalEpochState::default()),
                remote_cache: RwLock::new(Vec::new()),
                write_tx,
                tasks: Mutex::new(Vec::new()),
            });

            let writer_task = tokio::spawn(drive_local_writes(Arc::downgrade(&registry), write_rx));
            let renew_task = tokio::spawn(drive_batch_renewals(
                Arc::downgrade(&registry),
                renew_interval,
            ));
            let refresh_task = tokio::spawn(drive_remote_cache_refresh(
                Arc::downgrade(&registry),
                cache_refresh_interval,
            ));
            *registry
                .tasks
                .lock()
                .unwrap_or_else(PoisonError::into_inner) =
                vec![writer_task, renew_task, refresh_task];

            registry
        }

        /// Refresh the in-memory remote desktop cache from Postgres and return
        /// all live remote desktop connections (excluding this process's own
        /// `instance_id`).
        pub async fn refresh_remote_cache(&self) -> Vec<RemoteDesktopEntry> {
            match self.store.list_live_desktop_connections().await {
                Ok(rows) => {
                    let remote: Vec<RemoteDesktopEntry> = rows
                        .into_iter()
                        .filter(|row| row.instance_id != self.instance_id)
                        .map(row_to_remote)
                        .collect();
                    self.remote_cache
                        .write()
                        .unwrap_or_else(PoisonError::into_inner)
                        .clone_from(&remote);
                    remote
                }
                Err(error) => {
                    tracing::debug!(
                        tenant = %self.tenant_id,
                        %error,
                        "desktop_connection list_live failed; falling back to cached entries"
                    );
                    self.cached_remote_entries()
                }
            }
        }

        fn evict_remote_epoch(&self, connection_epoch: &str) {
            self.remote_cache
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .retain(|entry| entry.connection_epoch != connection_epoch);
        }

        /// Stop background tasks and delete all `desktop_connection` rows owned
        /// by this process for this tenant.
        pub async fn stop(&self) {
            for handle in self
                .tasks
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .drain(..)
            {
                handle.abort();
            }
            {
                let mut state = self
                    .local_epochs
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                let live_epochs: Vec<String> = state.live.keys().cloned().collect();
                for epoch in live_epochs {
                    state.record_removed(epoch);
                }
            }
            if let Err(error) = self
                .store
                .delete_desktop_connections_for_instance(&self.instance_id)
                .await
            {
                tracing::debug!(
                    tenant = %self.tenant_id,
                    instance = %self.instance_id,
                    %error,
                    "failed to delete desktop_connection rows on shutdown; they will expire"
                );
            }
        }
    }

    impl Drop for ClusterReverseRegistry {
        fn drop(&mut self) {
            for handle in self
                .tasks
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .drain(..)
            {
                handle.abort();
            }
        }
    }

    async fn drive_local_writes(
        weak: std::sync::Weak<ClusterReverseRegistry>,
        mut rx: mpsc::UnboundedReceiver<LocalWriteOp>,
    ) {
        while let Some(op) = rx.recv().await {
            let Some(reg) = weak.upgrade() else { return };
            match op {
                LocalWriteOp::Upsert(entry) => {
                    let upsert = DesktopConnectionUpsert {
                        connection_epoch: entry.connection_epoch,
                        client_id: entry.client_id.0,
                        principal_id: entry.principal_id.0,
                        host_role: host_role_as_str(entry.host_role).to_owned(),
                        instance_id: reg.instance_id.clone(),
                        device_name: entry.device_name,
                        capabilities_json: entry.capabilities,
                        hello_seq: i64::try_from(entry.hello_seq).unwrap_or(i64::MAX),
                    };
                    if let Err(error) = reg.store.upsert_desktop_connection(&upsert, reg.ttl).await
                    {
                        tracing::debug!(
                            tenant = %reg.tenant_id,
                            instance = %reg.instance_id,
                            %error,
                            "desktop_connection upsert failed"
                        );
                    }
                }
                LocalWriteOp::Delete(epoch) => {
                    if let Err(error) = reg
                        .store
                        .delete_desktop_connection(&reg.instance_id, &epoch)
                        .await
                    {
                        tracing::debug!(
                            tenant = %reg.tenant_id,
                            instance = %reg.instance_id,
                            epoch = %epoch,
                            %error,
                            "desktop_connection delete failed; row will expire"
                        );
                    }
                }
            }
        }
    }

    async fn drive_batch_renewals(
        weak: std::sync::Weak<ClusterReverseRegistry>,
        interval: Duration,
    ) {
        let mut ticks = tokio::time::interval(interval);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticks.tick().await;
        loop {
            ticks.tick().await;
            let Some(reg) = weak.upgrade() else { return };
            let epochs: Vec<String> = reg
                .local_epochs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .live
                .keys()
                .cloned()
                .collect();
            if epochs.is_empty() {
                continue;
            }
            match reg
                .store
                .renew_desktop_connections(&reg.instance_id, &epochs, reg.ttl)
                .await
            {
                Ok(renewed) if renewed < epochs.len() as u64 => {
                    // One or more live rows missed their initial upsert or
                    // expired during a transient DB blip: re-enqueue upserts
                    // so they self-heal without waiting for a client reconnect.
                    let entries: Vec<LocalDesktopEntry> = reg
                        .local_epochs
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .live
                        .values()
                        .cloned()
                        .collect();
                    for entry in entries {
                        let _ = reg.write_tx.send(LocalWriteOp::Upsert(entry));
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::debug!(
                        tenant = %reg.tenant_id,
                        instance = %reg.instance_id,
                        %error,
                        "desktop_connection batch renewal failed"
                    );
                }
            }
        }
    }

    async fn drive_remote_cache_refresh(
        weak: std::sync::Weak<ClusterReverseRegistry>,
        interval: Duration,
    ) {
        let mut ticks = tokio::time::interval(interval);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticks.tick().await;
        loop {
            ticks.tick().await;
            let Some(reg) = weak.upgrade() else { return };
            let _ = reg.refresh_remote_cache().await;
        }
    }

    impl ClusterReverseBridge for ClusterReverseRegistry {
        fn on_local_bound(&self, entry: LocalDesktopEntry) {
            let inserted = self
                .local_epochs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert_if_not_removed(entry.clone());
            if inserted {
                let _ = self.write_tx.send(LocalWriteOp::Upsert(entry));
            }
        }

        fn on_local_removed(&self, connection_epoch: String) {
            self.local_epochs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .record_removed(connection_epoch.clone());
            let _ = self.write_tx.send(LocalWriteOp::Delete(connection_epoch));
        }

        fn cached_remote_entries(&self) -> Vec<RemoteDesktopEntry> {
            self.remote_cache
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }

        fn fetch_remote_entries(&self) -> BoxFuture<'_, Vec<RemoteDesktopEntry>> {
            Box::pin(self.refresh_remote_cache())
        }

        fn dispatch_remote<'a>(
            &'a self,
            target: &'a RemoteDesktopEntry,
            method: &'a str,
            params: Value,
            timeout: Duration,
        ) -> BoxFuture<'a, Result<Value, RemoteReverseError>> {
            Box::pin(async move {
                let process = match live_server_process(&self.pool, &target.instance_id).await {
                    Ok(Some(info)) => info,
                    Ok(None) => {
                        self.evict_remote_epoch(&target.connection_epoch);
                        return Err(RemoteReverseError::TargetGone);
                    }
                    Err(error) => {
                        tracing::debug!(
                            tenant = %self.tenant_id,
                            target_instance = %target.instance_id,
                            %error,
                            "live_server_process lookup failed for reverse call"
                        );
                        self.evict_remote_epoch(&target.connection_epoch);
                        return Err(RemoteReverseError::TargetGone);
                    }
                };

                let peer = PeerTarget {
                    instance_id: process.instance_id,
                    internal_addr: process.internal_addr,
                };
                let deadline_ms = u64::try_from(timeout.as_millis())
                    .unwrap_or(u64::MAX)
                    .max(1);
                let envelope = ForwardEnvelope {
                    tenant_id: self.tenant_id.clone(),
                    source_instance_id: self.instance_id.clone(),
                    stream_id: 0,
                    parent_conn_id: 0,
                    kind: ForwardKind::ReverseCall,
                    caller: ForwardedCaller::UnauthenticatedInvite,
                    client_id: Some(target.client_id.0.clone()),
                    device_name: target.device_name.clone(),
                    hello: None,
                    is_tcp: true,
                    desktop: Some(ForwardedDesktopConnection {
                        client_id: target.client_id.0.clone(),
                        principal_id: target.principal_id.clone(),
                        connection_epoch: target.connection_epoch.clone(),
                    }),
                    client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
                    rpc_id: None,
                    method: method.to_owned(),
                    params,
                    deadline_ms,
                };

                match self
                    .peer_pool
                    .send_reverse_call(&peer, envelope, timeout)
                    .await
                {
                    Ok(ForwardReply::ReverseOk(value)) => Ok(value),
                    Ok(ForwardReply::ReverseTargetGone) | Err(ReverseCallSendError::NotSent(_)) => {
                        // Guaranteed non-execution: evict the stale epoch so
                        // `PrimaryReverseRegistry::dispatch` may fall back to
                        // the next live candidate.
                        self.evict_remote_epoch(&target.connection_epoch);
                        Err(RemoteReverseError::TargetGone)
                    }
                    Ok(ForwardReply::ReverseErr {
                        code,
                        message,
                        data,
                        timed_out,
                    }) => Err(RemoteReverseError::Reverse(ReverseError {
                        code,
                        message,
                        data,
                        timed_out,
                    })),
                    Err(ReverseCallSendError::PostSendDrop(reason)) => {
                        // Peer link dropped after the request was sent: the
                        // desktop may already have executed it. Preserve an
                        // unknown outcome and NEVER fall back to another
                        // desktop (§13.4).
                        self.evict_remote_epoch(&target.connection_epoch);
                        Err(RemoteReverseError::Reverse(ReverseError {
                            code: 0,
                            message: reason,
                            data: None,
                            timed_out: false,
                        }))
                    }
                    Ok(_) => {
                        self.evict_remote_epoch(&target.connection_epoch);
                        Err(RemoteReverseError::Reverse(ReverseError {
                            code: 0,
                            message: "unexpected reply on /internal/forward reverse call"
                                .to_owned(),
                            data: None,
                            timed_out: false,
                        }))
                    }
                }
            })
        }
    }
}

#[cfg(feature = "postgres")]
pub use pg_bridge::ClusterReverseRegistry;
