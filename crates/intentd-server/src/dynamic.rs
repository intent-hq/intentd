//! Dynamic placement (`INTENTD_SERVER_PLACEMENT=dynamic`): the placement
//! loop of `intentd-server`. Every [`PLACEMENT_TICK`] (or at once on a
//! `intent.tenant.provisioned` NATS nudge) it reads `tenant_placement` and
//! the live servers, then, as [`intentd_server::placement`] decides:
//! closes and unmounts its suspended or deleted tenants, hands off one
//! tenant to rebalance (at most once per rebalance interval), and claims
//! orphaned tenants up to its capacity. On SIGTERM it marks itself
//! draining, deregisters and hands every tenant off.
//!
//! The lease audit lines: `placement: serving tenant` is logged after a
//! claim and before the mount, and `placement: stopped serving tenant`
//! after the tenant's work stopped and before its lease is released, both
//! with the lease epoch. So each logged interval covers the real one.

use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use intent_store::postgres::{
    clear_holder_hint, live_placement_processes, record_holder_hints, set_server_process_placement,
    tenant_placement, tenant_placements, PgPool, PlacementLoad, PlacementStatus, SecretKeyring,
    ServerProcessKeeper, ServerProcessRegistration, TenantId, PROCESS_HEARTBEAT_INTERVAL,
    PROCESS_HEARTBEAT_TTL,
};
use intent_transport::ROUTER_PROTOCOL_VERSION;
use intentd_server::placement::{
    Planner, ProcessView, RowStatus, RowView, Snapshot, HINT_REFRESH, PLACEMENT_TICK,
};
use intentd_server::serve::{try_serve_tenant_with_kind, LeaseTiming, ServedTenant, Serving};
use intentd_server::{is_fatal, StopMode, FENCE_OVERRAN_EXIT};
use tokio::time::Instant;

use super::{
    deregister_process, mount_owner, orchestrator_token, release, start_multi_tenant_listener,
    ClusterReverseHandles, CLOSE_BUDGET, DEREGISTER_BUDGET, DRAIN_BUDGET, HANDING_OFF,
    RELEASE_BUDGET, STOP_GRACE,
};

/// Why a suspended or deleted tenant's fence fires.
const UNPLACED: &str = "the tenant is no longer active in tenant_placement";

/// Why a rebalanced tenant's fence fires.
const REBALANCING: &str = "the tenant is handed off to rebalance";

/// How long recording this server's load or hints may take; the next tick
/// records it again.
const RECORD_BUDGET: Duration = Duration::from_secs(1);

/// How long the claim in flight when the stop signal arrives may still
/// take; the pass claims nothing after it.
const CLAIM_GRACE: Duration = Duration::from_secs(3);

// A stop that overruns every budget (the claim in flight, marking this
// server draining, deregistering, the drain, the self-fence's budgeted steps
// and the release) still releases the leases before the stop grace ends.
const _: () = assert!(
    CLAIM_GRACE.as_millis()
        + RECORD_BUDGET.as_millis()
        + DEREGISTER_BUDGET.as_millis()
        + DRAIN_BUDGET.as_millis()
        + intent_core::tenant_fence::SELF_FENCE_STEP_BUDGET.as_millis()
            * intent_core::tenant_fence::SELF_FENCE_BUDGETED_STEPS as u128
        + RELEASE_BUDGET.as_millis()
        < STOP_GRACE.as_millis(),
    "the dynamic shutdown budgets must fit inside the stop grace"
);

/// What the dynamic server needs from the process setup.
pub(crate) struct Setup {
    pub pool: PgPool,
    pub keyring: Arc<SecretKeyring>,
    pub data_dir: std::path::PathBuf,
    pub instance: String,
    pub internal_addr: String,
    pub forwarding: bool,
    pub forward_max_inflight: usize,
    pub peer_server_name: Option<String>,
    pub nats_state: Option<tokio::sync::watch::Receiver<bool>>,
    pub nudges: Option<tokio::sync::mpsc::Receiver<()>>,
    pub max_tenants: u32,
    pub rebalance: Duration,
}

/// A tenant this server serves, with the epoch of its claim and the signal
/// its fence report fires.
struct Held {
    served: ServedTenant,
    epoch: i64,
    done: tokio::sync::oneshot::Receiver<()>,
}

/// Serve dynamically until `shutdown`, then hand every tenant off.
pub(crate) async fn serve<S: std::future::Future<Output = ()>>(
    setup: Setup,
    peer_drain: &std::sync::OnceLock<intentd_server::forward::PeerLinkDrain>,
    mut shutdown: Pin<&mut S>,
) -> Result<ExitCode, String> {
    let Setup {
        pool,
        keyring,
        data_dir,
        instance,
        internal_addr,
        forwarding,
        forward_max_inflight,
        peer_server_name,
        nats_state,
        mut nudges,
        max_tenants,
        rebalance,
    } = setup;
    let (listeners, mut cluster_reverse) = start_multi_tenant_listener(
        &pool,
        &keyring,
        &[],
        &[],
        &data_dir,
        None,
        &instance,
        forwarding,
        forward_max_inflight,
        peer_server_name,
        nats_state.clone(),
    )
    .await?;
    let _ = peer_drain.set(listeners.peer_link_drain());

    let build_commit = intent_transport::build_commit().unwrap_or("");
    let registering = ServerProcessKeeper::register_and_spawn_with_health(
        pool.clone(),
        &instance,
        &internal_addr,
        ROUTER_PROTOCOL_VERSION,
        build_commit,
        PROCESS_HEARTBEAT_TTL,
        PROCESS_HEARTBEAT_INTERVAL,
        forwarding,
        nats_state,
    );
    let keeper = tokio::select! {
        keeper = registering => keeper,
        () = &mut shutdown => {
            listeners.mark_draining();
            cluster_reverse.stop_all().await;
            listeners.stop().await;
            return Ok(ExitCode::SUCCESS);
        }
    };
    let keeper = match keeper {
        Ok(keeper) => keeper,
        Err(error) => {
            listeners.mark_draining();
            cluster_reverse.stop_all().await;
            listeners.stop().await;
            return Err(format!("register server_process: {error}"));
        }
    };
    let registration = keeper.registration().clone();
    let mut keeper = Some(keeper);
    // A dynamic server takes clients for whatever it claims next: ready
    // once registered in `server_process`, so a scale-out's new server joins
    // the rotation only after Postgres registration succeeds.
    listeners.set_ready_without_tenants();
    tracing::info!(
        instance = %instance,
        internal_addr = %internal_addr,
        max_tenants,
        rebalance_secs = rebalance.as_secs(),
        "registered in server_process; placing tenants dynamically"
    );

    let mut state = Placing {
        pool,
        keyring,
        data_dir,
        instance,
        registration,
        max_tenants,
        rebalance,
        held: BTreeMap::new(),
        leaving: BTreeSet::new(),
        leaves: tokio::task::JoinSet::new(),
        leave_names: std::collections::HashMap::new(),
        planner: Planner::default(),
        last_rebalance: Instant::now(),
        last_hints: None,
    };
    let (tenant_del_stop_tx, mut tenant_del_stop_rx) = tokio::sync::watch::channel(false);
    let tenant_del_task = intentd_server::object_storage::tenant_deletion_target().map(
        |(backend, include_cloud, include_static)| {
            let runner = Arc::new(
                intentd_server::object_storage::TenantObjectDeletionRunner::new(
                    state.pool.clone(),
                    backend,
                    intentd_server::object_storage::TenantObjectDeletionConfig::new(
                        state.instance.clone(),
                    )
                    .with_placement_kinds(include_cloud, include_static),
                ),
            );
            tokio::spawn(async move {
                runner
                    .serve(async move {
                        let _ = tenant_del_stop_rx.changed().await;
                    })
                    .await;
            })
        },
    );
    let (stopped_tx, mut stopped) = tokio::sync::mpsc::unbounded_channel::<(String, i64)>();
    let mut tick = tokio::time::interval(PLACEMENT_TICK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let nudged = async {
            match nudges.as_mut() {
                Some(rx) => rx.recv().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = tick.tick() => {}
            got = nudged => {
                if got.is_none() {
                    nudges = None;
                    continue;
                }
            }
            Some((tenant, epoch)) = stopped.recv() => {
                state.on_stopped(&tenant, epoch, &listeners, &mut cluster_reverse).await;
                continue;
            }
            Some(done) = state.leaves.join_next_with_id(), if !state.leaves.is_empty() => {
                state.on_left(done);
                continue;
            }
            () = &mut shutdown => break,
        }
        let halt = std::sync::atomic::AtomicBool::new(false);
        let pass = state.step(
            &listeners,
            &mut cluster_reverse,
            &stopped_tx,
            &mut stopped,
            &halt,
        );
        tokio::pin!(pass);
        let stopping = tokio::select! {
            () = &mut pass => false,
            () = &mut shutdown => {
                // Immediately flip `/ready` to 503 draining while any in-flight claim finishes.
                listeners.mark_draining();
                // The pass claims nothing more; the claim in flight gets a
                // short grace.
                halt.store(true, std::sync::atomic::Ordering::Relaxed);
                if tokio::time::timeout(CLAIM_GRACE, pass).await.is_err() {
                    tracing::warn!("placement: the claim in flight did not finish in time; its lease lapses after its TTL");
                }
                true
            }
        };
        if stopping {
            break;
        }
    }

    // Drain: flip readiness to 503 immediately so kubelet removes the pod from
    // rotation before placement drain, deregistration, and listener shutdown.
    listeners.mark_draining();
    // Peers stop ranking this server, then see its hints name no
    // live server once it deregisters, and claim each tenant once its lease
    // is released.
    tracing::info!(
        tenants = state.held.len(),
        "draining: handing every tenant off"
    );
    let load = state.load(true);
    if let Ok(Err(error)) = tokio::time::timeout(
        RECORD_BUDGET,
        set_server_process_placement(&state.pool, &state.registration, load),
    )
    .await
    {
        tracing::warn!(%error, "could not mark this server draining");
    }
    deregister_process(&mut keeper).await;
    let _ = tenant_del_stop_tx.send(true);
    if let Some(task) = tenant_del_task {
        let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    }
    cluster_reverse.stop_all().await;
    listeners.stop().await;
    state.stop_all().await;
    Ok(ExitCode::SUCCESS)
}

/// The placement loop's state.
struct Placing {
    pool: PgPool,
    keyring: Arc<SecretKeyring>,
    data_dir: std::path::PathBuf,
    instance: String,
    registration: ServerProcessRegistration,
    max_tenants: u32,
    rebalance: Duration,
    held: BTreeMap<String, Held>,
    /// Tenants being handed off or closed: still counted against the
    /// capacity and never claimed until their lease is released.
    leaving: BTreeSet<String>,
    /// The leave tasks in flight, reaped by the loop as each ends.
    leaves: tokio::task::JoinSet<()>,
    /// Which tenant each leave task stops, to clear `leaving` even when the
    /// task panicked.
    leave_names: std::collections::HashMap<tokio::task::Id, String>,
    planner: Planner,
    last_rebalance: Instant,
    last_hints: Option<Instant>,
}

impl Placing {
    fn load(&self, draining: bool) -> PlacementLoad {
        let served = self.held.len() + self.leaving.len();
        PlacementLoad {
            max_tenants: self.max_tenants,
            served_tenants: u32::try_from(served).unwrap_or(u32::MAX),
            draining,
        }
    }

    /// A held tenant's work stopped on its own (its lease was lost): unmount
    /// it. Its lease is not ours to release.
    async fn on_stopped(
        &mut self,
        tenant: &str,
        epoch: i64,
        listeners: &intentd_server::listen::MultiTenantListener,
        cluster_reverse: &mut ClusterReverseHandles,
    ) {
        if self.held.get(tenant).is_none_or(|held| held.epoch != epoch) {
            return;
        }
        self.held.remove(tenant);
        cluster_reverse.detach(tenant).await;
        listeners.unmount_tenant(tenant).await;
        tracing::info!(tenant = %tenant, epoch, "placement: stopped serving tenant");
        if let Ok(id) = TenantId::new(tenant) {
            let _ = clear_holder_hint(&self.pool, &self.instance, &id).await;
        }
    }

    /// A leave task ended: the tenant no longer counts against the
    /// capacity. A panicked one is logged; its lease lapses after its TTL
    /// if it was not released.
    fn on_left(&mut self, done: Result<(tokio::task::Id, ()), tokio::task::JoinError>) {
        let id = match &done {
            Ok((id, ())) => *id,
            Err(error) => error.id(),
        };
        let Some(tenant) = self.leave_names.remove(&id) else {
            return;
        };
        if let Err(error) = done {
            tracing::error!(tenant, %error, "placement: stopping the tenant failed; its lease lapses after its TTL");
        }
        self.leaving.remove(&tenant);
    }

    /// Handle every stop message already queued ([`Self::on_stopped`]).
    async fn reap_stopped(
        &mut self,
        queue: &mut tokio::sync::mpsc::UnboundedReceiver<(String, i64)>,
        listeners: &intentd_server::listen::MultiTenantListener,
        cluster_reverse: &mut ClusterReverseHandles,
    ) {
        while let Ok((tenant, epoch)) = queue.try_recv() {
            self.on_stopped(&tenant, epoch, listeners, cluster_reverse)
                .await;
        }
    }

    /// One placement pass over a fresh snapshot.
    async fn step(
        &mut self,
        listeners: &intentd_server::listen::MultiTenantListener,
        cluster_reverse: &mut ClusterReverseHandles,
        stopped: &tokio::sync::mpsc::UnboundedSender<(String, i64)>,
        queue: &mut tokio::sync::mpsc::UnboundedReceiver<(String, i64)>,
        halt: &std::sync::atomic::AtomicBool,
    ) {
        self.reap_stopped(queue, listeners, cluster_reverse).await;
        let read = tokio::try_join!(
            tenant_placements(&self.pool),
            live_placement_processes(&self.pool, ROUTER_PROTOCOL_VERSION),
        );
        let (rows, processes) = match read {
            Ok(read) => read,
            Err(error) => {
                tracing::warn!(%error, "placement: could not read the placement tables; next tick retries");
                return;
            }
        };
        let rows: Vec<RowView> = rows
            .into_iter()
            .map(|row| RowView {
                tenant: row.tenant,
                status: match row.status {
                    PlacementStatus::Active => RowStatus::Active,
                    PlacementStatus::Suspended => RowStatus::Suspended,
                    PlacementStatus::Deleted => RowStatus::Deleted,
                },
                holder_hint: row.holder_hint,
                hint_age: row.hint_age,
            })
            .collect();
        let processes: Vec<ProcessView> = processes
            .into_iter()
            .map(|p| ProcessView {
                instance_id: p.instance_id,
                max_tenants: p.load.max_tenants,
                served_tenants: p.load.served_tenants,
                draining: p.load.draining,
            })
            .collect();
        let now = Instant::now();

        // Suspended, deleted or vanished tenants first, then one rebalance.
        let me = self.instance.clone();
        let held: BTreeSet<String> = self.held.keys().cloned().collect();
        let unplaced = intentd_server::placement::to_unmount(&Snapshot {
            me: &me,
            max_tenants: self.max_tenants,
            draining: false,
            served: &held,
            processes: &processes,
            rows: &rows,
        });
        for tenant in unplaced {
            self.leave(&tenant, StopMode::Close, listeners, cluster_reverse)
                .await;
        }
        if now.saturating_duration_since(self.last_rebalance) >= self.rebalance {
            let held: BTreeSet<String> = self.held.keys().cloned().collect();
            let snapshot = Snapshot {
                me: &me,
                max_tenants: self.max_tenants,
                draining: false,
                served: &held,
                processes: &processes,
                rows: &rows,
            };
            let picked = intentd_server::placement::rebalance_pick(&snapshot);
            if let Some(tenant) = picked {
                tracing::info!(
                    tenant,
                    served = held.len(),
                    target = intentd_server::placement::target_load(&snapshot),
                    "placement: handing a tenant off to rebalance"
                );
                self.last_rebalance = now;
                self.leave(&tenant, StopMode::Handoff, listeners, cluster_reverse)
                    .await;
            }
        }

        // Then claims, counting the tenants still leaving.
        let busy: BTreeSet<String> = self
            .held
            .keys()
            .chain(self.leaving.iter())
            .cloned()
            .collect();
        let snapshot = Snapshot {
            me: &me,
            max_tenants: self.max_tenants,
            draining: false,
            served: &busy,
            processes: &processes,
            rows: &rows,
        };
        let claims = self.planner.claims(&snapshot, now);
        let mut claimed = false;
        for tenant in claims {
            if halt.load(std::sync::atomic::Ordering::Relaxed) {
                break;
            }
            // A tenant that lost its lease meanwhile unmounts before the
            // next claim, not after the whole pass.
            self.reap_stopped(queue, listeners, cluster_reverse).await;
            if self
                .claim(&tenant, listeners, cluster_reverse, stopped)
                .await
            {
                self.planner.claimed(&tenant);
                claimed = true;
            } else {
                self.planner.claim_failed(&tenant, Instant::now());
            }
        }

        let hints_due = claimed
            || self
                .last_hints
                .is_none_or(|at| now.saturating_duration_since(at) >= HINT_REFRESH);
        if hints_due && !self.held.is_empty() {
            let tenants: Vec<String> = self.held.keys().cloned().collect();
            match tokio::time::timeout(
                RECORD_BUDGET,
                record_holder_hints(&self.pool, &self.instance, &tenants),
            )
            .await
            {
                Ok(Ok(_)) => self.last_hints = Some(now),
                Ok(Err(error)) => {
                    tracing::warn!(%error, "placement: could not record holder hints");
                }
                Err(_) => tracing::warn!("placement: recording holder hints timed out"),
            }
        }
        let load = self.load(false);
        if let Ok(Err(error)) = tokio::time::timeout(
            RECORD_BUDGET,
            set_server_process_placement(&self.pool, &self.registration, load),
        )
        .await
        {
            tracing::warn!(%error, "placement: could not record this server's load");
        }
    }

    /// Claim and mount `tenant`; whether this server now serves it.
    async fn claim(
        &mut self,
        tenant: &str,
        listeners: &intentd_server::listen::MultiTenantListener,
        cluster_reverse: &mut ClusterReverseHandles,
        stopped: &tokio::sync::mpsc::UnboundedSender<(String, i64)>,
    ) -> bool {
        // The row's kind decides cloud hardening. Read fresh at the claim
        // and fail closed: a tenant whose kind can't be read is not
        // claimed, never served as self-hosted by default.
        let kind = match TenantId::new(tenant) {
            Ok(id) => match tenant_placement(&self.pool, &id).await {
                Ok(Some(row)) => row.kind.tenant_kind(),
                Ok(None) => {
                    tracing::debug!(tenant, "placement: {UNPLACED}; not claimed");
                    return false;
                }
                Err(error) => {
                    tracing::warn!(tenant, %error, "placement: could not read the tenant's kind; not claimed");
                    return false;
                }
            },
            Err(error) => {
                tracing::warn!(tenant, %error, "placement: invalid tenant id; not claimed");
                return false;
            }
        };
        let opened = try_serve_tenant_with_kind(
            self.pool.clone(),
            tenant,
            &self.data_dir,
            &self.instance,
            LeaseTiming::default(),
            self.keyring.clone(),
            orchestrator_token(),
            kind,
        )
        .await;
        let mut served = match opened {
            Ok(Serving::Served(served)) => *served,
            Ok(Serving::Held(held)) => {
                tracing::debug!(tenant, owner = %held.owner, "placement: the tenant is held; not claimed");
                return false;
            }
            Err(error) => {
                tracing::warn!(tenant, %error, "placement: could not claim the tenant");
                return false;
            }
        };
        let epoch = served.lease().epoch();
        tracing::info!(tenant = %tenant, epoch, kind = kind.as_str(), "placement: serving tenant");
        let (done_tx, done) = tokio::sync::oneshot::channel();
        let name = tenant.to_owned();
        let tx = stopped.clone();
        served.watch_report(move |report| {
            tracing::warn!(tenant = %name, reason = %report.reason, "tenant stopped");
            if is_fatal(&report) {
                tracing::error!(tenant = %name, overran = ?report.overran, "a self-fence step overran: exiting so no work outlives the lease");
                std::process::exit(FENCE_OVERRAN_EXIT);
            }
            let _ = tx.send((name, epoch));
            let _ = done_tx.send(());
        });
        cluster_reverse
            .attach(tenant, served.services().store().clone(), served.reverse())
            .await;
        if let Err(error) = mount_owner(&self.pool, &self.keyring, listeners, &served).await {
            cluster_reverse.detach(tenant).await;
            tracing::error!(tenant, %error, "placement: the claimed tenant could not mount; it stops and gives its lease back");
            served.fence().fire("its client listeners did not start");
            let _ = done.await;
            tracing::info!(tenant = %tenant, epoch, "placement: stopped serving tenant");
            release(&served, StopMode::Handoff).await;
            return false;
        }
        self.held.insert(
            tenant.to_owned(),
            Held {
                served,
                epoch,
                done,
            },
        );
        true
    }

    /// Stop serving `tenant`: unmount it now, then on a task of its own
    /// drain it, (on a close) close it, fire its fence, wait for its work
    /// to stop and release its lease, closed or open (`mode`).
    async fn leave(
        &mut self,
        tenant: &str,
        mode: StopMode,
        listeners: &intentd_server::listen::MultiTenantListener,
        cluster_reverse: &mut ClusterReverseHandles,
    ) {
        let Some(held) = self.held.remove(tenant) else {
            return;
        };
        cluster_reverse.detach(tenant).await;
        listeners.unmount_tenant(tenant).await;
        self.leaving.insert(tenant.to_owned());
        let pool = self.pool.clone();
        let instance = self.instance.clone();
        let name = tenant.to_owned();
        let task = self.leaves.spawn(async move {
            stop_one(held, mode).await;
            if let Ok(id) = TenantId::new(&name) {
                let _ = clear_holder_hint(&pool, &instance, &id).await;
            }
        });
        self.leave_names.insert(task.id(), tenant.to_owned());
    }

    /// The drain: let every leave in flight finish, then hand every held
    /// tenant off together.
    async fn stop_all(mut self) {
        let streams = intent_services::host_exec_stream::registry();
        let held: Vec<Held> = std::mem::take(&mut self.held).into_values().collect();
        let mut drains = tokio::task::JoinSet::new();
        for h in &held {
            drains.spawn(h.served.drain(Some(streams)));
        }
        if tokio::time::timeout(DRAIN_BUDGET, async {
            while drains.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            tracing::error!(
                budget_ms = DRAIN_BUDGET.as_millis(),
                "draining the tenants timed out; their fences refuse the rest"
            );
            drains.detach_all();
        }
        let mut stops = tokio::task::JoinSet::new();
        for h in held {
            let ours = h.served.fence().fire(HANDING_OFF);
            let pool = self.pool.clone();
            let instance = self.instance.clone();
            stops.spawn(async move {
                let Held {
                    served,
                    epoch,
                    done,
                } = h;
                let _ = done.await;
                tracing::info!(
                    tenant = %served.tenant(),
                    epoch,
                    "placement: stopped serving tenant"
                );
                if ours {
                    release(&served, StopMode::Handoff).await;
                    if let Ok(id) = TenantId::new(served.tenant()) {
                        let _ = tokio::time::timeout(
                            RECORD_BUDGET,
                            clear_holder_hint(&pool, &instance, &id),
                        )
                        .await;
                    }
                }
            });
        }
        while stops.join_next().await.is_some() {}
        while self.leaves.join_next().await.is_some() {}
    }
}

/// Stop one held tenant (see [`Placing::leave`]).
async fn stop_one(held: Held, mode: StopMode) {
    let Held {
        served,
        epoch,
        done,
    } = held;
    let tenant = served.tenant().to_owned();
    if tokio::time::timeout(DRAIN_BUDGET, served.drain(None))
        .await
        .is_err()
    {
        tracing::error!(
            tenant,
            "draining the tenant timed out; its fence refuses the rest"
        );
    }
    let reason = match mode {
        StopMode::Close => {
            if tokio::time::timeout(CLOSE_BUDGET, served.close())
                .await
                .is_err()
            {
                tracing::error!(
                    tenant,
                    "closing the tenant timed out; its fence refuses this process's writes"
                );
            }
            UNPLACED
        }
        StopMode::Handoff => REBALANCING,
    };
    let ours = served.fence().fire(reason);
    let _ = done.await;
    tracing::info!(tenant = %tenant, epoch, "placement: stopped serving tenant");
    if ours {
        release(&served, mode).await;
    }
}
