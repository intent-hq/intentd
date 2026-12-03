//! The request-write scope (stateless replicas, stage C): a task-local
//! marker the router sets around the dispatch of an allow-listed client RPC
//! (`intent-transport`'s `request_role`). While it is set:
//!
//! - a Postgres write through an owner store handle takes the request fence
//!   instead of the owner fence, and owner-only store work (tenant and store
//!   lease writes, machine link ownership rows) refuses with
//!   `Error::NotOwner`, as on a request handle (`intent-store`, `WriteRole`);
//! - the process-local gates that do not hold across processes call
//!   [`owner_local`], the tripwire: it records the gate in the scope's
//!   [`ScopeLog`] and warns once per gate, so tests can fail on a hit and
//!   production shows which allow-listed method still reaches one.
//!
//! `SQLite` (one daemon per database) only records the writes it opens.
//!
//! A service's process-local state is wrapped in [`ProcessLocal`], so every
//! access to it under the scope is a tripwire hit; an inventory test in
//! `intent-services` (`request_role_inventory`) classifies every `Services`
//! field, as `tenant_registry::request_role_inventory` does for the
//! Postgres store's tenant state. Not covered: the feature crates' state,
//! the agent manager's own maps, and a handle taken out of a
//! `ProcessLocal` before the scope (recorded when taken, not when used).
//!
//! The scope is set in one place, the router; services must not branch on
//! it. A task spawned from inside the scope does not inherit it: its writes
//! run as the owner, so [`crate::spawn_daemon`],
//! [`crate::caller::spawn_with_current_caller`] and [`crate::spawn_detached`]
//! count as tripwire hits, and a source lint (`caller_binding_lint`) keeps
//! raw spawns out of `intent-services` and `intent-store`.
//! See `docs/ARCHITECTURE.md` (monorepo), "Owner work vs request writes".

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// What one request-write scope did, for tests and the tripwire.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScopeCounts {
    /// Store write transactions opened (or attempted) under the scope.
    pub writes_opened: u32,
    /// Owner-only store work reached under the scope, each refused with
    /// `NotOwner`; the description of each.
    pub owner_writes: Vec<String>,
    /// Process-local gates reached under the scope ([`owner_local`]), in
    /// order, repeats included.
    pub owner_local: Vec<&'static str>,
    /// Owner-local state an allow-listed method still hands work to, accepted
    /// for stage C ([`accepted_owner_local`], one of [`ACCEPTED_OWNER_LOCAL`]),
    /// in order, repeats included.
    pub accepted: Vec<&'static str>,
}

/// Owner-local state that request-safe methods may still reach, with why
/// it is correct and what a replica (stage D: a process serving the tenant
/// without its lease, `Services::is_replica`) does instead. On the owner,
/// every agent runs and every setup opens in this process, so this state
/// sees all of it. Each entry is listed, never silent; the replica's own
/// rerun of every request-safe fixture (`request_safe_methods_run_on_a_replica`)
/// allows only `event_writer`, `event_fanout` and `line_attribution_recompute`
/// there.
pub const ACCEPTED_OWNER_LOCAL: &[(&str, &str)] = &[
    (
        "event_writer",
        "the event bus hands a durable event to its writer task, which appends it as the \
         owner outside the scope (on a replica, as a request write of that process). \
         Replica-safe: the row reaches the shared log either way. Moving the append into \
         the request's own write waits for the cross-process event fabric",
    ),
    (
        "event_fanout",
        "the event bus fans an event out to this process's subscribers (and the machine's \
         home relay) only. Replica-safe with a limit (events are request-reply only): a \
         replica's clients see that replica's events, other processes' clients read the \
         durable rows (`event.query`, `events_after`); transient events (discussions, \
         presence) are not replayed. A cross-process fabric lifts the limit",
    ),
    (
        "agent_activity",
        "on the owner, replies read the live agent activity (running agents and the idle \
         grace window) through `workspace_activity` (`ProcessLocal::accepted_read`); writes \
         to it still trip. A replica runs no agents and never reads it: its replies \
         (`Services::reply_activity`) derive activity from the stored session state the \
         owner's runtime writes at each turn's start and end, which has no grace window \
         and lags by that write",
    ),
    (
        "display_status_cache",
        "the derived-status caches (displayStatus, waiting, running) decide whether a \
         transition event is emitted from this process's last observation. Only the \
         owner, which runs the agents, keeps them: a replica neither seeds nor records a \
         baseline and emits no transition, and the owner's next compute catches its \
         writes up (accepted lag). A replica's rows reply `scriptsRunning` and \
         `backgroundTasksRunning` false (it runs neither)",
    ),
    (
        "line_attribution_recompute",
        "a note content write schedules this process's debounced recompute of the note's \
         line attribution (derived data; the recompute is store-only, like the request-safe \
         `note.lineAttribution.computeNow`). The debounce and the shutdown drain are per \
         process. Replica-safe: a replica recomputes after its own writes, and the write \
         is guarded by the note content the recompute read \
         (`upsert_note_line_attribution_if_content`), so of two processes' recomputes an \
         older one never replaces a newer edit's attribution",
    ),
    (
        "agent_attention",
        "on the owner, the displayStatus derivation reads this process's parked attention \
         surfacings (`deferred_attention`) and the agents waiting on a secret request \
         (`secret_vault`), through `ProcessLocal::accepted_read`; writes to either still \
         trip. A replica runs no agents and reads neither: its derivation leaves both out \
         (documented), while the stored attention rows and question markers still count",
    ),
    (
        "settings_snapshot",
        "on a daemon whose settings are its `config.toml` (one process), \
         `workspace.members.add` reads the guest cap (`sharing.maxGuestsPerWorkspace`) \
         from this process's settings snapshot (`members_add_guest_cap`, a \
         `ProcessLocal::accepted_read` on `settings_registry`); every other access to the \
         registry, other readers of the cap included, still trips. On a store that keeps \
         the tenant's settings document (an orchestrator tenant, owner and replicas \
         alike) the add reads the cap from the document inside its own write, under the \
         tenant writer lock a settings write also takes, and never reaches this gate",
    ),
    (
        "home_setup_status",
        "on the owner, the workspace row a request-safe workspace write replies with \
         carries its home's setup status from this process's `home_setups` \
         (`attach_workspace_membership`, a `ProcessLocal::accepted_read`); every other \
         access, the setup's own updates included, still trips. A replica opens no home \
         and never reads it: its rows carry no setup in progress (documented); the \
         owner's events carry it",
    ),
    (
        "app_session",
        "`app.storage.set` and `app.storage.delete` check the calling app's session in this \
         process's session table and hold this process's storage gate (`storage_apps`, a \
         `ProcessLocal::accepted_read` on `apps`); every other access to the apps state \
         still trips. The session is bound to the connection the call arrives on, so it is \
         in this process. An uninstall, revoke or bundle update in any process is caught \
         by the write's own grant check (the stored record must still approve the \
         session's bundle), under the tenant writer lock. The check binds the bundle \
         and its approval, not the install or the granted features: a session survives \
         a reinstall and re-approval of the same bundle, or an approval that narrows \
         features or level, so a later request-safe app method that checks features must \
         check them in its write too. A replica opens no app session and refuses both \
         methods (method routing); ending sessions in every process waits until replicas \
         can open sessions",
    ),
];

/// The log one scope writes; clones share it.
#[derive(Debug, Clone, Default)]
pub struct ScopeLog {
    counts: Arc<Mutex<ScopeCounts>>,
    /// Record without warning: the inner log of an [`accepted_handoff`],
    /// whose declared bookkeeping is part of the hand-off.
    quiet: bool,
    /// The replica this scope dispatches for ([`ScopeLog::for_replica`]):
    /// its running totals, and every hit is an error there.
    replica: Option<Arc<ReplicaScopeTotals>>,
}

/// What every request-write scope of one replica did, added up for the
/// replica's lifetime (stage D, replica mode). A replica dispatches every
/// call inside a scope ([`ScopeLog::for_replica`]), so these say how many
/// calls ran, how many store writes they opened, and how often one reached
/// owner-only store work or a process-local gate: both are errors on a
/// replica, which holds no owner state, and tests require them to stay 0.
#[derive(Debug, Default)]
pub struct ReplicaScopeTotals {
    dispatches: AtomicU64,
    writes_opened: AtomicU64,
    owner_writes: AtomicU64,
    owner_local: AtomicU64,
    accepted: Mutex<BTreeMap<&'static str, u64>>,
}

/// A point-in-time copy of a replica's [`ReplicaScopeTotals`]; two of them
/// subtract ([`ReplicaScopeSnapshot::since`]) into what the calls between
/// them did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReplicaScopeSnapshot {
    /// Calls dispatched inside a replica scope.
    pub dispatches: u64,
    /// Store write transactions they opened (or attempted).
    pub writes_opened: u64,
    /// Owner-only store work they reached (each refused with `NotOwner`).
    pub owner_writes: u64,
    /// Process-local gates they reached ([`owner_local`]).
    pub owner_local: u64,
    /// The accepted owner-local gates they handed work to
    /// ([`accepted_owner_local`]), with how often; gates never reached are
    /// absent.
    pub accepted: BTreeMap<&'static str, u64>,
}

impl ReplicaScopeSnapshot {
    /// What happened between `earlier` and this snapshot of the same
    /// replica's totals.
    #[must_use]
    pub fn since(&self, earlier: &Self) -> Self {
        let accepted = self
            .accepted
            .iter()
            .filter_map(|(gate, count)| {
                let before = earlier.accepted.get(gate).copied().unwrap_or(0);
                let added = count.saturating_sub(before);
                (added > 0).then_some((*gate, added))
            })
            .collect();
        Self {
            dispatches: self.dispatches.saturating_sub(earlier.dispatches),
            writes_opened: self.writes_opened.saturating_sub(earlier.writes_opened),
            owner_writes: self.owner_writes.saturating_sub(earlier.owner_writes),
            owner_local: self.owner_local.saturating_sub(earlier.owner_local),
            accepted,
        }
    }
}

impl ReplicaScopeTotals {
    /// A copy of every total, for a difference across calls
    /// ([`ReplicaScopeSnapshot::since`]).
    #[must_use]
    pub fn snapshot(&self) -> ReplicaScopeSnapshot {
        ReplicaScopeSnapshot {
            dispatches: self.dispatches(),
            writes_opened: self.writes_opened(),
            owner_writes: self.owner_writes(),
            owner_local: self.owner_local(),
            accepted: self.accepted(),
        }
    }

    /// The accepted owner-local gates they handed work to, with how often.
    #[must_use]
    pub fn accepted(&self) -> BTreeMap<&'static str, u64> {
        self.accepted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Calls dispatched inside a replica scope.
    #[must_use]
    pub fn dispatches(&self) -> u64 {
        self.dispatches.load(Ordering::Relaxed)
    }

    /// Store write transactions they opened (or attempted).
    #[must_use]
    pub fn writes_opened(&self) -> u64 {
        self.writes_opened.load(Ordering::Relaxed)
    }

    /// Owner-only store work they reached (each refused with `NotOwner`).
    #[must_use]
    pub fn owner_writes(&self) -> u64 {
        self.owner_writes.load(Ordering::Relaxed)
    }

    /// Process-local gates they reached ([`owner_local`]).
    #[must_use]
    pub fn owner_local(&self) -> u64 {
        self.owner_local.load(Ordering::Relaxed)
    }
}

impl ScopeLog {
    /// A fresh scope for one call a replica dispatches, adding to the
    /// replica's `totals` (and counting the call). Owner-only store work and
    /// process-local gates reached under it log at ERROR, every time.
    #[must_use]
    pub fn for_replica(totals: Arc<ReplicaScopeTotals>) -> Self {
        totals.dispatches.fetch_add(1, Ordering::Relaxed);
        Self {
            replica: Some(totals),
            ..Self::default()
        }
    }

    /// What the scope did so far.
    #[must_use]
    pub fn counts(&self) -> ScopeCounts {
        self.lock().clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ScopeCounts> {
        // Only counters are written under the lock: a poisoned one is safe.
        self.counts.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

tokio::task_local! {
    static REQUEST_WRITE: ScopeLog;
}

/// The gates [`owner_local`] already warned about in this process.
static WARNED: Mutex<BTreeSet<&'static str>> = Mutex::new(BTreeSet::new());

/// Run `f` inside a request-write scope that logs to `log`.
///
/// Returns the scope future directly rather than being an `async fn`, like
/// [`crate::with_caller`]: a wrapper would hold `f` twice and double the
/// size of the request futures it wraps.
pub fn scope<F: Future>(log: ScopeLog, f: F) -> impl Future<Output = F::Output> {
    REQUEST_WRITE.scope(log, f)
}

/// Whether the current task runs inside a request-write scope. For the
/// store's fence and the tripwire only: services must not branch on it.
#[doc(hidden)]
#[must_use]
pub fn is_set() -> bool {
    REQUEST_WRITE.try_with(|_| ()).is_ok()
}

/// Record a store write transaction opened under the scope; a no-op outside
/// one.
#[doc(hidden)]
pub fn record_write_opened() {
    let _ = REQUEST_WRITE.try_with(|log| {
        let mut counts = log.lock();
        counts.writes_opened = counts.writes_opened.saturating_add(1);
        if let Some(totals) = &log.replica {
            totals.writes_opened.fetch_add(1, Ordering::Relaxed);
        }
    });
}

/// Record owner-only store work (`what`) reached under the scope; a no-op
/// outside one. The store refuses it with `NotOwner`.
#[doc(hidden)]
pub fn record_owner_write(what: &str) {
    let _ = REQUEST_WRITE.try_with(|log| {
        log.lock().owner_writes.push(what.to_owned());
        if let Some(totals) = &log.replica {
            totals.owner_writes.fetch_add(1, Ordering::Relaxed);
            tracing::error!(
                what,
                "a replica reached owner-only store work; it was refused"
            );
        }
    });
}

/// Record that the current request hands work to accepted owner-local state
/// `gate` (one of [`ACCEPTED_OWNER_LOCAL`]); a no-op outside a scope. Never
/// warns: the list is the record. Tests require every such hit to be listed.
///
/// # Panics
/// In debug builds, when `gate` is not listed in [`ACCEPTED_OWNER_LOCAL`].
pub fn accepted_owner_local(gate: &'static str) {
    debug_assert!(
        ACCEPTED_OWNER_LOCAL.iter().any(|(name, _)| *name == gate),
        "{gate} is not in ACCEPTED_OWNER_LOCAL"
    );
    let _ = REQUEST_WRITE.try_with(|log| {
        log.lock().accepted.push(gate);
        if let Some(totals) = &log.replica {
            *totals
                .accepted
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(gate)
                .or_default() += 1;
        }
    });
}

/// The tripwire: `gate` is process-local (it orders work only inside this
/// process), so a request write that reaches it is not yet safe across
/// processes. Under a scope, record it and warn the first time this
/// process sees `gate` hit (not for the declared bookkeeping of an
/// [`accepted_handoff`]); outside a scope, do nothing.
pub fn owner_local(gate: &'static str) {
    let Ok((quiet, replica)) = REQUEST_WRITE.try_with(|log| {
        log.lock().owner_local.push(gate);
        (log.quiet, log.replica.clone())
    }) else {
        return;
    };
    if quiet {
        return;
    }
    // A replica holds no owner state: every hit is an error there.
    if let Some(totals) = replica {
        totals.owner_local.fetch_add(1, Ordering::Relaxed);
        tracing::error!(
            gate,
            "a replica reached a process-local gate; its state there is not the tenant's"
        );
        return;
    }
    let first = WARNED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(gate);
    if first {
        tracing::warn!(
            gate,
            "a request write reached a process-local gate; it is not yet safe across processes"
        );
    }
}

/// Run `f`, the synchronous part of handing a request's work to accepted
/// owner-local machinery `gate` (one of [`ACCEPTED_OWNER_LOCAL`]): its
/// bookkeeping and the task it spawns. Under a scope this records `gate`
/// as accepted. The process-local gates `f` reaches that are named in
/// `bookkeeping` are part of that hand-off, so they are not recorded as
/// [`owner_local`] hits; any other gate `f` reaches still is, so the
/// hand-off cannot hide a gate it does not declare. A write `f` opens is
/// still recorded. Outside a scope it just runs `f`.
///
/// # Panics
/// In debug builds, when `gate` is not listed in [`ACCEPTED_OWNER_LOCAL`].
pub fn accepted_handoff<R>(
    gate: &'static str,
    bookkeeping: &[&'static str],
    f: impl FnOnce() -> R,
) -> R {
    let Ok(outer) = REQUEST_WRITE.try_with(Clone::clone) else {
        return f();
    };
    accepted_owner_local(gate);
    // Quiet: a declared gate must not warn; an undeclared one warns below,
    // when it is recorded as the request's own hit.
    // It adds its writes to the replica's totals itself; its gate hits are
    // quiet, and the undeclared ones are recorded on `outer` below.
    let inner = ScopeLog {
        quiet: true,
        replica: outer.replica.clone(),
        ..ScopeLog::default()
    };
    let out = REQUEST_WRITE.sync_scope(inner.clone(), f);
    let inner = inner.counts();
    let undeclared: Vec<_> = inner
        .owner_local
        .into_iter()
        .filter(|hit| !bookkeeping.contains(hit))
        .collect();
    {
        let mut outer = outer.lock();
        outer.writes_opened += inner.writes_opened;
        outer.owner_writes.extend(inner.owner_writes);
        outer.accepted.extend(inner.accepted);
    }
    // Recorded (and warned about) as the request's own hits.
    REQUEST_WRITE.sync_scope(outer, || undeclared.into_iter().for_each(owner_local));
    out
}

/// `f`, inside the current task's request-write scope when there is one:
/// for a task spawned to finish the request's own work, which its caller
/// awaits (the store's commit task), so that work still runs, and logs, as
/// the request. Outside a scope it is `f` as is.
pub fn carry<F: Future>(f: F) -> impl Future<Output = F::Output> {
    // Not quiet: work carried out of an accepted hand-off is not its
    // bookkeeping, so a gate it reaches later warns.
    let log = REQUEST_WRITE
        .try_with(|log| ScopeLog {
            quiet: false,
            ..log.clone()
        })
        .ok();
    async move {
        match log {
            Some(log) => REQUEST_WRITE.scope(log, f).await,
            None => f.await,
        }
    }
}

/// Process-local state of a long-lived service part, behind the tripwire:
/// every access (each [`Deref`](std::ops::Deref)) inside a request-write
/// scope records the state's gate, through [`owner_local`] or, for state
/// made with [`ProcessLocal::accepted`], [`accepted_owner_local`]. Outside a
/// scope an access costs one task-local lookup.
///
/// Wrapping the field, rather than calling the tripwire at chosen entry
/// points, means no access path can miss it. Clones share the state, like
/// the `Arc` it replaces, and the handle is one pointer wide.
pub struct ProcessLocal<T>(Arc<Local<T>>);

struct Local<T> {
    gate: &'static str,
    accepted: bool,
    value: T,
}

impl<T> ProcessLocal<T> {
    /// Process-local state named `gate`: a request write that reaches it is
    /// not yet safe across processes.
    pub fn new(gate: &'static str, value: T) -> Self {
        Self(Arc::new(Local {
            gate,
            accepted: false,
            value,
        }))
    }

    /// Process-local state accepted for stage C: `gate` is one of
    /// [`ACCEPTED_OWNER_LOCAL`], which says what stage D needs instead.
    ///
    /// # Panics
    /// When `gate` is not listed in [`ACCEPTED_OWNER_LOCAL`].
    pub fn accepted(gate: &'static str, value: T) -> Self {
        assert!(
            ACCEPTED_OWNER_LOCAL.iter().any(|(name, _)| *name == gate),
            "{gate} is not in ACCEPTED_OWNER_LOCAL"
        );
        Self(Arc::new(Local {
            gate,
            accepted: true,
            value,
        }))
    }

    /// The same gate, of the same kind, over a new value: for a builder
    /// that swaps the state before the service is shared.
    #[must_use]
    pub fn renew(this: &Self, value: T) -> Self {
        Self(Arc::new(Local {
            gate: this.0.gate,
            accepted: this.0.accepted,
            value,
        }))
    }

    /// The state, mutably, while this is its only handle (a builder or a
    /// test, before the service is shared); records nothing.
    pub fn get_mut(this: &mut Self) -> Option<&mut T> {
        Arc::get_mut(&mut this.0).map(|local| &mut local.value)
    }

    /// The state, read under accepted gate `gate` (one of
    /// [`ACCEPTED_OWNER_LOCAL`]) instead of its own: for the one read site
    /// a request-safe method may reach, while every other access, writes
    /// included, still records the state's own gate.
    ///
    /// # Panics
    /// In debug builds, when `gate` is not listed in [`ACCEPTED_OWNER_LOCAL`].
    #[must_use]
    pub fn accepted_read<'a>(this: &'a Self, gate: &'static str) -> &'a T {
        accepted_owner_local(gate);
        &this.0.value
    }

    /// The gate an access records.
    #[must_use]
    pub fn gate(this: &Self) -> &'static str {
        this.0.gate
    }

    /// Whether both handles share one state.
    #[must_use]
    pub fn ptr_eq(this: &Self, other: &Self) -> bool {
        Arc::ptr_eq(&this.0, &other.0)
    }
}

impl<T> Clone for ProcessLocal<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> std::ops::Deref for ProcessLocal<T> {
    type Target = T;

    fn deref(&self) -> &T {
        let local = &*self.0;
        if local.accepted {
            accepted_owner_local(local.gate);
        } else {
            owner_local(local.gate);
        }
        &local.value
    }
}

impl<T> std::fmt::Debug for ProcessLocal<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProcessLocal")
            .field("gate", &self.0.gate)
            .field("accepted", &self.0.accepted)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn process_local_state_records_every_scoped_access() {
        let local = ProcessLocal::new("queues", Mutex::new(0_u32));
        let shown = ProcessLocal::accepted("display_status_cache", 7_u32);
        *local.lock().unwrap() += 1;
        assert_eq!(*shown, 7);
        let log = ScopeLog::default();
        let clone = local.clone();
        scope(log.clone(), async {
            *clone.lock().unwrap() += 1;
            assert_eq!(*shown, 7);
        })
        .await;
        assert_eq!(*local.lock().unwrap(), 2, "clones share the state");
        assert!(ProcessLocal::ptr_eq(&local, &clone));
        assert_eq!(ProcessLocal::gate(&local), "queues");
        let read_log = ScopeLog::default();
        scope(read_log.clone(), async {
            assert_eq!(
                *ProcessLocal::accepted_read(&local, "agent_activity")
                    .lock()
                    .unwrap(),
                2
            );
        })
        .await;
        assert_eq!(read_log.counts().accepted, vec!["agent_activity"]);
        assert!(read_log.counts().owner_local.is_empty());
        let renewed = ProcessLocal::renew(&shown, 8_u32);
        assert!(!ProcessLocal::ptr_eq(&renewed, &shown.clone()));
        assert_eq!(ProcessLocal::gate(&renewed), "display_status_cache");
        let counts = log.counts();
        assert_eq!(counts.owner_local, vec!["queues"]);
        assert_eq!(counts.accepted, vec!["display_status_cache"]);
        assert_eq!(
            std::mem::size_of::<ProcessLocal<HashMapLike>>(),
            std::mem::size_of::<usize>(),
            "one pointer wide, like the Arc it replaces"
        );
    }

    type HashMapLike = std::collections::HashMap<String, Vec<String>>;

    #[test]
    #[should_panic(expected = "not in ACCEPTED_OWNER_LOCAL")]
    fn accepted_state_must_be_listed() {
        let _ = ProcessLocal::accepted("unlisted", ());
    }

    #[tokio::test]
    async fn the_scope_logs_only_inside_it() {
        assert!(!is_set());
        record_write_opened();
        owner_local("outside");
        let log = ScopeLog::default();
        scope(log.clone(), async {
            assert!(is_set());
            record_write_opened();
            record_owner_write("a store lease write");
            owner_local("gate");
            owner_local("gate");
            accepted_owner_local("event_writer");
        })
        .await;
        assert!(!is_set());
        assert_eq!(
            log.counts(),
            ScopeCounts {
                writes_opened: 1,
                owner_writes: vec!["a store lease write".to_owned()],
                owner_local: vec!["gate", "gate"],
                accepted: vec!["event_writer"],
            }
        );
    }

    #[tokio::test]
    async fn a_spawned_task_does_not_inherit_the_scope() {
        let log = ScopeLog::default();
        let inner = scope(log.clone(), async {
            let spawned = tokio::spawn(async { is_set() }).await.unwrap();
            crate::spawn_daemon(async {}).await.unwrap();
            spawned
        })
        .await;
        assert!(!inner, "a spawned task runs outside the scope");
        assert_eq!(log.counts().owner_local, vec!["spawn_daemon"]);
    }

    #[tokio::test]
    async fn a_task_carrying_the_scope_runs_and_logs_as_the_request() {
        let log = ScopeLog::default();
        let inner = scope(log.clone(), async {
            crate::spawn_daemon_carrying_scope(async {
                record_write_opened();
                is_set()
            })
            .await
            .unwrap()
        })
        .await;
        assert!(inner, "the task runs inside the scope");
        let counts = log.counts();
        assert_eq!(counts.writes_opened, 1, "its write is logged: {counts:?}");
        assert!(counts.owner_local.is_empty(), "no tripwire hit: {counts:?}");
        let runtime = tokio::runtime::Handle::current();
        let on = scope(log.clone(), async {
            crate::caller::spawn_detached_on_carrying_scope(&runtime, async { is_set() })
                .await
                .unwrap()
        })
        .await;
        assert!(on);
        assert!(!crate::spawn_daemon_carrying_scope(async { is_set() })
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn an_accepted_handoff_records_its_gate_not_its_bookkeeping() {
        let local = ProcessLocal::new("debouncers", 0_u32);
        let declared = &["debouncers", "spawn_daemon"];
        assert_eq!(
            accepted_handoff("line_attribution_recompute", declared, || *local),
            0
        );
        let log = ScopeLog::default();
        scope(log.clone(), async {
            accepted_handoff("line_attribution_recompute", declared, || {
                let _ = *local;
                drop(crate::spawn_daemon(async {}));
                record_write_opened();
                record_owner_write("an owner write");
            });
            owner_local("after");
        })
        .await;
        assert_eq!(
            log.counts(),
            ScopeCounts {
                writes_opened: 1,
                owner_writes: vec!["an owner write".to_owned()],
                owner_local: vec!["after"],
                accepted: vec!["line_attribution_recompute"],
            }
        );
    }

    #[tokio::test]
    async fn an_accepted_handoff_still_records_an_undeclared_gate() {
        let declared = ProcessLocal::new("debouncers", 0_u32);
        let other = ProcessLocal::new("a_cache", 0_u32);
        let log = ScopeLog::default();
        scope(log.clone(), async {
            accepted_handoff("line_attribution_recompute", &["debouncers"], || {
                let _ = *declared;
                let _ = *other;
            });
        })
        .await;
        let counts = log.counts();
        assert_eq!(counts.owner_local, vec!["a_cache"], "{counts:?}");
        assert_eq!(counts.accepted, vec!["line_attribution_recompute"]);
    }

    /// The tripwire warns (once per gate, in production logs) only for a
    /// gate the request itself reaches: the declared bookkeeping of an
    /// accepted hand-off is part of the hand-off, so it must not warn, while
    /// an undeclared gate inside the hand-off still does.
    #[tokio::test]
    async fn an_accepted_handoff_warns_only_for_an_undeclared_gate() {
        let declared = ProcessLocal::new("handoff_quiet_bookkeeping", 0_u32);
        let other = ProcessLocal::new("handoff_loud_cache", 0_u32);
        scope(ScopeLog::default(), async {
            accepted_handoff(
                "line_attribution_recompute",
                &["handoff_quiet_bookkeeping"],
                || {
                    let _ = *declared;
                    let _ = *other;
                },
            );
        })
        .await;
        let warned = WARNED.lock().unwrap().clone();
        assert!(
            !warned.contains("handoff_quiet_bookkeeping"),
            "declared bookkeeping warned: {warned:?}"
        );
        assert!(warned.contains("handoff_loud_cache"), "{warned:?}");
    }

    /// Work a hand-off carries into a task of its own (`carry`) is not the
    /// hand-off's bookkeeping: a gate it reaches later still warns.
    #[tokio::test]
    async fn work_carried_out_of_a_handoff_still_warns() {
        let carried = REQUEST_WRITE.sync_scope(ScopeLog::default(), || {
            accepted_handoff(
                "line_attribution_recompute",
                &["handoff_carried_gate"],
                || carry(async { owner_local("handoff_carried_gate") }),
            )
        });
        carried.await;
        let warned = WARNED.lock().unwrap().clone();
        assert!(warned.contains("handoff_carried_gate"), "{warned:?}");
    }

    /// A replica's scopes add up into its totals: each call counted once,
    /// its writes (a hand-off's included) and its hits, a quiet hand-off's
    /// declared bookkeeping excepted; the per-call log still records each.
    #[tokio::test]
    async fn replica_scopes_add_up_into_the_replica_totals() {
        let totals = Arc::new(ReplicaScopeTotals::default());
        let first = ScopeLog::for_replica(totals.clone());
        scope(first.clone(), async {
            record_write_opened();
            record_write_opened();
            owner_local("replica_gate");
            record_owner_write("a lease write");
            accepted_handoff("event_writer", &["replica_bookkeeping"], || {
                record_write_opened();
                owner_local("replica_bookkeeping");
            });
        })
        .await;
        let after_first = totals.snapshot();
        let second = ScopeLog::for_replica(totals.clone());
        scope(second.clone(), async {
            record_write_opened();
            accepted_owner_local("event_fanout");
        })
        .await;

        assert_eq!(totals.dispatches(), 2);
        assert_eq!(
            totals.accepted(),
            BTreeMap::from([("event_writer", 1), ("event_fanout", 1)])
        );
        assert_eq!(
            totals.snapshot().since(&after_first),
            ReplicaScopeSnapshot {
                dispatches: 1,
                writes_opened: 1,
                accepted: BTreeMap::from([("event_fanout", 1)]),
                ..ReplicaScopeSnapshot::default()
            },
            "the difference is the second call alone"
        );
        assert_eq!(totals.writes_opened(), 4);
        assert_eq!(totals.owner_local(), 1, "declared bookkeeping is not a hit");
        assert_eq!(totals.owner_writes(), 1);
        let counts = first.counts();
        assert_eq!(counts.writes_opened, 3);
        assert_eq!(counts.owner_local, vec!["replica_gate"]);
        assert_eq!(second.counts().writes_opened, 1);
        // Off a replica nothing reaches the totals.
        scope(ScopeLog::default(), async { record_write_opened() }).await;
        assert_eq!(totals.writes_opened(), 4);
    }
}
