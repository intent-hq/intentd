//! Workspace homes on the machine (monorepo `docs/protocol/node-link.md`,
//! "Workspace homes (nodeProtocol 19)"): the workspace checkout owner of
//! each `homeId` the backend opened here, its setup, and its continuous
//! backup to the workspace's `home/head` and `home/wip`.
//!
//! A home checkout belongs to the workspace, not to an agent: no agent stop
//! removes it. Only its home stop (node-link.md "Home final stop") and the
//! bind-time sweep (a home missing from the hello's `leaseHomes`) do.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{oneshot, watch};

use intent_core::node_link::{
    HomeOpen, HomeOpenOutcome, HomeOpenReply, HomeOrphaned, HomePush, HomePushOutcome,
    HomePushReply, HomeRef, HomeStop, HomeStopAck, HomeStopOutcome, HomeStopReason, JournalBody,
    RecordOwner, SetupCommand, SubmodulePin, HOMES_PROTOCOL, NODE_HOME_UNKNOWN,
    NODE_HOME_UNSUPPORTED,
};
use intent_core::HomeId;
use intent_nodes::journal::JournalEntry;

use super::{codes, lock, InFlightGuard, Runner};
use crate::executor::checkout::HomePush as Pushed;
use crate::executor::setup::{self, SetupOutput, SetupStatus};
use crate::executor::terminals::{HomeTerminals, TermOwner};

/// The latest a `homeOpenReply` may come after its `homeOpen`.
const OPEN_TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// The bound on a synchronous `homePush`.
const PUSH_TIMEOUT: Duration = Duration::from_secs(60);

/// How long after a commit `home/head` is pushed.
const WATCH_INTERVAL: Duration = Duration::from_secs(2);

/// How often a changing checkout's `home/wip` is pushed at least.
const WIP_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// The bound on a home stop's last push.
const STOP_PUSH_TIMEOUT: Duration = Duration::from_secs(60);

/// How long a home stop waits for the home's terminals to end.
pub(super) const STOP_TERMINALS_WAIT: Duration = Duration::from_secs(10);

/// How long a home stop waits for the agents sharing the home to stop; it
/// then gives no ack, and the backend resends it.
pub(super) const STOP_SHARERS_WAIT: Duration = Duration::from_secs(3 * 60);

/// How long after the last writing home call `home/wip` is pushed.
pub(super) const WIP_DEBOUNCE: Duration = Duration::from_secs(2);

/// How often an agent start still waiting for its home's setup logs it.
const SETUP_WAIT_REPORT: Duration = Duration::from_secs(60);

/// The longest an agent start or reopen waits for another operation on the
/// same home: an open of it ends within [`OPEN_TIMEOUT`], plus the removal
/// of a checkout it could not finish.
pub(super) const HOME_WAIT: Duration = Duration::from_secs(6 * 60);

/// One lock per home, held by its open, reopen, push, stop or purge: work on
/// one home never waits on another's. A single runner-wide lock let a stalled
/// fresh checkout hold every launch (intent1, 2026-12-20).
///
/// Each lock knows the operation holding it and those waiting, for the
/// runner's waits in `system.status` (the intent1 hang took hours of log
/// reading to attribute).
#[derive(Default)]
pub(super) struct HomeLocks(Mutex<HashMap<HomeId, Arc<HomeLock>>>);

#[derive(Default)]
pub(super) struct HomeLock {
    mutex: Arc<tokio::sync::Mutex<()>>,
    holder: Mutex<Option<(&'static str, Instant)>>,
    waiters: Mutex<HashMap<u64, (&'static str, Instant)>>,
}

/// A held home lock; clears its holder when dropped.
pub(super) struct HomeGuard {
    _guard: tokio::sync::OwnedMutexGuard<()>,
    lock: Arc<HomeLock>,
}

impl HomeGuard {
    /// Name what the holder now does with the lock.
    pub(super) fn relabel(&self, op: &'static str) {
        if let Some((held, _)) = lock(&self.lock.holder).as_mut() {
            *held = op;
        }
    }
}

impl Drop for HomeGuard {
    fn drop(&mut self) {
        lock(&self.lock.holder).take();
    }
}

/// A listed waiter of a [`HomeLock`], unlisted when dropped (also when the
/// wait is cancelled or times out).
struct Waiting<'a> {
    id: u64,
    lock: &'a HomeLock,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        lock(&self.lock.waiters).remove(&self.id);
    }
}

static NEXT_WAITER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl HomeLock {
    fn held(
        self: &Arc<Self>,
        guard: tokio::sync::OwnedMutexGuard<()>,
        op: &'static str,
    ) -> HomeGuard {
        *lock(&self.holder) = Some((op, Instant::now()));
        HomeGuard {
            _guard: guard,
            lock: self.clone(),
        }
    }

    fn state(&self) -> intent_transport::LockWait {
        let holder = (*lock(&self.holder)).map(|(op, since)| intent_transport::LockHolder {
            op: op.to_owned(),
            held_ms: millis(since.elapsed()),
        });
        let mut waiters: Vec<(&'static str, Instant)> =
            lock(&self.waiters).values().copied().collect();
        waiters.sort_by_key(|(_, since)| *since);
        intent_transport::LockWait {
            holder,
            waiters: waiters
                .into_iter()
                .map(|(op, since)| intent_transport::LockWaiter {
                    op: op.to_owned(),
                    waited_ms: millis(since.elapsed()),
                })
                .collect(),
        }
    }
}

pub(super) fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

impl HomeLocks {
    fn of(&self, home_id: &HomeId) -> Arc<HomeLock> {
        let mut locks = lock(&self.0);
        // An entry only the map holds is neither held nor awaited.
        locks.retain(|_, held| Arc::strong_count(held) > 1);
        locks.entry(home_id.clone()).or_default().clone()
    }

    /// Take `home_id`'s lock for `op` now, if no other operation holds it.
    pub(super) fn try_lock(&self, home_id: &HomeId, op: &'static str) -> Option<HomeGuard> {
        let home = self.of(home_id);
        let guard = home.mutex.clone().try_lock_owned().ok()?;
        Some(home.held(guard, op))
    }

    /// Take `home_id`'s lock for `op`, listed as a waiter until then.
    pub(super) async fn lock(&self, home_id: &HomeId, op: &'static str) -> HomeGuard {
        let home = self.of(home_id);
        if let Ok(guard) = home.mutex.clone().try_lock_owned() {
            return home.held(guard, op);
        }
        let id = NEXT_WAITER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        lock(&home.waiters).insert(id, (op, Instant::now()));
        let waiting = Waiting { id, lock: &home };
        let guard = home.mutex.clone().lock_owned().await;
        drop(waiting);
        home.held(guard, op)
    }

    /// The locks held or awaited now, by home.
    pub(super) fn snapshot(&self, kind: &str) -> Vec<intent_transport::HomeLockWait> {
        let locks: Vec<(HomeId, Arc<HomeLock>)> = lock(&self.0)
            .iter()
            .map(|(home_id, home)| (home_id.clone(), home.clone()))
            .collect();
        let mut waits: Vec<_> = locks
            .into_iter()
            .map(|(home_id, home)| intent_transport::HomeLockWait {
                home_id: home_id.to_string(),
                lock: kind.to_owned(),
                state: home.state(),
            })
            .filter(|wait| wait.state.holder.is_some() || !wait.state.waiters.is_empty())
            .collect();
        waits.sort_by(|a, b| a.home_id.cmp(&b.home_id));
        waits
    }
}

/// The homes of the bound backend.
#[derive(Default)]
pub(super) struct Homes {
    /// The open home checkouts.
    pub(super) open: HashMap<HomeId, Arc<Home>>,
    /// The bound hello's `leaseHomes`, plus each home a `homeOpen` opened
    /// since: a home frame for any other `homeId` is refused.
    pub(super) lease: HashSet<HomeId>,
}

/// One open home checkout.
pub(super) struct Home {
    pub(super) of: HomeRef,
    pub(super) worktree: PathBuf,
    /// The machine's hidden workspace record of this checkout, which home
    /// calls run against; made on open, or by the first call after a
    /// failed make.
    pub(super) record: tokio::sync::Mutex<Option<intent_core::WorkspaceId>>,
    /// When a writing home call last ended: `home/wip` is pushed
    /// [`WIP_DEBOUNCE`] after it.
    pub(super) wip_due: Mutex<Option<Instant>>,
    /// The last `home/head` and `home/wip` this machine pushed; a push holds
    /// it, so the checkout's pushes run one at a time.
    pub(super) pushed: tokio::sync::Mutex<Option<Pushed>>,
    /// When `home/wip` was last pushed.
    wip_pushed_at: Mutex<Instant>,
    /// `true` once the checkout's setup has finished (or was skipped).
    pub(super) setup_done: watch::Sender<bool>,
    /// The setup's output while it runs, resent after a reconnect.
    output: Mutex<Option<Arc<SetupOutput>>>,
    /// Taken (dropped) to stop a running setup.
    setup_stop: Mutex<Option<oneshot::Sender<()>>>,
    /// Set when the home is closed: its backup watcher ends.
    pub(super) closed: watch::Sender<bool>,
    /// The checkout's file and git watches, once its setup is done; taken
    /// (ending them) when the home closes.
    pub(super) events_watch: Mutex<Option<super::HomeWatchGuard>>,
}

impl Home {
    /// The commit the checkout's `HEAD` is at was pushed last.
    async fn last_head(&self) -> Option<String> {
        self.pushed.lock().await.as_ref().map(|p| p.head.clone())
    }
}

impl Runner {
    /// Adopt a bound hello's `leaseHomes`, and return the homes the
    /// bind-time sweep removes: those with a directory here that are
    /// neither listed nor open. A hello without `leaseHomes` (an older
    /// backend) sweeps none.
    pub(in crate::executor) fn adopt_home_lease(&self, lease: Option<&[HomeRef]>) -> Vec<HomeId> {
        let Some(lease) = lease else {
            lock(&self.inner.homes).lease.clear();
            return Vec::new();
        };
        let leased: HashSet<HomeId> = lease.iter().map(|home| home.home_id.clone()).collect();
        let mut homes = lock(&self.inner.homes);
        homes.lease.clone_from(&leased);
        let open: HashSet<HomeId> = homes.open.keys().cloned().collect();
        drop(homes);
        self.inner
            .checkouts
            .homes()
            .into_iter()
            .map(|(home_id, _)| home_id)
            .filter(|home_id| !leased.contains(home_id) && !open.contains(home_id))
            .collect()
    }

    /// Reopen the leased homes that have a checkout here but are not open
    /// (after this machine restarted): their watcher resumes, and a setup
    /// a restart interrupted is journaled as failed.
    pub(in crate::executor) async fn resume_leased_homes(&self, lease: &[HomeRef]) {
        for home in lease {
            if let Err(error) = self.resume_leased_home(home).await {
                tracing::warn!(home = %home.home_id, error = %format!("{error:#}"), "node: a leased home was not reopened");
            }
        }
    }

    /// Take `home_id`'s lock for `op`, waiting at most the home wait.
    async fn lock_home(&self, home_id: &HomeId, op: &'static str) -> Option<HomeGuard> {
        if let Some(guard) = self.inner.home_opens.try_lock(home_id, op) {
            return Some(guard);
        }
        let wait = *lock(&self.inner.home_wait);
        tracing::info!(home = %home_id, op, "node: waiting for another open, push, stop or purge of the home");
        let guard = tokio::time::timeout(wait, self.inner.home_opens.lock(home_id, op))
            .await
            .ok();
        if guard.is_none() {
            tracing::warn!(home = %home_id, wait_s = wait.as_secs(), "node: gave up waiting for the home's lock");
        }
        guard
    }

    #[cfg(test)]
    pub(super) fn set_home_wait(&self, wait: Duration) {
        *lock(&self.inner.home_wait) = wait;
    }

    /// Reopen one leased home left by a restart (see
    /// [`Self::resume_leased_homes`]); fails when another operation on it
    /// holds it past the home wait.
    async fn resume_leased_home(&self, home: &HomeRef) -> anyhow::Result<()> {
        // Under the home's lock, so a `homeOpen` resent after the restart
        // and this reopen never both open it.
        let Some(_opening) = self.lock_home(&home.home_id, "reopen").await else {
            anyhow::bail!(
                "another open, push, stop or purge of home {} did not end within {} s",
                home.home_id,
                lock(&self.inner.home_wait).as_secs()
            );
        };
        if lock(&self.inner.homes).open.contains_key(&home.home_id) {
            return Ok(());
        }
        let Some(worktree) = self.inner.checkouts.existing_home(&home.home_id) else {
            return Ok(());
        };
        let status = match setup::read_status(&worktree) {
            Some(status) if status.state == setup::Recorded::Running => {
                // What the interrupted setup made stays out of `home/wip`.
                let pins = crate::executor::checkout::recorded_pins(&worktree);
                setup::exclude_interrupted(&worktree, &pins).await;
                Some(status.interrupted())
            }
            _ => None,
        };
        let (opened, _) = self.insert_home(home.clone(), worktree.clone());
        if let Some(status) = status {
            setup::write_status(&worktree, &status);
            self.journal_setup_finished(home, &status).await;
        }
        opened.setup_done.send_replace(true);
        self.watch_home(&opened);
        self.make_home_record(&opened);
        Ok(())
    }

    /// Remove the swept homes' checkouts.
    pub(in crate::executor) async fn sweep_homes(&self, candidates: Vec<HomeId>) {
        for home_id in candidates {
            if lock(&self.inner.homes).lease.contains(&home_id) {
                continue;
            }
            if let (Some(records), Some(worktree)) = (
                self.inner.home_records.as_ref(),
                self.inner.checkouts.existing_home(&home_id),
            ) {
                records.forget(&worktree).await;
            }
            if let Err(error) = self.inner.checkouts.remove_home(&home_id).await {
                tracing::warn!(home = %home_id, %error, "node: could not remove a swept home checkout");
            }
        }
    }

    /// Make the home checkout `frame` names and answer once it exists (at
    /// most [`OPEN_TIMEOUT`] after the frame); its setup runs after.
    pub(in crate::executor) async fn home_open(&self, frame: HomeOpen) -> HomeOpenReply {
        let deadline = tokio::time::Instant::now() + OPEN_TIMEOUT;
        let home = frame.home();
        let reply = |outcome, error: Option<String>| HomeOpenReply {
            request_id: frame.request_id,
            workspace_id: home.workspace_id.clone(),
            home_id: home.home_id.clone(),
            outcome,
            error,
        };
        if !self.inner.launch.allows_homes() {
            return reply(
                HomeOpenOutcome::Failed,
                Some(format!(
                    "{NODE_HOME_UNSUPPORTED}: this machine does not hold workspace homes"
                )),
            );
        }
        let other_workspace = || {
            reply(
                HomeOpenOutcome::Failed,
                Some(format!(
                    "{NODE_HOME_UNKNOWN}: home {} belongs to another workspace",
                    home.home_id
                )),
            )
        };
        let timed_out = || {
            reply(
                HomeOpenOutcome::Failed,
                Some(format!(
                    "{}: the checkout took longer than {} minutes",
                    codes::CHECKOUT,
                    OPEN_TIMEOUT.as_secs() / 60
                )),
            )
        };
        // An open home answers at once, without waiting for another open.
        match self.open_state(&home) {
            OpenState::Open => {
                self.touch_home_activity(&home.home_id, true);
                return reply(HomeOpenOutcome::Ready, None);
            }
            OpenState::OtherWorkspace => return other_workspace(),
            OpenState::Closed => {}
        }
        let in_flight = InFlightGuard::enter(&self.inner.home_ops_in_flight);
        let Ok(opening) =
            tokio::time::timeout_at(deadline, self.inner.home_opens.lock(&home.home_id, "open"))
                .await
        else {
            tracing::warn!(home = %home.home_id, "node: a home open gave up waiting for another operation on the home");
            return timed_out();
        };
        match self.open_state(&home) {
            OpenState::Open => {
                self.touch_home_activity(&home.home_id, true);
                return reply(HomeOpenOutcome::Ready, None);
            }
            OpenState::OtherWorkspace => return other_workspace(),
            OpenState::Closed => {}
        }
        // A checkout on disk recorded for another workspace is not this
        // home either.
        let recorded = self
            .inner
            .checkouts
            .homes()
            .into_iter()
            .find(|(id, _)| id == &home.home_id)
            .and_then(|(_, workspace)| workspace);
        if recorded.is_some_and(|workspace| workspace != home.workspace_id) {
            return other_workspace();
        }
        lock(&self.inner.homes).lease.insert(home.home_id.clone());
        let existed = self.inner.checkouts.existing_home(&home.home_id).is_some();
        let output = SetupOutput::new(
            intent_core::node_link::CheckoutOwner::Home(home.clone()),
            self.inner.head.clone(),
        );
        let progress = |text: &str| output.line(text);
        let prepared = tokio::time::timeout_at(
            deadline,
            self.inner.checkouts.prepare_home(
                &home,
                &frame.repo_key,
                &frame.checkout.submodules,
                &progress,
            ),
        )
        .await;
        let failed = match prepared {
            Ok(Ok(prepared)) => Ok(prepared),
            Ok(Err(error)) => Err(reply(
                HomeOpenOutcome::Failed,
                Some(format!("{}: {error:#}", codes::CHECKOUT)),
            )),
            Err(_) => {
                tracing::warn!(home = %home.home_id, fresh = !existed, "node: a home's checkout did not finish within the open timeout");
                Err(timed_out())
            }
        };
        let prepared = match failed {
            Ok(prepared) => prepared,
            Err(failed) => {
                // A checkout this open started and could not finish is
                // removed, so the next `homeOpen` makes it again instead of
                // keeping it without its submodules or setup. The reply does
                // not wait for it; the next open does (it holds the lock).
                if !existed {
                    opening.relabel("removePartialCheckout");
                    let checkouts = self.inner.checkouts.clone();
                    let home_id = home.home_id.clone();
                    // caller-binding: allow — node-local removal of a partial home checkout
                    tokio::spawn(async move {
                        if let Err(error) = checkouts.remove_home(&home_id).await {
                            tracing::warn!(home = %home_id, %error, "node: could not remove a partial home checkout");
                        }
                        drop(opening);
                        drop(in_flight);
                    });
                }
                return failed;
            }
        };
        let (opened, stop) = self.insert_home(home.clone(), prepared.worktree.clone());
        self.touch_home_activity(&home.home_id, true);
        if prepared.idle_purged {
            if let Some(marker) = self.inner.checkouts.read_home_idle_purge(&home.home_id) {
                self.inner.checkouts.record_home_recreated_from_purge(
                    &home.home_id,
                    &crate::executor::storage::HomePurgeRecreated {
                        purge_id: marker.purge_id,
                        purged_at: marker.purged_at,
                        setup_ran: frame.checkout.setup.is_some(),
                        unrestored: prepared.unrestored,
                    },
                );
            }
            self.inner.checkouts.clear_home_idle_purge(&home.home_id);
        }
        *lock(&opened.output) = Some(output.clone());
        self.make_home_record(&opened);
        let runner = self.clone();
        let setup = SetupJob {
            command: frame.checkout.setup.clone(),
            fresh: prepared.fresh,
            repo_key: frame.repo_key.clone(),
            pins: frame.checkout.submodules.clone(),
            tmp: prepared.tmp,
        };
        // caller-binding: allow — node-local setup and backup of one home checkout
        tokio::spawn(async move {
            runner
                .settle_home_setup(&opened, setup, &output, stop)
                .await;
            lock(&opened.output).take();
            opened.setup_done.send_replace(true);
            runner.watch_home(&opened);
        });
        reply(HomeOpenOutcome::Ready, None)
    }

    /// Push the home checkout now and answer with what was pushed.
    pub(in crate::executor) async fn home_push(&self, frame: HomePush) -> HomePushReply {
        let in_flight = InFlightGuard::enter(&self.inner.home_ops_in_flight);
        let reply = |outcome, pushed: Option<&Pushed>, error: Option<String>| HomePushReply {
            request_id: frame.request_id,
            workspace_id: frame.workspace_id.clone(),
            home_id: frame.home_id.clone(),
            outcome,
            head: pushed.map(|p| p.head.clone()),
            wip: pushed.map(|p| p.wip.clone()),
            error,
        };
        let home = if let Some(home) = self.leased_home(&frame.workspace_id, &frame.home_id) {
            home
        } else {
            // Serialize with any in-flight `home_open`, `resume_leased_homes`,
            // or `purge_idle_homes` of this home so a push arriving mid-purge
            // sees either the live home or the finished `idle-purged`
            // tombstone.
            let Ok(_opening) = tokio::time::timeout(
                PUSH_TIMEOUT,
                self.inner.home_opens.lock(&frame.home_id, "push"),
            )
            .await
            else {
                return reply(
                    HomePushOutcome::Failed,
                    None,
                    Some(format!(
                        "node-home-push-failed: another operation on home {} did not end in time",
                        frame.home_id
                    )),
                );
            };
            if let Some(home) = self.leased_home(&frame.workspace_id, &frame.home_id) {
                home
            } else {
                let leased = lock(&self.inner.homes).lease.contains(&frame.home_id);
                let recorded_other_ws = self
                    .inner
                    .checkouts
                    .homes()
                    .into_iter()
                    .find(|(id, _)| id == &frame.home_id)
                    .and_then(|(_, workspace)| workspace)
                    .is_some_and(|workspace| workspace != frame.workspace_id);
                if leased
                    && !recorded_other_ws
                    && self.inner.checkouts.existing_home(&frame.home_id).is_none()
                    && self
                        .inner
                        .checkouts
                        .read_home_idle_purge(&frame.home_id)
                        .is_some()
                {
                    // An idle-purged leased home has no checkout on disk and
                    // no unpushed local work beyond the hub's refs.
                    return reply(HomePushOutcome::Pushed, None, None);
                }
                return reply(
                    HomePushOutcome::Failed,
                    None,
                    Some(format!(
                        "{NODE_HOME_UNKNOWN}: this machine holds no home {}",
                        frame.home_id
                    )),
                );
            }
        };
        self.touch_home_activity(&home.of.home_id, false);
        let deadline = tokio::time::Instant::now() + PUSH_TIMEOUT;
        // The push runs to completion on its own task, holding the home's
        // push lock through its journal append, so records keep their
        // order; only the reply is bounded by the deadline.
        let push = {
            let runner = self.clone();
            let home = home.clone();
            // caller-binding: allow — node-local push of one home checkout
            tokio::spawn(async move {
                let _in_flight = in_flight;
                runner.push_home_now(&home, deadline).await
            })
        };
        let pushed = match tokio::time::timeout_at(deadline, push).await {
            Ok(Ok(pushed)) => pushed,
            Ok(Err(panicked)) => Err(anyhow::anyhow!("the home push failed: {panicked}")),
            Err(_) => Err(anyhow::anyhow!("the home push did not end in time")),
        };
        match pushed {
            Ok(pushed) => reply(HomePushOutcome::Pushed, Some(&pushed), None),
            Err(error) => reply(
                HomePushOutcome::Failed,
                None,
                Some(format!("node-home-push-failed: {error:#}")),
            ),
        }
    }

    /// End `frame`'s home for good (node-link.md "Home final stop"): stop
    /// its terminals, home runs and the agents sharing its checkout, push
    /// it one last time (a retired home to `home/head` and `home/wip`, a
    /// moved one to its orphaned refs only), then remove the checkout. A
    /// stop for a home this machine no longer has answers `removed`, so a
    /// resend after a lost ack ends the same way. `None` sends no ack (a
    /// home run or sharing agent that did not stop): the backend resends.
    pub(in crate::executor) async fn home_stop(&self, frame: HomeStop) -> Option<HomeStopAck> {
        let home = frame.home();
        let ack = |outcome, orphaned: Option<HomeOrphaned>| HomeStopAck {
            stop_id: frame.stop_id.clone(),
            workspace_id: home.workspace_id.clone(),
            home_id: home.home_id.clone(),
            outcome,
            orphaned,
        };
        let orphaned_at = frame.orphaned().map(str::to_owned);
        if frame.reason == HomeStopReason::Moved && orphaned_at.is_none() {
            tracing::warn!(home = %home.home_id, "node: a moved home's stop names no valid orphanedAt");
            return Some(ack(HomeStopOutcome::Failed, None));
        }
        // One stop of this home at a time (a resend joins the queue and then
        // finds the checkout gone); stops of other homes are not held up.
        let _in_flight = InFlightGuard::enter(&self.inner.home_ops_in_flight);
        let _stopping = if let Some(guard) = self.inner.home_stops.try_lock(&home.home_id, "stop") {
            guard
        } else {
            tracing::info!(home = %home.home_id, stop = %frame.stop_id, "node: home stop waits for another stop of the home");
            self.inner.home_stops.lock(&home.home_id, "stop").await
        };
        let recorded = self
            .inner
            .checkouts
            .homes()
            .into_iter()
            .find(|(id, _)| id == &home.home_id);
        if recorded
            .as_ref()
            .and_then(|(_, workspace)| workspace.as_ref())
            .is_some_and(|workspace| workspace != &home.workspace_id)
        {
            tracing::warn!(home = %home.home_id, "node: a home stop for a checkout of another workspace");
            return Some(ack(HomeStopOutcome::Failed, None));
        }
        // Closed first, under the open lock so no open or reopen of it
        // races: its watcher ends, no home frame reaches it, and it never
        // pushes `home/head` or `home/wip` on its own again. An open that
        // holds the home past the home wait gets no ack: the backend resends.
        let opened = {
            let Some(_opening) = self.lock_home(&home.home_id, "stop").await else {
                tracing::warn!(home = %home.home_id, stop = %frame.stop_id, "node: home stop not acknowledged: another operation on the home did not end");
                return None;
            };
            let mut homes = lock(&self.inner.homes);
            homes.lease.remove(&home.home_id);
            homes.open.remove(&home.home_id)
        };
        if let Some(opened) = &opened {
            lock(&opened.setup_stop).take();
            opened.closed.send_replace(true);
        }
        self.inner
            .terminals
            .kill_home(&home.home_id, STOP_TERMINALS_WAIT)
            .await;
        if !self.inner.scripts.stop_home(&home.home_id).await {
            tracing::warn!(home = %home.home_id, "node: home stop not acknowledged: a home run was not reaped");
            return None;
        }
        if !self.stop_home_sharers(&home).await {
            tracing::warn!(home = %home.home_id, "node: home stop not acknowledged: an agent sharing the home did not stop");
            return None;
        }
        let Some(worktree) = opened
            .as_ref()
            .map(|opened| opened.worktree.clone())
            .or_else(|| self.inner.checkouts.existing_home(&home.home_id))
        else {
            // Nothing here (any more): a resend after the checkout went.
            if recorded.is_some() {
                if let Err(error) = self.inner.checkouts.remove_home(&home.home_id).await {
                    tracing::warn!(home = %home.home_id, %error, "node: could not remove a stopped home's directory");
                    return Some(ack(HomeStopOutcome::Failed, None));
                }
            }
            return Some(ack(HomeStopOutcome::Removed, None));
        };
        let orphaned = if let Some(at) = &orphaned_at {
            match self
                .push_orphaned(opened.as_deref(), &home, &worktree, at)
                .await
            {
                Ok(pushed) => Some(HomeOrphaned {
                    wip: (pushed.wip != pushed.head).then_some(pushed.wip),
                    head: pushed.head,
                }),
                Err(error) => {
                    // The checkout stays until its leftover work is on the
                    // backend: the next resend pushes again.
                    tracing::warn!(home = %home.home_id, error = %format!("{error:#}"), "node: a moved home's last push failed; its checkout stays");
                    return Some(ack(HomeStopOutcome::Failed, None));
                }
            }
        } else {
            // A retired home's last backup (the backend takes a deleted
            // workspace's into a sink). The checkout stays until it lands:
            // the next resend pushes again.
            let deadline = tokio::time::Instant::now() + STOP_PUSH_TIMEOUT;
            let pushed = if let Some(opened) = &opened {
                self.push_home_now(opened, deadline).await.map(drop)
            } else {
                self.inner
                    .checkouts
                    .push_home(&home, &worktree, None, STOP_PUSH_TIMEOUT)
                    .await
                    .map(drop)
            };
            if let Err(error) = pushed {
                tracing::warn!(home = %home.home_id, error = %format!("{error:#}"), "node: a retired home's last push failed; its checkout stays");
                return Some(ack(HomeStopOutcome::Failed, None));
            }
            None
        };
        if let Some(records) = self.inner.home_records.as_ref() {
            records.forget(&worktree).await;
        }
        if let Err(error) = self.inner.checkouts.remove_home(&home.home_id).await {
            tracing::warn!(home = %home.home_id, %error, "node: could not remove a stopped home's checkout");
            return Some(ack(HomeStopOutcome::Failed, orphaned));
        }
        Some(ack(HomeStopOutcome::Removed, orphaned))
    }

    /// A moved home's one last push to its orphaned refs, after any push of
    /// it still under way.
    async fn push_orphaned(
        &self,
        opened: Option<&Home>,
        home: &HomeRef,
        worktree: &std::path::Path,
        orphaned_at: &str,
    ) -> anyhow::Result<Pushed> {
        let _pushes = match opened {
            Some(opened) => Some(opened.pushed.lock().await),
            None => None,
        };
        self.inner
            .checkouts
            .push_home_orphaned(home, worktree, orphaned_at, STOP_PUSH_TIMEOUT)
            .await
    }

    /// Stop every agent working in `home`'s checkout, their script runs first
    /// (a plain-stopped sharer's too), and wait until each live one exits,
    /// at most the sharers' stop wait in all. Whether all of them stopped.
    async fn stop_home_sharers(&self, home: &HomeRef) -> bool {
        let (sharers, live) = {
            let state = lock(&self.inner.state);
            (
                state.home_sharers(&home.home_id),
                state.live_home_sharers(&home.home_id),
            )
        };
        let mut stopped = true;
        for sharer in &sharers {
            if !self.inner.scripts.stop_agent(sharer).await {
                stopped = false;
            }
        }
        let bound = lock(&self.inner.stop_bounds).home_sharers;
        let deadline = tokio::time::Instant::now() + bound;
        for sharer in live {
            let Ok(outcome) = tokio::time::timeout_at(deadline, self.stop(&sharer).wait()).await
            else {
                tracing::warn!(home = %home.home_id, agent = %sharer, waited_s = bound.as_secs(), "node: an agent sharing a stopped home did not stop in time");
                return false;
            };
            stopped &= outcome.is_some();
        }
        stopped
    }

    /// The home checkout an agent sharing `home` works in (nodeProtocol
    /// 19): once the home is open here and its setup has finished, with the
    /// agent's own temp folder. A leased home not reopened yet after a
    /// restart is reopened first; a home this machine does not hold fails.
    ///
    /// Also returns `Some((purge_id, setup_ran))` when the home was recreated
    /// after an idle purge and this resuming agent has not yet been notified.
    pub(super) async fn home_checkout_for(
        &self,
        agent: &super::Agent,
        home: &HomeRef,
    ) -> anyhow::Result<(crate::executor::checkout::Prepared, Option<(String, bool)>)> {
        let agent_id = &agent.id;
        let resuming = agent.resuming;
        if self.leased_unopened(home) {
            tracing::info!(agent = %agent_id, home = %home.home_id, "node: agent start reopens its leased home");
            agent.launch.enter(super::waits::LaunchStage::HomeLock);
            self.resume_leased_home(home).await?;
        }
        let opened = self
            .leased_home(&home.workspace_id, &home.home_id)
            .ok_or_else(|| anyhow::anyhow!("this machine holds no home {}", home.home_id))?;
        self.touch_home_activity(&home.home_id, true);
        agent.launch.enter(super::waits::LaunchStage::HomeSetup);
        self.wait_home_setup(agent_id, &opened).await?;
        let home_purge = if resuming {
            self.inner
                .checkouts
                .home_recreated_from_purge(&home.home_id)
                .filter(|info| {
                    self.inner
                        .checkouts
                        .agent_seen_home_purge(agent_id)
                        .as_deref()
                        != Some(info.purge_id.as_str())
                })
        } else {
            None
        };
        let (unrestored, idle_purged, purge_notice) = match home_purge {
            Some(info) => (info.unrestored, true, Some((info.purge_id, info.setup_ran))),
            None => (Vec::new(), false, None),
        };
        Ok((
            crate::executor::checkout::Prepared {
                worktree: opened.worktree.clone(),
                tmp: self.inner.checkouts.agent_tmp(agent_id)?,
                unrestored,
                fresh: false,
                idle_purged,
            },
            purge_notice,
        ))
    }

    /// Wait for `home`'s setup to finish (its script has its own timeout),
    /// logging while it runs; fails when the home closes first.
    async fn wait_home_setup(
        &self,
        agent_id: &intent_core::AgentId,
        home: &Home,
    ) -> anyhow::Result<()> {
        let mut done = home.setup_done.subscribe();
        if *done.borrow() {
            return Ok(());
        }
        tracing::info!(agent = %agent_id, home = %home.of.home_id, "node: agent start waits for its home's setup");
        let mut closed = home.closed.subscribe();
        let started = Instant::now();
        let mut report = tokio::time::interval_at(
            tokio::time::Instant::now() + SETUP_WAIT_REPORT,
            SETUP_WAIT_REPORT,
        );
        loop {
            tokio::select! {
                _ = done.wait_for(|done| *done) => return Ok(()),
                _ = closed.wait_for(|closed| *closed) => {
                    anyhow::bail!("home {} closed before its setup finished", home.of.home_id);
                }
                _ = report.tick() => {
                    tracing::warn!(agent = %agent_id, home = %home.of.home_id, waited_s = started.elapsed().as_secs(), "node: agent start still waits for its home's setup");
                }
            }
        }
    }

    /// Whether `home_id` has any active agent, terminal, script, home call, or
    /// running setup that prevents idle purging.
    fn home_is_busy(&self, home_id: &HomeId) -> bool {
        if self.inner.terminals.has_home(home_id)
            || self.inner.scripts.has_home(home_id)
            || self.has_running_home_call(home_id)
        {
            return true;
        }
        let sharers = {
            let state = lock(&self.inner.state);
            let active_agent = state
                .agents
                .values()
                .any(|agent| agent.home.as_ref().is_some_and(|of| &of.home_id == home_id));
            let exiting_agent = state.exiting.keys().any(|agent_id| {
                state
                    .agent_homes
                    .get(agent_id)
                    .is_some_and(|of| &of.home_id == home_id)
            });
            if active_agent || exiting_agent {
                return true;
            }
            state.home_sharers(home_id)
        };
        if sharers
            .iter()
            .any(|agent_id| self.inner.scripts.has_agent(agent_id))
        {
            return true;
        }
        lock(&self.inner.homes)
            .open
            .get(home_id)
            .is_some_and(|opened| !*opened.setup_done.borrow())
    }

    /// Purge workspace homes on this runner whose last activity is at or before
    /// `cutoff`. When the backend link is up (protocol >= 19), pushes a safety
    /// backup first and skips the home if that push fails; when offline, purges
    /// directly. Keeps `homes.lease` intact so a future `homeOpen` recreates it.
    pub(in crate::executor) async fn purge_idle_homes(
        &self,
        cutoff: std::time::SystemTime,
        purged_at: &str,
    ) -> super::IdlePurgeReport {
        let mut report = super::IdlePurgeReport::default();
        for (home_id, recorded_ws) in self.inner.checkouts.homes() {
            if self
                .inner
                .checkouts
                .home_last_used(&home_id)
                .is_none_or(|ts| ts > cutoff)
            {
                continue;
            }
            // A purge is never urgent: a home with a stop, open, push or
            // purge under way is skipped, so a stalled one holds up nothing.
            let Some(_stopping) = self.inner.home_stops.try_lock(&home_id, "purge") else {
                tracing::info!(home = %home_id, "node: idle purge skips a home with a stop under way");
                continue;
            };
            let (opened, worktree, home_ref) = {
                let Some(_opening) = self.inner.home_opens.try_lock(&home_id, "purge") else {
                    tracing::info!(home = %home_id, "node: idle purge skips a home with an operation under way");
                    continue;
                };
                if self
                    .inner
                    .checkouts
                    .home_last_used(&home_id)
                    .is_none_or(|ts| ts > cutoff)
                {
                    continue;
                }
                if self.home_is_busy(&home_id) {
                    continue;
                }
                let opened = lock(&self.inner.homes).open.get(&home_id).cloned();
                let Some(worktree) = opened
                    .as_ref()
                    .map(|h| h.worktree.clone())
                    .or_else(|| self.inner.checkouts.existing_home(&home_id))
                else {
                    continue;
                };
                let home_ref = opened.as_ref().map(|h| h.of.clone()).or_else(|| {
                    recorded_ws.clone().map(|workspace_id| HomeRef {
                        workspace_id,
                        home_id: home_id.clone(),
                    })
                });
                (opened, worktree, home_ref)
            };
            let online = self
                .inner
                .head
                .get()
                .is_some_and(|link| link.protocol() >= HOMES_PROTOCOL);
            if online {
                if let Some(home_ref) = &home_ref {
                    let deadline = tokio::time::Instant::now() + STOP_PUSH_TIMEOUT;
                    let pushed = if let Some(opened) = &opened {
                        self.push_home_now(opened, deadline).await.map(drop)
                    } else {
                        self.inner
                            .checkouts
                            .push_home(home_ref, &worktree, None, STOP_PUSH_TIMEOUT)
                            .await
                            .map(drop)
                    };
                    if let Err(error) = pushed {
                        tracing::warn!(
                            home = %home_id,
                            error = %format!("{error:#}"),
                            "node: skipping idle home purge because safety push failed"
                        );
                        report.skipped_push_failed += 1;
                        continue;
                    }
                }
            }
            // Hold the home's lock across removing from `homes.open`,
            // forgetting hidden records, and deleting the checkout on disk so
            // no concurrent `home_open` or `resume_leased_homes` can reopen
            // the home before its worktree is purged.
            let Some(_opening) = self.inner.home_opens.try_lock(&home_id, "purge") else {
                tracing::info!(home = %home_id, "node: idle purge skips a home with an operation under way");
                continue;
            };
            if self
                .inner
                .checkouts
                .home_last_used(&home_id)
                .is_none_or(|ts| ts > cutoff)
                || self.home_is_busy(&home_id)
            {
                continue;
            }
            // Remove from `open` while keeping `home_id` in `lease` so a
            // later `homeOpen` recreates it cleanly.
            let closed_opened = lock(&self.inner.homes).open.remove(&home_id);
            if let Some(opened) = &closed_opened {
                lock(&opened.setup_stop).take();
                opened.closed.send_replace(true);
                lock(&opened.events_watch).take();
            }
            #[cfg(test)]
            self.inner.checkouts.before_home_idle_purge(&home_id).await;
            let forget_path = closed_opened
                .as_ref()
                .map_or(worktree.as_path(), |h| h.worktree.as_path());
            if let Some(records) = self.inner.home_records.as_ref() {
                records.forget(forget_path).await;
            }
            match self
                .inner
                .checkouts
                .purge_idle_home(&home_id, purged_at)
                .await
            {
                Ok(true) => {
                    tracing::info!(home = %home_id, "node: purged idle workspace home checkout");
                    report.purged_homes += 1;
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(
                        home = %home_id,
                        error = %format!("{error:#}"),
                        "node: could not purge idle workspace home checkout"
                    );
                    report.failed += 1;
                }
            }
        }
        report
    }

    /// Start a terminal where `frame` names: a home checkout (a home this
    /// machine does not hold answers `ptyExited` with `node-home-unknown`),
    /// a remote agent's checkout (or the home checkout it shares), or the
    /// machine user's home directory. The terminal is reserved at once, so
    /// input sent after the `ptyOpen` waits for it; it starts on its own
    /// task, which may first reopen a leased home, so no other frame waits.
    pub(in crate::executor) fn pty_open(&self, frame: intent_core::node_link::PtyOpen) {
        use intent_core::node_link::PtyTarget;
        let Some(reserved) = self.inner.terminals.reserve(&frame) else {
            return;
        };
        let runner = self.clone();
        // caller-binding: allow — node-local start of one terminal
        tokio::spawn(async move {
            let dir = match frame.target() {
                Some(PtyTarget::Home(home)) => runner.pty_home_dir(&home).await,
                Some(PtyTarget::Agent(agent_id)) => match runner.agent_script_target(&agent_id) {
                    (Some(home), _) => {
                        HomeTerminals::assign(&reserved, TermOwner::Home(home.home_id.clone()));
                        runner.pty_home_dir(&home).await
                    }
                    (None, Some(owner)) => {
                        HomeTerminals::assign(&reserved, TermOwner::Agent(owner.clone()));
                        let existing = runner.inner.checkouts.existing(&owner);
                        if existing.is_some() {
                            runner.touch_agent_activity(&owner, true);
                        }
                        existing
                    }
                    (None, None) => None,
                },
                Some(PtyTarget::Machine) => machine_home_dir(),
                None => None,
            };
            runner
                .inner
                .terminals
                .start(reserved, &frame, dir.as_deref());
        });
    }

    /// The open checkout of `home`, reopening a leased home first.
    async fn pty_home_dir(&self, home: &HomeRef) -> Option<std::path::PathBuf> {
        if self.leased_unopened(home) {
            self.resume_leased_homes(std::slice::from_ref(home)).await;
        }
        let worktree = self
            .leased_home(&home.workspace_id, &home.home_id)
            .map(|opened| opened.worktree.clone());
        if worktree.is_some() {
            self.touch_home_activity(&home.home_id, true);
        }
        worktree
    }

    /// Whether [`Self::home_run_checkout`] answers without reopening a
    /// home (which can wait on another home's open).
    pub(super) fn home_run_checkout_now(&self, home: &HomeRef) -> bool {
        !self.leased_unopened(home)
    }

    /// The home checkout a home run of `home` runs in: the open home (a
    /// leased one not reopened yet after a restart is reopened first);
    /// `None` when this machine does not hold it. A run does not wait for
    /// the checkout's setup, as a terminal does not.
    pub(super) async fn home_run_checkout(&self, home: &HomeRef) -> Option<PathBuf> {
        if self.leased_unopened(home) {
            self.resume_leased_homes(std::slice::from_ref(home)).await;
        }
        let worktree = self
            .leased_home(&home.workspace_id, &home.home_id)
            .map(|opened| opened.worktree.clone());
        if worktree.is_some() {
            self.touch_home_activity(&home.home_id, true);
        }
        worktree
    }

    /// Push the home checkout for an agent sharing `home`, after its turn.
    pub(super) async fn push_home_for(
        &self,
        home: &HomeRef,
        timeout: Duration,
    ) -> anyhow::Result<()> {
        let opened = self
            .leased_home(&home.workspace_id, &home.home_id)
            .ok_or_else(|| anyhow::anyhow!("this machine holds no home {}", home.home_id))?;
        let deadline = tokio::time::Instant::now() + timeout;
        self.push_home_now(&opened, deadline).await.map(|_| ())
    }

    /// Schedule a background backup push of `home` on the home watcher without
    /// blocking on the home's push lock. Returns `false` if the home is no
    /// longer open (for example, `close_homes` already drained it during
    /// daemon shutdown).
    pub(super) fn request_home_backup(&self, home: &HomeRef) -> bool {
        let homes = lock(&self.inner.homes);
        if !homes.lease.contains(&home.home_id) {
            return false;
        }
        let Some(opened) = homes
            .open
            .get(&home.home_id)
            .filter(|opened| opened.of.workspace_id == home.workspace_id)
        else {
            return false;
        };
        *lock(&opened.wip_due) = Some(Instant::now());
        true
    }

    /// Resend the kept setup output of every home whose setup still runs.
    pub(in crate::executor) fn resend_home_setup_output(
        &self,
        link: &intent_transport::node_link::NodeLink,
    ) {
        let outputs: Vec<Arc<SetupOutput>> = lock(&self.inner.homes)
            .open
            .values()
            .filter_map(|home| lock(&home.output).clone())
            .collect();
        for output in outputs {
            output.resend(link);
        }
    }

    /// Stop every home's setup and watcher (machine shutdown).
    #[cfg(test)]
    pub(in crate::executor) fn close_homes(&self) {
        let _ = self.close_homes_for_shutdown(&HashSet::new());
    }

    /// Stop every home's setup and watcher for machine shutdown, returning any
    /// homes with a pending backup (`wip_due`) or a running sharing agent
    /// (`running_homes`) so shutdown can drain them after agents exit.
    pub(super) fn close_homes_for_shutdown(
        &self,
        running_homes: &HashSet<HomeId>,
    ) -> Vec<Arc<Home>> {
        let homes: Vec<Arc<Home>> = lock(&self.inner.homes)
            .open
            .drain()
            .map(|(_, h)| h)
            .collect();
        let mut pending_backups = Vec::new();
        for home in homes {
            lock(&home.setup_stop).take();
            // Its record stays: the home reopens with it after a restart.
            home.closed.send_replace(true);
            lock(&home.events_watch).take();
            let had_pending = lock(&home.wip_due).take().is_some();
            if had_pending || running_homes.contains(&home.of.home_id) {
                pending_backups.push(home);
            }
        }
        pending_backups
    }

    fn open_state(&self, home: &HomeRef) -> OpenState {
        match lock(&self.inner.homes).open.get(&home.home_id) {
            None => OpenState::Closed,
            Some(open) if open.of.workspace_id == home.workspace_id => OpenState::Open,
            Some(_) => OpenState::OtherWorkspace,
        }
    }

    /// The open home `home_id` of `workspace_id`, when the lease names it.
    /// Whether `home` is leased here, not open, and its checkout on disk
    /// is not recorded for another workspace.
    pub(super) fn leased_unopened(&self, home: &HomeRef) -> bool {
        {
            let homes = lock(&self.inner.homes);
            if !homes.lease.contains(&home.home_id) || homes.open.contains_key(&home.home_id) {
                return false;
            }
        }
        self.inner
            .checkouts
            .homes()
            .into_iter()
            .find(|(id, _)| id == &home.home_id)
            .is_some_and(|(_, workspace)| workspace.is_none_or(|ws| ws == home.workspace_id))
    }

    pub(super) fn leased_home(
        &self,
        workspace_id: &intent_core::WorkspaceId,
        home_id: &HomeId,
    ) -> Option<Arc<Home>> {
        let homes = lock(&self.inner.homes);
        if !homes.lease.contains(home_id) {
            return None;
        }
        homes
            .open
            .get(home_id)
            .filter(|home| &home.of.workspace_id == workspace_id)
            .cloned()
    }

    /// Record `home` open at `worktree`; the receiver resolves when its
    /// setup must stop.
    fn insert_home(&self, home: HomeRef, worktree: PathBuf) -> (Arc<Home>, oneshot::Receiver<()>) {
        let (stop, stopped) = oneshot::channel();
        let opened = Arc::new(Home {
            of: home,
            worktree,
            record: tokio::sync::Mutex::new(None),
            wip_due: Mutex::new(None),
            pushed: tokio::sync::Mutex::new(None),
            wip_pushed_at: Mutex::new(Instant::now()),
            setup_done: watch::channel(false).0,
            output: Mutex::new(None),
            setup_stop: Mutex::new(Some(stop)),
            closed: watch::channel(false).0,
            events_watch: Mutex::new(None),
        });
        // Callers hold the home's lock; an entry already there is never
        // replaced, so a home never has two watchers.
        let opened = lock(&self.inner.homes)
            .open
            .entry(opened.of.home_id.clone())
            .or_insert(opened)
            .clone();
        (opened, stopped)
    }

    /// Run a fresh checkout's setup (or record `skipped`), or account for a
    /// kept checkout's interrupted one, and journal it for the home.
    async fn settle_home_setup(
        &self,
        home: &Home,
        job: SetupJob,
        output: &Arc<SetupOutput>,
        mut stop: oneshot::Receiver<()>,
    ) {
        let cwd = home.worktree.as_path();
        let status = match (job.fresh, job.command) {
            (false, _) => match setup::read_status(cwd) {
                Some(status) if status.state == setup::Recorded::Running => {
                    setup::exclude_interrupted(cwd, &job.pins).await;
                    status.interrupted()
                }
                Some(_) => return,
                None => SetupStatus::skipped(),
            },
            (true, None) => SetupStatus::skipped(),
            (true, Some(command)) => {
                match self
                    .run_home_setup(
                        home,
                        &job.repo_key,
                        &job.pins,
                        &job.tmp,
                        &command,
                        output,
                        &mut stop,
                    )
                    .await
                {
                    setup::Ran::Finished(status) => status,
                    setup::Ran::Stopped => return,
                }
            }
        };
        setup::write_status(cwd, &status);
        self.journal_setup_finished(&home.of, &status).await;
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "one setup run's inputs, as the agent's run_setup takes them"
    )]
    async fn run_home_setup(
        &self,
        home: &Home,
        repo_key: &str,
        pins: &[SubmodulePin],
        tmp: &std::path::Path,
        command: &SetupCommand,
        output: &Arc<SetupOutput>,
        stop: &mut oneshot::Receiver<()>,
    ) -> setup::Ran {
        let cwd = home.worktree.as_path();
        let main_checkout = match self.inner.checkouts.main_checkout(repo_key) {
            Ok(dir) => dir,
            Err(error) => {
                return setup::Ran::Finished(SetupStatus {
                    state: setup::Recorded::Failed,
                    exit_code: None,
                    error: Some(format!(
                        "{}: could not create MAIN_CHECKOUT: {error:#}",
                        setup::codes::FAILED
                    )),
                    started_at: None,
                    finished_at: Some(intent_core::now_iso()),
                    retry: false,
                });
            }
        };
        let started_at = intent_core::now_iso();
        setup::write_status(
            cwd,
            &SetupStatus {
                state: setup::Recorded::Running,
                exit_code: None,
                error: None,
                started_at: Some(started_at.clone()),
                finished_at: None,
                retry: false,
            },
        );
        self.append(home_entry(
            &home.of,
            JournalBody::SetupStarted {
                started_at: started_at.clone(),
            },
        ))
        .await;
        setup::run(
            &self.inner.pty,
            setup::SetupRun {
                command,
                worktree: cwd,
                tmp,
                main_checkout: &main_checkout,
                pins,
                retry: false,
            },
            output,
            started_at,
            stop,
        )
        .await
    }

    async fn journal_setup_finished(&self, home: &HomeRef, status: &SetupStatus) {
        if let Some(state) = status.finished_state() {
            self.append(home_entry(
                home,
                JournalBody::SetupFinished {
                    state,
                    exit_code: status.exit_code,
                    error: status.error.clone(),
                    finished_at: status
                        .finished_at
                        .clone()
                        .unwrap_or_else(intent_core::now_iso),
                },
            ))
            .await;
        }
    }

    /// Push the home checkout and journal `homePushed` when it moved.
    /// The push, waiting for one under way first, ends by `deadline`.
    pub(super) async fn push_home_now(
        &self,
        home: &Home,
        deadline: tokio::time::Instant,
    ) -> anyhow::Result<Pushed> {
        let mut last = tokio::time::timeout_at(deadline, home.pushed.lock())
            .await
            .map_err(|_| anyhow::anyhow!("another push of the home did not end in time"))?;
        let previous = last.as_ref().map(|p| p.head.clone());
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        let pushed = tokio::time::timeout_at(
            deadline,
            self.inner
                .checkouts
                .push_home(&home.of, &home.worktree, previous.as_deref(), left),
        )
        .await
        .map_err(|_| anyhow::anyhow!("the home push did not end in time"))??;
        *lock(&home.wip_pushed_at) = Instant::now();
        let moved = last
            .as_ref()
            .is_none_or(|was| was.head != pushed.head || was.wip != pushed.wip);
        if moved {
            self.append(home_entry(
                &home.of,
                JournalBody::HomePushed {
                    head: Some(pushed.head.clone()),
                    wip: Some(pushed.wip.clone()),
                    rewritten: pushed.rewritten.clone(),
                },
            ))
            .await;
        }
        *last = Some(pushed.clone());
        Ok(pushed)
    }

    /// Back the home checkout up until it is closed: `home/head` about
    /// [`WATCH_INTERVAL`] after its `HEAD` moves, and both refs at least
    /// every [`WIP_INTERVAL`]. Nothing is pushed while no link to the
    /// backend speaks [`HOMES_PROTOCOL`].
    fn watch_home(&self, home: &Arc<Home>) {
        let runner = self.clone();
        let home = home.clone();
        let mut closed = home.closed.subscribe();
        // caller-binding: allow — node-local backup watcher of one home checkout
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(WATCH_INTERVAL);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = closed.wait_for(|closed| *closed) => return,
                    _ = tick.tick() => {}
                }
                let linked = runner
                    .inner
                    .head
                    .get()
                    .is_some_and(|link| link.protocol() >= HOMES_PROTOCOL);
                if !linked {
                    continue;
                }
                let head = runner.inner.checkouts.head_commit(&home.worktree).await;
                let moved = head.is_some() && head != home.last_head().await;
                let due = lock(&home.wip_pushed_at).elapsed() >= WIP_INTERVAL;
                // A writing home call or plain-stopped agent asked for a push
                // of `home/wip`. Keep `wip_due` set until the push succeeds so
                // a concurrent shutdown still drains it.
                let written = lock(&home.wip_due).filter(|at| at.elapsed() >= WIP_DEBOUNCE);
                if !(moved || due || written.is_some()) {
                    continue;
                }
                let deadline = tokio::time::Instant::now() + PUSH_TIMEOUT;
                match runner.push_home_now(&home, deadline).await {
                    Ok(_) => {
                        if let Some(at) = written {
                            let mut wip_due = lock(&home.wip_due);
                            if *wip_due == Some(at) {
                                *wip_due = None;
                            }
                        }
                    }
                    Err(error) => {
                        tracing::info!(home = %home.of.home_id, %error, "node: home backup push failed; retrying");
                    }
                }
            }
        });
    }
}

/// Whether a home is open here, for a `homeOpen`.
enum OpenState {
    Open,
    OtherWorkspace,
    Closed,
}

/// A setup run's inputs for a home checkout.
struct SetupJob {
    command: Option<SetupCommand>,
    fresh: bool,
    repo_key: String,
    pins: Vec<SubmodulePin>,
    tmp: PathBuf,
}

/// A journal entry of `home` with `body`.
fn home_entry(home: &HomeRef, body: JournalBody) -> JournalEntry {
    JournalEntry {
        owner: RecordOwner::Home(home.home_id.clone()),
        workspace_id: home.workspace_id.clone(),
        turn_id: None,
        recorded_at: intent_core::now_iso(),
        body,
    }
}

/// The home directory of the user this intentd runs as, for a
/// `ptyOpen` with `machine: true`.
fn machine_home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .filter(|dir| dir.is_dir())
}
