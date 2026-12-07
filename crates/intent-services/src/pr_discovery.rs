//! Repository-wide PR discovery and bounded background record reads.
//!
//! A list is authoritative only after every page succeeds. Single-flight slots
//! also remember failures for a window: a broken repository never falls back
//! to a request per branch. Lists never enter the richer PR-detail cache.
//! A repository whose open PRs exceed the page cap is remembered as
//! oversized; its workspaces then query their own heads instead
//! (intent-hq/intent#7187).
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_sourcecontrol::request_budget::with_admission_tracking;
use intent_sourcecontrol::traffic::{record_reuse, Operation, Reuse};
use intent_sourcecontrol::{
    cache_scope::CacheScope, Error, PrState, PullRequest, RepoRef, Result, SourceControl,
};
use tokio::time::Instant;

use crate::{pr_ops, Services};

pub(crate) const WINDOW: Duration = Duration::from_secs(180);
const MAX_PAGES: usize = 10;
/// How long an oversized repository skips the capped repository-wide list
/// before checking again whether it now fits.
const OVERSIZED_RECHECK: Duration = Duration::from_secs(3600);
const REPOSITORIES: usize = 128;
const RECORDS: usize = 512;
/// Actual HTTP attempts, including retry and redirect hops, per window.
const ATTEMPTS: usize = 128;
pub(crate) const LIST_RESERVATION: usize = MAX_PAGES * 4;
const RECORD_RESERVATION: usize = 4;
/// The local admission denial: this window's background budget is spent.
/// Not a forge failure, so sweeps summarize it per repository
/// ([`DeferralTally`]) instead of logging it once per consumer.
const BUDGET_DEFERRED: &str = "background PR refresh deferred by request budget";

/// The local answer while the sweep's rate-limit pause is open.
const QUOTA_PAUSED: &str = "PR refresh quota paused";

/// True when a source-control read was answered by the open quota pause.
pub(crate) fn is_quota_pause_sc(error: &Error) -> bool {
    matches!(error, Error::Api(message) if message == QUOTA_PAUSED)
}

/// True when a source-control read was deferred by the local request budget.
pub(crate) fn is_budget_deferral_sc(error: &Error) -> bool {
    matches!(error, Error::Api(message) if message == BUDGET_DEFERRED)
}

/// [`is_budget_deferral_sc`] after [`pr_ops::map_sc_err`] flattened it into
/// the service error (`Internal("source control api error: …")`).
pub(crate) fn is_budget_deferral(error: &crate::Error) -> bool {
    matches!(error, crate::Error::Internal(message) if *message == unknown(BUDGET_DEFERRED).to_string())
}

/// Budget deferrals seen by one background sweep, per repository. One
/// deferral sits in the repository's shared listing slot for the window, so
/// every root and workspace of that repository receives the same error; the
/// sweep logs one WARN per repository instead (intent-hq/intent#7264),
/// mirroring the one-WARN-per-pause rate-limit path (monorepo#2961).
#[derive(Default)]
pub(crate) struct DeferralTally {
    repos: HashMap<RepoRef, (usize, usize)>,
}

impl DeferralTally {
    pub(crate) fn workspace(&mut self, repo: Option<RepoRef>) {
        if let Some(repo) = repo {
            self.repos.entry(repo).or_default().0 += 1;
        }
    }

    pub(crate) fn root(&mut self, repo: Option<RepoRef>) {
        if let Some(repo) = repo {
            self.repos.entry(repo).or_default().1 += 1;
        }
    }

    /// One WARN per deferred repository, in a stable order. `deferred_reads`
    /// drains every deferred background read [`Discovery`] answered since the
    /// previous summary, including follow-ons (relink discovery, stale-pool
    /// re-fetch) that do not fail their root or workspace.
    pub(crate) fn log(self, discovery: &Discovery) {
        let mut repos: HashMap<RepoRef, (usize, usize, usize)> = self
            .repos
            .into_iter()
            .map(|(repo, (workspaces, roots))| (repo, (workspaces, roots, 0)))
            .collect();
        for (repo, reads) in discovery.take_deferred_reads() {
            repos.entry(repo).or_default().2 += reads;
        }
        let mut repos: Vec<_> = repos.into_iter().collect();
        repos.sort_by_cached_key(|(repo, _)| repo.identity_key());
        for (repo, (workspaces, roots, deferred_reads)) in repos {
            tracing::warn!(
                repo = %format_args!("{}/{}", repo.owner, repo.name),
                workspaces,
                roots,
                deferred_reads,
                "pr refresh: background refresh deferred by request budget; retrying next sweep"
            );
        }
    }
}

tokio::task_local! { static FORCE_AFTER: Instant; }
tokio::task_local! { static AUTOMATIC_MAX_AGE: Duration; }

pub(crate) async fn automatically_refresh<T>(
    interval_secs: u64,
    future: impl std::future::Future<Output = T>,
) -> T {
    AUTOMATIC_MAX_AGE
        .scope(Duration::from_secs(interval_secs), Box::pin(future))
        .await
}

pub(crate) async fn explicitly_refresh<T>(future: impl std::future::Future<Output = T>) -> T {
    FORCE_AFTER.scope(Instant::now(), Box::pin(future)).await
}

/// Preserve the original explicit demand timestamp across a retained task.
/// Background work stays unforced; nested owners must not start a new demand.
pub(crate) fn inherit_refresh<T>(
    future: impl std::future::Future<Output = T>,
) -> impl std::future::Future<Output = T> {
    let force_after = FORCE_AFTER.try_with(|at| *at).ok();
    let automatic_max_age = AUTOMATIC_MAX_AGE.try_with(|age| *age).ok();
    async move {
        let inherited = async move {
            match force_after {
                Some(at) => FORCE_AFTER.scope(at, future).await,
                None => future.await,
            }
        };
        match automatic_max_age {
            Some(age) => AUTOMATIC_MAX_AGE.scope(age, inherited).await,
            None => inherited.await,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
    scope: CacheScope,
    repo: RepoRef,
    number: Option<u64>,
    /// Open PRs of one head branch in the repository owner's account (other
    /// forks' same-name heads excluded): the oversized-repository path. Costed and capped like a single record read.
    head: Option<String>,
}

impl Key {
    /// The repository-wide open-PR listing.
    fn is_listing(&self) -> bool {
        self.number.is_none() && self.head.is_none()
    }
}

#[derive(Default)]
struct Index {
    branches: HashMap<String, Vec<PullRequest>>,
}

impl Index {
    fn matching(
        &self,
        branch: &str,
        base: Option<&str>,
        exclude: Option<u64>,
    ) -> Option<PullRequest> {
        let best = |name: &str| {
            self.branches
                .get(name)
                .into_iter()
                .flatten()
                .filter(|pr| Some(pr.number) != exclude)
                .max_by_key(|pr| pr.number)
        };
        if !branch.is_empty() {
            if let Some(pr) = best(branch) {
                return Some(pr.clone());
            }
        }
        pr_ops::base_ref_match_candidates(base)
            .iter()
            .filter_map(|b| best(b))
            .max_by_key(|pr| pr.number)
            .cloned()
    }
}

#[derive(Clone)]
enum Value {
    Listing(Arc<Index>),
    /// The repository has more open PRs than the page cap can list.
    Oversized,
    Record(Arc<PullRequest>),
}

struct Entry {
    started: Instant,
    finished: Option<Instant>,
    revision: u64,
    result: Result<Value>,
    // Background admission stopped this fill without a terminal forge result.
    // An overlapping explicit demand must try its own admission.
    background_deferred: bool,
}

#[derive(Default)]
struct Slot {
    revision: AtomicU64,
    entry: tokio::sync::Mutex<Option<Entry>>,
}

struct Budget {
    started: Instant,
    available: usize,
    pending: VecDeque<(Key, usize, Instant)>,
    grants: HashMap<Key, (usize, Instant)>,
}

impl Default for Budget {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            available: ATTEMPTS,
            pending: VecDeque::new(),
            grants: HashMap::new(),
        }
    }
}

/// Unused reservations return only to their original window. The admission
/// closure retains the lease through Octocrab's buffer and every retry/hop.
struct Lease {
    budget: Arc<Mutex<Budget>>,
    window: Instant,
    remaining: AtomicUsize,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut budget = self.budget.lock().unwrap();
        if budget.started == self.window {
            budget.available += self.remaining.load(Ordering::SeqCst);
        }
    }
}

impl Budget {
    fn reserve(
        shared: &Arc<Mutex<Self>>,
        key: &Key,
        retry_interval: Duration,
    ) -> Result<Arc<Lease>> {
        let now = Instant::now();
        // Allow at least one scheduled retry even with a slower user setting.
        // Default cadence retains the existing thirty-minute abandonment limit.
        let expires_at = now + (WINDOW * 10).max(retry_interval.saturating_mul(2));
        let cost = if key.is_listing() {
            LIST_RESERVATION
        } else {
            RECORD_RESERVATION
        };
        let mut state = shared.lock().unwrap();
        // A slow automatic caller may not return for several budget windows.
        // Keep its reserved turn until real demand expires, just like pending
        // work. Promotion itself must not renew that demand deadline.
        let mut released = 0;
        state.grants.retain(|key, (cost, deadline)| {
            let live = key.scope.is_current() && now < *deadline;
            if !live {
                released += *cost;
            }
            live
        });
        state.available += released;
        if now.duration_since(state.started) >= WINDOW {
            state.started = now;
            // Carried grants reserve capacity in the NEW window, not credits
            // in addition to its cap. Claimed leases still expire per window.
            state.available = ATTEMPTS - state.grants.values().map(|(cost, _)| cost).sum::<usize>();
        }
        state
            .pending
            .retain(|(key, _, deadline)| key.scope.is_current() && now < *deadline);
        // Queue position is FIFO age; this deadline follows actual retries.
        // Retrying active work must not expire behind a sustained backlog.
        if let Some((_, _, deadline)) = state.pending.iter_mut().find(|(k, _, _)| k == key) {
            *deadline = expires_at;
        }
        // Reserve older denied work first, even when the sweep visits a busy
        // workspace first again, preserving grants for slower callers.
        while let Some((_, cost, _)) = state.pending.front() {
            if *cost > state.available {
                break;
            }
            let (key, cost, deadline) = state.pending.pop_front().unwrap();
            state.available -= cost;
            state.grants.insert(key, (cost, deadline));
        }
        let admitted = state.grants.remove(key).is_some();
        if !admitted {
            if state.pending.is_empty() && state.available >= cost {
                state.available -= cost;
            } else {
                if state.pending.len() < REPOSITORIES + RECORDS
                    && !state.pending.iter().any(|(k, _, _)| k == key)
                {
                    state.pending.push_back((key.clone(), cost, expires_at));
                }
                return Err(unknown(BUDGET_DEFERRED));
            }
        }
        Ok(Arc::new(Lease {
            budget: shared.clone(),
            window: state.started,
            remaining: AtomicUsize::new(cost),
        }))
    }
}

type Slots = Arc<Mutex<HashMap<Key, (Instant, Arc<Slot>)>>>;

#[derive(Clone)]
pub(crate) struct Discovery {
    slots: Slots,
    budget: Arc<Mutex<Budget>>,
    concurrent: Arc<tokio::sync::Semaphore>,
    // Background reads answered with a budget deferral (fresh or shared from
    // the slot) since the last sweep summary drained them, per repository.
    deferred_reads: Arc<Mutex<HashMap<RepoRef, usize>>>,
}

impl Default for Discovery {
    fn default() -> Self {
        Self {
            slots: Arc::default(),
            budget: Arc::default(),
            concurrent: Arc::new(tokio::sync::Semaphore::new(4)),
            deferred_reads: Arc::default(),
        }
    }
}

fn unknown(message: &str) -> Error {
    Error::Api(message.into())
}

impl Discovery {
    fn note_deferred_read(&self, repo: &RepoRef) {
        *self
            .deferred_reads
            .lock()
            .unwrap()
            .entry(repo.clone())
            .or_default() += 1;
    }

    fn take_deferred_reads(&self) -> HashMap<RepoRef, usize> {
        std::mem::take(&mut *self.deferred_reads.lock().unwrap())
    }

    /// A successful listing started after `started` supersedes a record:
    /// the repository-wide list, or a head list that observed this PR.
    fn newer_listing(&self, key: &Key, started: Instant) -> bool {
        let Some(number) = key.number else {
            return false;
        };
        let slots = self.slots.lock().unwrap();
        let newer = |slot: &Slot, head: bool| {
            let Ok(entry) = slot.entry.try_lock() else {
                return false;
            };
            entry.as_ref().is_some_and(|entry| {
                entry.started > started
                    && match &entry.result {
                        Ok(Value::Listing(index)) if head => index
                            .branches
                            .values()
                            .flatten()
                            .any(|pr| pr.number == number),
                        Ok(Value::Listing(_)) => true,
                        _ => false,
                    }
            })
        };
        slots.iter().any(|(other, (_, slot))| {
            other.scope == key.scope
                && other.repo == key.repo
                && other.number.is_none()
                && newer(slot, other.head.is_some())
        })
    }
    pub(crate) fn last_attempt(
        &self,
        sc: &dyn SourceControl,
        repo: &RepoRef,
        number: u64,
    ) -> Option<Instant> {
        let scope = sc.cache_scope()?;
        let slots = self.slots.lock().unwrap();
        let (_, slot) = slots.get(&Key {
            scope,
            repo: repo.clone(),
            number: Some(number),
            head: None,
        })?;
        let Ok(entry) = slot.entry.try_lock() else {
            return Some(Instant::now());
        };
        entry.as_ref().map(|entry| entry.started)
    }

    #[cfg(test)]
    pub(crate) fn expire(&self) {
        self.age_entries(WINDOW);
        self.budget.lock().unwrap().started -= WINDOW;
    }

    #[cfg(test)]
    pub(crate) fn age_entries(&self, by: Duration) {
        for (_, slot) in self.slots.lock().unwrap().values() {
            if let Ok(mut entry) = slot.entry.try_lock() {
                if let Some(entry) = entry.as_mut() {
                    entry.started -= by;
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn exhaust_budget(&self) {
        let mut budget = self.budget.lock().unwrap();
        budget.available = 0;
        budget.grants.clear();
    }

    fn slot(&self, key: &Key) -> Result<Arc<Slot>> {
        let now = Instant::now();
        let mut slots = self.slots.lock().unwrap();
        slots.retain(|key, (used, slot)| {
            Arc::strong_count(slot) > 1
                || (key.scope.is_current() && now.duration_since(*used) < WINDOW * 10)
        });
        if let Some((at, slot)) = slots.get_mut(key) {
            *at = now;
            return Ok(slot.clone());
        }
        let is_list = key.is_listing();
        let cap = if is_list { REPOSITORIES } else { RECORDS };
        if slots.keys().filter(|k| k.is_listing() == is_list).count() >= cap {
            let oldest = slots
                .iter()
                .filter(|(k, (_, s))| k.is_listing() == is_list && Arc::strong_count(s) == 1)
                .min_by_key(|(_, (at, _))| *at)
                .map(|(k, _)| k.clone());
            let Some(oldest) = oldest else {
                return Err(unknown("PR refresh cache busy"));
            };
            slots.remove(&oldest);
        }
        let slot = Arc::new(Slot::default());
        slots.insert(key.clone(), (now, slot.clone()));
        Ok(slot)
    }

    pub(crate) fn invalidate(&self, sc: &dyn SourceControl, repo: &RepoRef) {
        let Some(scope) = sc.cache_scope() else {
            return;
        };
        for (key, (_, slot)) in self.slots.lock().unwrap().iter() {
            if key.scope == scope && key.repo == *repo {
                slot.revision.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    async fn read(&self, services: &Services, sc: &dyn SourceControl, key: Key) -> Result<Value> {
        if !key.scope.is_current() {
            return Err(unknown("PR refresh authorization changed"));
        }
        let slot = self.slot(&key)?;
        let operation = if key.number.is_none() {
            Operation::Discovery
        } else {
            Operation::PrDetail
        };
        let mut entry = if let Ok(guard) = slot.entry.try_lock() {
            guard
        } else {
            record_reuse(operation, Reuse::InFlight);
            slot.entry.lock().await
        };
        let revision = slot.revision.load(Ordering::SeqCst);
        let force_after = FORCE_AFTER.try_with(|at| *at).ok();
        let max_age = AUTOMATIC_MAX_AGE.try_with(|age| *age).unwrap_or(WINDOW);
        let merged = matches!(entry.as_ref().map(|e| &e.result), Some(Ok(Value::Record(pr))) if pr.state == PrState::Merged);
        // A monitor/hover may have observed a newer record since our last
        // background fill. Borrow that record before returning our own hit.
        if force_after.is_none() {
            if let Some(number) = key.number {
                if let Some((pr, at)) = crate::pr_monitor::cached_record_for_discovery(
                    &services.pr_cache,
                    &key.repo,
                    number,
                    &key.scope,
                    max_age,
                ) {
                    let at = Instant::from_std(at);
                    if (!merged || pr.state == PrState::Merged)
                        && entry.as_ref().is_none_or(|cached| cached.started <= at)
                        && (pr.state == PrState::Merged || !self.newer_listing(&key, at))
                    {
                        let value = Value::Record(Arc::new(pr));
                        *entry = Some(Entry {
                            started: at,
                            finished: Some(Instant::now()),
                            revision,
                            result: Ok(value.clone()),
                            background_deferred: false,
                        });
                        record_reuse(Operation::PrDetail, Reuse::CacheHit);
                        return Ok(value);
                    }
                }
            }
        }
        // An oversized marker carries no PR data, so neither invalidation nor
        // an explicit refresh needs the capped list again; the per-head reads
        // that replace it refresh normally.
        if let Some(cached) = entry.as_ref() {
            if matches!(cached.result, Ok(Value::Oversized))
                && key.scope.is_current()
                && cached.started.elapsed() < OVERSIZED_RECHECK
            {
                record_reuse(operation, Reuse::CacheHit);
                return Ok(Value::Oversized);
            }
        }
        if let Some(cached) = entry.as_ref() {
            if cached.revision == revision
                && !(force_after.is_some() && cached.background_deferred)
                && key.scope.is_current()
                && (merged
                    || (cached.started.elapsed() < max_age
                        && !self.newer_listing(&key, cached.started)))
                && force_after
                    .is_none_or(|at| cached.finished.is_some_and(|finished| finished >= at))
            {
                record_reuse(operation, Reuse::CacheHit);
                if cached.background_deferred && cached.result.is_err() {
                    self.note_deferred_read(&key.repo);
                }
                return cached.result.clone();
            }
        }
        let started = Instant::now();
        // Cancellation keeps an unknown result for this window, not an empty
        // list or an immediate retry by the next checkout.
        *entry = Some(Entry {
            started,
            finished: None,
            revision,
            result: Err(unknown("PR refresh interrupted")),
            background_deferred: false,
        });
        let mut background_deferred = false;
        let result = async {
            if services.sweeps_rate_limited() {
                return Err(unknown(QUOTA_PAUSED));
            }
            // An explicit user refresh has its own demand; background
            // saturation must not defer it. Keep shared concurrency and the
            // per-attempt authorization/quota checks for both kinds of read.
            let lease = force_after
                .is_none()
                .then(|| {
                    Budget::reserve(&self.budget, &key, max_age)
                        .inspect_err(|_| background_deferred = true)
                })
                .transpose()?;
            let _permit = self
                .concurrent
                .acquire()
                .await
                .map_err(|_| unknown("PR refresh stopped"))?;
            let owner = services.clone();
            let scope = key.scope.clone();
            let budget_denied = Arc::new(AtomicBool::new(false));
            let denied = budget_denied.clone();
            let admission = Arc::new(move || {
                if !scope.is_current() || owner.sweeps_rate_limited() {
                    return false;
                }
                let allowed = lease.as_ref().is_none_or(|lease| {
                    lease.window.elapsed() < WINDOW
                        && lease
                            .remaining
                            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                            .is_ok()
                });
                if !allowed {
                    denied.store(true, Ordering::SeqCst);
                }
                allowed
            });
            let (result, terminal_denial) = with_admission_tracking(admission, async {
                if let Some(number) = key.number {
                    return sc
                        .get_pr(&key.repo, number)
                        .await
                        .map(|pr| Value::Record(Arc::new(pr)));
                }
                if let Some(head) = &key.head {
                    let mut index = Index::default();
                    for pr in sc.list_open_prs_by_head(&key.repo, head).await? {
                        if pr.state == PrState::Open && pr.source_branch == *head {
                            index.branches.entry(head.clone()).or_default().push(pr);
                        }
                    }
                    return Ok(Value::Listing(Arc::new(index)));
                }
                let mut index = Index::default();
                let mut cursor = None;
                let mut seen = HashSet::new();
                let mut numbers = HashSet::new();
                for _ in 0..MAX_PAGES {
                    // Only the repository owner's heads: another fork's
                    // same-name branch is not this workspace's (#8010).
                    let page = sc.list_own_open_prs(&key.repo, cursor.clone()).await?;
                    if page.items.len() > 100 {
                        return Err(unknown("oversized open PR page"));
                    }
                    for pr in page.items {
                        // Duplicate PRs across pages mean the listing moved under
                        // pagination. Do not turn that torn snapshot into absence.
                        if pr.state != PrState::Open || !numbers.insert(pr.number) {
                            return Err(unknown("inconsistent open PR pages"));
                        }
                        index
                            .branches
                            .entry(pr.source_branch.clone())
                            .or_default()
                            .push(pr);
                    }
                    let Some(next) = page.next_cursor else {
                        return Ok(Value::Listing(Arc::new(index)));
                    };
                    if next.is_empty()
                        || !seen.insert(next.clone())
                        || Some(&next) == cursor.as_ref()
                    {
                        return Err(unknown("invalid open PR pagination cursor"));
                    }
                    cursor = Some(next);
                }
                Ok(Value::Oversized)
            })
            .await;
            // A refused retry can still return a real 429/500 response. Only
            // a terminal local denial may be bypassed by an explicit demand.
            background_deferred = terminal_denial && budget_denied.load(Ordering::SeqCst);
            result
        }
        .await;
        // Up-front and mid-lease budget denials are one condition for every
        // consumer of this slot: report both as BUDGET_DEFERRED.
        let result = match result {
            Err(_) if background_deferred => Err(unknown(BUDGET_DEFERRED)),
            other => other,
        };
        if !key.scope.is_current() || revision != slot.revision.load(Ordering::SeqCst) {
            return Err(unknown("PR refresh invalidated during fetch"));
        }
        if background_deferred && result.is_err() {
            self.note_deferred_read(&key.repo);
        }
        // The record this read just fetched is about to move the workspace
        // PR pill; hand it to the monitor sweep too, so a monitor on the
        // same PR cannot keep showing the old lifecycle until its own poll.
        if let Ok(Value::Record(pr)) = &result {
            services.observe_pr_record(&key.repo, pr);
        }
        *entry = Some(Entry {
            started,
            finished: Some(Instant::now()),
            revision,
            result: result.clone(),
            background_deferred,
        });
        result
    }
}

impl Services {
    pub(crate) async fn linked_pr_record(
        &self,
        sc: &dyn SourceControl,
        repo: &RepoRef,
        number: u64,
    ) -> Result<PullRequest> {
        if let Some(scope) = sc.cache_scope() {
            if !scope.is_current() {
                return Err(unknown("PR refresh authorization changed"));
            }
            // Keep discovery alive even when every consumer currently has an
            // open link. Listing failure is unknown, but may not suppress a
            // separately successful linked-status confirmation.
            if let Err(e @ Error::RateLimited(_)) = self
                .pr_discovery
                .read(
                    self,
                    sc,
                    Key {
                        scope: scope.clone(),
                        repo: repo.clone(),
                        number: None,
                        head: None,
                    },
                )
                .await
            {
                return Err(e);
            }
            if !scope.is_current() {
                return Err(unknown("PR refresh authorization changed"));
            }
        }
        self.shared_pr_record(sc, repo, number).await
    }

    pub(crate) async fn discover_shared_pr(
        &self,
        sc: &dyn SourceControl,
        repo: &RepoRef,
        branch: &str,
        base: Option<&str>,
        exclude: Option<u64>,
    ) -> Result<Option<PullRequest>> {
        let Some(scope) = sc.cache_scope() else {
            return pr_ops::discover_matching_open_pr(sc, repo, branch, base, exclude).await;
        };
        let key = |head: Option<String>| Key {
            scope: scope.clone(),
            repo: repo.clone(),
            number: None,
            head,
        };
        let pr = match self.pr_discovery.read(self, sc, key(None)).await? {
            Value::Listing(index) => index.matching(branch, base, exclude),
            Value::Oversized => {
                // Same precedence as the full list: the workspace branch
                // first, then its baseRef candidates.
                let mut index = Index::default();
                let mut heads = pr_ops::base_ref_match_candidates(base);
                if !branch.is_empty() {
                    heads.retain(|head| head != branch);
                    heads.insert(0, branch.to_string());
                }
                for head in heads {
                    let Value::Listing(page) =
                        self.pr_discovery.read(self, sc, key(Some(head))).await?
                    else {
                        unreachable!()
                    };
                    for (name, prs) in &page.branches {
                        index
                            .branches
                            .entry(name.clone())
                            .or_default()
                            .extend(prs.iter().cloned());
                    }
                    if index.matching(branch, None, exclude).is_some() {
                        break;
                    }
                }
                index.matching(branch, base, exclude)
            }
            Value::Record(_) => unreachable!(),
        };
        let Some(pr) = pr else {
            return Ok(None);
        };
        // A detail read, shared per number, supplies mergeability and confirms
        // this PR is still open before linking it. Failure retains existing links.
        let detail = self.shared_pr_record(sc, repo, pr.number).await?;
        Ok(
            (detail.state == PrState::Open && pr_ops::pr_matches_workspace(&detail, branch, base))
                .then_some(detail),
        )
    }

    pub(crate) async fn shared_pr_record(
        &self,
        sc: &dyn SourceControl,
        repo: &RepoRef,
        number: u64,
    ) -> Result<PullRequest> {
        let Some(scope) = sc.cache_scope() else {
            let pr = sc.get_pr(repo, number).await?;
            self.observe_pr_record(repo, &pr);
            return Ok(pr);
        };
        let Value::Record(pr) = self
            .pr_discovery
            .read(
                self,
                sc,
                Key {
                    scope,
                    repo: repo.clone(),
                    number: Some(number),
                    head: None,
                },
            )
            .await?
        else {
            unreachable!()
        };
        Ok((*pr).clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope() -> CacheScope {
        intent_sourcecontrol::GitHubSourceControl::new("discovery-unit", None)
            .unwrap()
            .cache_scope()
            .unwrap()
    }
    fn key(scope: &CacheScope, repo: usize, number: Option<u64>) -> Key {
        Key {
            scope: scope.clone(),
            repo: RepoRef::new("o", format!("r{repo}")),
            number,
            head: None,
        }
    }

    /// The sweep classifies a deferral after it crossed the service-error
    /// boundary; a reworded mapping must not silently restore the per-root
    /// WARN fan-out (intent-hq/intent#7264).
    #[test]
    fn budget_deferral_is_classified_on_both_sides_of_the_error_mapping() {
        let budget = Arc::new(Mutex::new(Budget::default()));
        budget.lock().unwrap().available = 0;
        let denied = Budget::reserve(&budget, &key(&scope(), 0, None), WINDOW)
            .err()
            .expect("an exhausted budget defers background work");
        assert!(is_budget_deferral_sc(&denied), "{denied:?}");
        let mapped = pr_ops::map_sc_err(denied);
        assert!(is_budget_deferral(&mapped), "{mapped:?}");

        let other = unknown("PR refresh timed out");
        assert!(!is_budget_deferral_sc(&other));
        assert!(!is_budget_deferral(&pr_ops::map_sc_err(other)));
    }

    #[test]
    fn shared_discovery_cache_is_bounded_and_in_flight_slots_are_not_evicted() {
        let discovery = Discovery::default();
        let scope = scope();
        let pinned: Vec<_> = (0..REPOSITORIES)
            .map(|i| discovery.slot(&key(&scope, i, None)).unwrap())
            .collect();
        assert!(discovery.slot(&key(&scope, REPOSITORIES, None)).is_err());
        drop(pinned);
        discovery.slot(&key(&scope, REPOSITORIES, None)).unwrap();
        for i in 0..RECORDS + 100 {
            discovery.slot(&key(&scope, 0, Some(i as u64))).unwrap();
        }
        let slots = discovery.slots.lock().unwrap();
        assert_eq!(
            slots.keys().filter(|k| k.number.is_none()).count(),
            REPOSITORIES
        );
        assert_eq!(slots.keys().filter(|k| k.number.is_some()).count(), RECORDS);
    }

    #[test]
    fn shared_discovery_budget_refunds_unused_and_prioritizes_deferred_work() {
        let budget = Arc::new(Mutex::new(Budget::default()));
        let scope = scope();
        let first = Budget::reserve(&budget, &key(&scope, 0, None), WINDOW).unwrap();
        first.remaining.fetch_sub(3, Ordering::SeqCst);
        drop(first);
        assert_eq!(budget.lock().unwrap().available, ATTEMPTS - 3);
        // Exhaust the remaining budget, then register a backlog in visitation
        // order. Next window must reserve it before the first workspace again.
        budget.lock().unwrap().available = 0;
        for i in 1..=4 {
            assert!(Budget::reserve(&budget, &key(&scope, i, None), WINDOW).is_err());
        }
        budget.lock().unwrap().started -= WINDOW;
        assert!(Budget::reserve(&budget, &key(&scope, 0, None), WINDOW).is_err());
        for i in 1..=3 {
            let lease = Budget::reserve(&budget, &key(&scope, i, None), WINDOW).unwrap();
            lease.remaining.store(0, Ordering::SeqCst);
        }
        budget.lock().unwrap().started -= WINDOW;
        let fourth = Budget::reserve(&budget, &key(&scope, 4, None), WINDOW).unwrap();
        assert_eq!(fourth.remaining.load(Ordering::SeqCst), LIST_RESERVATION);
    }

    #[test]
    fn shared_discovery_old_leases_cannot_refill_a_new_window() {
        let budget = Arc::new(Mutex::new(Budget::default()));
        let scope = scope();
        let lease = Budget::reserve(&budget, &key(&scope, 0, None), WINDOW).unwrap();
        budget.lock().unwrap().started -= WINDOW;
        let current = Budget::reserve(&budget, &key(&scope, 1, None), WINDOW).unwrap();
        let available = budget.lock().unwrap().available;
        drop(lease);
        assert_eq!(budget.lock().unwrap().available, available);
        drop(current);
        assert_eq!(budget.lock().unwrap().available, ATTEMPTS);
    }
    #[tokio::test(start_paused = true)]
    async fn shared_discovery_carried_grants_share_the_current_window_cap() {
        let budget = Arc::new(Mutex::new(Budget::default()));
        let scope = scope();
        budget.lock().unwrap().available = 0;
        for repo in 0..3 {
            assert!(Budget::reserve(&budget, &key(&scope, repo, None), WINDOW).is_err());
        }
        tokio::time::advance(WINDOW).await;
        let old = Budget::reserve(&budget, &key(&scope, 0, None), WINDOW).unwrap();
        // Two unclaimed grants outlive four windows before their idle callers
        // return. New work must share capacity with them, never add to it.
        tokio::time::advance(WINDOW * 4).await;
        let current = Budget::reserve(&budget, &key(&scope, 3, Some(1)), WINDOW).unwrap();
        let mut leases = vec![current];
        for repo in 1..3 {
            leases.push(Budget::reserve(&budget, &key(&scope, repo, None), WINDOW).unwrap());
        }
        leases.push(Budget::reserve(&budget, &key(&scope, 4, None), WINDOW).unwrap());
        leases.push(Budget::reserve(&budget, &key(&scope, 3, Some(2)), WINDOW).unwrap());
        assert_eq!(budget.lock().unwrap().available, 0);
        assert_eq!(
            leases
                .iter()
                .map(|l| l.remaining.load(Ordering::SeqCst))
                .sum::<usize>(),
            ATTEMPTS
        );
        assert!(leases.iter().all(|l| l.window == Instant::now()));
        drop(old);
        assert_eq!(
            budget.lock().unwrap().available,
            0,
            "old leases cannot refund carried grants"
        );
        for lease in leases {
            lease.remaining.store(0, Ordering::SeqCst);
        }
        assert!(Budget::reserve(&budget, &key(&scope, 3, Some(3)), WINDOW).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn shared_discovery_abandoned_grants_expire_at_original_demand_deadline() {
        // Exercise pruning both during and at the reset of a budget window.
        for reset_at_expiry in [false, true] {
            let budget = Arc::new(Mutex::new(Budget::default()));
            let scope = scope();
            budget.lock().unwrap().available = 0;
            for repo in 0..3 {
                assert!(Budget::reserve(&budget, &key(&scope, repo, None), WINDOW).is_err());
            }
            tokio::time::advance(WINDOW).await;
            let active = key(&scope, 3, None);
            assert!(Budget::reserve(&budget, &active, WINDOW).is_err());
            tokio::time::advance((WINDOW * 9).checked_sub(Duration::from_secs(1)).unwrap()).await;
            assert!(Budget::reserve(&budget, &active, WINDOW).is_err());
            assert_eq!(
                budget.lock().unwrap().grants.len(),
                3,
                "live until exactly 1800s"
            );
            if reset_at_expiry {
                budget.lock().unwrap().started -= WINDOW;
            }
            tokio::time::advance(Duration::from_secs(1)).await;
            let lease = Budget::reserve(&budget, &active, WINDOW).unwrap();
            assert!(budget.lock().unwrap().grants.is_empty());
            assert_eq!(
                budget.lock().unwrap().available,
                ATTEMPTS - LIST_RESERVATION
            );
            drop(lease);
            assert_eq!(
                budget.lock().unwrap().available,
                ATTEMPTS,
                "refund exactly once"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shared_discovery_revoked_grants_refund_once_with_or_without_window_reset() {
        for reset in [false, true] {
            let budget = Arc::new(Mutex::new(Budget::default()));
            let revoked = scope();
            budget.lock().unwrap().available = 0;
            for repo in 0..3 {
                assert!(Budget::reserve(&budget, &key(&revoked, repo, None), WINDOW).is_err());
            }
            tokio::time::advance(WINDOW).await;
            assert!(Budget::reserve(&budget, &key(&revoked, 3, None), WINDOW).is_err());
            assert_eq!(budget.lock().unwrap().grants.len(), 3);
            intent_sourcecontrol::cache_scope::invalidate_authorization();
            if reset {
                tokio::time::advance(WINDOW).await;
            }
            let current = scope();
            for _ in 0..2 {
                let lease = Budget::reserve(&budget, &key(&current, 4, None), WINDOW).unwrap();
                assert!(budget.lock().unwrap().grants.is_empty());
                assert!(budget.lock().unwrap().pending.is_empty());
                assert_eq!(
                    budget.lock().unwrap().available,
                    ATTEMPTS - LIST_RESERVATION
                );
                drop(lease);
                assert_eq!(budget.lock().unwrap().available, ATTEMPTS);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shared_discovery_slow_abandoned_demand_expires_without_promotion_renewal() {
        for seconds in [1800, 3600] {
            for promote in [false, true] {
                let budget = Arc::new(Mutex::new(Budget::default()));
                let scope = scope();
                let abandoned = key(&scope, 0, None);
                let active = key(&scope, 1, None);
                let interval = Duration::from_secs(seconds);
                budget.lock().unwrap().available = 0;
                assert!(Budget::reserve(&budget, &abandoned, interval).is_err());
                tokio::time::advance(WINDOW).await;
                if promote {
                    drop(Budget::reserve(&budget, &active, WINDOW).unwrap());
                }
                // Freeze an exhausted window so we can observe the pending
                // deadline too, without implicitly promoting the waiter.
                tokio::time::advance(
                    (interval * 2)
                        .checked_sub(WINDOW + Duration::from_secs(1))
                        .unwrap(),
                )
                .await;
                {
                    let mut state = budget.lock().unwrap();
                    state.started = Instant::now();
                    state.available = 0;
                }
                assert!(Budget::reserve(&budget, &active, WINDOW).is_err());
                {
                    let state = budget.lock().unwrap();
                    assert!(
                        state.grants.contains_key(&abandoned)
                            || state.pending.iter().any(|(k, _, _)| k == &abandoned)
                    );
                }
                tokio::time::advance(Duration::from_secs(1)).await;
                let _ = Budget::reserve(&budget, &active, WINDOW);
                let state = budget.lock().unwrap();
                assert!(!state.grants.contains_key(&abandoned));
                assert!(state.pending.iter().all(|(k, _, _)| k != &abandoned));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shared_discovery_repair_active_fifo_survives_sixty_windows() {
        let budget = Arc::new(Mutex::new(Budget::default()));
        let scope = scope();
        let keys: Vec<_> = (0..170)
            .map(|i| key(&scope, i, None))
            .chain((0..20).map(|i| key(&scope, 170, Some(i))))
            .collect();
        let mut admitted = HashSet::new();
        for _ in 0..60 {
            let mut attempts = 0;
            for (i, key) in keys.iter().enumerate() {
                if let Ok(lease) = Budget::reserve(&budget, key, WINDOW) {
                    // A complete ten-page list, or one targeted PR read.
                    let cost = if key.number.is_none() { 10 } else { 1 };
                    lease.remaining.fetch_sub(cost, Ordering::SeqCst);
                    attempts += cost;
                    admitted.insert(i);
                }
            }
            assert!(attempts <= ATTEMPTS);
            tokio::time::advance(WINDOW).await;
        }
        assert_eq!(
            admitted.len(),
            keys.len(),
            "continuously active late repositories and records must not starve"
        );
    }
    #[tokio::test(start_paused = true)]
    async fn shared_discovery_repair_fifo_expires_only_abandoned_waiters() {
        let budget = Arc::new(Mutex::new(Budget::default()));
        let scope = scope();
        let active = key(&scope, 0, None);
        let abandoned = key(&scope, 1, None);
        budget.lock().unwrap().available = 0;
        assert!(Budget::reserve(&budget, &active, WINDOW).is_err());
        assert!(Budget::reserve(&budget, &abandoned, WINDOW).is_err());
        for _ in 0..11 {
            tokio::time::advance(WINDOW).await;
            // Keep this window exhausted, so only liveness/retention runs.
            budget.lock().unwrap().started = Instant::now();
            assert!(Budget::reserve(&budget, &active, WINDOW).is_err());
        }
        let state = budget.lock().unwrap();
        assert_eq!(state.pending.len(), 1);
        assert!(state.pending.front().is_some_and(|(k, _, _)| k == &active));
    }
}
