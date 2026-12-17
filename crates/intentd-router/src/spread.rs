//! Spread mode (`INTENTD_ROUTER_MODE=spread`): the live process directory,
//! NATS-health debounce, short negative route cache, and least-connections
//! selection over a tenant's holder and its forwarding replicas.
//!
//! Rules (P0 §7):
//! - Candidates for a new upgrade are the tenant's live holder plus every
//!   other live, protocol-compatible process that forwards to the holder
//!   and reports a healthy NATS link. A dead or expired process is never
//!   listed (`expires_at > clock_timestamp()`), whatever its last
//!   `nats_healthy`.
//! - A tenant whose holder reports NATS down (which includes a cluster-wide
//!   NATS outage) falls back to holder-sticky: only the holder is a
//!   candidate, so it is never blackholed.
//! - Draining is debounced: a non-holder connection is closed with `1001`
//!   only once its process (or the tenant's holder) has been observed
//!   unhealthy continuously for the grace. A shorter blip closes nothing;
//!   new upgrades skip an unhealthy process at once.

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher as _, Hasher as _};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use intent_core::Result;
use intent_store::postgres::{live_server_processes, PgPool, ServerProcessCandidate};

use crate::holder::HolderTarget;

/// One live process as the router last saw it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProcessEntry {
    pub target: HolderTarget,
    pub nats_healthy: bool,
    pub forwarding: bool,
    /// When the router first saw this process report NATS down, in the
    /// current unhealthy run (`None` while healthy).
    pub unhealthy_since: Option<Instant>,
}

impl ProcessEntry {
    /// Whether the process has been unhealthy for at least `grace` at `now`.
    pub fn drainable(&self, now: Instant, grace: Duration) -> bool {
        self.unhealthy_since
            .is_some_and(|since| now.saturating_duration_since(since) >= grace)
    }
}

/// Snapshot of live processes keyed by `instance_id`.
pub(crate) type Directory = HashMap<String, ProcessEntry>;

/// Merge a fresh listing into the previous directory, carrying each
/// process's `unhealthy_since` across polls while it stays unhealthy at the
/// same address.
pub(crate) fn merge_directory(
    previous: &Directory,
    fresh: Vec<ServerProcessCandidate>,
    now: Instant,
) -> Directory {
    fresh
        .into_iter()
        .map(|candidate| {
            let target = HolderTarget {
                instance_id: candidate.info.instance_id,
                internal_addr: candidate.info.internal_addr,
                build_commit: candidate.info.build_commit,
            };
            let unhealthy_since = if candidate.nats_healthy {
                None
            } else {
                previous
                    .get(&target.instance_id)
                    .filter(|prev| prev.target.internal_addr == target.internal_addr)
                    .and_then(|prev| prev.unhealthy_since)
                    .or(Some(now))
            };
            (
                target.instance_id.clone(),
                ProcessEntry {
                    target,
                    nats_healthy: candidate.nats_healthy,
                    forwarding: candidate.forwarding,
                    unhealthy_since,
                },
            )
        })
        .collect()
}

/// Whether `entry` is the live row for the process at `(instance_id, addr)`.
fn same_process(entry: &ProcessEntry, instance_id: &str, internal_addr: &str) -> bool {
    entry.target.instance_id == instance_id && entry.target.internal_addr == internal_addr
}

/// Candidates for a new upgrade of a tenant whose live holder is `holder`.
///
/// The holder comes first and is always a candidate. When the holder reports
/// NATS down (directly or through a cluster-wide outage), the tenant falls
/// back to holder-sticky. Otherwise every other live process that forwards
/// and reports NATS healthy is a candidate.
///
/// `negative` (the negative cache) removes replicas only: the holder lookup
/// is the source of truth for the holder, so a cached failure never cuts a
/// tenant off from it. `tried` (processes this upgrade already dialled)
/// removes any candidate, the holder included.
pub(crate) fn spread_candidates(
    holder: &HolderTarget,
    directory: &Directory,
    negative: &HashSet<RouteKey>,
    tried: &HashSet<RouteKey>,
) -> Vec<HolderTarget> {
    // A holder not (yet) in the directory snapshot is treated as healthy:
    // the holder lookup just proved its row live.
    let holder_healthy = directory
        .get(&holder.instance_id)
        .filter(|e| same_process(e, &holder.instance_id, &holder.internal_addr))
        .is_none_or(|e| e.nats_healthy);
    let mut out = vec![holder.clone()];
    if holder_healthy {
        let mut replicas: Vec<&ProcessEntry> = directory
            .values()
            .filter(|e| e.target.instance_id != holder.instance_id)
            .filter(|e| e.nats_healthy && e.forwarding)
            .collect();
        replicas.sort_by(|a, b| a.target.instance_id.cmp(&b.target.instance_id));
        out.extend(replicas.into_iter().map(|e| e.target.clone()));
    }
    out.retain(|t| {
        let key = route_key(t);
        let is_holder =
            t.instance_id == holder.instance_id && t.internal_addr == holder.internal_addr;
        !tried.contains(&key) && (is_holder || !negative.contains(&key))
    });
    out
}

/// A process as dialled: `(instance_id, internal_addr)`, so a process that
/// restarts at a new address is not skipped for its old one.
pub(crate) type RouteKey = (String, String);

pub(crate) fn route_key(target: &HolderTarget) -> RouteKey {
    (target.instance_id.clone(), target.internal_addr.clone())
}

/// Pick the candidate with the fewest connections (`load`), breaking ties
/// with `tie_break` (an index into the tied set, reduced modulo its length).
pub(crate) fn least_loaded(
    candidates: &[HolderTarget],
    load: &HashMap<String, usize>,
    tie_break: u64,
) -> Option<HolderTarget> {
    let min = candidates
        .iter()
        .map(|c| load.get(&c.instance_id).copied().unwrap_or(0))
        .min()?;
    let tied: Vec<&HolderTarget> = candidates
        .iter()
        .filter(|c| load.get(&c.instance_id).copied().unwrap_or(0) == min)
        .collect();
    let len = u64::try_from(tied.len()).unwrap_or(1).max(1);
    let index = usize::try_from(tie_break % len).unwrap_or(0);
    tied.get(index).map(|t| (*t).clone())
}

/// A random tie-break value (no extra dependency: std's per-instance random
/// hasher keys).
pub(crate) fn random_tie_break() -> u64 {
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u64(0);
    hasher.finish()
}

/// Why spread mode closes a connection on a poll.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SpreadDrain {
    /// The bound process's row is gone, expired, or replaced.
    ProcessGone,
    /// The bound non-holder process lost NATS for at least the grace, or the
    /// tenant's holder did (holder-sticky fallback), or it cannot forward.
    ReplicaDegraded,
}

/// Decide whether a spread-mode connection bound to `(instance_id, addr)`
/// stays open. `holder` is the tenant's live holder (`None` when it has
/// none right now: a hand-off gap closes no replica connection).
pub(crate) fn spread_drain(
    instance_id: &str,
    internal_addr: &str,
    holder: Option<&HolderTarget>,
    directory: &Directory,
    now: Instant,
    grace: Duration,
) -> Option<SpreadDrain> {
    let Some(entry) = directory
        .get(instance_id)
        .filter(|e| same_process(e, instance_id, internal_addr))
    else {
        return Some(SpreadDrain::ProcessGone);
    };
    let holder = holder?;
    if holder.instance_id == instance_id && holder.internal_addr == internal_addr {
        // The holder is never drained: it serves its clients without NATS.
        return None;
    }
    if !entry.forwarding || entry.drainable(now, grace) {
        return Some(SpreadDrain::ReplicaDegraded);
    }
    let holder_drainable = directory
        .get(&holder.instance_id)
        .filter(|e| same_process(e, &holder.instance_id, &holder.internal_addr))
        .is_some_and(|e| e.drainable(now, grace));
    holder_drainable.then_some(SpreadDrain::ReplicaDegraded)
}

/// The live process directory, refreshed by the poll loop every tick and on
/// demand by upgrades when stale.
pub(crate) struct ProcessDirectory {
    pool: PgPool,
    expected_protocol: u32,
    state: Mutex<DirectoryState>,
}

#[derive(Default)]
struct DirectoryState {
    fetched_at: Option<Instant>,
    processes: Arc<Directory>,
}

impl ProcessDirectory {
    pub fn new(pool: PgPool, expected_protocol: u32) -> Self {
        Self {
            pool,
            expected_protocol,
            state: Mutex::new(DirectoryState::default()),
        }
    }

    /// Re-read every live process. On a Postgres error the previous snapshot
    /// stays (R0 §3: never act on a failed read).
    ///
    /// # Errors
    /// When the listing fails.
    pub async fn refresh(&self) -> Result<Arc<Directory>> {
        let fresh = live_server_processes(&self.pool, self.expected_protocol).await?;
        let now = Instant::now();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let merged = Arc::new(merge_directory(&state.processes, fresh, now));
        state.processes = merged.clone();
        state.fetched_at = Some(now);
        Ok(merged)
    }

    /// The last snapshot, without refreshing.
    pub fn last(&self) -> Arc<Directory> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .processes
            .clone()
    }

    /// The snapshot, refreshed first when older than `max_age`. A failed
    /// refresh serves the previous snapshot (possibly empty: the holder
    /// alone).
    pub async fn snapshot(&self, max_age: Duration) -> Arc<Directory> {
        let (fresh_enough, current) = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                state.fetched_at.is_some_and(|t| t.elapsed() < max_age),
                state.processes.clone(),
            )
        };
        if fresh_enough {
            return current;
        }
        match self.refresh().await {
            Ok(dir) => dir,
            Err(err) => {
                tracing::warn!(%err, "process directory refresh failed; using last snapshot");
                current
            }
        }
    }
}

/// Short-lived `(tenant, instance_id)` exclusions after a `421` or a failed
/// dial, so the next upgrades try another candidate.
#[derive(Default)]
pub(crate) struct NegativeRoutes {
    entries: Mutex<HashMap<(String, RouteKey), Instant>>,
}

impl NegativeRoutes {
    pub fn insert(&self, tenant: &str, target: &HolderTarget, ttl: Duration) {
        let mut map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        map.retain(|_, until| *until > now);
        map.insert((tenant.to_owned(), route_key(target)), now + ttl);
    }

    pub fn excluded(&self, tenant: &str) -> HashSet<RouteKey> {
        let map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        map.iter()
            .filter(|((t, _), until)| t == tenant && **until > now)
            .map(|((_, key), _)| key.clone())
            .collect()
    }
}

/// Upgrades picked but not yet registered, per instance, so concurrent
/// upgrades do not all pick the same least-loaded process.
#[derive(Default)]
pub(crate) struct PendingPicks {
    counts: Mutex<HashMap<String, usize>>,
}

impl PendingPicks {
    pub fn snapshot(&self) -> HashMap<String, usize> {
        self.counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn reserve(self: &Arc<Self>, instance_id: &str) -> PendingPick {
        *self
            .counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(instance_id.to_owned())
            .or_default() += 1;
        PendingPick {
            picks: self.clone(),
            instance_id: instance_id.to_owned(),
        }
    }
}

/// Releases one pending pick on drop.
pub(crate) struct PendingPick {
    picks: Arc<PendingPicks>,
    instance_id: String,
}

impl Drop for PendingPick {
    fn drop(&mut self) {
        let mut map = self
            .picks
            .counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(n) = map.get_mut(&self.instance_id) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                map.remove(&self.instance_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use intent_store::postgres::ServerProcessInfo;

    fn target(id: &str) -> HolderTarget {
        HolderTarget {
            instance_id: id.to_owned(),
            internal_addr: format!("{id}:1"),
            build_commit: String::new(),
        }
    }

    fn candidate(id: &str, nats_healthy: bool, forwarding: bool) -> ServerProcessCandidate {
        ServerProcessCandidate {
            info: ServerProcessInfo {
                instance_id: id.to_owned(),
                internal_addr: format!("{id}:1"),
                router_protocol_version: 1,
                build_commit: String::new(),
            },
            nats_healthy,
            forwarding,
        }
    }

    fn dir(rows: &[(&str, bool, bool)], now: Instant) -> Directory {
        merge_directory(
            &Directory::new(),
            rows.iter()
                .map(|(id, h, f)| candidate(id, *h, *f))
                .collect(),
            now,
        )
    }

    fn ids(targets: &[HolderTarget]) -> Vec<&str> {
        targets.iter().map(|t| t.instance_id.as_str()).collect()
    }

    #[test]
    fn candidates_are_holder_plus_healthy_forwarding_replicas() {
        let now = Instant::now();
        let d = dir(
            &[
                ("h", true, true),
                ("r1", true, true),
                ("r2", false, true),
                ("r3", true, false),
            ],
            now,
        );
        let got = spread_candidates(&target("h"), &d, &HashSet::new(), &HashSet::new());
        assert_eq!(ids(&got), ["h", "r1"]);
    }

    #[test]
    fn unhealthy_holder_falls_back_to_holder_sticky() {
        let now = Instant::now();
        let d = dir(&[("h", false, true), ("r1", true, true)], now);
        assert_eq!(
            ids(&spread_candidates(
                &target("h"),
                &d,
                &HashSet::new(),
                &HashSet::new()
            )),
            ["h"]
        );
        let all_down = dir(&[("h", false, true), ("r1", false, true)], now);
        assert_eq!(
            ids(&spread_candidates(
                &target("h"),
                &all_down,
                &HashSet::new(),
                &HashSet::new()
            )),
            ["h"]
        );
    }

    #[test]
    fn negative_cache_excludes_and_least_loaded_picks_min() {
        let now = Instant::now();
        let d = dir(
            &[("h", true, true), ("r1", true, true), ("r2", true, true)],
            now,
        );
        let negative: HashSet<RouteKey> = [route_key(&target("r2"))].into();
        let got = spread_candidates(&target("h"), &d, &negative, &HashSet::new());
        assert_eq!(ids(&got), ["h", "r1"]);
        let load: HashMap<String, usize> = [("h".to_owned(), 2), ("r1".to_owned(), 1)].into();
        assert_eq!(least_loaded(&got, &load, 7).unwrap().instance_id, "r1");
        let tied: HashMap<String, usize> = HashMap::new();
        assert_eq!(least_loaded(&got, &tied, 0).unwrap().instance_id, "h");
        assert_eq!(least_loaded(&got, &tied, 1).unwrap().instance_id, "r1");
        assert!(least_loaded(&[], &tied, 0).is_none());
    }

    #[test]
    fn the_negative_cache_never_removes_the_holder() {
        let now = Instant::now();
        let none = HashSet::new();
        let negative: HashSet<RouteKey> = [route_key(&target("h"))].into();
        // Holder-only fallback (holder NATS down) and no forwarding replica:
        // a cached failure of the holder must not leave zero candidates.
        let fallback = dir(&[("h", false, true), ("r1", true, true)], now);
        assert_eq!(
            ids(&spread_candidates(
                &target("h"),
                &fallback,
                &negative,
                &none
            )),
            ["h"]
        );
        let no_forwarders = dir(&[("h", true, false), ("r1", true, false)], now);
        assert_eq!(
            ids(&spread_candidates(
                &target("h"),
                &no_forwarders,
                &negative,
                &none
            )),
            ["h"]
        );
        // Only this upgrade's own failed dial skips the holder.
        let d = dir(&[("h", true, true), ("r1", true, true)], now);
        let tried: HashSet<RouteKey> = [route_key(&target("h"))].into();
        assert_eq!(
            ids(&spread_candidates(&target("h"), &d, &none, &tried)),
            ["r1"]
        );
        // A replica is keyed by address: its cached failure at an old
        // address does not skip it at a new one.
        let mut moved = target("r1");
        moved.internal_addr = "r1:2".to_owned();
        let stale: HashSet<RouteKey> = [route_key(&moved)].into();
        assert_eq!(
            ids(&spread_candidates(&target("h"), &d, &stale, &none)),
            ["h", "r1"]
        );
    }

    #[test]
    fn unhealthy_since_persists_across_polls_and_resets_on_recovery() {
        let t0 = Instant::now();
        let first = dir(&[("r1", false, true)], t0);
        assert_eq!(first["r1"].unhealthy_since, Some(t0));
        let t1 = t0 + Duration::from_secs(3);
        let second = merge_directory(&first, vec![candidate("r1", false, true)], t1);
        assert_eq!(second["r1"].unhealthy_since, Some(t0));
        let third = merge_directory(&second, vec![candidate("r1", true, true)], t1);
        assert_eq!(third["r1"].unhealthy_since, None);
        let fourth = merge_directory(&third, vec![candidate("r1", false, true)], t1);
        assert_eq!(fourth["r1"].unhealthy_since, Some(t1));
    }

    #[test]
    fn drain_respects_grace_and_never_drains_the_holder() {
        let grace = Duration::from_secs(5);
        let t0 = Instant::now();
        let d = dir(
            &[("h", true, true), ("r1", false, true), ("r2", true, false)],
            t0,
        );
        let h = target("h");
        // Blip shorter than the grace: nothing closes.
        assert_eq!(
            spread_drain(
                "r1",
                "r1:1",
                Some(&h),
                &d,
                t0 + Duration::from_secs(4),
                grace
            ),
            None
        );
        assert_eq!(
            spread_drain("r1", "r1:1", Some(&h), &d, t0 + grace, grace),
            Some(SpreadDrain::ReplicaDegraded)
        );
        // A replica that cannot forward closes at once.
        assert_eq!(
            spread_drain("r2", "r2:1", Some(&h), &d, t0, grace),
            Some(SpreadDrain::ReplicaDegraded)
        );
        // Gone or replaced processes close; a holder gap keeps replicas.
        assert_eq!(
            spread_drain("dead", "dead:1", Some(&h), &d, t0, grace),
            Some(SpreadDrain::ProcessGone)
        );
        assert_eq!(
            spread_drain("h", "h:2", Some(&h), &d, t0, grace),
            Some(SpreadDrain::ProcessGone)
        );
        assert_eq!(
            spread_drain("r1", "r1:1", None, &d, t0 + grace, grace),
            None
        );

        // Holder unhealthy past the grace: replicas drain, the holder stays.
        let hd = dir(&[("h", false, true), ("r3", true, true)], t0);
        assert_eq!(
            spread_drain("h", "h:1", Some(&h), &hd, t0 + grace, grace),
            None
        );
        assert_eq!(spread_drain("r3", "r3:1", Some(&h), &hd, t0, grace), None);
        assert_eq!(
            spread_drain("r3", "r3:1", Some(&h), &hd, t0 + grace, grace),
            Some(SpreadDrain::ReplicaDegraded)
        );
    }
}
