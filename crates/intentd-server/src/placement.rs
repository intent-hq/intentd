//! Dynamic tenant placement (`INTENTD_SERVER_PLACEMENT=dynamic`): which
//! tenants a server claims, hands off or unmounts, decided from one
//! snapshot of the cluster-scoped `tenant_placement` and `server_process`
//! tables. Pure: the binary's placement loop reads the tables, asks
//! [`Planner`] and acts.
//!
//! The tenant lease (with its epoch fence) stays the only authority on who
//! serves a tenant, so no decision here can make a tenant served twice: two
//! servers that both decide to claim race on the lease, and one sees it
//! held. These rules only make sure no active tenant stays unserved:
//! - **Rank:** rendezvous hashing ([`rendezvous_score`]) orders the
//!   candidate servers for each tenant. Candidates are live, not draining,
//!   below their capacity and, when any is, below the target load
//!   ([`target_load`]), so a new server takes new and handed-off tenants
//!   before the loaded ones.
//! - **Claim:** an orphaned tenant ([`is_orphaned`]) is claimed by the
//!   server that ranks first, or by any server with spare capacity once it
//!   has stayed orphaned for [`ORPHAN_GRACE`] (the first-ranked server may
//!   be starting, or its row stale).
//! - **Rebalance:** a server serving more than [`REBALANCE_SLACK`] times
//!   the target hands off one tenant that another candidate ranks first
//!   for, at most once per rebalance interval.
//! - **Unmount:** a served tenant whose row is suspended, deleted or gone
//!   is closed and unmounted.

use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use sha2::Digest as _;
use tokio::time::Instant;

/// Chooses how a server picks its tenants: `static` (the default) serves
/// `INTENTD_POSTGRES_TENANTS`; `dynamic` claims tenants from the
/// `tenant_placement` table at runtime and ignores that list.
pub const PLACEMENT_ENV: &str = "INTENTD_SERVER_PLACEMENT";

/// The most tenants a dynamic server holds at once ([`DEFAULT_MAX_TENANTS`]
/// when unset).
pub const MAX_TENANTS_ENV: &str = "INTENTD_SERVER_MAX_TENANTS";

/// Seconds between two rebalance hand-offs of one server
/// ([`DEFAULT_REBALANCE_INTERVAL`] when unset).
pub const REBALANCE_ENV: &str = "INTENTD_SERVER_REBALANCE_SECS";

/// The capacity of a dynamic server with [`MAX_TENANTS_ENV`] unset.
pub const DEFAULT_MAX_TENANTS: u32 = 50;

/// The least time between two hand-offs of one server: each costs the
/// tenant's clients a reconnect.
pub const DEFAULT_REBALANCE_INTERVAL: Duration = Duration::from_secs(30);

/// How often the placement loop reads the tables (a NATS nudge wakes it
/// sooner).
pub const PLACEMENT_TICK: Duration = Duration::from_secs(2);

/// How long a tenant stays orphaned before any server with spare capacity
/// may claim it, whoever ranks first.
pub const ORPHAN_GRACE: Duration = Duration::from_secs(10);

/// A holder hint older than this names nobody: the holder refreshes its
/// hints every [`HINT_REFRESH`], so only a stopped holder's hints age past
/// two lease TTLs.
pub const HINT_STALE: Duration = Duration::from_secs(60);

/// How often a holder rewrites the hints of the tenants it serves.
pub const HINT_REFRESH: Duration = Duration::from_secs(10);

/// A server hands a tenant off only while it serves more than this many
/// times the target load.
pub const REBALANCE_SLACK: f64 = 1.2;

/// The NATS subject the account API publishes on each provisioned tenant;
/// any message wakes the placement loop before its next tick.
pub const TENANT_PROVISIONED_SUBJECT: &str = "intent.tenant.provisioned";

/// How a server picks its tenants ([`PLACEMENT_ENV`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement {
    /// Serve the `INTENTD_POSTGRES_TENANTS` list (the default).
    Static,
    /// Claim tenants from `tenant_placement` at runtime.
    Dynamic,
}

/// `instance`'s rendezvous score for `tenant`: the first 8 bytes of
/// SHA-256 over both. The highest score ranks first.
#[must_use]
pub fn rendezvous_score(tenant: &str, instance: &str) -> u64 {
    let digest = sha2::Sha256::new()
        .chain_update(tenant.as_bytes())
        .chain_update([0])
        .chain_update(instance.as_bytes())
        .finalize();
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    u64::from_be_bytes(bytes)
}

/// A live dynamic server as the snapshot shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessView {
    pub instance_id: String,
    pub max_tenants: u32,
    pub served_tenants: u32,
    pub draining: bool,
}

/// A tenant's placement row's status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowStatus {
    Active,
    Suspended,
    Deleted,
}

/// A `tenant_placement` row as the snapshot shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowView {
    pub tenant: String,
    pub status: RowStatus,
    pub holder_hint: Option<String>,
    /// The hint's age on the database clock.
    pub hint_age: Option<Duration>,
}

/// One read of the tables, with this server's own state (its live count
/// beats its row, which lags a tick).
#[derive(Debug, Clone)]
pub struct Snapshot<'a> {
    pub me: &'a str,
    pub max_tenants: u32,
    pub draining: bool,
    /// The tenants this server serves now.
    pub served: &'a BTreeSet<String>,
    /// Every live dynamic server (this one's row included or not).
    pub processes: &'a [ProcessView],
    pub rows: &'a [RowView],
}

/// Decides claims across ticks: remembers since when each tenant has been
/// orphaned, for [`ORPHAN_GRACE`].
#[derive(Debug, Default)]
pub struct Planner {
    orphaned_since: HashMap<String, Instant>,
    /// Per tenant: failed claims in a row and when to try it again.
    retries: HashMap<String, (u32, Instant)>,
}

/// The first wait before a tenant whose claim failed is tried again; it
/// doubles on each failure in a row, up to [`CLAIM_RETRY_MAX`]. Longer than
/// two placement ticks, so the next passes give the slot to other tenants.
pub const CLAIM_RETRY_FIRST: Duration = Duration::from_secs(5);

/// The longest wait before a tenant whose claim keeps failing is tried
/// again.
pub const CLAIM_RETRY_MAX: Duration = Duration::from_secs(60);

/// The placement mode from [`PLACEMENT_ENV`]'s value: unset or blank is
/// static.
///
/// # Errors
/// Any other value than `static` or `dynamic`.
pub fn placement_from_env(raw: Option<&str>) -> Result<Placement, String> {
    match raw.map(str::trim) {
        None | Some("" | "static") => Ok(Placement::Static),
        Some("dynamic") => Ok(Placement::Dynamic),
        Some(other) => Err(format!(
            "{PLACEMENT_ENV}: {other:?} is not static or dynamic"
        )),
    }
}

/// The largest [`MAX_TENANTS_ENV`] value.
const MAX_TENANTS_LIMIT: u32 = 100_000;

/// The longest [`REBALANCE_ENV`] value, in seconds.
const MAX_REBALANCE_SECS: u64 = 86_400;

/// The capacity from [`MAX_TENANTS_ENV`]'s value: unset or blank is
/// [`DEFAULT_MAX_TENANTS`].
///
/// # Errors
/// Not a whole number from 1 to 100 000.
pub fn max_tenants_from_env(raw: Option<&str>) -> Result<u32, String> {
    match raw.map(str::trim) {
        None | Some("") => Ok(DEFAULT_MAX_TENANTS),
        Some(value) => value
            .parse::<u32>()
            .ok()
            .filter(|n| (1..=MAX_TENANTS_LIMIT).contains(n))
            .ok_or_else(|| {
                format!("{MAX_TENANTS_ENV}: {value:?} is not a whole number from 1 to {MAX_TENANTS_LIMIT}")
            }),
    }
}

/// The rebalance interval from [`REBALANCE_ENV`]'s value: unset or blank is
/// [`DEFAULT_REBALANCE_INTERVAL`].
///
/// # Errors
/// Not a whole number of seconds from 1 to 86 400.
pub fn rebalance_interval_from_env(raw: Option<&str>) -> Result<Duration, String> {
    match raw.map(str::trim) {
        None | Some("") => Ok(DEFAULT_REBALANCE_INTERVAL),
        Some(value) => value
            .parse::<u64>()
            .ok()
            .filter(|n| (1..=MAX_REBALANCE_SECS).contains(n))
            .map(Duration::from_secs)
            .ok_or_else(|| {
                format!("{REBALANCE_ENV}: {value:?} is not a whole number of seconds from 1 to {MAX_REBALANCE_SECS}")
            }),
    }
}

impl Snapshot<'_> {
    fn served_count(&self) -> u32 {
        u32::try_from(self.served.len()).unwrap_or(u32::MAX)
    }

    /// Every live, non-draining server with its load, this one from its own
    /// state (its row lags a tick; it may not be written yet).
    fn servers(&self) -> Vec<(&str, u32, u32)> {
        let mut out: Vec<(&str, u32, u32)> = self
            .processes
            .iter()
            .filter(|p| p.instance_id != self.me && !p.draining)
            .map(|p| (p.instance_id.as_str(), p.max_tenants, p.served_tenants))
            .collect();
        if !self.draining {
            out.push((self.me, self.max_tenants, self.served_count()));
        }
        out
    }

    /// Whether `instance` is a live server that keeps its tenants: a
    /// draining one is handing them off, so its hints name nobody.
    fn is_live(&self, instance: &str) -> bool {
        instance == self.me
            || self
                .processes
                .iter()
                .any(|p| p.instance_id == instance && !p.draining)
    }

    fn active(&self) -> impl Iterator<Item = &RowView> {
        self.rows.iter().filter(|r| r.status == RowStatus::Active)
    }

    /// The candidates for new tenants: servers below their capacity, and of
    /// those the ones below the target when any is.
    fn candidates(&self) -> Vec<&str> {
        let target = target_load(self);
        let roomy: Vec<(&str, u32)> = self
            .servers()
            .into_iter()
            .filter(|(_, max, served)| served < max)
            .map(|(id, _, served)| (id, served))
            .collect();
        let under: Vec<&str> = roomy
            .iter()
            .filter(|(_, served)| *served < target)
            .map(|(id, _)| *id)
            .collect();
        if under.is_empty() {
            roomy.into_iter().map(|(id, _)| id).collect()
        } else {
            under
        }
    }
}

fn first_of<'a>(candidates: &[&'a str], tenant: &str) -> Option<&'a str> {
    candidates
        .iter()
        .copied()
        .max_by_key(|id| (rendezvous_score(tenant, id), std::cmp::Reverse(*id)))
}

/// The load each server should carry: the active tenants over the live,
/// non-draining servers, rounded up (at least 1).
#[must_use]
pub fn target_load(snapshot: &Snapshot<'_>) -> u32 {
    let active = u32::try_from(snapshot.active().count()).unwrap_or(u32::MAX);
    let live = u32::try_from(snapshot.servers().len())
        .unwrap_or(u32::MAX)
        .max(1);
    active.div_ceil(live).max(1)
}

/// Whether `row` has no live holder: no hint, a hint naming no live
/// server, a hint older than [`HINT_STALE`], or a hint naming this server
/// while it does not serve the tenant (it restarted under the same id).
#[must_use]
pub fn is_orphaned(snapshot: &Snapshot<'_>, row: &RowView) -> bool {
    let Some(holder) = row.holder_hint.as_deref() else {
        return true;
    };
    if row.hint_age.is_none_or(|age| age > HINT_STALE) {
        return true;
    }
    if holder == snapshot.me {
        return !snapshot.served.contains(&row.tenant);
    }
    !snapshot.is_live(holder)
}

/// The server ranked first for `tenant`, if any candidate exists.
#[must_use]
pub fn rank_first<'a>(snapshot: &'a Snapshot<'_>, tenant: &str) -> Option<&'a str> {
    first_of(&snapshot.candidates(), tenant)
}

impl Planner {
    /// The tenants to claim now, in order, at most this server's spare
    /// capacity; none while draining.
    pub fn claims(&mut self, snapshot: &Snapshot<'_>, now: Instant) -> Vec<String> {
        let orphans: Vec<&RowView> = snapshot
            .active()
            .filter(|row| !snapshot.served.contains(&row.tenant) && is_orphaned(snapshot, row))
            .collect();
        self.orphaned_since
            .retain(|tenant, _| orphans.iter().any(|row| row.tenant == *tenant));
        // A tenant no longer orphaned (someone serves it, or it left) starts
        // its retries over.
        self.retries
            .retain(|tenant, _| orphans.iter().any(|row| row.tenant == *tenant));
        for row in &orphans {
            self.orphaned_since.entry(row.tenant.clone()).or_insert(now);
        }
        if snapshot.draining {
            return Vec::new();
        }
        let spare = snapshot.max_tenants.saturating_sub(snapshot.served_count()) as usize;
        if spare == 0 {
            return Vec::new();
        }
        let candidates = snapshot.candidates();
        let mut claims: Vec<String> = orphans
            .into_iter()
            .filter(|row| self.retry_at(&row.tenant).is_none_or(|at| now >= at))
            .filter(|row| {
                first_of(&candidates, &row.tenant) == Some(snapshot.me)
                    || self
                        .orphaned_since
                        .get(&row.tenant)
                        .is_some_and(|since| now.saturating_duration_since(*since) >= ORPHAN_GRACE)
            })
            .map(|row| row.tenant.clone())
            .collect();
        claims.truncate(spare);
        claims
    }

    /// Record that claiming `tenant` failed at `now`: it is skipped until
    /// its backoff ends, so the next orphan gets the free slot.
    pub fn claim_failed(&mut self, tenant: &str, now: Instant) {
        let failures = self
            .retries
            .get(tenant)
            .map_or(1, |(failures, _)| failures.saturating_add(1));
        let wait = CLAIM_RETRY_FIRST
            .saturating_mul(1 << failures.saturating_sub(1).min(16))
            .min(CLAIM_RETRY_MAX);
        self.retries
            .insert(tenant.to_owned(), (failures, now + wait));
    }

    /// Record that `tenant` was claimed: its next failure starts over.
    pub fn claimed(&mut self, tenant: &str) {
        self.retries.remove(tenant);
    }

    /// When a tenant whose claim failed may be tried again.
    #[must_use]
    pub fn retry_at(&self, tenant: &str) -> Option<Instant> {
        self.retries.get(tenant).map(|(_, at)| *at)
    }
}

/// The served tenants to close and unmount: their row is suspended,
/// deleted or gone.
#[must_use]
pub fn to_unmount(snapshot: &Snapshot<'_>) -> Vec<String> {
    snapshot
        .served
        .iter()
        .filter(|tenant| {
            !snapshot
                .rows
                .iter()
                .any(|row| row.tenant == **tenant && row.status == RowStatus::Active)
        })
        .cloned()
        .collect()
}

/// The one served tenant to hand off to rebalance, when this server serves
/// more than [`REBALANCE_SLACK`] times the target and another candidate
/// ranks first for one of its tenants; never while draining.
#[must_use]
pub fn rebalance_pick(snapshot: &Snapshot<'_>) -> Option<String> {
    if snapshot.draining {
        return None;
    }
    let target = f64::from(target_load(snapshot));
    if f64::from(snapshot.served_count()) <= target * REBALANCE_SLACK {
        return None;
    }
    let mut candidates = snapshot.candidates();
    candidates.retain(|id| *id != snapshot.me);
    if candidates.is_empty() {
        return None;
    }
    let active: Vec<&String> = snapshot
        .served
        .iter()
        .filter(|tenant| {
            snapshot
                .rows
                .iter()
                .any(|row| row.tenant == **tenant && row.status == RowStatus::Active)
        })
        .collect();
    // Prefer a tenant another candidate outranks this server for, so the
    // move holds once the loads even out; any will do while over.
    candidates.push(snapshot.me);
    active
        .iter()
        .find(|tenant| first_of(&candidates, tenant) != Some(snapshot.me))
        .or_else(|| active.first())
        .map(|tenant| (*tenant).clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn proc(id: &str, max: u32, served: u32) -> ProcessView {
        ProcessView {
            instance_id: id.to_owned(),
            max_tenants: max,
            served_tenants: served,
            draining: false,
        }
    }

    fn row(tenant: &str, hint: Option<(&str, u64)>) -> RowView {
        RowView {
            tenant: tenant.to_owned(),
            status: RowStatus::Active,
            holder_hint: hint.map(|(h, _)| h.to_owned()),
            hint_age: hint.map(|(_, secs)| Duration::from_secs(secs)),
        }
    }

    fn served(tenants: &[&str]) -> BTreeSet<String> {
        tenants.iter().map(|t| (*t).to_owned()).collect()
    }

    fn snapshot<'a>(
        me: &'a str,
        max: u32,
        served: &'a BTreeSet<String>,
        processes: &'a [ProcessView],
        rows: &'a [RowView],
    ) -> Snapshot<'a> {
        Snapshot {
            me,
            max_tenants: max,
            draining: false,
            served,
            processes,
            rows,
        }
    }

    /// A tenant name `other` ranks first for against `me`.
    fn tenant_ranked_first_by(other: &str, me: &str, skip: usize) -> String {
        (0..)
            .map(|i| format!("t{i}"))
            .filter(|t| rendezvous_score(t, other) > rendezvous_score(t, me))
            .nth(skip)
            .unwrap()
    }

    #[test]
    fn placement_is_static_unless_set_to_dynamic() {
        assert_eq!(placement_from_env(None), Ok(Placement::Static));
        assert_eq!(placement_from_env(Some(" ")), Ok(Placement::Static));
        assert_eq!(placement_from_env(Some("static")), Ok(Placement::Static));
        assert_eq!(
            placement_from_env(Some(" dynamic ")),
            Ok(Placement::Dynamic)
        );
        let bad = placement_from_env(Some("auto")).unwrap_err();
        assert!(bad.contains(PLACEMENT_ENV), "{bad}");
    }

    #[test]
    fn capacity_and_rebalance_interval_default_and_check_their_values() {
        assert_eq!(max_tenants_from_env(None), Ok(DEFAULT_MAX_TENANTS));
        assert_eq!(max_tenants_from_env(Some("7")), Ok(7));
        assert!(max_tenants_from_env(Some("0")).is_err());
        assert!(max_tenants_from_env(Some("many")).is_err());
        assert_eq!(
            rebalance_interval_from_env(None),
            Ok(DEFAULT_REBALANCE_INTERVAL)
        );
        assert_eq!(
            rebalance_interval_from_env(Some("3")),
            Ok(Duration::from_secs(3))
        );
        assert!(rebalance_interval_from_env(Some("0")).is_err());
        assert!(rebalance_interval_from_env(Some("-1")).is_err());
    }

    #[test]
    fn rendezvous_is_stable_and_spreads_tenants_evenly() {
        assert_eq!(rendezvous_score("t", "a"), rendezvous_score("t", "a"));
        assert_ne!(rendezvous_score("t", "a"), rendezvous_score("t", "b"));
        let a_first = (0..1000)
            .filter(|i| {
                let t = format!("tenant-{i}");
                rendezvous_score(&t, "a") > rendezvous_score(&t, "b")
            })
            .count();
        assert!((400..=600).contains(&a_first), "{a_first}");
    }

    #[test]
    fn the_target_is_active_tenants_over_live_non_draining_servers_rounded_up() {
        let mine = served(&[]);
        let mut processes = vec![proc("a", 10, 0), proc("b", 10, 0), proc("c", 10, 0)];
        processes[2].draining = true;
        let rows: Vec<RowView> = (0..5).map(|i| row(&format!("t{i}"), None)).collect();
        let snap = snapshot("a", 10, &mine, &processes, &rows);
        assert_eq!(target_load(&snap), 3);
        let none: Vec<RowView> = Vec::new();
        assert_eq!(target_load(&snapshot("a", 10, &mine, &processes, &none)), 1);
    }

    #[test]
    fn only_a_hint_naming_a_live_holder_keeps_a_tenant_placed() {
        let mine = served(&[]);
        let processes = [proc("a", 10, 0), proc("b", 10, 1)];
        let snap = snapshot("a", 10, &mine, &processes, &[]);
        assert!(is_orphaned(&snap, &row("t", None)));
        assert!(!is_orphaned(&snap, &row("t", Some(("b", 5)))));
        assert!(is_orphaned(&snap, &row("t", Some(("gone", 5)))));
        assert!(is_orphaned(&snap, &row("t", Some(("b", 61)))));
        assert!(
            is_orphaned(&snap, &row("t", Some(("a", 5)))),
            "our own hint from before a restart"
        );
        let mine = served(&["t"]);
        let snap = snapshot("a", 10, &mine, &processes, &[]);
        assert!(!is_orphaned(&snap, &row("t", Some(("a", 5)))));
    }

    #[test]
    fn a_draining_holders_hints_name_nobody() {
        // b is stopping: even if its deregister is late, its fresh hints
        // must not keep its tenants from the others.
        let mine = served(&[]);
        let mut processes = [proc("a", 10, 0), proc("b", 10, 3)];
        processes[1].draining = true;
        let snap = snapshot("a", 10, &mine, &processes, &[]);
        assert!(is_orphaned(&snap, &row("t", Some(("b", 1)))));
    }

    #[test]
    fn a_new_tenant_is_claimed_by_the_first_ranked_server_only() {
        let t = tenant_ranked_first_by("b", "a", 0);
        let rows = [row(&t, None)];
        let processes = [proc("a", 10, 0), proc("b", 10, 0)];
        let none = served(&[]);
        let now = Instant::now();
        let mut a = Planner::default();
        let mut b = Planner::default();
        assert!(a
            .claims(&snapshot("a", 10, &none, &processes, &rows), now)
            .is_empty());
        assert_eq!(
            b.claims(&snapshot("b", 10, &none, &processes, &rows), now),
            std::slice::from_ref(&t)
        );
        // Once orphaned for the grace, any server with room claims it.
        let later = now + ORPHAN_GRACE;
        assert_eq!(
            a.claims(&snapshot("a", 10, &none, &processes, &rows), later),
            [t]
        );
    }

    #[test]
    fn a_lone_server_claims_every_new_tenant_up_to_its_capacity() {
        let rows: Vec<RowView> = (0..5).map(|i| row(&format!("t{i}"), None)).collect();
        let processes = [proc("a", 3, 0)];
        let none = served(&[]);
        let mut planner = Planner::default();
        let claims = planner.claims(&snapshot("a", 3, &none, &processes, &rows), Instant::now());
        assert_eq!(claims.len(), 3);
    }

    #[test]
    fn a_tenant_whose_claim_fails_does_not_starve_the_next_one() {
        // One free slot, two orphans this lone server ranks first for: the
        // first one's claim keeps failing (a broken tenant), the second is
        // healthy.
        let rows = [row("t-broken", None), row("t-healthy", None)];
        let processes = [proc("a", 1, 0)];
        let none = served(&[]);
        let snap = snapshot("a", 1, &none, &processes, &rows);
        let mut planner = Planner::default();
        let now = Instant::now();
        assert_eq!(planner.claims(&snap, now), ["t-broken"]);
        planner.claim_failed("t-broken", now);
        let next = now + PLACEMENT_TICK;
        assert_eq!(
            planner.claims(&snap, next),
            ["t-healthy"],
            "the failed tenant backs off and the next one gets the slot"
        );
        // Past its backoff the broken tenant is tried again.
        assert!(planner
            .claims(&snap, now + CLAIM_RETRY_MAX)
            .contains(&"t-broken".to_owned()));
    }

    #[test]
    fn repeated_claim_failures_back_off_longer_up_to_a_cap() {
        let mut planner = Planner::default();
        let now = Instant::now();
        planner.claim_failed("t", now);
        let first = planner.retry_at("t").unwrap() - now;
        planner.claim_failed("t", now);
        let second = planner.retry_at("t").unwrap() - now;
        assert!(second > first, "{first:?} then {second:?}");
        for _ in 0..20 {
            planner.claim_failed("t", now);
        }
        assert_eq!(planner.retry_at("t").unwrap() - now, CLAIM_RETRY_MAX);
        planner.claimed("t");
        assert!(planner.retry_at("t").is_none());
    }

    #[test]
    fn a_full_or_draining_server_claims_nothing_even_after_the_grace() {
        let rows = [row("t9", None)];
        let full = served(&["x", "y"]);
        let processes = [proc("a", 2, 2)];
        let mut planner = Planner::default();
        let now = Instant::now();
        let snap = snapshot("a", 2, &full, &processes, &rows);
        assert!(planner.claims(&snap, now).is_empty());
        assert!(planner.claims(&snap, now + ORPHAN_GRACE * 2).is_empty());

        let none = served(&[]);
        let mut processes = [proc("a", 5, 0)];
        processes[0].draining = true;
        let mut snap = snapshot("a", 5, &none, &processes, &rows);
        snap.draining = true;
        assert!(planner.claims(&snap, now).is_empty());
        assert!(planner.claims(&snap, now + ORPHAN_GRACE * 2).is_empty());
    }

    #[test]
    fn a_full_server_is_not_ranked_so_the_next_one_claims_at_once() {
        let t = tenant_ranked_first_by("a", "b", 0);
        let rows = [row(&t, None)];
        let processes = [proc("a", 1, 1), proc("b", 5, 0)];
        let none = served(&[]);
        let mut b = Planner::default();
        assert_eq!(
            b.claims(&snapshot("b", 5, &none, &processes, &rows), Instant::now()),
            [t]
        );
    }

    #[test]
    fn suspended_deleted_and_vanished_tenants_are_unmounted() {
        let mine = served(&["active", "suspended", "deleted", "vanished"]);
        let mut rows = vec![
            row("active", Some(("a", 1))),
            row("suspended", Some(("a", 1))),
            row("deleted", Some(("a", 1))),
        ];
        rows[1].status = RowStatus::Suspended;
        rows[2].status = RowStatus::Deleted;
        let processes = [proc("a", 10, 4)];
        let mut out = to_unmount(&snapshot("a", 10, &mine, &processes, &rows));
        out.sort();
        assert_eq!(out, ["deleted", "suspended", "vanished"]);
    }

    #[test]
    fn an_overloaded_server_hands_off_a_tenant_the_new_server_ranks_first_for() {
        // Six tenants on a, b just started: target 3, a is over 3.6.
        let rows: Vec<RowView> = (0..6)
            .map(|i| row(&format!("t{i}"), Some(("a", 1))))
            .collect();
        let mine: BTreeSet<String> = rows.iter().map(|r| r.tenant.clone()).collect();
        let processes = [proc("a", 10, 6), proc("b", 10, 0)];
        let snap = snapshot("a", 10, &mine, &processes, &rows);
        let picked = rebalance_pick(&snap).expect("a is over the target");
        assert_eq!(rank_first(&snap, &picked), Some("b"));

        // At the target (3 of 6 over two servers) nothing moves.
        let three: BTreeSet<String> = mine.iter().take(3).cloned().collect();
        let processes = [proc("a", 10, 3), proc("b", 10, 3)];
        assert!(rebalance_pick(&snapshot("a", 10, &three, &processes, &rows)).is_none());
    }

    #[test]
    fn a_handed_off_tenant_goes_to_the_under_loaded_server_not_back() {
        // a hands off down from 6 while b holds 1: b is under the target,
        // a is not, so b ranks first for every orphan whatever the hash.
        let rows: Vec<RowView> = (0..6).map(|i| row(&format!("t{i}"), None)).collect();
        let processes = [proc("a", 10, 5), proc("b", 10, 1)];
        let five = served(&["t1", "t2", "t3", "t4", "t5"]);
        let snap = snapshot("a", 10, &five, &processes, &rows);
        assert_eq!(rank_first(&snap, "t0"), Some("b"));
        let mut a = Planner::default();
        let claims = a.claims(&snap, Instant::now());
        assert!(!claims.contains(&"t0".to_owned()), "{claims:?}");
    }

    #[test]
    fn a_draining_server_rebalances_nothing() {
        let rows: Vec<RowView> = (0..6)
            .map(|i| row(&format!("t{i}"), Some(("a", 1))))
            .collect();
        let mine: BTreeSet<String> = rows.iter().map(|r| r.tenant.clone()).collect();
        let processes = [proc("a", 10, 6), proc("b", 10, 0)];
        let mut snap = snapshot("a", 10, &mine, &processes, &rows);
        snap.draining = true;
        assert!(rebalance_pick(&snap).is_none());
    }
}
