//! Process-local state that every open of one tenant shares.
//!
//! `SQLite` keeps note write lanes, task-event baselines, the displayed-tab
//! overlay and the desktop teardown gate on the store, and every clone of a
//! store shares them. Postgres adds the tenant writer slot (see the pool
//! contract in `postgres`). A Postgres tenant can be opened more than once in one
//! process ([`Store::open_postgres`](crate::Store::open_postgres) per
//! caller), so the state lives here instead, keyed like the repository
//! lifecycle domain (database plus tenant). Two opens of one tenant get the
//! same gates; other tenants and other databases do not.
//!
//! The registry holds weak references: the state lives while any store for
//! the tenant does, and the next open after the last one drops starts fresh.
//! A `NoteWriteLock` or a writer's slot permit can outlive every store; the
//! next open then gets a fresh lane and slot. Such a stale note lock cannot
//! write through the new store (`NoteWriteLock::ensure_covers` rejects it).
//!
//! The key is the server address and database as the pool reaches them, so
//! it is only as precise as the connect options:
//! - The database is the effective one: named, or else the user's (as
//!   libpq does). Otherwise the user and `search_path` are left out. Every
//!   tenant lives in one shared schema today; a store per schema would need
//!   them in the key.
//! - One database reached under two host names (`localhost` and
//!   `127.0.0.1`) gets two entries, and so two sets of gates. Give every
//!   pool for a database the same address.
//!
//! This only covers one process; gates across daemons need database-visible
//! state.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};

use sqlx::postgres::PgConnectOptions;

use super::{PgPool, TenantId, WriterSlot};
use crate::browser_tab_repo::DisplayedOverlay;
use crate::desktop_repo::DesktopWrites;
use crate::note_write_lock::NoteWriteLanes;
use crate::TaskEventBaselines;

/// The gates one tenant's stores share in this process.
#[derive(Default)]
pub(crate) struct TenantState {
    pub(crate) note_write_lanes: Arc<NoteWriteLanes>,
    pub(crate) task_event_baselines: Arc<TaskEventBaselines>,
    pub(crate) task_events_enabled: Arc<AtomicBool>,
    pub(crate) browser_tab_displayed: DisplayedOverlay,
    pub(crate) desktop_writes: DesktopWrites,
    pub(crate) writer_slot: WriterSlot,
    /// This process's claim on the tenant (`lease`), shared so a claim
    /// through one store fences every store of the tenant in the process.
    pub(crate) claim: super::lease::ClaimSlot,
    /// The queue version this process last loaded or wrote, per agent; see
    /// `agents::QueueVersions`.
    pub(crate) queue_versions: super::agents::QueueVersions,
    /// Names this process in delivery claims; see `completion_watches`.
    pub(crate) process_token: super::completion_watches::ProcessToken,
    /// Set once this process cleared the claims other processes left on the
    /// tenant (`completion_watches::clear_foreign_claims`).
    pub(crate) foreign_claims_cleared: AtomicBool,
    /// This process's queue order tag, taken from the tenant's
    /// `queue_order_tag` counter on its first open; see
    /// `agents::allocate_queue_order_tag_once`.
    pub(crate) queue_order_tag: std::sync::OnceLock<u64>,
    /// Monotonic process-local epoch bumped after commits affecting delivery
    /// authorization (`MembershipGate`).
    pub(crate) auth_epoch: AtomicU64,
}

static TENANTS: OnceLock<Mutex<HashMap<String, Weak<TenantState>>>> = OnceLock::new();

/// Names one tenant in one database: host, port, socket and effective
/// database name, then the tenant. The repository lifecycle domain uses the
/// same key.
pub(crate) fn tenant_key(pool: &PgPool, tenant: &TenantId) -> String {
    key_for(&pool.connect_options(), tenant)
}

fn key_for(options: &PgConnectOptions, tenant: &TenantId) -> String {
    format!(
        "{}:{}/{:?}/{:?}#{}",
        options.get_host(),
        options.get_port(),
        effective_database(options),
        options.get_socket(),
        tenant.as_str()
    )
}

/// The database a connection reaches: the one named, or else (as libpq
/// does) the one named after the user. So `postgres://alice@host` and
/// `postgres://bob@host` are two databases, and `postgres://alice@host` is
/// the same one as `postgres://alice@host/alice`.
fn effective_database(options: &PgConnectOptions) -> &str {
    options
        .get_database()
        .unwrap_or_else(|| options.get_username())
}

/// The state every live store for `key` shares, created on first use.
pub(crate) fn tenant_state(key: String) -> Arc<TenantState> {
    // Nothing panics while the lock is held, and the map stays consistent
    // even if something did, so a poisoned lock is safe to reuse.
    let mut tenants = TENANTS
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    tenants.retain(|_, state| state.strong_count() > 0);
    if let Some(state) = tenants.get(&key).and_then(Weak::upgrade) {
        return state;
    }
    let state = Arc::new(TenantState::default());
    tenants.insert(key, Arc::downgrade(&state));
    state
}

#[cfg(feature = "test-support")]
impl crate::Store {
    /// Test-only: for each process-local gate, whether this store and
    /// `other` share it. `None` unless both are Postgres stores.
    #[must_use]
    pub fn postgres_shared_gates(&self, other: &crate::Store) -> Option<[(&'static str, bool); 9]> {
        let (crate::Backend::Postgres(a), crate::Backend::Postgres(b)) =
            (&self.backend, &other.backend)
        else {
            return None;
        };
        // Name every field, with no `..`: a new `PgStore` field does not
        // compile here until it is listed as per-open (`_`) or as a gate
        // below that must come from the tenant's `TenantState`.
        let super::PgStore {
            pool: _,
            tenant: _,
            options: _,
            role: _,
            note_write_lanes,
            task_event_baselines,
            task_events_enabled,
            browser_tab_displayed,
            desktop_writes,
            writer_slot,
            claim,
            queue_versions,
            process_token,
            tenant_state,
        } = &**a;
        // A gate is shared when both stores hold the same one and it is the
        // one in this store's registry entry.
        Some([
            (
                "note_write_lanes",
                Arc::ptr_eq(note_write_lanes, &b.note_write_lanes)
                    && Arc::ptr_eq(note_write_lanes, &tenant_state.note_write_lanes),
            ),
            (
                "task_event_baselines",
                Arc::ptr_eq(task_event_baselines, &b.task_event_baselines)
                    && Arc::ptr_eq(task_event_baselines, &tenant_state.task_event_baselines),
            ),
            (
                "task_events_enabled",
                Arc::ptr_eq(task_events_enabled, &b.task_events_enabled)
                    && Arc::ptr_eq(task_events_enabled, &tenant_state.task_events_enabled),
            ),
            (
                "browser_tab_displayed",
                browser_tab_displayed.same_as(&b.browser_tab_displayed)
                    && browser_tab_displayed.same_as(&tenant_state.browser_tab_displayed),
            ),
            (
                "desktop_writes",
                desktop_writes.same_as(&b.desktop_writes)
                    && desktop_writes.same_as(&tenant_state.desktop_writes),
            ),
            (
                "writer_slot",
                writer_slot.same_as(&b.writer_slot)
                    && writer_slot.same_as(&tenant_state.writer_slot),
            ),
            (
                "claim",
                claim.same_as(&b.claim) && claim.same_as(&tenant_state.claim),
            ),
            (
                "queue_versions",
                queue_versions.same_as(&b.queue_versions)
                    && queue_versions.same_as(&tenant_state.queue_versions),
            ),
            (
                "process_token",
                process_token.same_as(&b.process_token)
                    && process_token.same_as(&tenant_state.process_token),
            ),
        ])
    }

    /// Test-only: how many live Postgres stores (opens and clones) hold this
    /// store's tenant state. The registry itself holds none. `None` on `SQLite`.
    #[must_use]
    pub fn postgres_tenant_state_holders(&self) -> Option<usize> {
        match &self.backend {
            crate::Backend::Postgres(store) => Some(Arc::strong_count(&store.tenant_state)),
            crate::Backend::Sqlite(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{key_for, tenant_state};
    use crate::postgres::TenantId;
    use sqlx::postgres::PgConnectOptions;
    use std::sync::Arc;

    fn key(url: &str) -> String {
        let options: PgConnectOptions = url.parse().expect("connect URL");
        key_for(&options, &TenantId::new("t").unwrap())
    }

    #[test]
    fn a_url_without_a_database_keys_on_the_users_database() {
        // Two users with no database reach two databases: theirs.
        assert_ne!(
            key("postgres://alice@db.test"),
            key("postgres://bob@db.test")
        );
        // Naming that database is the same database.
        assert_eq!(
            key("postgres://alice@db.test"),
            key("postgres://alice@db.test/alice")
        );
        // A named database is shared whoever connects to it.
        assert_eq!(
            key("postgres://alice@db.test/app"),
            key("postgres://bob@db.test/app")
        );
        assert_ne!(
            key("postgres://alice@db.test/app"),
            key("postgres://alice@db.test/other")
        );
    }

    #[test]
    fn one_key_shares_state_until_its_last_holder_drops() {
        let key = format!("test-host:1/a#{}", uuid::Uuid::new_v4());
        let first = tenant_state(key.clone());
        let second = tenant_state(key.clone());
        assert!(Arc::ptr_eq(&first, &second));
        assert!(Arc::ptr_eq(
            &first.note_write_lanes,
            &second.note_write_lanes
        ));

        let other = tenant_state(format!("{key}-other"));
        assert!(!Arc::ptr_eq(&first, &other));

        let weak = Arc::downgrade(&first);
        drop((first, second));
        assert!(
            weak.upgrade().is_none(),
            "the registry kept the state alive"
        );
        assert_eq!(Arc::strong_count(&tenant_state(key)), 1);
    }
}

/// The request role's inventory of a Postgres store's per-tenant state
/// (stage C, `intent_core::request_scope`): every field of [`TenantState`]
/// and of the store handle is a gate that holds across processes, a
/// process-local gate with the tripwire, per-process by design, or plain
/// handle data. The golden test below fails when a field is added without
/// an entry, so a new process-local gate cannot slip in unseen.
#[cfg(test)]
mod request_role_inventory {
    /// How one field relates to request writes.
    #[derive(Debug, Clone, Copy)]
    enum Kind {
        /// Connection, tenant id, options or role: not a gate.
        Handle,
        /// A gate other processes see (the reason).
        CrossProcess(&'static str),
        /// A process-local gate: its entry points call
        /// `request_scope::owner_local` with this name.
        Tripwire(&'static str),
        /// Per process on purpose (the reason): it names or fences this
        /// process, so it never orders another's writes.
        PerProcess(&'static str),
    }
    use Kind::{CrossProcess, Handle, PerProcess, Tripwire};

    const TENANT_STATE: &[(&str, Kind)] = &[
        (
            "note_write_lanes",
            CrossProcess("queues this process's writers of one note; every write under the lock is the note rev CAS (exec_update_note), so another process's writer gets Conflict, never a lost update (unversioned metadata writers re-read and retry; see NoteWriteLanes::lock)"),
        ),
        (
            "task_event_baselines",
            CrossProcess("orders this process's publications; the baseline itself is the shared task_projection row (commit_task_projection CAS)"),
        ),
        ("task_events_enabled", PerProcess("a feature switch, read only")),
        ("browser_tab_displayed", Tripwire("browser_tab_displayed")),
        ("desktop_writes", Tripwire("desktop_writes")),
        (
            "writer_slot",
            CrossProcess("admission in front of the tenant_writer row lock every process takes"),
        ),
        ("claim", PerProcess("this process's tenant claim; the fence")),
        ("queue_versions", Tripwire("queue_versions.write_lock")),
        ("process_token", PerProcess("names this process in delivery claims")),
        ("foreign_claims_cleared", PerProcess("a once-per-process startup step")),
        ("queue_order_tag", PerProcess("this process's queue order tag")),
        (
            "auth_epoch",
            PerProcess("primary-only seqlock epoch for MembershipGate; replicas return None"),
        ),
    ];

    const PG_STORE: &[(&str, Kind)] = &[
        ("pool", Handle),
        ("tenant", Handle),
        ("options", Handle),
        ("role", Handle),
        ("note_write_lanes", CrossProcess("see TenantState")),
        ("task_event_baselines", CrossProcess("see TenantState")),
        ("task_events_enabled", PerProcess("see TenantState")),
        ("browser_tab_displayed", Tripwire("browser_tab_displayed")),
        ("desktop_writes", Tripwire("desktop_writes")),
        ("writer_slot", CrossProcess("see TenantState")),
        ("claim", PerProcess("see TenantState")),
        ("queue_versions", Tripwire("queue_versions.write_lock")),
        ("process_token", PerProcess("see TenantState")),
        ("tenant_state", Handle),
    ];

    /// The sources that call the tripwire.
    const TRIPWIRE_SOURCES: &[&str] = &[
        include_str!("../desktop_repo.rs"),
        include_str!("../browser_tab_repo.rs"),
        include_str!("agents.rs"),
    ];

    /// The field names of `struct_name` in `source`, in order.
    fn fields(source: &str, struct_name: &str) -> Vec<String> {
        let start = format!("pub(crate) struct {struct_name} {{");
        let body = source
            .split_once(&start)
            .unwrap_or_else(|| panic!("no `{start}`"))
            .1;
        let body = body.split_once("\n}").expect("struct end").0;
        body.lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with("//") && !line.starts_with('#'))
            .map(|line| {
                // Any visibility: `pub`, `pub(crate)`, `pub(super)`, `pub(in ..)`.
                let rest = match line.strip_prefix("pub") {
                    Some(rest) if rest.starts_with('(') => {
                        rest.split_once(')').map_or(rest, |(_, after)| after)
                    }
                    Some(rest) if rest.starts_with(' ') => rest,
                    _ => line,
                };
                let name = rest.split_once(':').map(|(name, _)| name.trim());
                match name {
                    Some(name)
                        if !name.is_empty()
                            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') =>
                    {
                        name.to_owned()
                    }
                    _ => panic!("{struct_name}: cannot read a field from {line:?}"),
                }
            })
            .collect()
    }

    fn check(source: &str, struct_name: &str, inventory: &[(&str, Kind)]) {
        let listed: Vec<&str> = inventory.iter().map(|(name, _)| *name).collect();
        assert_eq!(
            fields(source, struct_name),
            listed,
            "classify every {struct_name} field in tenant_registry.rs's request role \
             inventory: cross-process, tripwire (call request_scope::owner_local at its \
             entry points), per-process or handle"
        );
        for (name, kind) in inventory {
            if let CrossProcess(why) | PerProcess(why) = kind {
                assert!(!why.is_empty(), "{struct_name}.{name}: say why");
            }
            if let Tripwire(gate) = kind {
                let quoted = format!("\"{gate}\"");
                assert!(
                    TRIPWIRE_SOURCES
                        .iter()
                        .any(|src| src.contains(&quoted)
                            && src.contains("request_scope::owner_local(")),
                    "{struct_name}.{name}: no request_scope::owner_local({quoted}) call"
                );
            }
        }
    }

    #[test]
    fn every_tenant_gate_is_cross_process_or_has_the_tripwire() {
        check(
            include_str!("tenant_registry.rs"),
            "TenantState",
            TENANT_STATE,
        );
        check(include_str!("mod.rs"), "PgStore", PG_STORE);
    }
}
