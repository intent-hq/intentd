//! Event subscription surface (§10): the pure [`filter`] matching engine and
//! the in-process [`bus`] that appends to the store then broadcasts to
//! filtered, batched subscribers. Lives inside `intent-services` and talks only
//! to `intent-store` / `intent-core` (§3.2 rule 4); no transport coupling.

pub mod bus;
pub mod filter;
pub(crate) mod git_metadata_watcher;
pub mod git_status_refresher;
pub mod home_watch;
pub(crate) mod linked_watch;
pub mod monitor_delivery;
pub mod registry;
mod root_watch;
pub(crate) mod shared_watch;
pub(crate) mod skills_watcher;
pub(crate) mod specialists_watcher;
pub mod watcher;

pub use bus::{AppendStamp, Delivery, EventBus, FenceHandle, Subscription};
#[cfg(feature = "nats")]
pub use bus::{NatsConfig, NatsLink};
pub use filter::{event_type_matches, SubscriptionFilter};
pub(crate) use filter::{
    is_agent_restricted_event_type, resolve_event_types, resolve_event_types_for_agent,
    DEFAULT_BATCH_WINDOW,
};
pub use git_status_refresher::GitStatusRefresher;
pub use home_watch::{HomeWatch, HomeWatches};
pub use registry::WatcherRegistry;
pub use shared_watch::{SharedWatchHub, WatchHealth, WatchHealthSnapshot};

/// Serializes every test that starts a real filesystem watcher (the
/// `notify`-backed `RootWatch` / `FileWatcher` / `ConfigWatcher` probes across
/// `events/*` and `config_watcher`). Under full-suite parallel load, ~26
/// concurrent real watchers starve each other's OS-level startup and event
/// delivery, flaking the timing-sensitive tests (in isolation each passes).
/// Holding this guard for a test's whole duration keeps only one real watcher
/// live at a time. Mirrors the `CHILD_SPAWN_SERIAL` pattern in
/// `provider_models`. `unwrap_or_else(into_inner)` recovers from a poisoned
/// lock so one panicking test does not cascade.
#[cfg(test)]
pub(crate) static WATCHER_TEST_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Pure-liveness deadline for the watcher tests' POSITIVE event-driven waits
/// (watch establishment, promotion, event delivery, catch-up flushes). Those
/// waits return as soon as the awaited condition holds, so this bound only
/// has to outlast a worst-case full-suite parallel `cargo test` stall — OS
/// watch registration plus fsevents delivery under load (monorepo#1630) —
/// never a passing run. Mirrors `script_ops`' `LIVENESS` (monorepo#515).
/// It must also expire BEFORE nextest's 180s slow-test kill
/// (`.config/nextest.toml`, monorepo#1562): a longer wait is never observed —
/// the run reports a bare timeout instead of the assertion naming the stalled
/// step (intent-hq/intent#4845 / #4852).
/// Negative assertions (things that must NOT happen) keep their own short
/// bounds; do not use this constant for them.
///
/// A test with more than one liveness wait must draw them all from one
/// [`TestBudget`]: two fresh `LIVENESS` waits back to back (registration
/// recovery, then a lost event) would outlive the kill again.
#[cfg(test)]
pub(crate) const LIVENESS: std::time::Duration = std::time::Duration::from_secs(150);

/// One deadline shared by every wait in a test. Hand `remaining()` to each
/// wait in turn — setup (watch establishment, registration recovery) and the
/// event wait then spend a single [`LIVENESS`] between them, and a wait that
/// starts after the budget is spent fails immediately with its own
/// diagnostic rather than taking a fresh full timeout.
#[cfg(test)]
pub(crate) struct TestBudget {
    deadline: tokio::time::Instant,
}

#[cfg(test)]
impl TestBudget {
    pub(crate) fn liveness() -> Self {
        Self::new(LIVENESS)
    }

    pub(crate) fn new(total: std::time::Duration) -> Self {
        Self {
            deadline: tokio::time::Instant::now() + total,
        }
    }

    /// Time left in the budget; zero once spent.
    pub(crate) fn remaining(&self) -> std::time::Duration {
        self.deadline
            .saturating_duration_since(tokio::time::Instant::now())
    }
}

/// Inodes currently held by an inotify watch descriptor anywhere in this
/// process, parsed from the `inotify wd:N ino:HEX ...` lines of
/// `/proc/self/fdinfo/*` (the counting method of intent-hq/intent#3708).
/// Shared by the descriptor-count regressions in `shared_watch` and
/// `git_metadata_watcher`.
#[cfg(all(test, target_os = "linux"))]
pub(crate) fn inotify_watched_inodes() -> std::collections::HashSet<u64> {
    let mut inodes = std::collections::HashSet::new();
    let Ok(fds) = std::fs::read_dir("/proc/self/fd") else {
        return inodes;
    };
    for fd in fds.flatten() {
        let fdinfo = std::path::Path::new("/proc/self/fdinfo").join(fd.file_name());
        let Ok(text) = std::fs::read_to_string(fdinfo) else {
            continue;
        };
        for line in text.lines().filter(|l| l.starts_with("inotify wd:")) {
            let Some(ino) = line
                .split_whitespace()
                .find_map(|field| field.strip_prefix("ino:"))
                .and_then(|hex| u64::from_str_radix(hex, 16).ok())
            else {
                continue;
            };
            inodes.insert(ino);
        }
    }
    inodes
}

#[cfg(all(test, target_os = "linux"))]
pub(crate) fn inode_of(path: &std::path::Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path)
        .unwrap_or_else(|e| panic!("stat {}: {e}", path.display()))
        .ino()
}

#[cfg(test)]
mod bus_tests;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod watcher_tests;
