//! Change detection for a store-backed [`SettingsRegistry`]: the store
//! counterpart of the `config.toml` watcher ([`crate::ConfigWatcher`]).
//!
//! A file-backed registry learns of external edits from file events. A
//! store-backed one (an orchestrator tenant's Postgres row) has no events
//! to listen to, so [`StoreSettingsFollower`] re-reads the document's
//! revision every `interval` and, when another process wrote a newer one,
//! adopts it through [`Services::apply_stored_settings_reload`]: the same
//! gates, runtime hooks, `settings:changed` event and `watch` notification
//! as a `config.toml` edit. A write of this process's own never looks
//! newer (the registry holds the revision it wrote), so there is no
//! self-write guard to keep.
//!
//! The poll is the fallback. Every write publishes `settings:changed`, and
//! on an orchestrator with the NATS fabric every process of the tenant gets
//! the other processes' events, so the follower also polls as soon as one
//! (or a [`Delivery::Lagged`] that may have hidden one) reaches its bus:
//! another process's change lands in well under one interval. Without the
//! fabric, or when an event is lost, the next poll still brings it.

use std::sync::Arc;
use std::time::Duration;

use intent_core::Result;
use tokio::task::JoinHandle;

use crate::config_watcher::PreparedReloadAdmission;
use crate::events::{Delivery, Subscription, SubscriptionFilter};
use crate::settings_registry::{SettingsChanged, SettingsRegistry};
use crate::Services;

/// How often the orchestrator re-reads a tenant's settings revision when no
/// networked event fabric is active and no `settings:changed` wakes it first.
pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(2);

/// Fallback poll interval when the tenant's event bus is backed by a networked
/// fabric (NATS), which already pushes `settings:changed` and `Delivery::Lagged`
/// across processes immediately.
pub const NETWORKED_FALLBACK_POLL_INTERVAL: Duration = Duration::from_secs(30);

/// What one [`poll_once`] did.
#[derive(Debug)]
pub enum FollowOutcome {
    /// The registry holds the newest revision (or keeps a file).
    Current,
    /// A newer revision was adopted.
    Adopted(SettingsChanged),
}

/// Re-read `services`' store-backed settings once and adopt a newer
/// revision. The expected snapshot is captured before the read, so a
/// write this process publishes meanwhile makes the adoption fail (and the
/// next poll retry) instead of overwriting it with older text.
///
/// # Errors
/// When the store cannot be read, or the newer document is refused (it is
/// malformed, or this registry changed meanwhile); the registry keeps its
/// last-good state.
pub async fn poll_once(
    services: &Services,
    admission: PreparedReloadAdmission,
) -> Result<FollowOutcome> {
    let Some(registry) = store_registry(services) else {
        return Ok(FollowOutcome::Current);
    };
    if registry.write_in_flight() {
        // Adopting waits for no write; a later poll sees the result.
        return Ok(FollowOutcome::Current);
    }
    let expected = registry.snapshot();
    let Some(stored) = registry.fetch_newer()? else {
        return Ok(FollowOutcome::Current);
    };
    tracing::info!(
        settings = %registry.config_path().display(),
        held = registry.store_revision(),
        revision = stored.revision,
        "adopting settings another process wrote"
    );
    services
        .apply_stored_settings_reload(stored, expected, admission)
        .await
        .map(FollowOutcome::Adopted)
}

/// After a `settings.update` / `settings.reset` lost the revision race
/// (`result` is `Error::Conflict` on a store-backed registry), adopt the
/// newer document at once, through the same path as the follower, so a
/// retry the caller makes right away writes from the winner's revision
/// instead of conflicting again until the next poll. Anything else is left
/// alone. A failed catch-up is logged; the follower retries it.
pub(crate) async fn catch_up_after_conflict<T>(services: &Services, result: &Result<T>) {
    if !matches!(result, Err(intent_core::Error::Conflict { .. })) {
        return;
    }
    if store_registry(services).is_none() {
        return;
    }
    let (_running, stopped) = tokio::sync::watch::channel(false);
    match poll_once(services, PreparedReloadAdmission::new(stopped)).await {
        Ok(FollowOutcome::Adopted(notice)) => {
            tracing::info!(changed = ?notice.changed, "adopted the settings that won the race");
        }
        Ok(FollowOutcome::Current) => {}
        Err(error) => {
            tracing::warn!(%error, "could not adopt the settings that won the race; the follower retries");
        }
    }
}

fn store_registry(services: &Services) -> Option<Arc<SettingsRegistry>> {
    services
        .settings_registry()
        .filter(|registry| registry.is_store_backed())
}

/// The running follower. [`Self::shutdown`] stops it and waits for an
/// adoption in progress; dropping it stops it without waiting.
pub struct StoreSettingsFollower {
    stop: tokio::sync::watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl StoreSettingsFollower {
    /// Follow `services`' settings: once right after subscribing (catching any
    /// write between initial load and start), then on each `settings:changed`
    /// on its bus, and every `interval` without one. A file-backed (or
    /// missing) registry has nothing to follow: the task ends at once.
    #[must_use]
    pub fn start(services: Services, interval: Duration) -> Self {
        let (stop, stopped) = tokio::sync::watch::channel(false);
        // Subscribed before the task runs: a change published right after
        // the start still wakes it.
        let changes = settings_changes(&services);
        let task = intent_core::spawn_daemon(follow(services, interval, changes, stopped));
        Self {
            stop,
            task: Some(task),
        }
    }

    /// Whether the follower's task has ended (or was joined).
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.task.as_ref().is_none_or(JoinHandle::is_finished)
    }

    /// Stop following and wait for the task to end. Cancel-safe: if dropped
    /// mid-await, the join handle stays in place for a later shutdown/abort.
    pub async fn shutdown(&mut self) {
        let _ = self.stop.send(true);
        if let Some(task) = self.task.as_mut() {
            let _ = task.await;
        }
        self.task = None;
    }

    /// Stop following within `budget`. On timeout, aborts and joins the
    /// follower task so it does not outlive the stop. Returns `true` if it
    /// timed out and was aborted.
    pub async fn shutdown_with_budget(&mut self, budget: Duration) -> bool {
        let _ = self.stop.send(true);
        let Some(task) = self.task.as_mut() else {
            return false;
        };
        if tokio::time::timeout(budget, &mut *task).await.is_ok() {
            self.task = None;
            return false;
        }
        task.abort();
        let _ = (&mut *task).await;
        self.task = None;
        true
    }
}

impl Drop for StoreSettingsFollower {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
    }
}

async fn follow(
    services: Services,
    interval: Duration,
    mut changes: Option<Subscription>,
    mut stopped: tokio::sync::watch::Receiver<bool>,
) {
    if store_registry(&services).is_none() {
        return;
    }
    // Poll once right after subscribing so any write committed between
    // `SettingsRegistry::load_from_store` and `start()` is adopted immediately
    // rather than waiting up to `interval`.
    let mut initial_poll = true;
    loop {
        if initial_poll {
            initial_poll = false;
        } else {
            tokio::select! {
                biased;
                _ = stopped.changed() => return,
                () = tokio::time::sleep(interval) => {}
                () = next_change(&mut changes) => {}
            }
        }
        if *stopped.borrow() {
            return;
        }
        // One poll answers every change queued so far.
        drain(&mut changes);
        let admission = PreparedReloadAdmission::new(stopped.clone());
        match poll_once(&services, admission).await {
            Ok(FollowOutcome::Current) => {}
            Ok(FollowOutcome::Adopted(notice)) => {
                tracing::info!(changed = ?notice.changed, "adopted newer tenant settings");
            }
            Err(error) => {
                tracing::warn!(%error, "settings follow-up failed; keeping last-good settings");
            }
        }
    }
}

/// `settings:changed` on `services`' bus: this process's own writes and
/// adoptions too (their poll finds the registry current), and every other
/// process's on a networked fabric. `None` without a bus.
fn settings_changes(services: &Services) -> Option<Subscription> {
    services.event_bus.as_ref().map(|bus| {
        bus.subscribe(SubscriptionFilter {
            event_types: vec![intent_core::events::SETTINGS_CHANGED.to_string()],
            ..Default::default()
        })
    })
}

/// Resolves when `changes` has a `settings:changed` or a lag marker (it may
/// have dropped one). Pends forever without a bus or once the bus is gone,
/// leaving the poll.
async fn next_change(changes: &mut Option<Subscription>) {
    let Some(subscription) = changes.as_mut() else {
        return std::future::pending().await;
    };
    loop {
        match subscription.recv_delivery().await {
            Some(Delivery::Batch(_) | Delivery::Lagged(_)) => return,
            Some(_) => {}
            None => {
                *changes = None;
                return std::future::pending().await;
            }
        }
    }
}

/// Drop the deliveries already queued on `changes`: the poll about to run
/// reads past all of them.
fn drain(changes: &mut Option<Subscription>) {
    if let Some(subscription) = changes.as_mut() {
        while subscription.try_recv_delivery().is_some() {}
    }
}
