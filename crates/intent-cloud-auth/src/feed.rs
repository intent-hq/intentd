//! Keeping a [`RevocationSet`] current: NATS plus catch-up (feature
//! `client`, A0 §7.4).
//!
//! [`run_revocation_feed`] subscribes to [`REVOCATIONS_SUBJECT`] and reads
//! the catch-up endpoint at start, after every NATS reconnect, and on a
//! timer, so a message NATS lost (or NATS being down) is covered within
//! [`FeedConfig::catch_up_interval`]. Each event new to the set is handed
//! to the caller's callback once, wherever it came from, so the caller can
//! close the connections it covers.
//!
//! The feed fails open: when the account API cannot be read, the set keeps
//! what it has and new upgrades are checked against that (A0 §13 Q9). The
//! account API cannot issue revocations while it is down anyway. Until the
//! first read succeeds, though, the set may lack revocations from before
//! the process started: [`SharedRevocations::is_caught_up`] tells, so a
//! caller can hold its readiness on it (A0 §11, router restart).
//!
//! A reconnect is noticed by the client's connect count, so an outage
//! shorter than [`FeedConfig::reconnect_check_interval`] still triggers a
//! catch-up. async-nats may report the connection before it has sent the
//! subscription again; an event published in that gap waits for the
//! timer, at most [`FeedConfig::catch_up_interval`].

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt as _;

use crate::client::{ClientError, InternalAccountsClient, REVOCATION_PAGE_LIMIT};
use crate::revocation::REVOCATION_RETENTION_SECS;
use crate::{RevocationEvent, RevocationSet, REVOCATIONS_SUBJECT};

/// Where catch-up reads come from: the account API in production, a fake
/// in tests.
pub trait RevocationSource: Send + Sync {
    /// Events above `after`, oldest first, at most `limit`.
    fn revocations_after(
        &self,
        after: i64,
        limit: u32,
    ) -> impl Future<Output = Result<Vec<RevocationEvent>, ClientError>> + Send;
}

impl RevocationSource for InternalAccountsClient {
    fn revocations_after(
        &self,
        after: i64,
        limit: u32,
    ) -> impl Future<Output = Result<Vec<RevocationEvent>, ClientError>> + Send {
        Self::revocations_after(self, after, limit)
    }
}

/// Timing of [`run_revocation_feed`].
#[derive(Debug, Clone)]
pub struct FeedConfig {
    /// Time between timed catch-up reads (and prunes).
    pub catch_up_interval: Duration,
    /// How often the NATS connection state is checked for a reconnect.
    pub reconnect_check_interval: Duration,
    /// Catch-up page size.
    pub page_limit: u32,
    /// The NATS subject (tests use a prefixed one).
    pub subject: String,
}

impl Default for FeedConfig {
    fn default() -> Self {
        Self {
            catch_up_interval: Duration::from_secs(30),
            reconnect_check_interval: Duration::from_millis(500),
            page_limit: REVOCATION_PAGE_LIMIT,
            subject: REVOCATIONS_SUBJECT.to_owned(),
        }
    }
}

/// A [`RevocationSet`] shared by the feed and the connections that check it.
///
/// **Check after registering.** A connection must be findable by the
/// callback that closes covered connections *before* it calls
/// [`Self::is_revoked`] (or call it again once registered): an event that
/// lands between an earlier check and the registration finds nothing to
/// close, but is already in the set when the later check runs.
#[derive(Debug, Clone)]
pub struct SharedRevocations {
    set: Arc<Mutex<RevocationSet>>,
    caught_up: Arc<tokio::sync::watch::Sender<bool>>,
}

impl Default for SharedRevocations {
    fn default() -> Self {
        Self {
            set: Arc::default(),
            caught_up: Arc::new(tokio::sync::watch::channel(false).0),
        }
    }
}

impl SharedRevocations {
    /// An empty shared set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether a catch-up read has succeeded since start: until then the
    /// set may lack revocations from before this process started, so a
    /// caller can hold readiness on it.
    #[must_use]
    pub fn is_caught_up(&self) -> bool {
        *self.caught_up.borrow()
    }

    /// Waits until [`Self::is_caught_up`].
    pub async fn wait_caught_up(&self) {
        let mut rx = self.caught_up.subscribe();
        let _ = rx.wait_for(|up| *up).await;
    }

    /// Records that a catch-up read succeeded.
    pub fn mark_caught_up(&self) {
        self.caught_up
            .send_if_modified(|up| !std::mem::replace(up, true));
    }

    /// Whether a held event ends a token with these claims.
    #[must_use]
    pub fn is_revoked(&self, sub: &str, tid: &str, sid: &str, iat: i64) -> bool {
        self.lock().is_revoked(sub, tid, sid, iat)
    }

    /// The catch-up cursor.
    #[must_use]
    pub fn cursor(&self) -> i64 {
        self.lock().cursor()
    }

    /// Adds `event`; `true` when it was new.
    #[must_use = "a new event may cover open connections"]
    pub fn insert(&self, event: RevocationEvent) -> bool {
        self.lock().insert(event)
    }

    /// Runs `f` with the set locked.
    pub fn with<R>(&self, f: impl FnOnce(&mut RevocationSet) -> R) -> R {
        f(&mut self.lock())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, RevocationSet> {
        self.set.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Reads every page after the set's cursor into `set`, calling `on_new` for
/// each new event (outside the lock). Returns how many were new.
///
/// # Errors
/// The first failed read; pages read before it stay applied.
pub async fn catch_up<S: RevocationSource>(
    source: &S,
    set: &SharedRevocations,
    page_limit: u32,
    on_new: &(impl Fn(&RevocationEvent) + Sync),
) -> Result<usize, ClientError> {
    let mut added = 0;
    loop {
        let after = set.cursor();
        let page = source.revocations_after(after, page_limit).await?;
        let full = u32::try_from(page.len()).unwrap_or(u32::MAX) >= page_limit;
        let last = page.last().map(|e| e.id);
        if full && last.is_some_and(|last| last <= after) {
            // A full page that does not move the cursor would be asked for
            // again forever.
            return Err(ClientError::Stuck { after });
        }
        let fresh: Vec<RevocationEvent> = set.with(|s| {
            let fresh = page.into_iter().filter(|e| s.insert(e.clone())).collect();
            if let Some(last) = last {
                s.record_caught_up(last);
            }
            fresh
        });
        added += fresh.len();
        for event in &fresh {
            on_new(event);
        }
        if !full || last.is_none() {
            set.mark_caught_up();
            return Ok(added);
        }
    }
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

/// Keeps `set` current until `shutdown` resolves: see the module docs.
/// Without `nats` it relies on timed catch-up alone.
pub async fn run_revocation_feed<S, F>(
    nats: Option<async_nats::Client>,
    source: Arc<S>,
    set: SharedRevocations,
    config: FeedConfig,
    on_new: F,
    shutdown: impl Future<Output = ()>,
) where
    S: RevocationSource,
    F: Fn(&RevocationEvent) + Send + Sync,
{
    tokio::pin!(shutdown);
    let mut subscriber = None;
    let mut connects = 0;
    if let Some(client) = &nats {
        subscriber = subscribe(client, &config.subject).await;
        connects = connect_count(client);
    }
    let run_catch_up = |why: &'static str| {
        let source = Arc::clone(&source);
        let set = set.clone();
        let on_new = &on_new;
        let limit = config.page_limit;
        async move {
            match catch_up(&*source, &set, limit, on_new).await {
                Ok(added) if added > 0 => {
                    tracing::info!(added, why, "revocation catch-up applied new events");
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(%error, why, "revocation catch-up failed; keeping the cached set");
                }
            }
            set.with(|s| s.prune(unix_now() - REVOCATION_RETENTION_SECS));
        }
    };
    tokio::select! {
        () = &mut shutdown => return,
        () = run_catch_up("start") => {}
    }
    let mut timed = tokio::time::interval(at_least(config.catch_up_interval));
    timed.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    timed.reset();
    let mut state_check = tokio::time::interval(at_least(config.reconnect_check_interval));
    state_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        // Every arm's work races shutdown, so a long catch-up never holds
        // the stop up.
        let why = tokio::select! {
            () = &mut shutdown => return,
            _ = timed.tick() => "timer",
            _ = state_check.tick(), if nats.is_some() => {
                let Some(client) = &nats else { continue };
                if subscriber.is_none() {
                    subscriber = subscribe(client, &config.subject).await;
                }
                // Every (re)connect counts, however short the outage was
                // between two checks.
                let now = connect_count(client);
                if now == connects {
                    continue;
                }
                connects = now;
                "nats reconnect"
            }
            message = next_message(&mut subscriber) => {
                let Some(message) = message else {
                    tracing::warn!("revocation subscription ended; subscribing again");
                    subscriber = None;
                    continue;
                };
                match serde_json::from_slice::<RevocationEvent>(&message.payload) {
                    Ok(event) => {
                        if set.insert(event.clone()) {
                            on_new(&event);
                        }
                    }
                    Err(error) => tracing::warn!(%error, "malformed revocation message dropped"),
                }
                continue;
            }
        };
        tokio::select! {
            () = &mut shutdown => return,
            () = run_catch_up(why) => {}
        }
    }
}

/// Successful connects of `client` so far (the first one included).
fn connect_count(client: &async_nats::Client) -> u64 {
    client
        .statistics()
        .connects
        .load(std::sync::atomic::Ordering::Relaxed)
}

/// `tokio::time::interval` panics on zero.
fn at_least(period: Duration) -> Duration {
    period.max(Duration::from_millis(10))
}

async fn subscribe(client: &async_nats::Client, subject: &str) -> Option<async_nats::Subscriber> {
    match client.subscribe(subject.to_owned()).await {
        Ok(sub) => Some(sub),
        Err(error) => {
            tracing::warn!(%error, subject, "revocation subscribe failed; retrying");
            None
        }
    }
}

async fn next_message(
    subscriber: &mut Option<async_nats::Subscriber>,
) -> Option<async_nats::Message> {
    match subscriber {
        Some(sub) => sub.next().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A broken source that returns the same full page forever.
    struct Stuck;

    impl RevocationSource for Stuck {
        async fn revocations_after(
            &self,
            _after: i64,
            _limit: u32,
        ) -> Result<Vec<RevocationEvent>, ClientError> {
            Ok(vec![RevocationEvent {
                id: 1,
                user: Some("u".into()),
                tenant: None,
                sid: None,
                not_before: 0,
                reason: "r".into(),
            }])
        }
    }

    #[tokio::test]
    async fn a_page_that_does_not_move_the_cursor_ends_the_catch_up() {
        let set = SharedRevocations::new();
        set.with(|s| s.record_caught_up(5));
        let read = tokio::time::timeout(
            Duration::from_secs(5), // fixed-deadline: allow — a hang guard on an in-memory loop
            catch_up(&Stuck, &set, 1, &|_: &RevocationEvent| {}),
        )
        .await
        .expect("catch-up returned");
        assert!(read.is_err(), "a stuck page is an error, not a loop");
        assert_eq!(set.cursor(), 5);
    }
}
