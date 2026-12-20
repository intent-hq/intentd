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
//! account API cannot issue revocations while it is down anyway.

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
#[derive(Debug, Default, Clone)]
pub struct SharedRevocations(Arc<Mutex<RevocationSet>>);

impl SharedRevocations {
    /// An empty shared set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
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
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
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
    let mut was_connected = false;
    if let Some(client) = &nats {
        subscriber = subscribe(client, &config.subject).await;
        was_connected = is_connected(client);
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
    let mut timed = tokio::time::interval(config.catch_up_interval);
    timed.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    timed.reset();
    let mut state_check = tokio::time::interval(config.reconnect_check_interval);
    state_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = &mut shutdown => return,
            _ = timed.tick() => run_catch_up("timer").await,
            _ = state_check.tick(), if nats.is_some() => {
                let Some(client) = &nats else { continue };
                if subscriber.is_none() {
                    subscriber = subscribe(client, &config.subject).await;
                }
                let connected = is_connected(client);
                if connected && !was_connected {
                    run_catch_up("nats reconnect").await;
                }
                was_connected = connected;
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
            }
        }
    }
}

fn is_connected(client: &async_nats::Client) -> bool {
    client.connection_state() == async_nats::connection::State::Connected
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
