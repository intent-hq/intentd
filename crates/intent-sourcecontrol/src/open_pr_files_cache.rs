//! Process-wide reuse of one repository's open-PR files listing. Every
//! snapshot and monitor poll of a PR in that repository asks for the same
//! listing, so one read serves them all for [`MAX_AGE`]. Entries never cross
//! authorization contexts, and a failed read is never reused by a later call.
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::time::Instant;

use crate::cache_scope::CacheScope;
use crate::traffic::{record_reuse, Operation, Reuse};
use crate::{Error, OpenPrFilesListing, RepoRef, Result};

/// Maximum age from the start of the read.
pub const MAX_AGE: Duration = Duration::from_secs(300);
/// Process-wide entry bound, including entries with a read in flight.
const MAX_ENTRIES: usize = 64;

type Listing = Arc<OpenPrFilesListing>;

#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
    scope: CacheScope,
    repo: RepoRef,
}

struct Entry {
    started: Instant,
    result: Result<Listing>,
}

type Slot = Arc<tokio::sync::Mutex<Option<Entry>>>;

#[derive(Default)]
struct Cache {
    slots: Mutex<HashMap<Key, (Instant, Slot)>>,
}

fn current(scope: &CacheScope) -> Result<()> {
    if scope.is_current() {
        Ok(())
    } else {
        Err(Error::Auth(
            "open PR listing authorization changed during read".into(),
        ))
    }
}

impl Cache {
    fn slot(&self, key: Key) -> Result<Slot> {
        let mut slots = self.slots.lock().unwrap();
        slots.retain(|key, (at, slot)| {
            Arc::strong_count(slot) > 1 || (key.scope.is_current() && at.elapsed() < MAX_AGE)
        });
        if let Some((_, slot)) = slots.get(&key) {
            return Ok(slot.clone());
        }
        if slots.len() >= MAX_ENTRIES {
            let oldest = slots
                .iter()
                .filter(|(_, (_, slot))| Arc::strong_count(slot) == 1)
                .min_by_key(|(_, (at, _))| *at)
                .map(|(key, _)| key.clone());
            match oldest {
                Some(oldest) => {
                    slots.remove(&oldest);
                }
                None => return Err(Error::Api("open PR listing cache busy".into())),
            }
        }
        let slot = Slot::default();
        slots.insert(key, (Instant::now(), slot.clone()));
        Ok(slot)
    }

    async fn read(
        &self,
        key: &Key,
        fetch: impl Future<Output = Result<Listing>>,
    ) -> Result<Listing> {
        current(&key.scope)?;
        let slot = self.slot(key.clone())?;
        let (mut entry, joined) = match slot.try_lock() {
            Ok(guard) => (guard, false),
            Err(_) => (slot.lock().await, true),
        };
        current(&key.scope)?;
        if let Some(cached) = entry.as_ref() {
            // A failure reaches only the readers that waited on that attempt.
            if cached.started.elapsed() < MAX_AGE && (cached.result.is_ok() || joined) {
                record_reuse(
                    Operation::Discovery,
                    if joined {
                        Reuse::InFlight
                    } else {
                        Reuse::CacheHit
                    },
                );
                return cached.result.clone();
            }
        }
        *entry = None;
        let started = Instant::now();
        let result = fetch.await;
        current(&key.scope)?;
        *entry = Some(Entry {
            started,
            result: result.clone(),
        });
        result
    }
}

pub(crate) async fn read(
    scope: CacheScope,
    repo: &RepoRef,
    fetch: impl Future<Output = Result<Listing>>,
) -> Result<Listing> {
    static CACHE: OnceLock<Cache> = OnceLock::new();
    CACHE
        .get_or_init(Cache::default)
        .read(
            &Key {
                scope,
                repo: repo.clone(),
            },
            fetch,
        )
        .await
}
