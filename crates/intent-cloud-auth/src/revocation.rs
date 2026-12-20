//! Revocations as the router and the server consume them (A0 §7).
//!
//! The account API writes a revocation row, publishes it on NATS
//! ([`REVOCATIONS_SUBJECT`]) and serves the catch-up read
//! `GET /internal/v1/revocations?after=<id>`. Both carry a
//! [`RevocationEvent`]. A consumer keeps the recent ones in a
//! [`RevocationSet`] and checks each token against it at the upgrade, and
//! closes open connections that an event newly covers.
//!
//! **Matching.** An event covers a token when each of `user`, `tenant` and
//! `sid` that the event sets equals the token's `sub`, `tid` and `sid`, and
//! the token's `iat` is before `not_before`. A token minted after the
//! revocation still works (for example after a role change).
//!
//! **Cursor.** Revocation ids commit in increasing order, so the catch-up
//! read `after=<cursor>` never skips one. Only catch-up reads move the
//! cursor ([`RevocationSet::record_caught_up`]): a NATS message can arrive
//! while an earlier id is still unread, and moving the cursor past it would
//! skip that id. Events seen through both paths are dropped by id.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// The NATS subject the account API publishes revocations on.
pub const REVOCATIONS_SUBJECT: &str = "intent.auth.revocations";

/// How long a consumer keeps an event after its `not_before`: the longest
/// tenant token life (24 h) plus an hour. An older event can no longer
/// cover a token that still verifies.
pub const REVOCATION_RETENTION_SECS: i64 = 25 * 3600;

/// One revocation, as published on NATS and as the catch-up read returns
/// it. The same JSON as the account API's own type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RevocationEvent {
    /// Increasing id: the catch-up cursor, and how consumers drop repeats.
    pub id: i64,
    /// The user whose tokens end, or none for every user.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    /// The tenant whose tokens end, or none for every tenant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    /// The session whose tokens end, or none for every session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sid: Option<String>,
    /// Unix seconds: tokens with an earlier `iat` end.
    pub not_before: i64,
    /// Why (`logout`, `account-disabled`, …), for logs.
    pub reason: String,
}

impl RevocationEvent {
    /// Whether this event ends a token with these claims.
    #[must_use]
    pub fn covers(&self, sub: &str, tid: &str, sid: &str, iat: i64) -> bool {
        let field = |want: &Option<String>, got: &str| want.as_deref().is_none_or(|w| w == got);
        iat < self.not_before
            && field(&self.user, sub)
            && field(&self.tenant, tid)
            && field(&self.sid, sid)
    }

    /// Whether this event names some scope. An event with no user, tenant
    /// or session would end every token in the cluster; the account API
    /// never writes one, so consumers drop it as malformed.
    #[must_use]
    pub fn is_scoped(&self) -> bool {
        self.user.is_some() || self.tenant.is_some() || self.sid.is_some()
    }
}

/// The recent revocations a router or server holds, with its catch-up
/// cursor. Not synchronized: wrap it in a lock to share it.
#[derive(Debug, Default, Clone)]
pub struct RevocationSet {
    by_id: BTreeMap<i64, RevocationEvent>,
    /// Highest id the catch-up read has returned.
    cursor: i64,
    /// Repeats of ids at or below this are old news: the highest pruned id,
    /// but never above the cursor, so an id NATS delivered and pruning
    /// dropped never hides a lower id catch-up has not read yet.
    pruned_through: i64,
}

impl RevocationSet {
    /// An empty set with cursor `0`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `event`. Returns `false` (and keeps the set as it was) for an
    /// id already held or already pruned, and for an unscoped event.
    pub fn insert(&mut self, event: RevocationEvent) -> bool {
        if !event.is_scoped() || event.id <= self.pruned_through {
            return false;
        }
        if self.by_id.contains_key(&event.id) {
            return false;
        }
        self.by_id.insert(event.id, event);
        true
    }

    /// Records that a catch-up read returned every id up to `id`, so the
    /// next one starts after it. Never moves the cursor back.
    pub fn record_caught_up(&mut self, id: i64) {
        self.cursor = self.cursor.max(id);
    }

    /// The `after=` value for the next catch-up read.
    #[must_use]
    pub fn cursor(&self) -> i64 {
        self.cursor
    }

    /// Whether any held event ends a token with these claims.
    #[must_use]
    pub fn is_revoked(&self, sub: &str, tid: &str, sid: &str, iat: i64) -> bool {
        self.by_id.values().any(|e| e.covers(sub, tid, sid, iat))
    }

    /// Drops events whose `not_before` is before `older_than` (Unix
    /// seconds); see [`REVOCATION_RETENTION_SECS`]. Returns how many.
    pub fn prune(&mut self, older_than: i64) -> usize {
        let before = self.by_id.len();
        let mut pruned_through = self.pruned_through;
        let cursor = self.cursor;
        self.by_id.retain(|id, e| {
            let keep = e.not_before >= older_than;
            if !keep {
                pruned_through = pruned_through.max((*id).min(cursor));
            }
            keep
        });
        self.pruned_through = pruned_through;
        before - self.by_id.len()
    }

    /// How many events the set holds.
    #[must_use]
    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    /// Whether the set holds no event.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(
        id: i64,
        user: Option<&str>,
        tenant: Option<&str>,
        sid: Option<&str>,
    ) -> RevocationEvent {
        RevocationEvent {
            id,
            user: user.map(str::to_owned),
            tenant: tenant.map(str::to_owned),
            sid: sid.map(str::to_owned),
            not_before: 1000,
            reason: "test".into(),
        }
    }

    #[test]
    fn json_matches_the_account_api() {
        let json = r#"{"id":7,"user":"u1","tenant":"t1","not_before":1000,"reason":"tenant-member-removed"}"#;
        let got: RevocationEvent = serde_json::from_str(json).unwrap();
        assert_eq!(
            got,
            event(7, Some("u1"), Some("t1"), None).with_reason("tenant-member-removed")
        );
        assert_eq!(serde_json::to_string(&got).unwrap(), json);
    }

    impl RevocationEvent {
        fn with_reason(mut self, reason: &str) -> Self {
            self.reason = reason.into();
            self
        }
    }

    #[test]
    fn covers_every_set_field_and_only_older_tokens() {
        let removal = event(1, Some("u1"), Some("t1"), None);
        assert!(removal.covers("u1", "t1", "any", 999));
        assert!(
            !removal.covers("u1", "t1", "any", 1000),
            "minted at not_before"
        );
        assert!(!removal.covers("u2", "t1", "any", 999));
        assert!(!removal.covers("u1", "t2", "any", 999));

        let logout = event(2, Some("u1"), None, Some("s1"));
        assert!(logout.covers("u1", "t9", "s1", 0));
        assert!(!logout.covers("u1", "t9", "s2", 0), "another session");

        let disabled = event(3, Some("u1"), None, None);
        assert!(disabled.covers("u1", "t1", "s1", 0) && disabled.covers("u1", "t2", "s2", 0));

        let suspended = event(4, None, Some("t1"), None);
        assert!(suspended.covers("u1", "t1", "s", 0) && suspended.covers("u2", "t1", "s", 0));
        assert!(!suspended.covers("u1", "t2", "s", 0));
    }

    #[test]
    fn insert_drops_repeats_pruned_ids_and_unscoped_events() {
        let mut set = RevocationSet::new();
        assert!(set.insert(event(5, Some("u1"), None, None)));
        set.record_caught_up(5);
        assert!(!set.insert(event(5, Some("u1"), None, None)), "repeat");
        assert!(!set.insert(event(6, None, None, None)), "unscoped");
        assert!(set.is_revoked("u1", "t", "s", 0));
        assert!(!set.is_revoked("u2", "t", "s", 0));

        assert_eq!(set.prune(1001), 1);
        assert!(set.is_empty());
        assert!(
            !set.insert(event(5, Some("u1"), None, None)),
            "pruned id replayed"
        );
        assert!(
            !set.insert(event(4, Some("u1"), None, None)),
            "older than a pruned id"
        );
        assert!(set.insert(event(9, Some("u1"), None, None)));
        assert_eq!(set.prune(1000), 0, "not_before == cutoff is kept");
    }

    #[test]
    fn pruning_an_event_above_the_cursor_never_loses_an_unread_one() {
        let mut set = RevocationSet::new();
        set.record_caught_up(90);
        // NATS delivers 100 (already old), before catch-up reads 95..99.
        let mut old = event(100, Some("u"), None, None);
        old.not_before = 10;
        assert!(set.insert(old));
        assert_eq!(set.prune(500), 1);
        for id in 95..100 {
            assert!(
                set.insert(event(id, Some("u"), None, None)),
                "id {id} was never read"
            );
        }
        assert!(
            !set.insert(event(90, Some("u"), None, None)),
            "at or below the cursor: old"
        );
    }

    #[test]
    fn only_catch_up_moves_the_cursor() {
        let mut set = RevocationSet::new();
        // NATS delivers 12 while 11 is still unread.
        assert!(set.insert(event(12, Some("u"), None, None)));
        assert_eq!(set.cursor(), 0);
        // Catch-up returns 11 and 12; 12 is a repeat.
        assert!(set.insert(event(11, Some("u"), None, None)));
        assert!(!set.insert(event(12, Some("u"), None, None)));
        set.record_caught_up(12);
        assert_eq!(set.cursor(), 12);
        set.record_caught_up(3);
        assert_eq!(set.cursor(), 12, "never back");
    }
}
