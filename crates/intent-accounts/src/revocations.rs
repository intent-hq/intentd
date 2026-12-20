//! Revocations, and the outbox that publishes them on NATS (A0 §3.5, §7).
//!
//! Every change that should end open tenant connections (sign-out, refresh
//! token reuse, a disabled account, a tenant role change or removal, an
//! org role change or removal, a suspended tenant) writes a `revocation`
//! row and an `outbox` row in its own transaction, so neither can exist
//! without the other or without the change. The publisher
//! ([`run_outbox_publisher`]) then sends each outbox row to
//! [`REVOCATIONS_SUBJECT`], in `id` order, and retries until NATS has it:
//! an outage delays revocations and loses none.
//!
//! Delivery is at least once. After a batch the publisher sends a marker
//! to its own inbox on the same connection and marks the rows published
//! only once the marker comes back, which proves the server took every
//! message before it. A crash or lost connection before that sends the
//! rows again; consumers drop an `id` they have seen.
//!
//! **Order.** Every revocation insert holds [`REVOCATION_ORDER_LOCK`]
//! until its transaction ends, so revocations (and their outbox rows)
//! commit in `id` order: once a consumer has seen an id, no smaller id can
//! still appear, and an `after=` cursor never skips one. Routers and servers
//! also read [`AccountService::revocations_after`] (through an internal
//! endpoint) on start and after a NATS reconnect, which covers messages
//! they missed.
//!
//! **Matching.** A revocation ends a connection when each of `user`,
//! `tenant` and `sid` that it sets equals the token's `sub`, `tid` and
//! `sid`, and the token's `iat` is before `not_before`. Tokens carry whole
//! seconds, so `not_before` is the second after the revocation time, read
//! once the change holds its locks (so a mint that held them first is
//! covered). A token minted in that same second after the change is also
//! covered and must be minted again.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, Row as _};

use futures_util::StreamExt as _;

use crate::{AccountError, AccountService, Clock, Result};

/// The NATS subject revocations are published on.
pub const REVOCATIONS_SUBJECT: &str = "intent.auth.revocations";

/// Outbox rows published per transaction.
const BATCH: i64 = 100;
/// How long a pass waits for NATS to echo its marker before giving up.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(5);
/// Longest wait between publisher passes when nothing wakes it.
const IDLE_POLL: Duration = Duration::from_secs(1);
/// Longest backoff after failed passes.
const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// How often the publisher deletes old rows.
const PRUNE_EVERY: Duration = Duration::from_secs(600);
/// Advisory lock every revocation insert holds until its transaction ends,
/// so ids commit in order (a consumer's cursor never passes a gap that
/// fills later).
pub const REVOCATION_ORDER_LOCK: i64 = 0x0a11_0b0d;
/// Advisory lock class that lets one publisher run at a time (keeps order).
const PUBLISHER_LOCK: i64 = 0x0a11_0b0c;

/// One revocation, as published and as the catch-up read returns it.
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

/// What a revocation covers.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Scope<'a> {
    pub user: Option<&'a str>,
    pub tenant: Option<&'a str>,
    pub sid: Option<&'a str>,
}

/// The second after `now`, in Unix seconds: tokens minted up to and
/// including `now`'s second end.
fn not_before_secs(now: DateTime<Utc>) -> i64 {
    now.timestamp() + 1
}

/// Writes a revocation and its outbox row, in the caller's transaction.
/// Call it after taking the locks the change needs: it reads the time
/// itself, after them, and then holds [`REVOCATION_ORDER_LOCK`] until the
/// transaction ends.
pub(crate) async fn record(
    conn: &mut PgConnection,
    clock: &dyn Clock,
    scope: Scope<'_>,
    reason: &str,
) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(REVOCATION_ORDER_LOCK)
        .execute(&mut *conn)
        .await?;
    let now = clock.now();
    let not_before = not_before_secs(now);
    let not_before_at = DateTime::from_timestamp(not_before, 0)
        .ok_or_else(|| AccountError::Internal("revocation time out of range".into()))?;
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO revocation (user_id, tenant_id, session_id, not_before, reason, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6) RETURNING id",
    )
    .bind(scope.user)
    .bind(scope.tenant)
    .bind(scope.sid)
    .bind(not_before_at)
    .bind(reason)
    .bind(now)
    .fetch_one(&mut *conn)
    .await?;
    let event = RevocationEvent {
        id,
        user: scope.user.map(str::to_owned),
        tenant: scope.tenant.map(str::to_owned),
        sid: scope.sid.map(str::to_owned),
        not_before,
        reason: reason.to_owned(),
    };
    let payload = serde_json::to_value(&event)
        .map_err(|e| AccountError::Internal(format!("revocation payload: {e}")))?;
    sqlx::query("INSERT INTO outbox (subject, payload, created_at) VALUES ($1, $2, $3)")
        .bind(REVOCATIONS_SUBJECT)
        .bind(payload)
        .bind(now)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Revokes `user` on every tenant of `org` (an org role change or removal
/// changes their role on each).
pub(crate) async fn record_org_tenants(
    conn: &mut PgConnection,
    clock: &dyn Clock,
    org_id: &str,
    user: &str,
    reason: &str,
) -> Result<()> {
    let tenants: Vec<String> =
        sqlx::query_scalar("SELECT id FROM tenant WHERE org_id = $1 ORDER BY id")
            .bind(org_id)
            .fetch_all(&mut *conn)
            .await?;
    for tenant in &tenants {
        let scope = Scope {
            user: Some(user),
            tenant: Some(tenant),
            sid: None,
        };
        record(conn, clock, scope, reason).await?;
    }
    Ok(())
}

impl AccountService {
    /// Revocations with an id above `after`, oldest first, at most `limit`
    /// (capped at 1,000): the catch-up read routers and servers make on
    /// start and after a NATS reconnect.
    ///
    /// # Errors
    /// Database failures.
    pub async fn revocations_after(&self, after: i64, limit: u32) -> Result<Vec<RevocationEvent>> {
        let rows = sqlx::query(
            "SELECT id, user_id, tenant_id, session_id, not_before, reason FROM revocation \
             WHERE id > $1 ORDER BY id LIMIT $2",
        )
        .bind(after)
        .bind(i64::from(limit.min(1000)))
        .fetch_all(self.pool())
        .await?;
        rows.into_iter()
            .map(|row| {
                let not_before: DateTime<Utc> = row.try_get("not_before")?;
                Ok(RevocationEvent {
                    id: row.try_get("id")?,
                    user: row.try_get("user_id")?,
                    tenant: row.try_get("tenant_id")?,
                    sid: row.try_get("session_id")?,
                    not_before: not_before.timestamp(),
                    reason: row.try_get("reason")?,
                })
            })
            .collect::<std::result::Result<_, sqlx::Error>>()
            .map_err(Into::into)
    }

    /// One publisher pass: sends up to [`BATCH`] unpublished outbox rows to
    /// NATS in `id` order, then marks them published. Does nothing while
    /// NATS is disconnected or another process is publishing. Returns how
    /// many rows it published.
    ///
    /// # Errors
    /// A publish or flush NATS did not take (nothing is marked; the next
    /// pass sends the rows again), or a database failure.
    pub async fn publish_outbox(&self, nats: &async_nats::Client) -> Result<usize> {
        self.publish_outbox_within(nats, FLUSH_TIMEOUT).await
    }

    /// [`Self::publish_outbox`], waiting at most `ack_timeout` for NATS.
    ///
    /// # Errors
    /// As [`Self::publish_outbox`].
    pub async fn publish_outbox_within(
        &self,
        nats: &async_nats::Client,
        ack_timeout: Duration,
    ) -> Result<usize> {
        if nats.connection_state() != async_nats::connection::State::Connected {
            return Ok(0);
        }
        let mut tx = self.pool().begin().await?;
        let mine: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
            .bind(PUBLISHER_LOCK)
            .fetch_one(&mut *tx)
            .await?;
        if !mine {
            return Ok(0);
        }
        let rows = sqlx::query(
            "SELECT id, subject, payload FROM outbox WHERE published_at IS NULL \
             ORDER BY id LIMIT $1 FOR UPDATE",
        )
        .bind(BATCH)
        .fetch_all(&mut *tx)
        .await?;
        if rows.is_empty() {
            return Ok(0);
        }
        // The marker comes back on this subscription only after the server
        // has read everything sent before it on this connection.
        let inbox = nats.new_inbox();
        let mut echo = nats
            .subscribe(inbox.clone())
            .await
            .map_err(|e| AccountError::Internal(format!("subscribe to NATS: {e}")))?;
        let mut ids = Vec::with_capacity(rows.len());
        for row in &rows {
            let subject: String = row.try_get("subject")?;
            let payload: serde_json::Value = row.try_get("payload")?;
            let bytes = serde_json::to_vec(&payload)
                .map_err(|e| AccountError::Internal(format!("outbox payload: {e}")))?;
            nats.publish(subject, bytes.into())
                .await
                .map_err(|e| AccountError::Internal(format!("publish to NATS: {e}")))?;
            ids.push(row.try_get::<i64, _>("id")?);
        }
        nats.publish(inbox, Vec::new().into())
            .await
            .map_err(|e| AccountError::Internal(format!("publish to NATS: {e}")))?;
        tokio::time::timeout(ack_timeout, echo.next())
            .await
            .map_err(|_| {
                AccountError::Internal("NATS did not echo the batch marker in time".into())
            })?
            .ok_or_else(|| AccountError::Internal("the NATS echo subscription ended".into()))?;
        sqlx::query("UPDATE outbox SET published_at = $2 WHERE id = ANY($1)")
            .bind(&ids)
            .bind(self.now())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(ids.len())
    }

    /// Deletes revocations older than the longest tenant token life plus an
    /// hour (25 h by default) and outbox rows published more than an hour
    /// ago.
    ///
    /// # Errors
    /// Database failures.
    pub async fn prune_revocations(&self) -> Result<()> {
        let now = self.now();
        sqlx::query("DELETE FROM revocation WHERE created_at < $1")
            .bind(now - self.config().access_token_ttl - TimeDelta::hours(1))
            .execute(self.pool())
            .await?;
        sqlx::query("DELETE FROM outbox WHERE published_at < $1")
            .bind(now - TimeDelta::hours(1))
            .execute(self.pool())
            .await?;
        Ok(())
    }
}

/// Publishes the outbox until the task is dropped: a pass whenever a
/// revocation is written, at least every second, and after a failure with
/// a backoff that doubles up to 30 s. Also prunes old rows every ten
/// minutes.
pub async fn run_outbox_publisher(service: Arc<AccountService>, nats: async_nats::Client) {
    let mut backoff = IDLE_POLL;
    let mut last_prune = tokio::time::Instant::now();
    loop {
        if last_prune.elapsed() >= PRUNE_EVERY {
            last_prune = tokio::time::Instant::now();
            if let Err(error) = service.prune_revocations().await {
                tracing::warn!(%error, "revocation outbox: prune failed");
            }
        }
        match service.publish_outbox(&nats).await {
            Ok(n) if i64::try_from(n) == Ok(BATCH) => {}
            Ok(_) => {
                backoff = IDLE_POLL;
                // Either a new write or the poll interval; a reconnect
                // shows up at the next poll.
                let _ = tokio::time::timeout(IDLE_POLL, service.outbox_written()).await;
            }
            Err(error) => {
                tracing::warn!(%error, retry_in = ?backoff, "revocation outbox: publish failed");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(MAX_BACKOFF);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone as _;

    use super::*;

    #[test]
    fn not_before_is_the_next_whole_second() {
        let whole = Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 0).unwrap();
        assert_eq!(not_before_secs(whole), whole.timestamp() + 1);
        let later = whole + TimeDelta::milliseconds(999);
        assert_eq!(not_before_secs(later), whole.timestamp() + 1);
    }

    #[test]
    fn events_leave_out_what_they_do_not_name() {
        let event = RevocationEvent {
            id: 7,
            user: Some("u".into()),
            tenant: None,
            sid: None,
            not_before: 10,
            reason: "account-disabled".into(),
        };
        let json = serde_json::to_value(&event).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"id": 7, "user": "u", "not_before": 10, "reason": "account-disabled"})
        );
        assert_eq!(
            serde_json::from_value::<RevocationEvent>(json).unwrap(),
            event
        );
    }
}
