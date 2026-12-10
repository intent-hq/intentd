//! Guest connection seats (Postgres): one `guest_connection` row per live
//! guest WSS connection, so the guest connection caps hold across every
//! process serving the tenant. See `guest_connection_repo.rs` for the
//! rules.
//!
//! An admission locks the tenant's `guest-connection` quota row
//! (`quotas.rs`), sweeps the expired rows, counts the live ones and inserts
//! or refuses, all in one writer transaction: two processes admitting at
//! once take the same row lock, so the second counts after the first
//! committed. Every time is the database clock (`clock_timestamp()`), so
//! the processes' own clocks never decide whether a seat is live.

use intent_core::{PrincipalId, Result};

use super::quotas::{lock_quota, QuotaScope};
use super::{db, PgStore};
use crate::guest_connection_repo::{ttl_ms, GuestSeatCaps};

impl PgStore {
    pub(crate) async fn admit_guest_seat(
        &self,
        holder: &str,
        principal: &PrincipalId,
        caps: GuestSeatCaps,
        ttl: std::time::Duration,
    ) -> Result<Option<String>> {
        let mut tx = self.begin_write().await?;
        lock_quota(&mut tx, self.tenant(), QuotaScope::GuestConnection, "").await?;
        sqlx::query(
            "DELETE FROM guest_connection WHERE tenant_id = $1 AND expires_at <= clock_timestamp()",
        )
        .bind(self.tenant())
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        let (per_guest, total): (i64, i64) = sqlx::query_as(
            "SELECT count(*) FILTER (WHERE principal_id = $2), count(*) \
             FROM guest_connection WHERE tenant_id = $1",
        )
        .bind(self.tenant())
        .bind(&principal.0)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        if caps.full(per_guest.cast_unsigned(), total.cast_unsigned()) {
            tx.commit().await.map_err(db)?;
            return Ok(None);
        }
        let seat = uuid::Uuid::new_v4().to_string();
        sqlx::query(
            "INSERT INTO guest_connection (tenant_id, seat_id, principal_id, holder, expires_at) \
             VALUES ($1, $2, $3, $4, clock_timestamp() + $5::bigint * interval '1 millisecond')",
        )
        .bind(self.tenant())
        .bind(&seat)
        .bind(&principal.0)
        .bind(holder)
        .bind(ttl_ms(ttl))
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(Some(seat))
    }

    pub(crate) async fn renew_guest_seats(
        &self,
        holder: &str,
        seats: &[String],
        ttl: std::time::Duration,
    ) -> Result<Vec<String>> {
        let mut tx = self.begin_write().await?;
        let renewed: Vec<String> = sqlx::query_scalar(
            "UPDATE guest_connection \
             SET expires_at = clock_timestamp() + $4::bigint * interval '1 millisecond' \
             WHERE tenant_id = $1 AND holder = $2 AND seat_id = ANY($3) \
             AND expires_at > clock_timestamp() \
             RETURNING seat_id",
        )
        .bind(self.tenant())
        .bind(holder)
        .bind(seats)
        .bind(ttl_ms(ttl))
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(renewed)
    }

    pub(crate) async fn release_guest_seat(&self, holder: &str, seat: &str) -> Result<bool> {
        let mut tx = self.begin_write().await?;
        let released = sqlx::query(
            "DELETE FROM guest_connection WHERE tenant_id = $1 AND holder = $2 AND seat_id = $3",
        )
        .bind(self.tenant())
        .bind(holder)
        .bind(seat)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected()
            == 1;
        tx.commit().await.map_err(db)?;
        Ok(released)
    }

    pub(crate) async fn release_guest_seats(&self, holder: &str) -> Result<u64> {
        let mut tx = self.begin_write().await?;
        let released =
            sqlx::query("DELETE FROM guest_connection WHERE tenant_id = $1 AND holder = $2")
                .bind(self.tenant())
                .bind(holder)
                .execute(&mut *tx)
                .await
                .map_err(db)?
                .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(released)
    }

    pub(crate) async fn live_guest_seats(&self, principal: Option<&PrincipalId>) -> Result<u64> {
        let mut tx = self.begin().await?;
        let n: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM guest_connection \
             WHERE tenant_id = $1 AND expires_at > clock_timestamp() \
             AND ($2::text IS NULL OR principal_id = $2)",
        )
        .bind(self.tenant())
        .bind(principal.map(|p| p.0.as_str()))
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(n.cast_unsigned())
    }
}
