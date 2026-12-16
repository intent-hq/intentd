//! Cluster-wide `desktop_connection` registry (Postgres only, router phase 2 / P4).
//!
//! Each `intentd-server` process (holder or replica, when
//! `INTENTD_SERVER_FORWARDING=1`) upserts one row per live hello'd desktop
//! connection with a 30 s TTL, renews its live rows in a single batched query
//! every 10 s on the database clock (`clock_timestamp()`), and deletes each row
//! on WebSocket close (and all its rows on clean shutdown).
//!
//! Tenant-scoped (`tenant_id`) so every query stays on the tenant's Neki shard.
//! Resolving `instance_id -> internal_addr` is a separate query against
//! `server_process` ([`super::live_server_process`]) — never a cross-shard JOIN.

use std::time::Duration;

use intent_core::{Error, Result};
use serde_json::Value;

use super::{db, PgStore};
use crate::lease_repo::ttl_millis;
use crate::{Backend, Store};

/// Default TTL for a `desktop_connection` row (30 s, P0 §6).
pub const DESKTOP_CONNECTION_TTL: Duration = Duration::from_secs(30);

/// Default batched renewal interval for `desktop_connection` rows (10 s, P0 §6).
pub const DESKTOP_CONNECTION_RENEW_INTERVAL: Duration = Duration::from_secs(10);

/// Input payload for upserting one live desktop connection row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DesktopConnectionUpsert {
    pub connection_epoch: String,
    pub client_id: String,
    pub principal_id: String,
    pub host_role: String,
    pub instance_id: String,
    pub device_name: Option<String>,
    pub capabilities_json: Value,
    pub hello_seq: i64,
}

/// One live row read from `desktop_connection` (`expires_at > clock_timestamp()`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DesktopConnectionRow {
    pub connection_epoch: String,
    pub client_id: String,
    pub principal_id: String,
    pub host_role: String,
    pub instance_id: String,
    pub device_name: Option<String>,
    pub capabilities_json: Value,
    pub hello_seq: i64,
    pub connected_at: String,
}

impl PgStore {
    pub(crate) async fn upsert_desktop_connection(
        &self,
        row: &DesktopConnectionUpsert,
        ttl: Duration,
    ) -> Result<()> {
        let ttl_ms = ttl_millis(ttl)?;
        let mut tx = self.begin_write().await?;
        sqlx::query(
            "INSERT INTO desktop_connection ( \
                tenant_id, connection_epoch, client_id, principal_id, host_role, \
                instance_id, device_name, capabilities_json, hello_seq, \
                connected_at, expires_at \
             ) VALUES ( \
                $1, $2, $3, $4, $5, $6, $7, $8, $9, \
                clock_timestamp(), \
                clock_timestamp() + $10::bigint * interval '1 millisecond' \
             ) \
             ON CONFLICT (tenant_id, connection_epoch) DO UPDATE SET \
                client_id = EXCLUDED.client_id, \
                principal_id = EXCLUDED.principal_id, \
                host_role = EXCLUDED.host_role, \
                instance_id = EXCLUDED.instance_id, \
                device_name = EXCLUDED.device_name, \
                capabilities_json = EXCLUDED.capabilities_json, \
                hello_seq = EXCLUDED.hello_seq, \
                expires_at = EXCLUDED.expires_at",
        )
        .bind(self.tenant())
        .bind(&row.connection_epoch)
        .bind(&row.client_id)
        .bind(&row.principal_id)
        .bind(&row.host_role)
        .bind(&row.instance_id)
        .bind(&row.device_name)
        .bind(&row.capabilities_json)
        .bind(row.hello_seq)
        .bind(ttl_ms)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(())
    }

    pub(crate) async fn renew_desktop_connections(
        &self,
        instance_id: &str,
        connection_epochs: &[String],
        ttl: Duration,
    ) -> Result<u64> {
        if connection_epochs.is_empty() {
            return Ok(0);
        }
        let ttl_ms = ttl_millis(ttl)?;
        let mut tx = self.begin_write().await?;
        let renewed = sqlx::query(
            "UPDATE desktop_connection \
             SET expires_at = clock_timestamp() + $4::bigint * interval '1 millisecond' \
             WHERE tenant_id = $1 AND instance_id = $2 AND connection_epoch = ANY($3) \
               AND expires_at > clock_timestamp()",
        )
        .bind(self.tenant())
        .bind(instance_id)
        .bind(connection_epochs)
        .bind(ttl_ms)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(renewed)
    }

    pub(crate) async fn delete_desktop_connection(
        &self,
        instance_id: &str,
        connection_epoch: &str,
    ) -> Result<bool> {
        let mut tx = self.begin_write().await?;
        let deleted = sqlx::query(
            "DELETE FROM desktop_connection \
             WHERE tenant_id = $1 AND instance_id = $2 AND connection_epoch = $3",
        )
        .bind(self.tenant())
        .bind(instance_id)
        .bind(connection_epoch)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected()
            > 0;
        tx.commit().await.map_err(db)?;
        Ok(deleted)
    }

    pub(crate) async fn delete_desktop_connections_for_instance(
        &self,
        instance_id: &str,
    ) -> Result<u64> {
        let mut tx = self.begin_write().await?;
        let deleted =
            sqlx::query("DELETE FROM desktop_connection WHERE tenant_id = $1 AND instance_id = $2")
                .bind(self.tenant())
                .bind(instance_id)
                .execute(&mut *tx)
                .await
                .map_err(db)?
                .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(deleted)
    }

    pub(crate) async fn list_live_desktop_connections(&self) -> Result<Vec<DesktopConnectionRow>> {
        let mut tx = self.begin().await?;
        #[expect(clippy::type_complexity)]
        let rows: Vec<(
            String,
            String,
            String,
            String,
            String,
            Option<String>,
            Value,
            i64,
            String,
        )> = sqlx::query_as(
            "SELECT connection_epoch, client_id, principal_id, host_role, instance_id, \
                    device_name, capabilities_json, hello_seq, \
                    to_char(connected_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') \
             FROM desktop_connection \
             WHERE tenant_id = $1 AND expires_at > clock_timestamp() \
             ORDER BY connected_at ASC, hello_seq ASC",
        )
        .bind(self.tenant())
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(rows
            .into_iter()
            .map(
                |(
                    connection_epoch,
                    client_id,
                    principal_id,
                    host_role,
                    instance_id,
                    device_name,
                    capabilities_json,
                    hello_seq,
                    connected_at,
                )| DesktopConnectionRow {
                    connection_epoch,
                    client_id,
                    principal_id,
                    host_role,
                    instance_id,
                    device_name,
                    capabilities_json,
                    hello_seq,
                    connected_at,
                },
            )
            .collect())
    }
}

fn pg_only(op: &str) -> Error {
    Error::Internal(format!(
        "desktop_connection.{op} is only supported on the Postgres backend"
    ))
}

impl Store {
    /// Upsert one live desktop connection row for this tenant with `ttl` on the
    /// database clock.
    ///
    /// # Errors
    /// `Error::Internal` on `SQLite` or database failure; `Error::InvalidParams`
    /// on invalid TTL.
    pub async fn upsert_desktop_connection(
        &self,
        row: &DesktopConnectionUpsert,
        ttl: Duration,
    ) -> Result<()> {
        match &self.backend {
            Backend::Postgres(pg) => {
                super::boxed_call(|| pg.upsert_desktop_connection(row, ttl)).await
            }
            Backend::Sqlite(_) => Err(pg_only("upsert")),
        }
    }

    /// Renew a batch of live `desktop_connection` rows owned by `instance_id`
    /// in a single database query.
    ///
    /// # Errors
    /// `Error::Internal` on `SQLite` or database failure; `Error::InvalidParams`
    /// on invalid TTL.
    pub async fn renew_desktop_connections(
        &self,
        instance_id: &str,
        connection_epochs: &[String],
        ttl: Duration,
    ) -> Result<u64> {
        match &self.backend {
            Backend::Postgres(pg) => {
                super::boxed_call(|| {
                    pg.renew_desktop_connections(instance_id, connection_epochs, ttl)
                })
                .await
            }
            Backend::Sqlite(_) => Err(pg_only("renew")),
        }
    }

    /// Delete one `desktop_connection` row owned by `instance_id`.
    ///
    /// # Errors
    /// `Error::Internal` on `SQLite` or database failure.
    pub async fn delete_desktop_connection(
        &self,
        instance_id: &str,
        connection_epoch: &str,
    ) -> Result<bool> {
        match &self.backend {
            Backend::Postgres(pg) => {
                super::boxed_call(|| pg.delete_desktop_connection(instance_id, connection_epoch))
                    .await
            }
            Backend::Sqlite(_) => Err(pg_only("delete")),
        }
    }

    /// Delete all `desktop_connection` rows owned by `instance_id` for this
    /// tenant (clean shutdown).
    ///
    /// # Errors
    /// `Error::Internal` on `SQLite` or database failure.
    pub async fn delete_desktop_connections_for_instance(&self, instance_id: &str) -> Result<u64> {
        match &self.backend {
            Backend::Postgres(pg) => {
                super::boxed_call(|| pg.delete_desktop_connections_for_instance(instance_id)).await
            }
            Backend::Sqlite(_) => Err(pg_only("delete_for_instance")),
        }
    }

    /// List all live (`expires_at > clock_timestamp()`) `desktop_connection`
    /// rows for this tenant, ordered by `connected_at ASC, hello_seq ASC`.
    ///
    /// # Errors
    /// `Error::Internal` on `SQLite` or database failure.
    pub async fn list_live_desktop_connections(&self) -> Result<Vec<DesktopConnectionRow>> {
        match &self.backend {
            Backend::Postgres(pg) => super::boxed_call(|| pg.list_live_desktop_connections()).await,
            Backend::Sqlite(_) => Err(pg_only("list_live")),
        }
    }
}
