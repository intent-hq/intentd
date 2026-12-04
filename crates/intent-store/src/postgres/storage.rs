//! Postgres implementation of storage monitoring persistence (`disk_space_sample`
//! and `storage_cleanup_log`).

use intent_core::storage::StorageCleanupLogEntry;
use intent_core::Result;
use sqlx::Row;

use crate::storage_repo::DiskSpaceSampleRow;

use super::{db, PgStore};

impl PgStore {
    /// Persist one host disk space sample (upserting on `sampled_at`).
    ///
    /// # Errors
    ///
    /// Returns an error if the Postgres transaction fails.
    pub async fn record_disk_space_sample(
        &self,
        sampled_at: &str,
        available_bytes: u64,
        total_bytes: u64,
        mount_point: Option<&str>,
    ) -> Result<()> {
        let mut tx = self.begin_write().await?;
        sqlx::query(
            "INSERT INTO disk_space_sample (tenant_id, sampled_at, available_bytes, total_bytes, mount_point)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (tenant_id, sampled_at) DO UPDATE SET
                available_bytes = excluded.available_bytes,
                total_bytes = excluded.total_bytes,
                mount_point = excluded.mount_point",
        )
        .bind(self.tenant())
        .bind(sampled_at)
        .bind(available_bytes.cast_signed())
        .bind(total_bytes.cast_signed())
        .bind(mount_point)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)
    }

    /// List disk space samples recorded at or after `since` in ascending order.
    ///
    /// # Errors
    ///
    /// Returns an error if the Postgres query fails.
    pub async fn list_disk_space_samples_since(
        &self,
        since: &str,
        limit: u32,
    ) -> Result<Vec<DiskSpaceSampleRow>> {
        let mut tx = self.begin().await?;
        let rows = sqlx::query(
            "SELECT sampled_at, available_bytes, total_bytes, mount_point
             FROM disk_space_sample
             WHERE tenant_id = $1 AND sampled_at COLLATE \"C\" >= $2
             ORDER BY sampled_at COLLATE \"C\" ASC
             LIMIT $3",
        )
        .bind(self.tenant())
        .bind(since)
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(rows
            .iter()
            .map(|row| DiskSpaceSampleRow {
                sampled_at: row.get("sampled_at"),
                available_bytes: row.get::<i64, _>("available_bytes").cast_unsigned(),
                total_bytes: row.get::<i64, _>("total_bytes").cast_unsigned(),
                mount_point: row.get("mount_point"),
            })
            .collect())
    }

    /// Delete disk space samples recorded at or before `cutoff`.
    ///
    /// # Errors
    ///
    /// Returns an error if the Postgres delete fails.
    pub async fn prune_disk_space_samples_before(&self, cutoff: &str) -> Result<u64> {
        let mut tx = self.begin_write().await?;
        let result = sqlx::query(
            "DELETE FROM disk_space_sample
             WHERE tenant_id = $1 AND sampled_at COLLATE \"C\" <= $2",
        )
        .bind(self.tenant())
        .bind(cutoff)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(result.rows_affected())
    }

    /// Record one completed storage cleanup audit entry.
    ///
    /// # Errors
    ///
    /// Returns an error if the Postgres insert fails.
    pub async fn record_storage_cleanup(&self, entry: &StorageCleanupLogEntry) -> Result<()> {
        let mut tx = self.begin_write().await?;
        sqlx::query(
            "INSERT INTO storage_cleanup_log (tenant_id, id, deleted_at, path, category, tier, bytes_freed, trigger)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
             ON CONFLICT (tenant_id, id) DO NOTHING",
        )
        .bind(self.tenant())
        .bind(&entry.id)
        .bind(&entry.deleted_at)
        .bind(&entry.path)
        .bind(&entry.category)
        .bind(i64::from(entry.tier))
        .bind(entry.bytes_freed.cast_signed())
        .bind(&entry.trigger)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)
    }

    /// List recent storage cleanup audit entries, newest first.
    ///
    /// # Errors
    ///
    /// Returns an error if the Postgres query fails.
    pub async fn list_recent_storage_cleanups(
        &self,
        limit: u32,
    ) -> Result<Vec<StorageCleanupLogEntry>> {
        let mut tx = self.begin().await?;
        let rows = sqlx::query(
            "SELECT id, deleted_at, path, category, tier, bytes_freed, trigger
             FROM storage_cleanup_log
             WHERE tenant_id = $1
             ORDER BY deleted_at COLLATE \"C\" DESC
             LIMIT $2",
        )
        .bind(self.tenant())
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(rows
            .iter()
            .map(|row| StorageCleanupLogEntry {
                id: row.get("id"),
                deleted_at: row.get("deleted_at"),
                path: row.get("path"),
                category: row.get("category"),
                tier: u8::try_from(row.get::<i64, _>("tier")).unwrap_or(5),
                bytes_freed: row.get::<i64, _>("bytes_freed").cast_unsigned(),
                trigger: row.get("trigger"),
            })
            .collect())
    }

    /// Delete storage cleanup audit entries recorded at or before `cutoff`.
    ///
    /// # Errors
    ///
    /// Returns an error if the Postgres delete fails.
    pub async fn prune_storage_cleanup_log_before(&self, cutoff: &str) -> Result<u64> {
        let mut tx = self.begin_write().await?;
        let result = sqlx::query(
            "DELETE FROM storage_cleanup_log
             WHERE tenant_id = $1 AND deleted_at COLLATE \"C\" <= $2",
        )
        .bind(self.tenant())
        .bind(cutoff)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(result.rows_affected())
    }
}
