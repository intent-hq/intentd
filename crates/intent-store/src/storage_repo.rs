//! Storage monitoring repository: periodic `disk_space_sample` time-series
//! rows and `storage_cleanup_log` audit entries behind `storage.*` (§5.61).

use intent_core::storage::StorageCleanupLogEntry;
use intent_core::{Error, Result};
use sqlx::Row;

use crate::Store;

/// One persisted `disk_space_sample` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskSpaceSampleRow {
    pub sampled_at: String,
    pub available_bytes: u64,
    pub total_bytes: u64,
    pub mount_point: Option<String>,
}

impl Store {
    /// Persist one host disk space sample (upserting on `sampled_at`).
    ///
    /// # Errors
    ///
    /// Returns an error if the database write fails.
    pub async fn record_disk_space_sample(
        &self,
        sampled_at: &str,
        available_bytes: u64,
        total_bytes: u64,
        mount_point: Option<&str>,
    ) -> Result<()> {
        dispatch!(
            self,
            backend => backend
                .record_disk_space_sample(sampled_at, available_bytes, total_bytes, mount_point)
                .await
        )
    }

    /// List disk space samples recorded at or after `since` in ascending order.
    ///
    /// # Errors
    ///
    /// Returns an error if the database query fails.
    pub async fn list_disk_space_samples_since(
        &self,
        since: &str,
        limit: u32,
    ) -> Result<Vec<DiskSpaceSampleRow>> {
        dispatch!(self, backend => backend.list_disk_space_samples_since(since, limit).await)
    }

    /// Delete disk space samples recorded at or before `cutoff`.
    ///
    /// # Errors
    ///
    /// Returns an error if the database delete fails.
    pub async fn prune_disk_space_samples_before(&self, cutoff: &str) -> Result<u64> {
        dispatch!(self, backend => backend.prune_disk_space_samples_before(cutoff).await)
    }

    /// Record one completed storage cleanup audit entry.
    ///
    /// # Errors
    ///
    /// Returns an error if the database write fails.
    pub async fn record_storage_cleanup(&self, entry: &StorageCleanupLogEntry) -> Result<()> {
        dispatch!(self, backend => backend.record_storage_cleanup(entry).await)
    }

    /// List recent storage cleanup audit entries, newest first.
    ///
    /// # Errors
    ///
    /// Returns an error if the database query fails.
    pub async fn list_recent_storage_cleanups(
        &self,
        limit: u32,
    ) -> Result<Vec<StorageCleanupLogEntry>> {
        dispatch!(self, backend => backend.list_recent_storage_cleanups(limit).await)
    }

    /// Delete storage cleanup audit entries recorded at or before `cutoff`.
    ///
    /// # Errors
    ///
    /// Returns an error if the database delete fails.
    pub async fn prune_storage_cleanup_log_before(&self, cutoff: &str) -> Result<u64> {
        dispatch!(self, backend => backend.prune_storage_cleanup_log_before(cutoff).await)
    }
}

impl crate::SqliteStore {
    /// Persist one host disk space sample (upserting on `sampled_at`).
    ///
    /// # Errors
    ///
    /// Returns an error if the `SQLite` insert fails.
    pub async fn record_disk_space_sample(
        &self,
        sampled_at: &str,
        available_bytes: u64,
        total_bytes: u64,
        mount_point: Option<&str>,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO disk_space_sample (sampled_at, available_bytes, total_bytes, mount_point)
             VALUES (?, ?, ?, ?)
             ON CONFLICT(sampled_at) DO UPDATE SET
                available_bytes = excluded.available_bytes,
                total_bytes = excluded.total_bytes,
                mount_point = excluded.mount_point",
        )
        .bind(sampled_at)
        .bind(available_bytes.cast_signed())
        .bind(total_bytes.cast_signed())
        .bind(mount_point)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("record disk space sample failed: {e}")))?;
        Ok(())
    }

    /// List disk space samples recorded at or after `since` in ascending order.
    ///
    /// # Errors
    ///
    /// Returns an error if the `SQLite` query fails.
    pub async fn list_disk_space_samples_since(
        &self,
        since: &str,
        limit: u32,
    ) -> Result<Vec<DiskSpaceSampleRow>> {
        let rows = sqlx::query(
            "SELECT sampled_at, available_bytes, total_bytes, mount_point
             FROM disk_space_sample
             WHERE sampled_at >= ?
             ORDER BY sampled_at ASC
             LIMIT ?",
        )
        .bind(since)
        .bind(i64::from(limit))
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("list disk space samples failed: {e}")))?;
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
    /// Returns an error if the `SQLite` delete fails.
    pub async fn prune_disk_space_samples_before(&self, cutoff: &str) -> Result<u64> {
        let result = sqlx::query("DELETE FROM disk_space_sample WHERE sampled_at <= ?")
            .bind(cutoff)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("prune disk space samples failed: {e}")))?;
        Ok(result.rows_affected())
    }

    /// Record one completed storage cleanup audit entry.
    ///
    /// # Errors
    ///
    /// Returns an error if the `SQLite` insert fails.
    pub async fn record_storage_cleanup(&self, entry: &StorageCleanupLogEntry) -> Result<()> {
        sqlx::query(
            "INSERT INTO storage_cleanup_log (id, deleted_at, path, category, tier, bytes_freed, trigger)
             VALUES (?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(id) DO NOTHING",
        )
        .bind(&entry.id)
        .bind(&entry.deleted_at)
        .bind(&entry.path)
        .bind(&entry.category)
        .bind(i64::from(entry.tier))
        .bind(entry.bytes_freed.cast_signed())
        .bind(&entry.trigger)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("record storage cleanup failed: {e}")))?;
        Ok(())
    }

    /// List recent storage cleanup audit entries, newest first.
    ///
    /// # Errors
    ///
    /// Returns an error if the `SQLite` query fails.
    pub async fn list_recent_storage_cleanups(
        &self,
        limit: u32,
    ) -> Result<Vec<StorageCleanupLogEntry>> {
        let rows = sqlx::query(
            "SELECT id, deleted_at, path, category, tier, bytes_freed, trigger
             FROM storage_cleanup_log
             ORDER BY deleted_at DESC
             LIMIT ?",
        )
        .bind(i64::from(limit))
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("list storage cleanups failed: {e}")))?;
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
    /// Returns an error if the `SQLite` delete fails.
    pub async fn prune_storage_cleanup_log_before(&self, cutoff: &str) -> Result<u64> {
        let result = sqlx::query("DELETE FROM storage_cleanup_log WHERE deleted_at <= ?")
            .bind(cutoff)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("prune storage cleanup log failed: {e}")))?;
        Ok(result.rows_affected())
    }
}
