//! Tenant object-storage pointers (`note_assets`, `script_output_snapshot`)
//! and per-tenant object usage quota (`tenant_object_usage`) in Postgres
//! (A7 §4).
//!
//! Only cloud / orchestrator tenants use object storage; the desktop daemon
//! keeps local files through the local `storage_ports` implementations and
//! never opens [`TenantObjectStore`].
//!
//! **Writes** take the tenant's fenced writer path ([`PgStore::begin_write`]):
//! a process that lost the tenant, or whose self-fence fired, cannot write
//! (`Error::NotOwner`). Quota mutations additionally seed and lock the
//! tenant's `tenant_object_usage` row (`SELECT bytes ... FOR UPDATE`) inside
//! the writer transaction so concurrent admissions serialize on the row lock
//! even if the outer tenant writer lock narrows.

use std::fmt;

use intent_core::{Error, Result, WorkspaceId};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgRow;
use sqlx::Row;

use super::{db, PgStore, WriteTx};
use crate::attachment_repo::AttachmentRecord;

/// One row in `note_assets`: S3 object pointer and metadata for a note asset,
/// workspace status image, or published remote-agent artifact (A7 §3.2, §4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteAssetRecord {
    pub workspace_id: WorkspaceId,
    pub asset_id: String,
    pub mime_type: String,
    pub original_name: Option<String>,
    pub size: i64,
    pub sha256: String,
    pub object_key: String,
    pub created_at: String,
}

/// One row in `script_output_snapshot`: S3 object pointer for the latest
/// compacted log snapshot of one script run (A7 §3.4, §4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScriptOutputSnapshotRecord {
    pub workspace_id: WorkspaceId,
    pub script_id: String,
    pub run_id: String,
    pub seq: i64,
    pub bytes: i64,
    pub object_key: String,
    pub updated_at: String,
}

/// Outcome of advancing a `script_output_snapshot` pointer in one fenced
/// transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapshotPointerMove {
    /// No snapshot existed for `(workspace_id, script_id, run_id)`; inserted
    /// the new row.
    Inserted,
    /// Replaced `previous` (whose `seq < new.seq`) with the new snapshot.
    /// Callers use `previous.object_key` to delete the superseded object and
    /// `previous.bytes` to adjust quota.
    Moved {
        previous: ScriptOutputSnapshotRecord,
    },
    /// A snapshot with `seq >= new.seq` is already committed; the pointer was
    /// left unchanged.
    Stale { current: ScriptOutputSnapshotRecord },
}

/// Outcome of a quota-checked reservation or adjustment against
/// `tenant_object_usage`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjectQuotaOutcome {
    /// Reservation or adjustment succeeded; `used_bytes` is the new committed
    /// total.
    Admitted { used_bytes: u64 },
    /// Adding `requested_bytes` to `used_bytes` would exceed `quota_bytes`;
    /// the counter row was left unchanged.
    Exceeded {
        used_bytes: u64,
        requested_bytes: u64,
        quota_bytes: u64,
    },
}

fn row_to_note_asset(row: &PgRow) -> NoteAssetRecord {
    NoteAssetRecord {
        workspace_id: WorkspaceId(row.get("workspace_id")),
        asset_id: row.get("asset_id"),
        mime_type: row.get("mime_type"),
        original_name: row.get("original_name"),
        size: row.get("size"),
        sha256: row.get("sha256"),
        object_key: row.get("object_key"),
        created_at: row.get("created_at"),
    }
}

fn row_to_snapshot(row: &PgRow) -> ScriptOutputSnapshotRecord {
    ScriptOutputSnapshotRecord {
        workspace_id: WorkspaceId(row.get("workspace_id")),
        script_id: row.get("script_id"),
        run_id: row.get("run_id"),
        seq: row.get("seq"),
        bytes: row.get("bytes"),
        object_key: row.get("object_key"),
        updated_at: row.get("updated_at"),
    }
}

fn non_negative_u64(value: i64, field: &str) -> Result<u64> {
    u64::try_from(value)
        .map_err(|_| Error::Internal(format!("negative {field} in database: {value}")))
}

fn checked_i64(value: u64, field: &str) -> Result<i64> {
    i64::try_from(value)
        .map_err(|_| Error::InvalidParams(format!("{field} exceeds i64::MAX: {value}")))
}

/// Seeds the tenant's `tenant_object_usage` row if absent, then locks it
/// `FOR UPDATE` for the rest of `tx` and returns the current byte count.
async fn lock_object_usage_row(tx: &mut WriteTx, tenant: &str) -> Result<u64> {
    if let Some(bytes) = sqlx::query_scalar::<_, i64>(
        "SELECT bytes FROM tenant_object_usage WHERE tenant_id = $1 FOR UPDATE",
    )
    .bind(tenant)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db)?
    {
        return non_negative_u64(bytes, "tenant_object_usage.bytes");
    }
    sqlx::query(
        "INSERT INTO tenant_object_usage (tenant_id, bytes) VALUES ($1, 0) \
         ON CONFLICT (tenant_id) DO NOTHING",
    )
    .bind(tenant)
    .execute(&mut **tx)
    .await
    .map_err(db)?;
    let bytes: i64 =
        sqlx::query_scalar("SELECT bytes FROM tenant_object_usage WHERE tenant_id = $1 FOR UPDATE")
            .bind(tenant)
            .fetch_one(&mut **tx)
            .await
            .map_err(db)?;
    non_negative_u64(bytes, "tenant_object_usage.bytes")
}

/// Decrement `tenant_object_usage.bytes` by `freed_bytes` (clamped at 0) inside
/// an existing fenced write transaction `tx`, so pointer deletion and quota
/// release commit or roll back atomically.
async fn release_object_usage_in_tx(
    tx: &mut WriteTx,
    tenant: &str,
    freed_bytes: u64,
) -> Result<()> {
    if freed_bytes == 0 {
        return Ok(());
    }
    let current = lock_object_usage_row(tx, tenant).await?;
    let next = current.saturating_sub(freed_bytes);
    let next_i64 = checked_i64(next, "tenant_object_usage.bytes")?;
    sqlx::query("UPDATE tenant_object_usage SET bytes = $2 WHERE tenant_id = $1")
        .bind(tenant)
        .bind(next_i64)
        .execute(&mut **tx)
        .await
        .map_err(db)?;
    Ok(())
}

impl PgStore {
    async fn insert_note_asset(&self, asset: &NoteAssetRecord) -> Result<bool> {
        if asset.size < 0 {
            return Err(Error::InvalidParams(format!(
                "note asset size must be non-negative, got {}",
                asset.size
            )));
        }
        let mut tx = self.begin_write().await?;
        let inserted = sqlx::query(
            "INSERT INTO note_assets \
             (tenant_id, workspace_id, asset_id, mime_type, original_name, size, sha256, \
              object_key, created_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
             ON CONFLICT (tenant_id, workspace_id, asset_id) DO NOTHING",
        )
        .bind(self.tenant())
        .bind(&asset.workspace_id.0)
        .bind(&asset.asset_id)
        .bind(&asset.mime_type)
        .bind(&asset.original_name)
        .bind(asset.size)
        .bind(&asset.sha256)
        .bind(&asset.object_key)
        .bind(&asset.created_at)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected()
            > 0;
        tx.commit().await.map_err(db)?;
        Ok(inserted)
    }

    async fn get_note_asset(
        &self,
        workspace_id: &WorkspaceId,
        asset_id: &str,
    ) -> Result<Option<NoteAssetRecord>> {
        let mut tx = self.begin().await?;
        let row = sqlx::query(
            "SELECT workspace_id, asset_id, mime_type, original_name, size, sha256, \
             object_key, created_at \
             FROM note_assets \
             WHERE tenant_id = $1 AND workspace_id = $2 AND asset_id = $3",
        )
        .bind(self.tenant())
        .bind(&workspace_id.0)
        .bind(asset_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(row.as_ref().map(row_to_note_asset))
    }

    async fn list_note_assets(&self, workspace_id: &WorkspaceId) -> Result<Vec<NoteAssetRecord>> {
        let mut tx = self.begin().await?;
        let rows = sqlx::query(
            "SELECT workspace_id, asset_id, mime_type, original_name, size, sha256, \
             object_key, created_at \
             FROM note_assets \
             WHERE tenant_id = $1 AND workspace_id = $2 \
             ORDER BY asset_id COLLATE \"C\"",
        )
        .bind(self.tenant())
        .bind(&workspace_id.0)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(rows.iter().map(row_to_note_asset).collect())
    }

    async fn delete_note_asset(
        &self,
        workspace_id: &WorkspaceId,
        asset_id: &str,
    ) -> Result<Option<NoteAssetRecord>> {
        let mut tx = self.begin_write().await?;
        let row = sqlx::query(
            "DELETE FROM note_assets \
             WHERE tenant_id = $1 AND workspace_id = $2 AND asset_id = $3 \
             RETURNING workspace_id, asset_id, mime_type, original_name, size, sha256, \
             object_key, created_at",
        )
        .bind(self.tenant())
        .bind(&workspace_id.0)
        .bind(asset_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(row.as_ref().map(row_to_note_asset))
    }

    async fn delete_workspace_note_assets(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<NoteAssetRecord>> {
        let mut tx = self.begin_write().await?;
        let rows = sqlx::query(
            "DELETE FROM note_assets \
             WHERE tenant_id = $1 AND workspace_id = $2 \
             RETURNING workspace_id, asset_id, mime_type, original_name, size, sha256, \
             object_key, created_at",
        )
        .bind(self.tenant())
        .bind(&workspace_id.0)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        let mut deleted: Vec<NoteAssetRecord> = rows.iter().map(row_to_note_asset).collect();
        deleted.sort_by(|a, b| a.asset_id.cmp(&b.asset_id));
        Ok(deleted)
    }

    async fn move_script_output_snapshot(
        &self,
        snapshot: &ScriptOutputSnapshotRecord,
    ) -> Result<SnapshotPointerMove> {
        if snapshot.seq < 0 {
            return Err(Error::InvalidParams(format!(
                "script output snapshot seq must be non-negative, got {}",
                snapshot.seq
            )));
        }
        if snapshot.bytes < 0 {
            return Err(Error::InvalidParams(format!(
                "script output snapshot bytes must be non-negative, got {}",
                snapshot.bytes
            )));
        }
        let mut tx = self.begin_write().await?;
        let existing = sqlx::query(
            "SELECT workspace_id, script_id, run_id, seq, bytes, object_key, updated_at \
             FROM script_output_snapshot \
             WHERE tenant_id = $1 AND workspace_id = $2 AND script_id = $3 AND run_id = $4 \
             FOR UPDATE",
        )
        .bind(self.tenant())
        .bind(&snapshot.workspace_id.0)
        .bind(&snapshot.script_id)
        .bind(&snapshot.run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?
        .as_ref()
        .map(row_to_snapshot);

        let outcome = match existing {
            None => {
                sqlx::query(
                    "INSERT INTO script_output_snapshot \
                     (tenant_id, workspace_id, script_id, run_id, seq, bytes, object_key, \
                      updated_at) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                )
                .bind(self.tenant())
                .bind(&snapshot.workspace_id.0)
                .bind(&snapshot.script_id)
                .bind(&snapshot.run_id)
                .bind(snapshot.seq)
                .bind(snapshot.bytes)
                .bind(&snapshot.object_key)
                .bind(&snapshot.updated_at)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
                SnapshotPointerMove::Inserted
            }
            Some(current) if current.seq >= snapshot.seq => SnapshotPointerMove::Stale { current },
            Some(previous) => {
                sqlx::query(
                    "UPDATE script_output_snapshot \
                     SET seq = $5, bytes = $6, object_key = $7, updated_at = $8 \
                     WHERE tenant_id = $1 AND workspace_id = $2 AND script_id = $3 AND run_id = $4",
                )
                .bind(self.tenant())
                .bind(&snapshot.workspace_id.0)
                .bind(&snapshot.script_id)
                .bind(&snapshot.run_id)
                .bind(snapshot.seq)
                .bind(snapshot.bytes)
                .bind(&snapshot.object_key)
                .bind(&snapshot.updated_at)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
                SnapshotPointerMove::Moved { previous }
            }
        };
        tx.commit().await.map_err(db)?;
        Ok(outcome)
    }

    async fn get_script_output_snapshot(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        run_id: &str,
    ) -> Result<Option<ScriptOutputSnapshotRecord>> {
        let mut tx = self.begin().await?;
        let row = sqlx::query(
            "SELECT workspace_id, script_id, run_id, seq, bytes, object_key, updated_at \
             FROM script_output_snapshot \
             WHERE tenant_id = $1 AND workspace_id = $2 AND script_id = $3 AND run_id = $4",
        )
        .bind(self.tenant())
        .bind(&workspace_id.0)
        .bind(script_id)
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(row.as_ref().map(row_to_snapshot))
    }

    async fn list_script_output_snapshots(
        &self,
        workspace_id: &WorkspaceId,
        script_id: Option<&str>,
    ) -> Result<Vec<ScriptOutputSnapshotRecord>> {
        let mut tx = self.begin().await?;
        let rows = sqlx::query(
            "SELECT workspace_id, script_id, run_id, seq, bytes, object_key, updated_at \
             FROM script_output_snapshot \
             WHERE tenant_id = $1 AND workspace_id = $2 \
             AND ($3::text IS NULL OR script_id = $3) \
             ORDER BY script_id COLLATE \"C\", run_id COLLATE \"C\"",
        )
        .bind(self.tenant())
        .bind(&workspace_id.0)
        .bind(script_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(rows.iter().map(row_to_snapshot).collect())
    }

    async fn list_expired_script_output_snapshots(
        &self,
        cutoff_iso: &str,
    ) -> Result<Vec<ScriptOutputSnapshotRecord>> {
        let mut tx = self.begin().await?;
        let rows = sqlx::query(
            "SELECT workspace_id, script_id, run_id, seq, bytes, object_key, updated_at \
             FROM script_output_snapshot \
             WHERE tenant_id = $1 AND updated_at COLLATE \"C\" < $2 \
             ORDER BY workspace_id COLLATE \"C\", script_id COLLATE \"C\", run_id COLLATE \"C\"",
        )
        .bind(self.tenant())
        .bind(cutoff_iso)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(rows.iter().map(row_to_snapshot).collect())
    }

    async fn delete_script_output_snapshot(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        run_id: &str,
    ) -> Result<Option<ScriptOutputSnapshotRecord>> {
        let mut tx = self.begin_write().await?;
        let row = sqlx::query(
            "DELETE FROM script_output_snapshot \
             WHERE tenant_id = $1 AND workspace_id = $2 AND script_id = $3 AND run_id = $4 \
             RETURNING workspace_id, script_id, run_id, seq, bytes, object_key, updated_at",
        )
        .bind(self.tenant())
        .bind(&workspace_id.0)
        .bind(script_id)
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(row.as_ref().map(row_to_snapshot))
    }

    async fn delete_workspace_script_output_snapshots(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<ScriptOutputSnapshotRecord>> {
        let mut tx = self.begin_write().await?;
        let rows = sqlx::query(
            "DELETE FROM script_output_snapshot \
             WHERE tenant_id = $1 AND workspace_id = $2 \
             RETURNING workspace_id, script_id, run_id, seq, bytes, object_key, updated_at",
        )
        .bind(self.tenant())
        .bind(&workspace_id.0)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        let mut deleted: Vec<ScriptOutputSnapshotRecord> =
            rows.iter().map(row_to_snapshot).collect();
        deleted.sort_by(|a, b| {
            a.script_id
                .cmp(&b.script_id)
                .then_with(|| a.run_id.cmp(&b.run_id))
        });
        Ok(deleted)
    }

    async fn delete_script_output_snapshot_and_release_usage(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        run_id: &str,
    ) -> Result<Option<ScriptOutputSnapshotRecord>> {
        let mut tx = self.begin_write().await?;
        let row = sqlx::query(
            "DELETE FROM script_output_snapshot \
             WHERE tenant_id = $1 AND workspace_id = $2 AND script_id = $3 AND run_id = $4 \
             RETURNING workspace_id, script_id, run_id, seq, bytes, object_key, updated_at",
        )
        .bind(self.tenant())
        .bind(&workspace_id.0)
        .bind(script_id)
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        let deleted = row.as_ref().map(row_to_snapshot);
        if let Some(ref rec) = deleted {
            let freed = u64::try_from(rec.bytes).unwrap_or(0);
            release_object_usage_in_tx(&mut tx, self.tenant(), freed).await?;
        }
        tx.commit().await.map_err(db)?;
        Ok(deleted)
    }

    async fn delete_script_output_snapshots_for_script_and_release_usage(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
    ) -> Result<Vec<ScriptOutputSnapshotRecord>> {
        let mut tx = self.begin_write().await?;
        let rows = sqlx::query(
            "DELETE FROM script_output_snapshot \
             WHERE tenant_id = $1 AND workspace_id = $2 AND script_id = $3 \
             RETURNING workspace_id, script_id, run_id, seq, bytes, object_key, updated_at",
        )
        .bind(self.tenant())
        .bind(&workspace_id.0)
        .bind(script_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        let mut deleted: Vec<ScriptOutputSnapshotRecord> =
            rows.iter().map(row_to_snapshot).collect();
        let freed: u64 = deleted
            .iter()
            .map(|r| u64::try_from(r.bytes).unwrap_or(0))
            .sum();
        release_object_usage_in_tx(&mut tx, self.tenant(), freed).await?;
        tx.commit().await.map_err(db)?;
        deleted.sort_by(|a, b| a.run_id.cmp(&b.run_id));
        Ok(deleted)
    }

    async fn delete_workspace_script_output_snapshots_and_release_usage(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<ScriptOutputSnapshotRecord>> {
        let mut tx = self.begin_write().await?;
        let rows = sqlx::query(
            "DELETE FROM script_output_snapshot \
             WHERE tenant_id = $1 AND workspace_id = $2 \
             RETURNING workspace_id, script_id, run_id, seq, bytes, object_key, updated_at",
        )
        .bind(self.tenant())
        .bind(&workspace_id.0)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        let mut deleted: Vec<ScriptOutputSnapshotRecord> =
            rows.iter().map(row_to_snapshot).collect();
        let freed: u64 = deleted
            .iter()
            .map(|r| u64::try_from(r.bytes).unwrap_or(0))
            .sum();
        release_object_usage_in_tx(&mut tx, self.tenant(), freed).await?;
        tx.commit().await.map_err(db)?;
        deleted.sort_by(|a, b| {
            a.script_id
                .cmp(&b.script_id)
                .then_with(|| a.run_id.cmp(&b.run_id))
        });
        Ok(deleted)
    }

    async fn get_object_usage(&self) -> Result<u64> {
        let mut tx = self.begin().await?;
        let bytes: Option<i64> =
            sqlx::query_scalar("SELECT bytes FROM tenant_object_usage WHERE tenant_id = $1")
                .bind(self.tenant())
                .fetch_optional(&mut *tx)
                .await
                .map_err(db)?;
        tx.commit().await.map_err(db)?;
        match bytes {
            Some(b) => non_negative_u64(b, "tenant_object_usage.bytes"),
            None => Ok(0),
        }
    }

    async fn try_reserve_object_usage(
        &self,
        delta_bytes: u64,
        quota_bytes: u64,
    ) -> Result<ObjectQuotaOutcome> {
        let mut tx = self.begin_write().await?;
        let current = lock_object_usage_row(&mut tx, self.tenant()).await?;
        let outcome = match current.checked_add(delta_bytes) {
            Some(next) if next <= quota_bytes => {
                let next_i64 = checked_i64(next, "tenant_object_usage.bytes")?;
                sqlx::query("UPDATE tenant_object_usage SET bytes = $2 WHERE tenant_id = $1")
                    .bind(self.tenant())
                    .bind(next_i64)
                    .execute(&mut *tx)
                    .await
                    .map_err(db)?;
                ObjectQuotaOutcome::Admitted { used_bytes: next }
            }
            _ => ObjectQuotaOutcome::Exceeded {
                used_bytes: current,
                requested_bytes: delta_bytes,
                quota_bytes,
            },
        };
        tx.commit().await.map_err(db)?;
        Ok(outcome)
    }

    async fn release_object_usage(&self, delta_bytes: u64) -> Result<u64> {
        let mut tx = self.begin_write().await?;
        let current = lock_object_usage_row(&mut tx, self.tenant()).await?;
        let next = current.saturating_sub(delta_bytes);
        let next_i64 = checked_i64(next, "tenant_object_usage.bytes")?;
        sqlx::query("UPDATE tenant_object_usage SET bytes = $2 WHERE tenant_id = $1")
            .bind(self.tenant())
            .bind(next_i64)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(next)
    }

    async fn adjust_object_usage(
        &self,
        delta_bytes: i64,
        quota_bytes: Option<u64>,
    ) -> Result<ObjectQuotaOutcome> {
        let mut tx = self.begin_write().await?;
        let current = lock_object_usage_row(&mut tx, self.tenant()).await?;
        let outcome = if delta_bytes >= 0 {
            let add = delta_bytes.cast_unsigned();
            match current.checked_add(add) {
                Some(next) if quota_bytes.is_none_or(|limit| next <= limit) => {
                    let next_i64 = checked_i64(next, "tenant_object_usage.bytes")?;
                    sqlx::query("UPDATE tenant_object_usage SET bytes = $2 WHERE tenant_id = $1")
                        .bind(self.tenant())
                        .bind(next_i64)
                        .execute(&mut *tx)
                        .await
                        .map_err(db)?;
                    ObjectQuotaOutcome::Admitted { used_bytes: next }
                }
                _ => ObjectQuotaOutcome::Exceeded {
                    used_bytes: current,
                    requested_bytes: add,
                    quota_bytes: quota_bytes.unwrap_or(u64::MAX),
                },
            }
        } else {
            let next = current.saturating_sub(delta_bytes.unsigned_abs());
            let next_i64 = checked_i64(next, "tenant_object_usage.bytes")?;
            sqlx::query("UPDATE tenant_object_usage SET bytes = $2 WHERE tenant_id = $1")
                .bind(self.tenant())
                .bind(next_i64)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
            ObjectQuotaOutcome::Admitted { used_bytes: next }
        };
        tx.commit().await.map_err(db)?;
        Ok(outcome)
    }

    async fn set_object_usage(&self, bytes: u64) -> Result<()> {
        let bytes_i64 = checked_i64(bytes, "tenant_object_usage.bytes")?;
        let mut tx = self.begin_write().await?;
        sqlx::query(
            "INSERT INTO tenant_object_usage (tenant_id, bytes) VALUES ($1, $2) \
             ON CONFLICT (tenant_id) DO UPDATE SET bytes = excluded.bytes",
        )
        .bind(self.tenant())
        .bind(bytes_i64)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)
    }

    async fn has_live_object_key(&self, object_key: &str) -> Result<bool> {
        let mut tx = self.begin_read_snapshot().await?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM attachments WHERE tenant_id = $1 AND object_key = $2) \
             OR EXISTS(SELECT 1 FROM note_assets WHERE tenant_id = $1 AND object_key = $2) \
             OR EXISTS(SELECT 1 FROM script_output_snapshot WHERE tenant_id = $1 AND object_key = $2)",
        )
        .bind(self.tenant())
        .bind(object_key)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        if exists {
            tx.commit().await.map_err(db)?;
            return Ok(true);
        }

        // App bundle objects live at `tenants/<key_segment>/apps/<app_id>/<bundle_hash_hex>/<file_sha256>`
        // and are referenced by `intent_app.record_json` (`bundleHash` + `bundleFiles`).
        let tenant_seg = object_key_tenant_segment(self.tenant());
        if let Some((app_id, hash_hex, file_sha256)) =
            parse_app_bundle_object_key(&tenant_seg, object_key)
        {
            let record_json: Option<String> = sqlx::query_scalar(
                "SELECT record_json FROM intent_app WHERE tenant_id = $1 AND app_id = $2",
            )
            .bind(self.tenant())
            .bind(app_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db)?;
            tx.commit().await.map_err(db)?;
            return Ok(record_json.as_deref().is_some_and(|json| {
                app_record_references_bundle_file(json, hash_hex, file_sha256)
            }));
        }

        tx.commit().await.map_err(db)?;
        Ok(false)
    }

    async fn count_unmigrated_attachments(&self) -> Result<u64> {
        let mut tx = self.begin_read_snapshot().await?;
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM attachments WHERE tenant_id = $1 AND object_key IS NULL",
        )
        .bind(self.tenant())
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(u64::try_from(count).unwrap_or(0))
    }

    async fn list_unmigrated_attachments(&self) -> Result<Vec<AttachmentRecord>> {
        let mut tx = self.begin().await?;
        let rows = sqlx::query(
            "SELECT id, workspace_id, file_name, mime_type, size, uploaded_at, stored_path, \
             object_key, sha256 \
             FROM attachments \
             WHERE tenant_id = $1 AND object_key IS NULL \
             ORDER BY workspace_id COLLATE \"C\", id COLLATE \"C\"",
        )
        .bind(self.tenant())
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(rows
            .iter()
            .map(|row| AttachmentRecord {
                id: row.get("id"),
                workspace_id: WorkspaceId(row.get("workspace_id")),
                file_name: row.get("file_name"),
                mime_type: row.get("mime_type"),
                size: row.get("size"),
                uploaded_at: row.get("uploaded_at"),
                stored_path: row.get("stored_path"),
                object_key: row.get("object_key"),
                sha256: row.get("sha256"),
            })
            .collect())
    }

    async fn set_attachment_object_pointer(
        &self,
        attachment_id: &str,
        object_key: &str,
        sha256: &str,
        size: i64,
    ) -> Result<bool> {
        if size < 0 {
            return Err(Error::InvalidParams(format!(
                "attachment size must be non-negative, got {size}"
            )));
        }
        let mut tx = self.begin_write().await?;
        let updated = sqlx::query(
            "UPDATE attachments \
             SET object_key = $3, sha256 = $4, size = $5 \
             WHERE tenant_id = $1 AND id = $2 AND object_key IS NULL",
        )
        .bind(self.tenant())
        .bind(attachment_id)
        .bind(object_key)
        .bind(sha256)
        .bind(size)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected()
            > 0;
        tx.commit().await.map_err(db)?;
        Ok(updated)
    }

    async fn attach_workspace_repo_and_clear_paths(
        &self,
        workspace_id: &WorkspaceId,
        repo_id: &str,
    ) -> Result<bool> {
        let mut tx = self.begin_write().await?;
        let updated = sqlx::query(
            "UPDATE workspace \
             SET repo_id = $3, repository_path = NULL, worktree_path = NULL \
             WHERE tenant_id = $1 AND id = $2 AND repo_id IS NULL",
        )
        .bind(self.tenant())
        .bind(&workspace_id.0)
        .bind(repo_id)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected()
            > 0;
        tx.commit().await.map_err(db)?;
        Ok(updated)
    }

    async fn clear_retired_workspace_paths(&self, workspace_id: &WorkspaceId) -> Result<bool> {
        let retired = crate::enum_to_db(&intent_core::WorkspaceStatus::Retired)?;
        let mut tx = self.begin_write().await?;
        let updated = sqlx::query(
            "UPDATE workspace \
             SET repository_path = NULL, worktree_path = NULL \
             WHERE tenant_id = $1 AND id = $2 AND status = $3 AND repo_id IS NULL",
        )
        .bind(self.tenant())
        .bind(&workspace_id.0)
        .bind(retired)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected()
            > 0;
        tx.commit().await.map_err(db)?;
        Ok(updated)
    }

    async fn reconcile_object_usage(&self, app_bundle_bytes: u64) -> Result<u64> {
        let mut tx = self.begin_write().await?;
        let attachments_bytes: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(size), 0)::bigint \
             FROM attachments \
             WHERE tenant_id = $1 AND object_key IS NOT NULL",
        )
        .bind(self.tenant())
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        let note_assets_bytes: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(size), 0)::bigint \
             FROM note_assets \
             WHERE tenant_id = $1",
        )
        .bind(self.tenant())
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        let script_output_bytes: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(bytes), 0)::bigint \
             FROM script_output_snapshot \
             WHERE tenant_id = $1",
        )
        .bind(self.tenant())
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;

        let total = non_negative_u64(attachments_bytes, "attachments.size")?
            .saturating_add(non_negative_u64(note_assets_bytes, "note_assets.size")?)
            .saturating_add(non_negative_u64(
                script_output_bytes,
                "script_output_snapshot.bytes",
            )?)
            .saturating_add(app_bundle_bytes);
        let total_i64 = checked_i64(total, "tenant_object_usage.bytes")?;
        sqlx::query(
            "INSERT INTO tenant_object_usage (tenant_id, bytes) VALUES ($1, $2) \
             ON CONFLICT (tenant_id) DO UPDATE SET bytes = excluded.bytes",
        )
        .bind(self.tenant())
        .bind(total_i64)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(total)
    }
}

/// Canonical object-store tenant key segment for a Postgres `tenant_id`,
/// matching `intent_object_store::TenantId::from_postgres_tenant` byte-for-byte
/// without pulling `intent-object-store` into `intent-store`.
pub(crate) fn object_key_tenant_segment(raw: &str) -> String {
    use sha2::Digest as _;
    use std::fmt::Write as _;

    let is_plain = (1..=128).contains(&raw.len())
        && raw != "."
        && raw != ".."
        && !raw.starts_with('.')
        && !raw.contains("..")
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if is_plain {
        return raw.to_owned();
    }
    let digest = sha2::Sha256::digest(raw.as_bytes());
    let mut out = String::with_capacity(3 + 64);
    out.push_str("=h=");
    for b in digest {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Parse `tenants/<tenant_segment>/apps/<app_id>/<bundle_hash_hex>/<file_sha256>`.
fn parse_app_bundle_object_key<'a>(
    tenant_segment: &str,
    object_key: &'a str,
) -> Option<(&'a str, &'a str, &'a str)> {
    let rest = object_key.strip_prefix("tenants/")?;
    let rest = rest.strip_prefix(tenant_segment)?;
    let rest = rest.strip_prefix("/apps/")?;
    let mut parts = rest.split('/');
    let app_id = parts.next()?;
    let hash_hex = parts.next()?;
    let file_sha256 = parts.next()?;
    if parts.next().is_some() || app_id.is_empty() || hash_hex.is_empty() || file_sha256.is_empty()
    {
        return None;
    }
    Some((app_id, hash_hex, file_sha256))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AppBundlePointerJson {
    #[serde(default)]
    bundle_hash: String,
    #[serde(default)]
    bundle_files: std::collections::BTreeMap<String, String>,
}

fn app_record_references_bundle_file(
    record_json: &str,
    expected_hash_hex: &str,
    expected_file_sha256: &str,
) -> bool {
    let parsed = match serde_json::from_str::<AppBundlePointerJson>(record_json) {
        Ok(parsed) => parsed,
        Err(err) => {
            // Fail safe: if an existing `intent_app` row cannot be parsed,
            // treat the object as referenced so the orphan sweep never deletes
            // a live app bundle.
            tracing::warn!(
                error = %err,
                "unreadable intent_app record_json during live-object check; treating object as live"
            );
            return true;
        }
    };
    let hash_hex = parsed
        .bundle_hash
        .strip_prefix("sha256:")
        .unwrap_or(&parsed.bundle_hash);
    hash_hex == expected_hash_hex
        && parsed
            .bundle_files
            .values()
            .any(|sha| sha == expected_file_sha256)
}

/// One tenant's Postgres object-storage pointer tables (`note_assets`,
/// `script_output_snapshot`) and object usage quota counter
/// (`tenant_object_usage`). Cheap to clone.
#[derive(Clone)]
pub struct TenantObjectStore {
    store: PgStore,
}

impl fmt::Debug for TenantObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantObjectStore")
            .field("tenant", &self.store.tenant())
            .finish_non_exhaustive()
    }
}

impl TenantObjectStore {
    /// The object-pointer and quota store of `store`'s tenant.
    ///
    /// # Errors
    /// `Error::Internal` when `store` is not a Postgres store.
    pub fn new(store: &crate::Store) -> Result<Self> {
        let crate::Backend::Postgres(pg) = &store.backend else {
            return Err(Error::Internal(
                "tenant object pointers and quota need a Postgres store; the SQLite daemon uses local disk storage"
                    .into(),
            ));
        };
        Ok(Self {
            store: (**pg).clone(),
        })
    }

    /// The tenant these pointers and quota belong to.
    #[must_use]
    pub fn tenant(&self) -> &str {
        self.store.tenant()
    }

    /// Insert a `note_assets` row on the fenced write path. Returns `Ok(true)`
    /// when inserted, or `Ok(false)` when `(workspace_id, asset_id)` already
    /// exists (so callers can retry with a collision suffix).
    ///
    /// # Errors
    /// `Error::InvalidParams` when `asset.size < 0`; `Error::NotOwner` when
    /// this process lost the tenant; `Error::StoreBusy` past the writer wait
    /// budget; `Error::Internal` on database error.
    pub async fn insert_note_asset(&self, asset: &NoteAssetRecord) -> Result<bool> {
        self.store.insert_note_asset(asset).await
    }

    /// Load one `note_assets` row by `(workspace_id, asset_id)`.
    ///
    /// # Errors
    /// `Error::Internal` on database error.
    pub async fn get_note_asset(
        &self,
        workspace_id: &WorkspaceId,
        asset_id: &str,
    ) -> Result<Option<NoteAssetRecord>> {
        self.store.get_note_asset(workspace_id, asset_id).await
    }

    /// List all `note_assets` rows in `workspace_id`, ordered bytewise by
    /// `asset_id`.
    ///
    /// # Errors
    /// `Error::Internal` on database error.
    pub async fn list_note_assets(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<NoteAssetRecord>> {
        self.store.list_note_assets(workspace_id).await
    }

    /// Delete one `note_assets` row on the fenced write path, returning the
    /// removed row (if it existed) so the caller can delete its object and
    /// release quota.
    ///
    /// # Errors
    /// `Error::NotOwner` when this process lost the tenant; `Error::StoreBusy`
    /// past the writer wait budget; `Error::Internal` on database error.
    pub async fn delete_note_asset(
        &self,
        workspace_id: &WorkspaceId,
        asset_id: &str,
    ) -> Result<Option<NoteAssetRecord>> {
        self.store.delete_note_asset(workspace_id, asset_id).await
    }

    /// Delete all `note_assets` rows for `workspace_id` on the fenced write
    /// path, returning the removed rows ordered by `asset_id`.
    ///
    /// # Errors
    /// `Error::NotOwner` when this process lost the tenant; `Error::StoreBusy`
    /// past the writer wait budget; `Error::Internal` on database error.
    pub async fn delete_workspace_note_assets(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<NoteAssetRecord>> {
        self.store.delete_workspace_note_assets(workspace_id).await
    }

    /// Atomically insert or advance the `script_output_snapshot` pointer for
    /// `(workspace_id, script_id, run_id)` on the fenced write path.
    ///
    /// Rejects non-monotonic sequence numbers (`snapshot.seq <= current.seq`)
    /// with [`SnapshotPointerMove::Stale`].
    ///
    /// # Errors
    /// `Error::InvalidParams` when `seq < 0` or `bytes < 0`; `Error::NotOwner`
    /// when this process lost the tenant; `Error::StoreBusy` past the writer
    /// wait budget; `Error::Internal` on database error.
    pub async fn move_script_output_snapshot(
        &self,
        snapshot: &ScriptOutputSnapshotRecord,
    ) -> Result<SnapshotPointerMove> {
        self.store.move_script_output_snapshot(snapshot).await
    }

    /// Load the latest `script_output_snapshot` pointer for
    /// `(workspace_id, script_id, run_id)`.
    ///
    /// # Errors
    /// `Error::Internal` on database error.
    pub async fn get_script_output_snapshot(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        run_id: &str,
    ) -> Result<Option<ScriptOutputSnapshotRecord>> {
        self.store
            .get_script_output_snapshot(workspace_id, script_id, run_id)
            .await
    }

    /// List `script_output_snapshot` pointers for `workspace_id`, optionally
    /// filtered to one `script_id`.
    ///
    /// # Errors
    /// `Error::Internal` on database error.
    pub async fn list_script_output_snapshots(
        &self,
        workspace_id: &WorkspaceId,
        script_id: Option<&str>,
    ) -> Result<Vec<ScriptOutputSnapshotRecord>> {
        self.store
            .list_script_output_snapshots(workspace_id, script_id)
            .await
    }

    /// List all `script_output_snapshot` pointers for this tenant whose
    /// `updated_at` RFC3339 UTC timestamp is strictly older than `cutoff_iso`.
    ///
    /// # Errors
    /// `Error::Internal` on database error.
    pub async fn list_expired_script_output_snapshots(
        &self,
        cutoff_iso: &str,
    ) -> Result<Vec<ScriptOutputSnapshotRecord>> {
        self.store
            .list_expired_script_output_snapshots(cutoff_iso)
            .await
    }

    /// Delete one `script_output_snapshot` row on the fenced write path,
    /// returning the removed row if it existed.
    ///
    /// # Errors
    /// `Error::NotOwner` when this process lost the tenant; `Error::StoreBusy`
    /// past the writer wait budget; `Error::Internal` on database error.
    pub async fn delete_script_output_snapshot(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        run_id: &str,
    ) -> Result<Option<ScriptOutputSnapshotRecord>> {
        self.store
            .delete_script_output_snapshot(workspace_id, script_id, run_id)
            .await
    }

    /// Delete all `script_output_snapshot` rows for `workspace_id` on the
    /// fenced write path, returning the removed rows.
    ///
    /// # Errors
    /// `Error::NotOwner` when this process lost the tenant; `Error::StoreBusy`
    /// past the writer wait budget; `Error::Internal` on database error.
    pub async fn delete_workspace_script_output_snapshots(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<ScriptOutputSnapshotRecord>> {
        self.store
            .delete_workspace_script_output_snapshots(workspace_id)
            .await
    }

    /// Atomically delete one `script_output_snapshot` row and decrement
    /// `tenant_object_usage` by its `bytes` in a single fenced transaction.
    ///
    /// # Errors
    /// `Error::NotOwner` when this process lost the tenant; `Error::StoreBusy`
    /// past the writer wait budget; `Error::Internal` on database error.
    pub async fn delete_script_output_snapshot_and_release_usage(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        run_id: &str,
    ) -> Result<Option<ScriptOutputSnapshotRecord>> {
        self.store
            .delete_script_output_snapshot_and_release_usage(workspace_id, script_id, run_id)
            .await
    }

    /// Atomically delete all `script_output_snapshot` rows for `(workspace_id,
    /// script_id)` and decrement `tenant_object_usage` by their summed `bytes`
    /// in a single fenced transaction.
    ///
    /// # Errors
    /// `Error::NotOwner` when this process lost the tenant; `Error::StoreBusy`
    /// past the writer wait budget; `Error::Internal` on database error.
    pub async fn delete_script_output_snapshots_for_script_and_release_usage(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
    ) -> Result<Vec<ScriptOutputSnapshotRecord>> {
        self.store
            .delete_script_output_snapshots_for_script_and_release_usage(workspace_id, script_id)
            .await
    }

    /// Atomically delete all `script_output_snapshot` rows for `workspace_id`
    /// and decrement `tenant_object_usage` by their summed `bytes` in a single
    /// fenced transaction.
    ///
    /// # Errors
    /// `Error::NotOwner` when this process lost the tenant; `Error::StoreBusy`
    /// past the writer wait budget; `Error::Internal` on database error.
    pub async fn delete_workspace_script_output_snapshots_and_release_usage(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<ScriptOutputSnapshotRecord>> {
        self.store
            .delete_workspace_script_output_snapshots_and_release_usage(workspace_id)
            .await
    }

    /// Read the tenant's committed object usage in bytes (`0` when no row
    /// exists yet).
    ///
    /// # Errors
    /// `Error::Internal` on database error.
    pub async fn get_object_usage(&self) -> Result<u64> {
        self.store.get_object_usage().await
    }

    /// Lock the tenant's `tenant_object_usage` row `FOR UPDATE` on the fenced
    /// write path and reserve `delta_bytes` if `used + delta_bytes <= quota_bytes`.
    ///
    /// # Errors
    /// `Error::InvalidParams` when the resulting total exceeds `i64::MAX`;
    /// `Error::NotOwner` when this process lost the tenant; `Error::StoreBusy`
    /// past the writer wait budget; `Error::Internal` on database error.
    pub async fn try_reserve_object_usage(
        &self,
        delta_bytes: u64,
        quota_bytes: u64,
    ) -> Result<ObjectQuotaOutcome> {
        self.store
            .try_reserve_object_usage(delta_bytes, quota_bytes)
            .await
    }

    /// Lock the tenant's `tenant_object_usage` row `FOR UPDATE` on the fenced
    /// write path and subtract `delta_bytes` (clamping at `0`). Returns the
    /// new committed byte count.
    ///
    /// # Errors
    /// `Error::NotOwner` when this process lost the tenant; `Error::StoreBusy`
    /// past the writer wait budget; `Error::Internal` on database error.
    pub async fn release_object_usage(&self, delta_bytes: u64) -> Result<u64> {
        self.store.release_object_usage(delta_bytes).await
    }

    /// Lock the tenant's `tenant_object_usage` row `FOR UPDATE` on the fenced
    /// write path and apply a signed `delta_bytes` adjustment (checking
    /// `quota_bytes` when `delta_bytes > 0`, clamping at `0` when negative).
    ///
    /// # Errors
    /// `Error::InvalidParams` when the resulting total exceeds `i64::MAX`;
    /// `Error::NotOwner` when this process lost the tenant; `Error::StoreBusy`
    /// past the writer wait budget; `Error::Internal` on database error.
    pub async fn adjust_object_usage(
        &self,
        delta_bytes: i64,
        quota_bytes: Option<u64>,
    ) -> Result<ObjectQuotaOutcome> {
        self.store
            .adjust_object_usage(delta_bytes, quota_bytes)
            .await
    }

    /// Overwrite the tenant's `tenant_object_usage` counter on the fenced
    /// write path (used by quota reconciliation).
    ///
    /// # Errors
    /// `Error::InvalidParams` when `bytes > i64::MAX`; `Error::NotOwner` when
    /// this process lost the tenant; `Error::StoreBusy` past the writer wait
    /// budget; `Error::Internal` on database error.
    pub async fn set_object_usage(&self, bytes: u64) -> Result<()> {
        self.store.set_object_usage(bytes).await
    }

    /// Whether `object_key` is currently referenced by any `attachments`,
    /// `note_assets`, or `script_output_snapshot` row of this tenant.
    ///
    /// # Errors
    /// `Error::Internal` on database error.
    pub async fn has_live_object_key(&self, object_key: &str) -> Result<bool> {
        self.store.has_live_object_key(object_key).await
    }

    /// Count attachment rows for this tenant that still lack an `object_key`
    /// (legacy on-disk attachments awaiting migration).
    ///
    /// # Errors
    /// Propagates database errors.
    pub async fn count_unmigrated_attachments(&self) -> Result<u64> {
        self.store.count_unmigrated_attachments().await
    }

    /// List all legacy attachment rows (`object_key IS NULL`) for this tenant,
    /// ordered deterministically by `(workspace_id, id)`.
    ///
    /// # Errors
    /// Propagates database errors.
    pub async fn list_unmigrated_attachments(&self) -> Result<Vec<AttachmentRecord>> {
        self.store.list_unmigrated_attachments().await
    }

    /// Commit an uploaded attachment object pointer (`object_key`, `sha256`,
    /// `size`) on the fenced write path when `object_key IS NULL`.
    ///
    /// # Errors
    /// `Error::InvalidParams` when `size < 0`; `Error::NotOwner` when fenced;
    /// `Error::Internal` on database error.
    pub async fn set_attachment_object_pointer(
        &self,
        attachment_id: &str,
        object_key: &str,
        sha256: &str,
        size: i64,
    ) -> Result<bool> {
        self.store
            .set_attachment_object_pointer(attachment_id, object_key, sha256, size)
            .await
    }

    /// Attach a migrated repository (`repo_id`) to `workspace_id` and clear its
    /// legacy on-disk `repository_path` and `worktree_path` columns in one
    /// fenced write transaction under `tenant_writer`.
    ///
    /// # Errors
    /// `Error::NotOwner` when fenced; `Error::Internal` on database error.
    pub async fn attach_workspace_repo_and_clear_paths(
        &self,
        workspace_id: &WorkspaceId,
        repo_id: &str,
    ) -> Result<bool> {
        self.store
            .attach_workspace_repo_and_clear_paths(workspace_id, repo_id)
            .await
    }

    /// Clear dead legacy `repository_path` and `worktree_path` columns on a
    /// `Retired` workspace whose checkout was already removed on disk (keeping
    /// `repo_id = NULL`), in one fenced write transaction under `tenant_writer`.
    ///
    /// # Errors
    /// `Error::NotOwner` when fenced; `Error::Internal` on database error.
    pub async fn clear_retired_workspace_paths(&self, workspace_id: &WorkspaceId) -> Result<bool> {
        self.store.clear_retired_workspace_paths(workspace_id).await
    }

    /// Recompute exact `tenant_object_usage.bytes` from the committed
    /// `attachments`, `note_assets`, and `script_output_snapshot` pointer rows
    /// plus `app_bundle_bytes` in one fenced write transaction.
    ///
    /// # Errors
    /// `Error::InvalidParams` on overflow; `Error::NotOwner` when fenced;
    /// `Error::Internal` on database error.
    pub async fn reconcile_object_usage(&self, app_bundle_bytes: u64) -> Result<u64> {
        self.store.reconcile_object_usage(app_bundle_bytes).await
    }
}

#[cfg(test)]
mod object_key_segment_tests {
    use super::{object_key_tenant_segment, parse_app_bundle_object_key};

    #[test]
    fn plain_and_encoded_tenant_segments_match_app_bundle_keys() {
        assert_eq!(object_key_tenant_segment("acme-1_x.y"), "acme-1_x.y");
        let encoded = object_key_tenant_segment("org:team.sub");
        assert!(encoded.starts_with("=h="));
        assert_eq!(encoded.len(), 67);
        let key = format!("tenants/{encoded}/apps/demo/abc123/def456");
        assert_eq!(
            parse_app_bundle_object_key(&encoded, &key),
            Some(("demo", "abc123", "def456"))
        );
        assert_eq!(parse_app_bundle_object_key("org:team.sub", &key), None);
    }
}
