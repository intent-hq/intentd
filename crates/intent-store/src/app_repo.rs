//! Intent apps library and per-app storage (PROTOCOL §5.60, Labs).
//!
//! `intent_app` holds one JSON record per installed app; the service layer
//! (`intent_services::app_ops`) owns its shape. `intent_app_storage` is the
//! durable key-value store behind `app.storage.*`. Keys sort by their UTF-8
//! bytes (`SQLite` BINARY collation, Postgres `COLLATE "C"`).

use intent_core::{Error, Result};
use sqlx::Row;

use crate::Store;

/// The outcome of [`Store::app_storage_set`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppStorageWrite {
    /// The row was written; `used_bytes` is the app's total after the write.
    Written { used_bytes: u64 },
    /// The write would exceed the limit; nothing changed. `used_bytes` is the
    /// app's current total.
    OverQuota { used_bytes: u64 },
    /// The app is not installed, or `admit` refused its record (the
    /// caller's grant was revoked or replaced); nothing changed. Checked
    /// inside the write, so it holds across processes.
    NotGranted,
}

/// What a storage write requires of the app's stored record (its JSON,
/// whose shape the service layer owns), checked inside the write: `true`
/// admits it.
pub type AppStorageAdmit<'a> = &'a (dyn Fn(&str) -> bool + Send + Sync);

impl Store {
    /// The record JSON for `app_id`, or `None`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_app_record(&self, app_id: &str) -> Result<Option<String>> {
        dispatch!(self, backend => backend.get_app_record(app_id).await)
    }

    /// Every record JSON, ordered by app id bytes.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_app_records(&self) -> Result<Vec<String>> {
        dispatch!(self, backend => backend.list_app_records().await)
    }

    /// Insert or replace the record for `app_id`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn put_app_record(
        &self,
        app_id: &str,
        record_json: &str,
        updated_at: &str,
    ) -> Result<()> {
        dispatch!(self, backend => backend.put_app_record(app_id, record_json, updated_at).await)
    }

    /// Delete the record and every storage row of `app_id` in one
    /// transaction. `true` when a record was removed.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn delete_app(&self, app_id: &str) -> Result<bool> {
        dispatch!(self, backend => backend.delete_app(app_id).await)
    }

    /// The stored JSON value for `(app_id, key)`, or `None`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn app_storage_get(&self, app_id: &str, key: &str) -> Result<Option<String>> {
        dispatch!(self, backend => backend.app_storage_get(app_id, key).await)
    }

    /// Upsert `(app_id, key)` unless the app's total `size_bytes` after the
    /// write would exceed `limit_bytes`; the check and the write share one
    /// transaction.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn app_storage_set(
        &self,
        app_id: &str,
        key: &str,
        value_json: &str,
        size_bytes: u64,
        limit_bytes: u64,
        admit: AppStorageAdmit<'_>,
    ) -> Result<AppStorageWrite> {
        dispatch!(self, backend => backend.app_storage_set(app_id, key, value_json, size_bytes, limit_bytes, admit).await)
    }

    /// Delete `(app_id, key)`: `Some(true)` when a row was removed, `None`
    /// when the app is not installed or `admit` refused its record (nothing
    /// changed; checked inside the write).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn app_storage_delete(
        &self,
        app_id: &str,
        key: &str,
        admit: AppStorageAdmit<'_>,
    ) -> Result<Option<bool>> {
        dispatch!(self, backend => backend.app_storage_delete(app_id, key, admit).await)
    }

    /// Up to `limit` keys of `app_id` that start with `prefix` and sort
    /// after `after` (exclusive), ordered by UTF-8 bytes.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn app_storage_list(
        &self,
        app_id: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<String>> {
        dispatch!(self, backend => backend.app_storage_list(app_id, prefix, after, limit).await)
    }

    /// Append one audit row (§5.60 "Audit log") and, in the same
    /// transaction, drop the app's rows older than `keep_from` (an ISO
    /// timestamp) and every row past the newest `max_rows`. `id` is
    /// time-ordered, so id order is age order.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn app_audit_append(
        &self,
        app_id: &str,
        id: &str,
        at: &str,
        entry_json: &str,
        keep_from: &str,
        max_rows: u32,
    ) -> Result<()> {
        dispatch!(self, backend => backend.app_audit_append(app_id, id, at, entry_json, keep_from, max_rows).await)
    }

    /// Up to `limit` audit rows `(id, entry_json)` of `app_id`, newest
    /// first, older than `before` (exclusive) when given.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn app_audit_list(
        &self,
        app_id: &str,
        before: Option<&str>,
        limit: u32,
    ) -> Result<Vec<(String, String)>> {
        dispatch!(self, backend => backend.app_audit_list(app_id, before, limit).await)
    }

    /// Record that `(app_id, name)` has a value in the OS credential store.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    /// Mark `(app_id, name)` as a pending delete (§5.60 "Deletes that
    /// cannot finish"), creating the row when missing. Uninstall keeps it.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn app_secret_index_mark_pending(&self, app_id: &str, name: &str) -> Result<()> {
        dispatch!(self, backend => backend.app_secret_index_mark_pending(app_id, name).await)
    }

    /// Every `(app_id, name)` with a pending delete, ordered.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn app_secret_index_pending(&self) -> Result<Vec<(String, String)>> {
        dispatch!(self, backend => backend.app_secret_index_pending().await)
    }

    /// Record (or keep) a stored value for `(app_id, name)`; clears a
    /// pending delete.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn app_secret_index_put(&self, app_id: &str, name: &str) -> Result<()> {
        dispatch!(self, backend => backend.app_secret_index_put(app_id, name).await)
    }

    /// Drop the index rows of `app_id` (one name, or all when `None`);
    /// the number removed.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn app_secret_index_delete(&self, app_id: &str, name: Option<&str>) -> Result<u64> {
        dispatch!(self, backend => backend.app_secret_index_delete(app_id, name).await)
    }

    /// Every `(app_id, name)` with a stored value (no pending delete),
    /// ordered.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn app_secret_index_list(&self) -> Result<Vec<(String, String)>> {
        dispatch!(self, backend => backend.app_secret_index_list().await)
    }
}

fn db(context: &'static str) -> impl Fn(sqlx::Error) -> Error {
    move |e| Error::Internal(format!("{context}: {e}"))
}

fn to_u64(v: i64) -> u64 {
    u64::try_from(v).unwrap_or(0)
}

fn to_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

/// The exclusive upper bound of keys that start with `prefix` under a
/// bytewise order, or `None` when every key from `prefix` up qualifies
/// (empty prefix, or a prefix of only U+10FFFF). Used instead of `LIKE`,
/// which has wildcards and case folding.
pub(crate) fn prefix_upper_bound(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        let mut next = u32::from(last) + 1;
        if (0xD800..0xE000).contains(&next) {
            next = 0xE000;
        }
        if let Some(c) = char::from_u32(next) {
            chars.push(c);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

impl crate::SqliteStore {
    pub async fn get_app_record(&self, app_id: &str) -> Result<Option<String>> {
        let row = sqlx::query("SELECT record_json FROM intent_app WHERE app_id = ?")
            .bind(app_id)
            .fetch_optional(self.read_pool())
            .await
            .map_err(db("get app record failed"))?;
        Ok(row.map(|r| r.get::<String, _>("record_json")))
    }

    pub async fn list_app_records(&self) -> Result<Vec<String>> {
        let rows = sqlx::query("SELECT record_json FROM intent_app ORDER BY app_id")
            .fetch_all(self.read_pool())
            .await
            .map_err(db("list app records failed"))?;
        Ok(rows
            .into_iter()
            .map(|r| r.get::<String, _>("record_json"))
            .collect())
    }

    pub async fn put_app_record(
        &self,
        app_id: &str,
        record_json: &str,
        updated_at: &str,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO intent_app (app_id, record_json, updated_at) VALUES (?,?,?) \
             ON CONFLICT(app_id) DO UPDATE SET \
             record_json = excluded.record_json, updated_at = excluded.updated_at",
        )
        .bind(app_id)
        .bind(record_json)
        .bind(updated_at)
        .execute(self.write_pool())
        .await
        .map_err(db("put app record failed"))?;
        Ok(())
    }

    pub async fn delete_app(&self, app_id: &str) -> Result<bool> {
        let mut tx = self
            .write_pool()
            .begin()
            .await
            .map_err(db("delete app failed"))?;
        sqlx::query("DELETE FROM intent_app_storage WHERE app_id = ?")
            .bind(app_id)
            .execute(&mut *tx)
            .await
            .map_err(db("delete app storage failed"))?;
        sqlx::query("DELETE FROM intent_app_audit WHERE app_id = ?")
            .bind(app_id)
            .execute(&mut *tx)
            .await
            .map_err(db("delete app audit failed"))?;
        sqlx::query("DELETE FROM intent_app_secret_index WHERE app_id = ? AND pending_delete = 0")
            .bind(app_id)
            .execute(&mut *tx)
            .await
            .map_err(db("delete app secret index failed"))?;
        let removed = sqlx::query("DELETE FROM intent_app WHERE app_id = ?")
            .bind(app_id)
            .execute(&mut *tx)
            .await
            .map_err(db("delete app failed"))?
            .rows_affected();
        tx.commit().await.map_err(db("delete app failed"))?;
        Ok(removed > 0)
    }

    pub async fn app_storage_get(&self, app_id: &str, key: &str) -> Result<Option<String>> {
        let row =
            sqlx::query("SELECT value_json FROM intent_app_storage WHERE app_id = ? AND key = ?")
                .bind(app_id)
                .bind(key)
                .fetch_optional(self.read_pool())
                .await
                .map_err(db("app storage get failed"))?;
        Ok(row.map(|r| r.get::<String, _>("value_json")))
    }

    pub async fn app_storage_set(
        &self,
        app_id: &str,
        key: &str,
        value_json: &str,
        size_bytes: u64,
        limit_bytes: u64,
        admit: AppStorageAdmit<'_>,
    ) -> Result<AppStorageWrite> {
        let mut tx = self
            .write_pool()
            .begin()
            .await
            .map_err(db("app storage set failed"))?;
        let record: Option<String> =
            sqlx::query_scalar("SELECT record_json FROM intent_app WHERE app_id = ?")
                .bind(app_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db("app storage set failed"))?;
        if !record.as_deref().is_some_and(admit) {
            tx.rollback().await.map_err(db("app storage set failed"))?;
            return Ok(AppStorageWrite::NotGranted);
        }
        let used: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(size_bytes), 0) FROM intent_app_storage WHERE app_id = ?",
        )
        .bind(app_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db("app storage usage failed"))?;
        let old: Option<i64> = sqlx::query_scalar(
            "SELECT size_bytes FROM intent_app_storage WHERE app_id = ? AND key = ?",
        )
        .bind(app_id)
        .bind(key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db("app storage usage failed"))?;
        let used = to_u64(used);
        let after = used
            .saturating_sub(old.map_or(0, to_u64))
            .saturating_add(size_bytes);
        if after > limit_bytes {
            tx.rollback().await.map_err(db("app storage set failed"))?;
            return Ok(AppStorageWrite::OverQuota { used_bytes: used });
        }
        sqlx::query(
            "INSERT INTO intent_app_storage (app_id, key, value_json, size_bytes) VALUES (?,?,?,?) \
             ON CONFLICT(app_id, key) DO UPDATE SET \
             value_json = excluded.value_json, size_bytes = excluded.size_bytes",
        )
        .bind(app_id)
        .bind(key)
        .bind(value_json)
        .bind(to_i64(size_bytes))
        .execute(&mut *tx)
        .await
        .map_err(db("app storage set failed"))?;
        tx.commit().await.map_err(db("app storage set failed"))?;
        Ok(AppStorageWrite::Written { used_bytes: after })
    }

    pub async fn app_storage_delete(
        &self,
        app_id: &str,
        key: &str,
        admit: AppStorageAdmit<'_>,
    ) -> Result<Option<bool>> {
        let mut tx = self
            .write_pool()
            .begin()
            .await
            .map_err(db("app storage delete failed"))?;
        let record: Option<String> =
            sqlx::query_scalar("SELECT record_json FROM intent_app WHERE app_id = ?")
                .bind(app_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db("app storage delete failed"))?;
        if !record.as_deref().is_some_and(admit) {
            tx.rollback()
                .await
                .map_err(db("app storage delete failed"))?;
            return Ok(None);
        }
        let removed = sqlx::query("DELETE FROM intent_app_storage WHERE app_id = ? AND key = ?")
            .bind(app_id)
            .bind(key)
            .execute(&mut *tx)
            .await
            .map_err(db("app storage delete failed"))?
            .rows_affected();
        tx.commit().await.map_err(db("app storage delete failed"))?;
        Ok(Some(removed > 0))
    }

    pub async fn app_storage_list(
        &self,
        app_id: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<String>> {
        let upper = prefix_upper_bound(prefix);
        let rows = sqlx::query(
            "SELECT key FROM intent_app_storage WHERE app_id = ? AND key >= ? \
             AND (? IS NULL OR key < ?) AND (? IS NULL OR key > ?) \
             ORDER BY key LIMIT ?",
        )
        .bind(app_id)
        .bind(prefix)
        .bind(upper.as_deref())
        .bind(upper.as_deref())
        .bind(after)
        .bind(after)
        .bind(i64::from(limit))
        .fetch_all(self.read_pool())
        .await
        .map_err(db("app storage list failed"))?;
        Ok(rows
            .into_iter()
            .map(|r| r.get::<String, _>("key"))
            .collect())
    }
}

impl crate::SqliteStore {
    pub async fn app_audit_append(
        &self,
        app_id: &str,
        id: &str,
        at: &str,
        entry_json: &str,
        keep_from: &str,
        max_rows: u32,
    ) -> Result<()> {
        let mut tx = self
            .write_pool()
            .begin()
            .await
            .map_err(db("app audit append failed"))?;
        sqlx::query(
            "INSERT OR IGNORE INTO intent_app_audit (app_id, id, at, entry_json) VALUES (?,?,?,?)",
        )
        .bind(app_id)
        .bind(id)
        .bind(at)
        .bind(entry_json)
        .execute(&mut *tx)
        .await
        .map_err(db("app audit append failed"))?;
        sqlx::query(
            "DELETE FROM intent_app_audit WHERE app_id = ? AND (at < ? OR id < COALESCE((\
               SELECT id FROM intent_app_audit WHERE app_id = ? \
               ORDER BY id DESC LIMIT 1 OFFSET ?), ''))",
        )
        .bind(app_id)
        .bind(keep_from)
        .bind(app_id)
        .bind(i64::from(max_rows.saturating_sub(1)))
        .execute(&mut *tx)
        .await
        .map_err(db("app audit prune failed"))?;
        tx.commit().await.map_err(db("app audit append failed"))
    }

    pub async fn app_audit_list(
        &self,
        app_id: &str,
        before: Option<&str>,
        limit: u32,
    ) -> Result<Vec<(String, String)>> {
        let rows = sqlx::query(
            "SELECT id, entry_json FROM intent_app_audit WHERE app_id = ? \
             AND (? IS NULL OR id < ?) ORDER BY id DESC LIMIT ?",
        )
        .bind(app_id)
        .bind(before)
        .bind(before)
        .bind(i64::from(limit))
        .fetch_all(self.read_pool())
        .await
        .map_err(db("app audit list failed"))?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get::<String, _>("id"), r.get::<String, _>("entry_json")))
            .collect())
    }

    pub async fn app_secret_index_put(&self, app_id: &str, name: &str) -> Result<()> {
        self.secret_index_set(app_id, name, false).await
    }

    pub async fn app_secret_index_mark_pending(&self, app_id: &str, name: &str) -> Result<()> {
        self.secret_index_set(app_id, name, true).await
    }

    async fn secret_index_set(&self, app_id: &str, name: &str, pending: bool) -> Result<()> {
        sqlx::query(
            "INSERT INTO intent_app_secret_index (app_id, name, pending_delete) VALUES (?, ?, ?) \
             ON CONFLICT(app_id, name) DO UPDATE SET pending_delete = excluded.pending_delete",
        )
        .bind(app_id)
        .bind(name)
        .bind(i64::from(pending))
        .execute(self.write_pool())
        .await
        .map_err(db("app secret index write failed"))?;
        Ok(())
    }

    pub async fn app_secret_index_delete(&self, app_id: &str, name: Option<&str>) -> Result<u64> {
        let removed = sqlx::query(
            "DELETE FROM intent_app_secret_index WHERE app_id = ? AND (? IS NULL OR name = ?)",
        )
        .bind(app_id)
        .bind(name)
        .bind(name)
        .execute(self.write_pool())
        .await
        .map_err(db("app secret index delete failed"))?
        .rows_affected();
        Ok(removed)
    }

    pub async fn app_secret_index_list(&self) -> Result<Vec<(String, String)>> {
        self.secret_index_rows(false).await
    }

    pub async fn app_secret_index_pending(&self) -> Result<Vec<(String, String)>> {
        self.secret_index_rows(true).await
    }

    async fn secret_index_rows(&self, pending: bool) -> Result<Vec<(String, String)>> {
        let rows = sqlx::query(
            "SELECT app_id, name FROM intent_app_secret_index WHERE pending_delete = ? \
             ORDER BY app_id, name",
        )
        .bind(i64::from(pending))
        .fetch_all(self.read_pool())
        .await
        .map_err(db("app secret index list failed"))?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get::<String, _>("app_id"), r.get::<String, _>("name")))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_upper_bound_increments_the_last_char() {
        assert_eq!(prefix_upper_bound(""), None);
        assert_eq!(prefix_upper_bound("ab").as_deref(), Some("ac"));
        assert_eq!(prefix_upper_bound("a\u{10FFFF}").as_deref(), Some("b"));
        assert_eq!(prefix_upper_bound("\u{D7FF}").as_deref(), Some("\u{E000}"));
        assert_eq!(prefix_upper_bound("\u{10FFFF}"), None);
    }

    async fn store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("t.db")).await.unwrap();
        (dir, store)
    }

    #[tokio::test]
    async fn records_round_trip_and_delete_takes_storage() {
        let (_dir, store) = store().await;
        store
            .put_app_record("b", "{\"id\":\"b\"}", "t0")
            .await
            .unwrap();
        store
            .put_app_record("a", "{\"id\":\"a\"}", "t0")
            .await
            .unwrap();
        store
            .put_app_record("a", "{\"id\":\"a2\"}", "t1")
            .await
            .unwrap();
        assert_eq!(
            store.list_app_records().await.unwrap(),
            ["{\"id\":\"a2\"}", "{\"id\":\"b\"}"]
        );
        store
            .app_storage_set("a", "k", "1", 2, 100, &|_| true)
            .await
            .unwrap();
        store
            .app_storage_set("b", "k", "2", 2, 100, &|_| true)
            .await
            .unwrap();
        assert!(store.delete_app("a").await.unwrap());
        assert!(!store.delete_app("a").await.unwrap());
        assert_eq!(store.get_app_record("a").await.unwrap(), None);
        assert_eq!(store.app_storage_get("a", "k").await.unwrap(), None);
        assert_eq!(
            store.app_storage_get("b", "k").await.unwrap().as_deref(),
            Some("2")
        );
    }

    #[tokio::test]
    async fn storage_quota_counts_the_replaced_row_and_changes_nothing_on_refusal() {
        let (_dir, store) = store().await;
        store.put_app_record("a", "{}", "t0").await.unwrap();
        assert_eq!(
            store
                .app_storage_set("a", "k1", "\"x\"", 6, 10, &|_| true)
                .await
                .unwrap(),
            AppStorageWrite::Written { used_bytes: 6 }
        );
        assert_eq!(
            store
                .app_storage_set("a", "k2", "\"y\"", 6, 10, &|_| true)
                .await
                .unwrap(),
            AppStorageWrite::OverQuota { used_bytes: 6 }
        );
        assert_eq!(store.app_storage_get("a", "k2").await.unwrap(), None);
        // Replacing k1 frees its old size first.
        assert_eq!(
            store
                .app_storage_set("a", "k1", "\"zz\"", 10, 10, &|_| true)
                .await
                .unwrap(),
            AppStorageWrite::Written { used_bytes: 10 }
        );
        assert_eq!(
            store
                .app_storage_delete("a", "k1", &|_| true)
                .await
                .unwrap(),
            Some(true)
        );
        assert_eq!(
            store
                .app_storage_delete("a", "k1", &|_| true)
                .await
                .unwrap(),
            Some(false)
        );
    }

    #[tokio::test]
    async fn storage_list_is_bytewise_prefix_and_cursor_paged() {
        let (_dir, store) = store().await;
        for app in ["app", "other"] {
            store.put_app_record(app, "{}", "t0").await.unwrap();
        }
        for key in ["b", "a%", "a_", "aB", "ab", "a", "ab\u{e9}", "c"] {
            store
                .app_storage_set("app", key, "0", 1, 1000, &|_| true)
                .await
                .unwrap();
        }
        store
            .app_storage_set("other", "a1", "0", 1, 1000, &|_| true)
            .await
            .unwrap();
        let all = store.app_storage_list("app", "", None, 100).await.unwrap();
        assert_eq!(all, ["a", "a%", "aB", "a_", "ab", "ab\u{e9}", "b", "c"]);
        let a = store.app_storage_list("app", "a", None, 3).await.unwrap();
        assert_eq!(a, ["a", "a%", "aB"]);
        let next = store
            .app_storage_list("app", "a", Some("aB"), 3)
            .await
            .unwrap();
        assert_eq!(next, ["a_", "ab", "ab\u{e9}"]);
        // `%` and `_` are literal, not wildcards.
        assert_eq!(
            store.app_storage_list("app", "a_", None, 10).await.unwrap(),
            ["a_"]
        );
    }

    #[tokio::test]
    async fn audit_rows_are_newest_first_paged_pruned_and_deleted_with_the_app() {
        let (_dir, store) = store().await;
        store.put_app_record("a", "{}", "t0").await.unwrap();
        for (i, at) in ["2026-01-01", "2026-02-01", "2026-03-01", "2026-03-02"]
            .iter()
            .enumerate()
        {
            store
                .app_audit_append(
                    "a",
                    &format!("aud_{i}"),
                    at,
                    &format!("{i}"),
                    "2026-01-15",
                    2,
                )
                .await
                .unwrap();
        }
        store
            .app_audit_append("b", "aud_9", "2026-03-02", "9", "2000", 10)
            .await
            .unwrap();
        // Row 0 is older than keep_from, row 1 is past the newest 2.
        let all = store.app_audit_list("a", None, 10).await.unwrap();
        let ids: Vec<&str> = all.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(ids, ["aud_3", "aud_2"]);
        let page = store.app_audit_list("a", Some("aud_3"), 10).await.unwrap();
        assert_eq!(page, [("aud_2".to_owned(), "2".to_owned())]);
        assert!(store.delete_app("a").await.unwrap());
        assert!(store
            .app_audit_list("a", None, 10)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(store.app_audit_list("b", None, 10).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_pending_delete_marker_survives_uninstall_until_cleared() {
        let (_dir, store) = store().await;
        store.put_app_record("a", "{}", "t0").await.unwrap();
        store.app_secret_index_put("a", "T").await.unwrap();
        store.app_secret_index_mark_pending("a", "T").await.unwrap();
        store.app_secret_index_mark_pending("a", "U").await.unwrap();
        assert!(store.app_secret_index_list().await.unwrap().is_empty());
        assert_eq!(
            store.app_secret_index_pending().await.unwrap(),
            [("a".into(), "T".into()), ("a".into(), "U".into())]
        );
        assert!(store.delete_app("a").await.unwrap());
        assert_eq!(store.app_secret_index_pending().await.unwrap().len(), 2);
        // A new value clears the marker; a confirmed delete removes the row.
        store.app_secret_index_put("a", "T").await.unwrap();
        assert_eq!(
            store.app_secret_index_list().await.unwrap(),
            [("a".into(), "T".into())]
        );
        assert_eq!(
            store.app_secret_index_delete("a", Some("U")).await.unwrap(),
            1
        );
        assert!(store.app_secret_index_pending().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_secret_index_holds_names_only_and_goes_with_the_app() {
        let (_dir, store) = store().await;
        store.put_app_record("a", "{}", "t0").await.unwrap();
        store.app_secret_index_put("a", "T").await.unwrap();
        store.app_secret_index_put("a", "T").await.unwrap();
        store.app_secret_index_put("a", "U").await.unwrap();
        store.app_secret_index_put("b", "T").await.unwrap();
        assert_eq!(
            store.app_secret_index_list().await.unwrap(),
            [
                ("a".into(), "T".into()),
                ("a".into(), "U".into()),
                ("b".into(), "T".into())
            ]
        );
        assert_eq!(
            store.app_secret_index_delete("a", Some("U")).await.unwrap(),
            1
        );
        assert!(store.delete_app("a").await.unwrap());
        assert_eq!(
            store.app_secret_index_list().await.unwrap(),
            [("b".into(), "T".into())]
        );
        assert_eq!(store.app_secret_index_delete("b", None).await.unwrap(), 1);
    }
}
