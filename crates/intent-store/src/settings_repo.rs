//! Settings repository (§9.2 / §9.8). The `settings` table is a flat
//! `key` → JSON `value` store for **state blobs + non-TOML dynamic keys
//! only** (e.g. `workspace.changeHistory`, `workspaceInitializer.state`,
//! `hardwareConsole.state`, `providerSwitch.state`,
//! `setupScriptBanner.state`, `repos.known`, `endUserRules`,
//! `permissions.rules`, `userRules`,
//! `workspaceRules`). True configuration lives in `config.toml` (the
//! `SettingsRegistry` in `intent-services`) and sensitive values (§9.8) live
//! in the file-backed secrets store — neither ever reaches this table. The
//! repository deals only in raw JSON-encoded `value` strings — typing,
//! validation, defaults, and redaction are the `services::settings` concern.

use intent_core::{Error, Result};
use sqlx::Row;

use crate::Store;

impl Store {
    /// Fetch the raw JSON-encoded value for `key`, or `None` when unset.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_setting(&self, key: &str) -> Result<Option<String>> {
        dispatch!(self, backend => backend.get_setting(key).await)
    }

    /// Upsert the raw JSON-encoded `value` for `key`, replacing any prior value.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn set_setting(&self, key: &str, value: &str) -> Result<()> {
        dispatch!(self, backend => backend.set_setting(key, value).await)
    }

    /// Insert the raw JSON-encoded `value` for `key` only when `key` is
    /// unset; an existing value is kept (first writer wins). Returns `true`
    /// when this call stored the value.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn set_setting_if_absent(&self, key: &str, value: &str) -> Result<bool> {
        dispatch!(self, backend => backend.set_setting_if_absent(key, value).await)
    }

    /// Delete the persisted value for `key` (used by `settings.reset`). Returns
    /// `true` when a row was removed; absence is an idempotent no-op success.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn delete_setting(&self, key: &str) -> Result<bool> {
        dispatch!(self, backend => backend.delete_setting(key).await)
    }

    /// Undo a write of `written` to `key`: put back `prior` (`None` deletes
    /// the key) only while `key` still holds `written`, in one statement.
    /// Returns `false`, writing nothing, when another writer changed `key`
    /// since. A writer that stored the very same value in between cannot be
    /// told apart (the table keeps no version) and is undone too.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn restore_setting_if_unchanged(
        &self,
        key: &str,
        written: &str,
        prior: Option<&str>,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.restore_setting_if_unchanged(key, written, prior).await)
    }

    /// Atomically add `count` to the integer counter at `key` (unset counts
    /// as 0) and return the new value: the caller owns
    /// `new - count .. new`, which no other reservation of `key` ever gets.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails, or when
    /// `key` holds something other than a counter (left untouched).
    pub async fn reserve_setting_counter(&self, key: &str, count: u64) -> Result<u64> {
        let count = i64::try_from(count)
            .ok()
            .filter(|count| *count > 0)
            .ok_or_else(|| Error::Internal(format!("reserve {key}: count out of range")))?;
        let end = dispatch!(self, backend => backend.reserve_setting_counter(key, count).await)?;
        u64::try_from(end).map_err(|_| Error::Internal(format!("reserve {key}: negative counter")))
    }
}

impl crate::SqliteStore {
    pub async fn get_setting(&self, key: &str) -> Result<Option<String>> {
        let row = sqlx::query("SELECT value FROM settings WHERE key = ?")
            .bind(key)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get setting failed: {e}")))?;
        Ok(row.map(|r| r.get::<String, _>("value")))
    }

    pub async fn set_setting(&self, key: &str, value: &str) -> Result<()> {
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES (?,?) \
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        )
        .bind(key)
        .bind(value)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("set setting failed: {e}")))?;
        Ok(())
    }

    pub async fn set_setting_if_absent(&self, key: &str, value: &str) -> Result<bool> {
        let res = sqlx::query(
            "INSERT INTO settings (key, value) VALUES (?,?) ON CONFLICT(key) DO NOTHING",
        )
        .bind(key)
        .bind(value)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("set setting if absent failed: {e}")))?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn delete_setting(&self, key: &str) -> Result<bool> {
        let res = sqlx::query("DELETE FROM settings WHERE key = ?")
            .bind(key)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("delete setting failed: {e}")))?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn reserve_setting_counter(&self, key: &str, count: i64) -> Result<i64> {
        // The guard leaves untouched a value that is not a plain
        // non-negative integer (SQLite's CAST would read text as 0 and lower
        // the counter) and one the count would overflow (SQLite turns the
        // sum into a REAL instead of failing).
        let row = sqlx::query(
            "INSERT INTO settings (key, value) VALUES (?1, CAST(?2 AS TEXT)) \
             ON CONFLICT(key) DO UPDATE SET value = CAST(CAST(value AS INTEGER) + ?2 AS TEXT) \
             WHERE CAST(CAST(value AS INTEGER) AS TEXT) = value \
             AND CAST(value AS INTEGER) >= 0 \
             AND typeof(CAST(value AS INTEGER) + ?2) = 'integer' \
             RETURNING value",
        )
        .bind(key)
        .bind(count)
        .fetch_optional(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("reserve setting counter failed: {e}")))?;
        let value = row
            .map(|r| r.get::<String, _>("value"))
            .ok_or_else(|| Error::Internal(format!("reserve {key}: not a counter")))?;
        value
            .parse()
            .map_err(|_| Error::Internal(format!("reserve {key}: not a counter")))
    }

    pub async fn restore_setting_if_unchanged(
        &self,
        key: &str,
        written: &str,
        prior: Option<&str>,
    ) -> Result<bool> {
        let query = match prior {
            Some(prior) => {
                sqlx::query("UPDATE settings SET value = ? WHERE key = ? AND value = ?").bind(prior)
            }
            None => sqlx::query("DELETE FROM settings WHERE key = ? AND value = ?"),
        };
        let res = query
            .bind(key)
            .bind(written)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("restore setting failed: {e}")))?;
        Ok(res.rows_affected() > 0)
    }
}

/// Internal state key; never part of the public settings registry.
pub(crate) fn agent_creation_preferences_key(id: &intent_core::WorkspaceId) -> String {
    format!("workspace.agentCreationPreferences:{}", id.0)
}

impl Store {
    /// Read manual specialist memory. Absence differs from explicit General (null).
    ///
    /// # Errors
    /// Returns an error on database failure or invalid persisted JSON.
    pub async fn get_agent_creation_preferences(
        &self,
        id: &intent_core::WorkspaceId,
    ) -> Result<serde_json::Value> {
        dispatch!(self, backend => backend.get_agent_creation_preferences(id).await)
    }
}

impl crate::SqliteStore {
    pub async fn get_agent_creation_preferences(
        &self,
        id: &intent_core::WorkspaceId,
    ) -> Result<serde_json::Value> {
        self.get_setting(&agent_creation_preferences_key(id))
            .await?
            .map_or_else(
                || Ok(serde_json::json!({})),
                |raw| {
                    serde_json::from_str(&raw).map_err(|e| {
                        Error::Internal(format!("decode agent creation preferences: {e}"))
                    })
                },
            )
    }
}

pub(crate) async fn remember_agent_specialist(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    session: &intent_core::AgentSession,
) -> Result<()> {
    sqlx::query("INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value")
        .bind(agent_creation_preferences_key(&session.workspace_id))
        .bind(serde_json::json!({"specialistId": session.specialist}).to_string())
        .execute(&mut **tx)
        .await
        .map_err(|e| Error::Internal(format!("remember agent specialist failed: {e}")))?;
    Ok(())
}
