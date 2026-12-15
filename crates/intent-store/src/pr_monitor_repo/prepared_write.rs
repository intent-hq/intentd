//! A reserved `SQLite` writer, with no authority reconstructed from stored data.
use super::{
    kind_word, pending_to_db, provider_word, state_to_db, validate_monitor_target, AgentId,
    MonitorTargetProvenance, PrMonitor, QualifiedPrMonitor, QueryBuilder, Result, ReviewTarget,
    Sqlite, Store, COLUMNS, TARGET_COLUMNS,
};
use sqlx::Transaction;

/// One prebuilt monitor mutation on an already reserved database writer.
/// Dropping it before execution rolls back its empty transaction. Application
/// code must retain original authority through `commit`, not just preparation.
/// No pool acquisition, provider call or application callback occurs in commit.
pub struct PreparedMonitorWrite {
    inner: PreparedInner,
}

enum PreparedInner {
    Sqlite {
        transaction: Transaction<'static, Sqlite>,
        query: QueryBuilder<Sqlite>,
        insert: bool,
    },
    #[cfg(feature = "postgres")]
    // Boxed: a held writer transaction is much larger than the SQLite one.
    Postgres(Box<crate::postgres::pr_monitors::PreparedPgWrite>),
}

impl PreparedMonitorWrite {
    /// Execute and finish while the caller's original authority fences are held.
    /// This synchronous method is only for a blocking worker: it waits for the
    /// reserved database writer through COMMIT (or rollback on failure). Dropping
    /// the async caller cannot cancel a commit that has already been admitted.
    ///
    /// # Errors
    /// Returns a database error; uniqueness/CAS conflicts return false.
    /// # Panics
    /// Panics if called directly on an asynchronous runtime worker.
    pub fn commit(self) -> Result<bool> {
        tokio::runtime::Handle::current().block_on(self.finish())
    }

    /// Admit this write under `agent`'s PR-monitor quota: count the agent's
    /// active monitors in the reserved transaction (Postgres locks the
    /// agent's quota row first) and return the count when it is at or above
    /// `max`; the caller then drops the write, which rolls back. `None`
    /// admits: no other admission for the agent can count until this
    /// write commits or rolls back. Call it for a write that makes `agent`
    /// the owner of one more active monitor (an insert, or a replacement
    /// that moves the row to `agent`).
    ///
    /// # Errors
    /// A database failure.
    pub async fn admit_under_quota(&mut self, agent: &AgentId, max: u64) -> Result<Option<u64>> {
        match &mut self.inner {
            PreparedInner::Sqlite { transaction, .. } => {
                let active = super::quota::sqlite_active_monitors(transaction, agent).await?;
                Ok((active >= max).then_some(active))
            }
            #[cfg(feature = "postgres")]
            PreparedInner::Postgres(write) => write.admit_under_quota(agent, max).await,
        }
    }

    #[cfg(feature = "postgres")]
    pub(crate) fn postgres(write: crate::postgres::pr_monitors::PreparedPgWrite) -> Self {
        Self {
            inner: PreparedInner::Postgres(Box::new(write)),
        }
    }

    async fn finish(self) -> Result<bool> {
        let (mut transaction, mut query, insert) = match self.inner {
            PreparedInner::Sqlite {
                transaction,
                query,
                insert,
            } => (transaction, query, insert),
            #[cfg(feature = "postgres")]
            PreparedInner::Postgres(write) => return write.finish().await,
        };
        let result = query
            .build()
            .persistent(false)
            .execute(&mut *transaction)
            .await;
        let changed = match result {
            Ok(result) => result.rows_affected() == 1,
            Err(error)
                if insert
                    && error
                        .as_database_error()
                        .is_some_and(sqlx::error::DatabaseError::is_unique_violation) =>
            {
                false
            }
            Err(error) => {
                return Err(intent_core::Error::Internal(format!(
                    "qualified monitor write: {error}"
                )))
            }
        };
        transaction.commit().await.map_err(|error| {
            intent_core::Error::Internal(format!("qualified monitor commit: {error}"))
        })?;
        Ok(changed)
    }
}

impl Store {
    /// Prepare a canonical insert without executing it or granting authority.
    /// # Errors
    /// Returns invalid target or database acquisition errors.
    pub async fn prepare_monitor_insert(
        &self,
        m: &PrMonitor,
        target: &ReviewTarget,
    ) -> Result<PreparedMonitorWrite> {
        dispatch!(self, backend => backend.prepare_monitor_insert(m, target).await)
    }

    /// Prepare a refresh, lifecycle change or ownership transfer of the exact captured row.
    /// # Errors
    /// Returns inconsistent identity or database acquisition errors.
    pub async fn prepare_monitor_replace(
        &self,
        expected: &QualifiedPrMonitor,
        replacement: &PrMonitor,
    ) -> Result<PreparedMonitorWrite> {
        dispatch!(self, backend => backend.prepare_monitor_replace(expected, replacement).await)
    }

    /// Prepare cancellation without losing the complete captured-row CAS.
    /// # Errors
    /// Returns database acquisition errors.
    pub async fn prepare_monitor_cancel(
        &self,
        expected: &QualifiedPrMonitor,
        now: &str,
    ) -> Result<PreparedMonitorWrite> {
        dispatch!(self, backend => backend.prepare_monitor_cancel(expected, now).await)
    }
}

impl crate::SqliteStore {
    async fn prepare_monitor_write(
        &self,
        query: QueryBuilder<Sqlite>,
        insert: bool,
    ) -> Result<PreparedMonitorWrite> {
        // Acquire SQLite's write reservation before caller/account fences. A
        // competing lifecycle writer can retire its leaf without waiting for
        // this operation to obtain the writer or another application lock.
        let transaction = self
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|error| {
                intent_core::Error::Internal(format!("prepare monitor write: {error}"))
            })?;
        Ok(PreparedMonitorWrite {
            inner: PreparedInner::Sqlite {
                transaction,
                query,
                insert,
            },
        })
    }

    pub async fn prepare_monitor_insert(
        &self,
        m: &PrMonitor,
        target: &ReviewTarget,
    ) -> Result<PreparedMonitorWrite> {
        validate_monitor_target(m, target, MonitorTargetProvenance::CapturedRequest)?;
        let mut query = QueryBuilder::new(format!(
            "INSERT INTO pr_monitor ({COLUMNS}, {TARGET_COLUMNS}) VALUES ("
        ));
        let mut values = query.separated(",");
        values
            .push_bind(m.monitor_id.0.clone())
            .push_bind(m.workspace_id.0.clone())
            .push_bind(m.agent_id.0.clone())
            .push_bind(m.repo_owner.clone())
            .push_bind(m.repo_name.clone())
            .push_bind(m.pr_number)
            .push_bind(state_to_db(m.state))
            .push_bind(m.last_snapshot.clone())
            .push_bind(m.baseline_snapshot.clone())
            .push_bind(pending_to_db(&m.pending_changes))
            .push_bind(m.pending_since.clone())
            .push_bind(m.last_change_at.clone())
            .push_bind(m.last_polled_at.clone())
            .push_bind(m.last_error.clone())
            .push_bind(m.created_at.clone())
            .push_bind(m.updated_at.clone())
            .push_bind(provider_word(target.repository.provider))
            .push_bind(target.repository.instance_base_url.clone())
            .push_bind(target.repository.project_path.clone())
            .push_bind(kind_word(target.kind))
            .push_bind(MonitorTargetProvenance::CapturedRequest.as_str())
            .push_bind(None::<String>);
        query.push(")");
        self.prepare_monitor_write(query, true).await
    }

    pub async fn prepare_monitor_replace(
        &self,
        expected: &QualifiedPrMonitor,
        replacement: &PrMonitor,
    ) -> Result<PreparedMonitorWrite> {
        check_replacement_identity(expected, replacement)?;
        let mut query = QueryBuilder::new("UPDATE pr_monitor SET agent_id = ");
        query
            .push_bind(replacement.agent_id.0.clone())
            .push(", state = ")
            .push_bind(state_to_db(replacement.state))
            .push(", last_snapshot = ")
            .push_bind(replacement.last_snapshot.clone())
            .push(", baseline_snapshot = ")
            .push_bind(replacement.baseline_snapshot.clone())
            .push(", pending_changes = ")
            .push_bind(pending_to_db(&replacement.pending_changes))
            .push(", pending_since = ")
            .push_bind(replacement.pending_since.clone())
            .push(", last_change_at = ")
            .push_bind(replacement.last_change_at.clone())
            .push(", last_polled_at = ")
            .push_bind(replacement.last_polled_at.clone())
            .push(", last_error = ")
            .push_bind(replacement.last_error.clone())
            .push(", updated_at = ")
            .push_bind(replacement.updated_at.clone())
            .push(", queued_wake_message_id = NULL, queued_wake_baseline = NULL");
        captured_condition(&mut query, expected);
        self.prepare_monitor_write(query, false).await
    }

    pub async fn prepare_monitor_cancel(
        &self,
        expected: &QualifiedPrMonitor,
        now: &str,
    ) -> Result<PreparedMonitorWrite> {
        let mut query = QueryBuilder::new(
            "UPDATE pr_monitor SET state = 'cancelled', queued_wake_message_id = NULL, \
             queued_wake_baseline = NULL, updated_at = ",
        );
        query.push_bind(now.to_owned());
        captured_condition(&mut query, expected);
        self.prepare_monitor_write(query, false).await
    }
}

/// A replacement may change the owner and poll state, never the resource.
pub(crate) fn check_replacement_identity(
    expected: &QualifiedPrMonitor,
    replacement: &PrMonitor,
) -> Result<()> {
    let old = expected.monitor();
    if old.monitor_id != replacement.monitor_id
        || old.workspace_id != replacement.workspace_id
        || old.repo_owner != replacement.repo_owner
        || old.repo_name != replacement.repo_name
        || old.pr_number != replacement.pr_number
        || old.created_at != replacement.created_at
    {
        return Err(intent_core::Error::InvalidParams(
            "monitor replacement changed resource identity".into(),
        ));
    }
    Ok(())
}

/// Both the legacy Store CAS entry and prepared writes compare original bytes.
pub(super) fn captured_condition(query: &mut QueryBuilder<Sqlite>, expected: &QualifiedPrMonitor) {
    query.push(" WHERE state = 'active'");
    for (i, column) in COLUMNS.split(',').map(str::trim).enumerate() {
        query.push(" AND ").push(column).push(" IS ");
        if column == "pr_number" {
            query.push_bind(expected.monitor.pr_number);
        } else {
            query.push_bind(expected.original_text[i].clone());
        }
    }
    for (column, value) in TARGET_COLUMNS
        .split(',')
        .map(str::trim)
        .zip(expected.columns.values())
    {
        query
            .push(" AND ")
            .push(column)
            .push(" IS ")
            .push_bind(value.map(str::to_owned));
    }
}
