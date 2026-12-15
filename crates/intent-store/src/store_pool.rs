//! Restricted pool access: callers cannot replace initialization or export a raw pool.

use std::time::Duration;

use futures_util::{future::BoxFuture, stream::BoxStream, TryStreamExt};
use sqlx::pool::PoolConnection;
use sqlx::sqlite::{SqliteQueryResult, SqliteRow, SqliteStatement, SqliteTypeInfo};
use sqlx::{Describe, Either, Execute, Executor, Sqlite, SqlitePool, Transaction};

/// Query/transaction access to a Store's pool without mutable connection options.
/// Clones, checked-out connections and detached connections retain owned startup.
/// There is deliberately no raw-pool conversion, dereference or options setter.
#[derive(Clone, Debug)]
pub struct StorePool {
    pool: SqlitePool,
    owned: bool,
    /// The write pool: each checkout counts as a write opened in a
    /// request-write scope (`intent_core::request_scope`; log only).
    writes: bool,
}

/// Read-only pool settings; cannot be used to create or retarget connections.
#[derive(Clone, Copy, Debug)]
pub struct StorePoolOptions {
    max_connections: u32,
    acquire_timeout: Duration,
}

impl StorePoolOptions {
    /// Maximum concurrent pooled connections.
    #[must_use]
    pub fn get_max_connections(&self) -> u32 {
        self.max_connections
    }

    /// Deadline for obtaining and initializing a pooled connection.
    #[must_use]
    pub fn get_acquire_timeout(&self) -> Duration {
        self.acquire_timeout
    }
}

impl StorePool {
    pub(crate) fn new(pool: SqlitePool, owned: bool) -> Self {
        Self {
            pool,
            owned,
            writes: false,
        }
    }

    /// This pool as the write pool (see `writes`).
    pub(crate) fn for_writes(self) -> Self {
        Self {
            writes: true,
            ..self
        }
    }

    /// Acquire a connection, retaining ownership through cancelled initialization.
    ///
    /// # Errors
    /// Returns the underlying database, pool-closed or acquisition-timeout error.
    #[must_use]
    pub fn acquire(&self) -> BoxFuture<'static, Result<PoolConnection<Sqlite>, sqlx::Error>> {
        if self.writes {
            intent_core::request_scope::record_write_opened();
        }
        let pool = self.pool.clone();
        let owned = self.owned;
        // Caller cancellation drops only the JoinHandle. The task keeps the pool
        // owned until initialization completes. Internal SQLx timeout is separate:
        // owned pools install their SQLite destructor before blocking PRAGMAs.
        // Keep the wrapper future small in deeply nested service operations.
        Box::pin(async move {
            if let Some(conn) = pool.try_acquire() {
                return Ok(conn);
            }
            if !owned {
                return pool.acquire().await;
            }
            // request-scope: allow — awaited in place; acquires a pooled connection and writes nothing
            tokio::spawn(async move { pool.acquire().await })
                .await
                .map_err(|error| {
                    sqlx::Error::Protocol(format!("pool acquisition task failed: {error}"))
                })?
        })
    }

    async fn acquire_inner(&self) -> Result<PoolConnection<Sqlite>, sqlx::Error> {
        if self.writes {
            intent_core::request_scope::record_write_opened();
        }
        if let Some(conn) = self.pool.try_acquire() {
            return Ok(conn);
        }
        self.acquire_slow().await
    }

    async fn acquire_slow(&self) -> Result<PoolConnection<Sqlite>, sqlx::Error> {
        if !self.owned {
            return self.pool.acquire().await;
        }
        let pool = self.pool.clone();
        // request-scope: allow — awaited in place; acquires a pooled connection and writes nothing
        tokio::spawn(async move { pool.acquire().await })
            .await
            .map_err(|error| {
                sqlx::Error::Protocol(format!("pool acquisition task failed: {error}"))
            })?
    }

    /// Acquire and begin a transaction through the same guarded path as queries.
    ///
    /// # Errors
    /// Returns an acquisition or transaction-begin error.
    pub async fn begin(&self) -> Result<Transaction<'static, Sqlite>, sqlx::Error> {
        Transaction::begin(self.acquire_inner().await?, None).await
    }

    /// Acquire and start a transaction with an explicit BEGIN statement.
    ///
    /// # Errors
    /// Returns an acquisition or transaction-begin error.
    pub async fn begin_with(
        &self,
        statement: impl sqlx::SqlSafeStr,
    ) -> Result<Transaction<'static, Sqlite>, sqlx::Error> {
        Transaction::begin(self.acquire_inner().await?, Some(statement.into_sql_str())).await
    }

    /// Take an existing idle connection without opening a new one.
    #[must_use]
    pub fn try_acquire(&self) -> Option<PoolConnection<Sqlite>> {
        self.pool.try_acquire()
    }

    /// Close the pool and wait for checked-out connections to return.
    pub async fn close(&self) {
        self.pool.close().await;
    }

    /// Wait for the pool to begin closing.
    #[must_use]
    pub fn close_event(&self) -> sqlx::pool::CloseEvent {
        self.pool.close_event()
    }

    /// Whether the pool is closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.pool.is_closed()
    }

    /// Number of pooled connections, including checked-out connections.
    #[must_use]
    pub fn size(&self) -> u32 {
        self.pool.size()
    }

    /// Number of idle connections.
    #[must_use]
    pub fn num_idle(&self) -> usize {
        self.pool.num_idle()
    }

    /// Read settings without exporting a reconnectable options object.
    #[must_use]
    pub fn options(&self) -> StorePoolOptions {
        StorePoolOptions {
            max_connections: self.pool.options().get_max_connections(),
            acquire_timeout: self.pool.options().get_acquire_timeout(),
        }
    }
}

// Constructing an unrelated unowned pool does not grant a startup cleanup lease.
impl From<SqlitePool> for StorePool {
    fn from(pool: SqlitePool) -> Self {
        Self::new(pool, false)
    }
}

impl<'c> sqlx::Acquire<'c> for &'c StorePool {
    type Database = Sqlite;
    type Connection = PoolConnection<Sqlite>;

    fn acquire(self) -> BoxFuture<'c, Result<Self::Connection, sqlx::Error>> {
        StorePool::acquire(self)
    }

    fn begin(self) -> BoxFuture<'c, Result<Transaction<'c, Sqlite>, sqlx::Error>> {
        Box::pin(async move { Transaction::begin(self.acquire_inner().await?, None).await })
    }
}

impl<'c> Executor<'c> for &'c StorePool {
    type Database = Sqlite;

    fn fetch_many<'e, 'q: 'e, E>(
        self,
        query: E,
    ) -> BoxStream<'e, Result<Either<SqliteQueryResult, SqliteRow>, sqlx::Error>>
    where
        'c: 'e,
        E: 'q + Execute<'q, Sqlite>,
    {
        Box::pin(async_stream::try_stream! {
            {
                let mut connection = self.acquire_inner().await?;
                let mut rows = (&mut *connection).fetch_many(query);
                while let Some(row) = rows.try_next().await? { yield row; }
            }
            #[cfg(any(test, feature = "test-support"))]
            if self.writes {
                crate::cancel_point::mark("store.write_query.after").await;
            }
        })
    }

    fn fetch_optional<'e, 'q: 'e, E>(
        self,
        query: E,
    ) -> BoxFuture<'e, Result<Option<SqliteRow>, sqlx::Error>>
    where
        'c: 'e,
        E: 'q + Execute<'q, Sqlite>,
    {
        Box::pin(async move {
            let row = (&mut *self.acquire_inner().await?)
                .fetch_optional(query)
                .await?;
            #[cfg(any(test, feature = "test-support"))]
            if self.writes {
                crate::cancel_point::mark("store.write_query.after").await;
            }
            Ok(row)
        })
    }

    fn prepare_with<'e>(
        self,
        sql: sqlx::SqlStr,
        parameters: &'e [SqliteTypeInfo],
    ) -> BoxFuture<'e, Result<SqliteStatement, sqlx::Error>>
    where
        'c: 'e,
    {
        Box::pin(async move {
            (&mut *self.acquire_inner().await?)
                .prepare_with(sql, parameters)
                .await
        })
    }

    fn describe<'e>(self, sql: sqlx::SqlStr) -> BoxFuture<'e, Result<Describe<Sqlite>, sqlx::Error>>
    where
        'c: 'e,
    {
        Box::pin(async move { (&mut *self.acquire_inner().await?).describe(sql).await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Connection;
    use std::sync::Arc;

    /// A plain connection holding an exclusive rollback-journal lock, so any
    /// other connection's lock-taking PRAGMA waits in `SQLite`'s busy handler.
    async fn exclusive_blocker(db: &std::path::Path) -> sqlx::SqliteConnection {
        let mut blocker = sqlx::SqliteConnection::connect_with(
            &sqlx::sqlite::SqliteConnectOptions::new().filename(db),
        )
        .await
        .unwrap();
        sqlx::query("PRAGMA journal_mode=DELETE; BEGIN EXCLUSIVE")
            .execute(&mut blocker)
            .await
            .unwrap();
        blocker
    }

    /// The intentional internal acquisition timeout. It also covers opening the
    /// scenario connection before its guarded PRAGMA blocks, so it is far above
    /// loaded-host connect latency while staying below `SCENARIO_BUSY_TIMEOUT`.
    const SCENARIO_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(1);

    /// The scenario connection waits in `SQLite`'s busy handler until the test
    /// commits its blocker, not until a production-sized busy window expires.
    const SCENARIO_BUSY_TIMEOUT: Duration = Duration::from_secs(60);

    /// Stretches fixture setup past the scenario's acquisition budget. The delay
    /// only lengthens setup, so it cannot make a correct fixture fail under load.
    const SLOW_SETUP_HOLD: Duration = Duration::from_millis(1500);

    /// Setup budget, separate from the scenario budget and well above
    /// `SLOW_SETUP_HOLD` and loaded-host connect latency.
    const SETUP_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(30);

    async fn internal_timeout_retains_worker(read: bool, slow_setup: bool) {
        let directory = tempfile::tempdir().unwrap();
        let db = directory.path().join("timeout.db");
        let initial = crate::Store::open(&db).await.unwrap();
        initial.close().await;
        drop(initial);
        let lock = directory.path().join("timeout.db.daemon.lock");
        let owner = Arc::new(crate::daemon_ownership::DaemonOwnership::acquire(&lock).unwrap());
        let weak_owner = Arc::downgrade(&owner);
        let setup_started = std::time::Instant::now();
        let setup_blocker = if slow_setup {
            let mut blocker = exclusive_blocker(&db).await;
            Some(tokio::spawn(async move {
                tokio::time::sleep(SLOW_SETUP_HOLD).await;
                sqlx::query("COMMIT").execute(&mut blocker).await.unwrap();
                blocker.close().await.unwrap();
            }))
        } else {
            None
        };
        // Fixture setup runs the production connect path, whose eager connection
        // runs the owned initialization PRAGMAs (the positive control), under a
        // budget that host load cannot plausibly exhaust.
        let setup_raw = if read {
            crate::connect_read_owned_timeout(&db, Some(owner.clone()), SETUP_ACQUIRE_TIMEOUT)
                .await
                .expect("fixture setup: owned read pool connects")
        } else {
            crate::connect_write_owned(&db, SETUP_ACQUIRE_TIMEOUT, Some(owner.clone()))
                .await
                .expect("fixture setup: owned write pool connects")
        };
        if let Some(release) = setup_blocker {
            release
                .await
                .expect("fixture setup: slow-setup blocker released");
            // The lock was held before setup began, so setup outlasted the
            // scenario budget whether or not it reached a PRAGMA before release.
            assert!(setup_started.elapsed() > SCENARIO_ACQUIRE_TIMEOUT);
        }
        // Same pool options (including the owned after_connect hook) and connect
        // options (including the ownership collation); only the scenario budget
        // and busy window differ. A lazy pool opens nothing until the timed
        // acquisition.
        let pool = StorePool::new(
            setup_raw
                .options()
                .clone()
                .acquire_timeout(SCENARIO_ACQUIRE_TIMEOUT)
                .connect_lazy_with(
                    (*setup_raw.connect_options())
                        .clone()
                        .busy_timeout(SCENARIO_BUSY_TIMEOUT),
                ),
            true,
        );
        assert_eq!(
            pool.options().get_max_connections(),
            setup_raw.options().get_max_connections()
        );
        assert_eq!(
            pool.options().get_acquire_timeout(),
            SCENARIO_ACQUIRE_TIMEOUT
        );
        setup_raw.close().await;
        drop(setup_raw);
        // No idle connection: the timed acquisition must open and initialize one.
        assert_eq!(pool.size(), 0);
        drop(owner);
        let mut blocker = exclusive_blocker(&db).await;
        let result = pool.acquire().await;
        assert!(
            matches!(result, Err(sqlx::Error::PoolTimedOut)),
            "intentional acquisition must time out while initialization is blocked: {result:?}"
        );
        drop(pool);
        // The acquisition and facade are gone, but SQLite is still busy inside
        // its guarded initialization PRAGMA. Check the actual OS lease as well
        // as eventual destructor release; do not keep a strong test owner alive.
        assert!(
            weak_owner.upgrade().is_some(),
            "blocked initialization worker must retain the lease after the internal timeout"
        );
        assert!(crate::daemon_ownership::DaemonOwnership::acquire(&lock).is_err());
        sqlx::query("COMMIT").execute(&mut blocker).await.unwrap();
        blocker.close().await.unwrap();
        // The worker thread drops the last strong reference when SQLite closes the
        // connection. Arc reports no strong owners just before that thread runs
        // the destructor that unlocks the file, so wait on the OS lease itself.
        let reacquired = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            async {
                loop {
                    if let Ok(owner) = crate::daemon_ownership::DaemonOwnership::acquire(&lock) {
                        break owner;
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            },
        )
        .await
        .expect("initialization worker must eventually release the lease");
        assert!(weak_owner.upgrade().is_none());
        drop(reacquired);
    }

    #[tokio::test]
    async fn write_internal_timeout_retains_initializing_worker() {
        internal_timeout_retains_worker(false, false).await;
    }

    #[tokio::test]
    async fn read_internal_timeout_retains_initializing_worker() {
        internal_timeout_retains_worker(true, false).await;
    }

    #[tokio::test]
    async fn write_internal_timeout_survives_slow_setup() {
        internal_timeout_retains_worker(false, true).await;
    }

    #[tokio::test]
    async fn read_internal_timeout_survives_slow_setup() {
        internal_timeout_retains_worker(true, true).await;
    }

    #[tokio::test]
    async fn write_pool_direct_queries_emit_stable_cancel_boundary_and_read_pool_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::Store::open(&dir.path().join("store.db"))
            .await
            .unwrap();

        let write_handle = intentd_test_support::CancelPointHandle::observe();
        write_handle
            .run(async {
                sqlx::query("DELETE FROM attachment_idempotency_keys WHERE key = ?")
                    .bind("missing")
                    .execute(store.write_pool())
                    .await
                    .unwrap();
                let _: Option<i64> = sqlx::query_scalar("SELECT 1")
                    .fetch_optional(store.write_pool())
                    .await
                    .unwrap();
            })
            .await;
        assert_eq!(
            write_handle
                .seen()
                .iter()
                .map(|p| p.label)
                .collect::<Vec<_>>(),
            vec!["store.write_query.after", "store.write_query.after"]
        );

        let read_handle = intentd_test_support::CancelPointHandle::observe();
        read_handle
            .run(async {
                let _: Vec<i64> = sqlx::query_scalar("SELECT 1")
                    .fetch_all(store.read_pool())
                    .await
                    .unwrap();
                let _: Option<i64> = sqlx::query_scalar("SELECT 1")
                    .fetch_optional(store.read_pool())
                    .await
                    .unwrap();
            })
            .await;
        assert!(
            read_handle.seen().is_empty(),
            "read pool queries must not emit write cancel boundaries: {:?}",
            read_handle.seen()
        );
    }

    #[tokio::test]
    async fn owned_pool_acquire_uses_try_acquire_fast_path_for_idle_connections() {
        use futures_util::FutureExt;

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("fast_path.db");
        let store = crate::Store::open_for_daemon(&db).await.unwrap();

        // Warm one idle connection on both owned pools.
        let _: i64 = sqlx::query_scalar("SELECT 1")
            .fetch_one(store.read_pool())
            .await
            .unwrap();
        let _: i64 = sqlx::query_scalar("SELECT 1")
            .fetch_one(store.write_pool())
            .await
            .unwrap();

        // Wait briefly for sqlx's async PoolConnection::drop return_to_pool task
        // to place both connections back in idle_conns.
        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(5));
        while (store.read_pool().num_idle() == 0 || store.write_pool().num_idle() == 0)
            && tokio::time::Instant::now() < deadline
        {
            tokio::task::yield_now().await;
        }
        assert!(store.read_pool().num_idle() >= 1);
        assert!(store.write_pool().num_idle() >= 1);

        // Dropping an unpolled acquire() future must not eagerly check out a connection.
        let idle_before = store.read_pool().num_idle();
        let unpolled = store.read_pool().acquire();
        assert_eq!(store.read_pool().num_idle(), idle_before);
        drop(unpolled);

        // With an idle connection available, acquire() must resolve synchronously
        // on the first poll without spawning a tokio task.
        let read_conn = store
            .read_pool()
            .acquire()
            .now_or_never()
            .expect("owned read pool acquire must hit try_acquire fast path")
            .expect("read conn");
        drop(read_conn);

        let write_conn = store
            .write_pool()
            .acquire()
            .now_or_never()
            .expect("owned write pool acquire must hit try_acquire fast path")
            .expect("write conn");
        drop(write_conn);

        // Closed pool must still fall through to Err(PoolClosed).
        store.close().await;
        assert!(matches!(
            store.read_pool().acquire().await,
            Err(sqlx::Error::PoolClosed)
        ));
    }
}
