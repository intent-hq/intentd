//! PR refresh as a keyed job: each workspace the background PR refresh
//! serves has one `job` row of kind [`PR_REFRESH_JOB_KIND`], keyed by the
//! workspace id (`keyed_job_repo` states the rules every keyed row follows).
//!
//! - **Served.** Not archived, not remote, not a plain folder, not retired
//!   or deleted, and neither the chief workspace nor a machine's home record
//!   (the rows `list_workspaces(ACTIVE)` returns, less remote and plain
//!   folders).
//! - **The row follows the workspace.** Triggers on the `workspace` table
//!   (`SQLite` migration `0219_pr_refresh_job.sql`, the `trg_pr_refresh_job_*`
//!   functions on Postgres) write it in the workspace's own write, whatever
//!   the path: an insert, or a change that makes the workspace served
//!   (unarchive, revive), writes it due now (an existing row moves earlier,
//!   never later); a change that makes it not served (archive, retire) and a
//!   delete remove it. A run sets its own next due time (the workspace's
//!   check interval), so other workspace writes leave the row alone.
//! - **Reconcile.** [`PR_REFRESH_KEYED_KIND`] inserts the missing rows of
//!   served workspaces, due within [`PR_REFRESH_RECONCILE_SPREAD`] so the
//!   first pass after an upgrade does not refresh every workspace at once,
//!   and deletes the rows of workspaces gone or no longer served.

use std::time::Duration;

use crate::keyed_job_repo::{KeyedKind, KeyedKindSql};

/// The job kind of a workspace's background PR refresh; the key is the
/// workspace id.
pub const PR_REFRESH_JOB_KIND: &str = "pr.refresh";

/// The period of a `pr.refresh` row. It only caps a failed run's retry
/// delay: every run sets its own next due time. The triggers spell it as
/// `900000`.
pub const PR_REFRESH_JOB_PERIOD: Duration = Duration::from_secs(900);

/// The reconcile spreads the rows it inserts over this long.
pub const PR_REFRESH_RECONCILE_SPREAD: Duration = Duration::from_secs(60);

/// The reconcile of the `pr.refresh` rows ([`crate::Store::reconcile_keyed_jobs`]).
pub const PR_REFRESH_KEYED_KIND: KeyedKind = KeyedKind {
    kind: PR_REFRESH_JOB_KIND,
    sqlite: KeyedKindSql {
        insert_missing: "INSERT INTO job (kind, job_key, period_ms, due_at, created_at) \
            SELECT 'pr.refresh', id, 900000, ?1 + abs(random() % 60000), ?1 \
            FROM workspace WHERE archived = 0 AND is_remote = 0 AND plain_folder = 0 \
            AND status NOT IN ('Archived', 'Retired', 'Deleted') \
            AND id <> '__chief__' AND substr(id, 1, 9) <> '__home__:' \
            ON CONFLICT (kind, job_key) DO NOTHING",
        delete_orphans: "DELETE FROM job WHERE kind = 'pr.refresh' AND NOT EXISTS ( \
            SELECT 1 FROM workspace w WHERE w.id = job.job_key \
            AND w.archived = 0 AND w.is_remote = 0 AND w.plain_folder = 0 \
            AND w.status NOT IN ('Archived', 'Retired', 'Deleted') \
            AND w.id <> '__chief__' AND substr(w.id, 1, 9) <> '__home__:')",
    },
    postgres: KeyedKindSql {
        insert_missing:
            "INSERT INTO job (tenant_id, kind, job_key, period_ms, due_at, created_at) \
            SELECT $1, 'pr.refresh', w.id, 900000, \
            clock_timestamp() + floor(random() * 60000) * interval '1 millisecond', \
            clock_timestamp() \
            FROM workspace w WHERE w.tenant_id = $1 \
            AND w.archived = 0 AND w.is_remote = 0 AND w.plain_folder = 0 \
            AND w.status NOT IN ('Archived', 'Retired', 'Deleted') \
            AND w.id <> '__chief__' AND substr(w.id, 1, 9) <> '__home__:' \
            ON CONFLICT (tenant_id, kind, job_key) DO NOTHING",
        delete_orphans:
            "DELETE FROM job WHERE tenant_id = $1 AND kind = 'pr.refresh' AND NOT EXISTS ( \
            SELECT 1 FROM workspace w WHERE w.tenant_id = $1 AND w.id = job.job_key \
            AND w.archived = 0 AND w.is_remote = 0 AND w.plain_folder = 0 \
            AND w.status NOT IN ('Archived', 'Retired', 'Deleted') \
            AND w.id <> '__chief__' AND substr(w.id, 1, 9) <> '__home__:')",
    },
};

#[cfg(test)]
mod tests {
    use super::*;

    /// The triggers and the reconcile spell the period in milliseconds.
    #[test]
    fn the_sql_spells_the_period() {
        let ms = PR_REFRESH_JOB_PERIOD.as_millis().to_string();
        for sql in [
            PR_REFRESH_KEYED_KIND.sqlite.insert_missing,
            PR_REFRESH_KEYED_KIND.postgres.insert_missing,
            include_str!("../migrations/0219_pr_refresh_job.sql"),
        ] {
            assert!(sql.contains(&ms), "{sql}");
        }
        let spread = PR_REFRESH_RECONCILE_SPREAD.as_millis().to_string();
        assert!(PR_REFRESH_KEYED_KIND
            .sqlite
            .insert_missing
            .contains(&spread));
        assert!(PR_REFRESH_KEYED_KIND
            .postgres
            .insert_missing
            .contains(&spread));
    }
}
