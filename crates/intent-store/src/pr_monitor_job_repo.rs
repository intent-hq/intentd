//! PR monitors as keyed jobs: each monitored PR with at least one active,
//! target-resolved monitor has one `job` row of kind [`PR_MONITOR_JOB_KIND`],
//! keyed by `<provider>:<instance>/<project>#<n>` (`keyed_job_repo` states the
//! rules every keyed row follows).
//!
//! - **Key.** [`pr_monitor_job_key`] lowercases GitHub project paths so
//!   case-variant monitors on the same PR share one job row and one forge
//!   fetch per run; GitLab project paths keep their casing.
//! - **The row follows the monitors.** Triggers on `pr_monitor` (`SQLite`
//!   migration `0220_pr_monitor_job.sql`, `trg_pr_monitor_job_*` on Postgres)
//!   write the row on active resolved inserts/updates (due now when
//!   `last_polled_at` is NULL, else at `last_polled_at + 60 s`) and delete it
//!   only once the last active resolved monitor for that key terminates or is
//!   deleted.
//! - **Reconcile.** [`PR_MONITOR_KEYED_KIND`] inserts missing rows for active
//!   resolved monitors (due at `min(last_polled_at) + 60 s`, or now when
//!   unpolled) and deletes orphan rows.

use std::time::Duration;

use intent_core::{RepositoryProvider, ReviewTarget};

use crate::keyed_job_repo::{KeyedKind, KeyedKindSql};
use crate::{PersistedMonitorTarget, QualifiedPrMonitor};

/// The job kind of a PR monitor's background poll; the key is
/// `<provider>:<instance>/<project>#<n>`.
pub const PR_MONITOR_JOB_KIND: &str = "pr.monitor";

/// The default period of a `pr.monitor` row (60 s). It caps a failed run's
/// retry delay and anchors initial due times in the triggers and reconcile;
/// every run sets its own next due time. The SQL spells it as `60000`.
pub const PR_MONITOR_JOB_PERIOD: Duration = Duration::from_secs(60);

/// The canonical `pr.monitor` job key for a resolved review target:
/// `<provider>:<instance>/<project>#<n>`. GitHub project paths are lowercased
/// so case-variant monitors share one job row.
#[must_use]
pub fn pr_monitor_job_key(target: &ReviewTarget) -> String {
    let provider = match target.repository.provider {
        RepositoryProvider::Github => "github",
        RepositoryProvider::Gitlab => "gitlab",
    };
    let project = match target.repository.provider {
        RepositoryProvider::Github => {
            // repo-slug-fold: allow — matches SQL lower(target_project_path) for GitHub job keys
            target.repository.project_path.to_ascii_lowercase()
        }
        RepositoryProvider::Gitlab => target.repository.project_path.clone(),
    };
    format!(
        "{provider}:{}/{project}#{}",
        target.repository.instance_base_url, target.number
    )
}

/// The canonical `pr.monitor` job key for a legacy GitHub.com `(owner, name,
/// pr_number)` tuple.
#[must_use]
pub fn legacy_github_pr_monitor_job_key(owner: &str, name: &str, pr_number: u64) -> String {
    let repo = intent_core::RepoRef::new(owner, name);
    format!(
        "github:https://github.com/{}#{pr_number}",
        repo.identity_key()
    )
}

/// The `pr.monitor` job key of a persisted [`QualifiedPrMonitor`], or `None`
/// when its target is unresolved.
#[must_use]
pub fn qualified_pr_monitor_job_key(row: &QualifiedPrMonitor) -> Option<String> {
    match row.target() {
        PersistedMonitorTarget::Resolved { target, .. } => Some(pr_monitor_job_key(target)),
        PersistedMonitorTarget::Unresolved { .. } => None,
    }
}

/// The reconcile of the `pr.monitor` rows ([`crate::Store::reconcile_keyed_jobs`]).
pub const PR_MONITOR_KEYED_KIND: KeyedKind = KeyedKind {
    kind: PR_MONITOR_JOB_KIND,
    sqlite: KeyedKindSql {
        insert_missing: "INSERT INTO job (kind, job_key, period_ms, due_at, created_at) \
            SELECT 'pr.monitor', \
            target_provider || ':' || target_instance_base_url || '/' || \
              (CASE WHEN target_provider = 'github' THEN lower(target_project_path) ELSE target_project_path END) || \
              '#' || pr_number AS k, \
            60000, \
            MIN(CASE \
              WHEN last_polled_at IS NULL THEN ?1 \
              ELSE COALESCE( \
                MIN(?1 + 315360000000, CAST((julianday(last_polled_at) - 2440587.5) * 86400000 AS INTEGER) + 60000), \
                ?1) \
            END), \
            ?1 \
            FROM pr_monitor \
            WHERE state = 'active' AND target_provenance != 'unresolved' \
            GROUP BY k \
            ON CONFLICT (kind, job_key) DO NOTHING",
        delete_orphans: "DELETE FROM job WHERE kind = 'pr.monitor' AND NOT EXISTS ( \
            SELECT 1 FROM pr_monitor m \
            WHERE m.state = 'active' AND m.target_provenance != 'unresolved' \
              AND (m.target_provider || ':' || m.target_instance_base_url || '/' || \
                (CASE WHEN m.target_provider = 'github' THEN lower(m.target_project_path) ELSE m.target_project_path END) || \
                '#' || m.pr_number) = job.job_key)",
    },
    postgres: KeyedKindSql {
        insert_missing:
            "INSERT INTO job (tenant_id, kind, job_key, period_ms, due_at, created_at) \
            SELECT $1, 'pr.monitor', \
            m.target_provider || ':' || m.target_instance_base_url || '/' || \
              (CASE WHEN m.target_provider = 'github' THEN lower(m.target_project_path) ELSE m.target_project_path END) || \
              '#' || m.pr_number::text AS k, \
            60000, \
            MIN(CASE \
              WHEN m.last_polled_at IS NULL THEN clock_timestamp() \
              ELSE LEAST( \
                clock_timestamp() + interval '3650 days', \
                COALESCE( \
                  to_timestamp((sqlite_julianday(m.last_polled_at) - 2440587.5) * 86400) + interval '60 seconds', \
                  clock_timestamp())) \
            END), \
            clock_timestamp() \
            FROM pr_monitor m \
            WHERE m.tenant_id = $1 AND m.state = 'active' AND m.target_provenance != 'unresolved' \
            GROUP BY k \
            ON CONFLICT (tenant_id, kind, job_key) DO NOTHING",
        delete_orphans:
            "DELETE FROM job WHERE tenant_id = $1 AND kind = 'pr.monitor' AND NOT EXISTS ( \
            SELECT 1 FROM pr_monitor m \
            WHERE m.tenant_id = $1 AND m.state = 'active' AND m.target_provenance != 'unresolved' \
              AND (m.target_provider || ':' || m.target_instance_base_url || '/' || \
                (CASE WHEN m.target_provider = 'github' THEN lower(m.target_project_path) ELSE m.target_project_path END) || \
                '#' || m.pr_number::text) = job.job_key)",
    },
};

#[cfg(test)]
mod tests {
    use super::*;
    use intent_core::{RepositoryResourceKind, RepositoryTarget};

    #[test]
    fn key_normalizes_github_and_preserves_gitlab() {
        let gh = ReviewTarget {
            repository: RepositoryTarget {
                provider: RepositoryProvider::Github,
                instance_base_url: "https://github.com".into(),
                project_path: "Org/Repo".into(),
            },
            kind: RepositoryResourceKind::PullRequest,
            number: 42,
        };
        assert_eq!(
            pr_monitor_job_key(&gh),
            "github:https://github.com/org/repo#42"
        );
        assert_eq!(
            pr_monitor_job_key(&gh),
            legacy_github_pr_monitor_job_key("ORG", "REPO", 42)
        );
        let gl = ReviewTarget {
            repository: RepositoryTarget {
                provider: RepositoryProvider::Gitlab,
                instance_base_url: "https://gitlab.example.com".into(),
                project_path: "Group/Sub/Proj".into(),
            },
            kind: RepositoryResourceKind::MergeRequest,
            number: 7,
        };
        assert_eq!(
            pr_monitor_job_key(&gl),
            "gitlab:https://gitlab.example.com/Group/Sub/Proj#7"
        );
    }

    #[test]
    fn the_sql_spells_the_period() {
        let ms = PR_MONITOR_JOB_PERIOD.as_millis().to_string();
        for sql in [
            PR_MONITOR_KEYED_KIND.sqlite.insert_missing,
            PR_MONITOR_KEYED_KIND.postgres.insert_missing,
            include_str!("../migrations/0220_pr_monitor_job.sql"),
        ] {
            assert!(sql.contains(&ms), "{sql}");
        }
    }
}
