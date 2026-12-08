-- PR monitors as keyed jobs (`pr_monitor_job_repo.rs`): each monitored PR
-- with at least one active, target-resolved monitor has one `pr.monitor` job
-- row keyed by `<provider>:<instance>/<project>#<n>` (GitHub project paths
-- lowercased so case-variant monitors share one key; GitLab paths verbatim).
-- These triggers keep the row in the monitor's own write, whatever the write
-- path: an active resolved insert or update ensures the row (due now when
-- `last_polled_at` is NULL, else at `last_polled_at + 60000 ms`, capped at
-- 10 years); a transition out of active/resolved, a key change, or a delete
-- removes the old key's row only when no other active resolved monitor shares
-- that key. The period (60000 ms, `PR_MONITOR_JOB_PERIOD`) caps a failed run's
-- retry; each run sets its own next due time. `jobs.reconcile-keyed` repairs
-- drift.

CREATE TRIGGER pr_monitor_job_ai AFTER INSERT ON pr_monitor
WHEN new.state = 'active' AND new.target_provenance != 'unresolved'
BEGIN
  INSERT OR IGNORE INTO job (kind, job_key, period_ms, due_at, created_at)
  VALUES (
    'pr.monitor',
    new.target_provider || ':' || new.target_instance_base_url || '/' ||
      (CASE WHEN new.target_provider = 'github' THEN lower(new.target_project_path) ELSE new.target_project_path END) ||
      '#' || new.pr_number,
    60000,
    CASE
      WHEN new.last_polled_at IS NULL THEN CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)
      ELSE COALESCE(
        MIN(
          CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER) + 315360000000,
          CAST((julianday(new.last_polled_at) - 2440587.5) * 86400000 AS INTEGER) + 60000
        ),
        CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)
      )
    END,
    CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)
  );
END;

CREATE TRIGGER pr_monitor_job_au_active AFTER UPDATE OF state, target_provenance, target_provider, target_instance_base_url, target_project_path, pr_number ON pr_monitor
WHEN new.state = 'active' AND new.target_provenance != 'unresolved'
BEGIN
  INSERT OR IGNORE INTO job (kind, job_key, period_ms, due_at, created_at)
  VALUES (
    'pr.monitor',
    new.target_provider || ':' || new.target_instance_base_url || '/' ||
      (CASE WHEN new.target_provider = 'github' THEN lower(new.target_project_path) ELSE new.target_project_path END) ||
      '#' || new.pr_number,
    60000,
    CASE
      WHEN new.last_polled_at IS NULL THEN CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)
      ELSE COALESCE(
        MIN(
          CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER) + 315360000000,
          CAST((julianday(new.last_polled_at) - 2440587.5) * 86400000 AS INTEGER) + 60000
        ),
        CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)
      )
    END,
    CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)
  );
  DELETE FROM job
  WHERE old.state = 'active'
    AND old.target_provenance != 'unresolved'
    AND kind = 'pr.monitor'
    AND job_key = (
      old.target_provider || ':' || old.target_instance_base_url || '/' ||
        (CASE WHEN old.target_provider = 'github' THEN lower(old.target_project_path) ELSE old.target_project_path END) ||
        '#' || old.pr_number
    )
    AND job_key != (
      new.target_provider || ':' || new.target_instance_base_url || '/' ||
        (CASE WHEN new.target_provider = 'github' THEN lower(new.target_project_path) ELSE new.target_project_path END) ||
        '#' || new.pr_number
    )
    AND NOT EXISTS (
      SELECT 1 FROM pr_monitor m
      WHERE m.state = 'active' AND m.target_provenance != 'unresolved'
        AND (m.target_provider || ':' || m.target_instance_base_url || '/' ||
          (CASE WHEN m.target_provider = 'github' THEN lower(m.target_project_path) ELSE m.target_project_path END) ||
          '#' || m.pr_number) = job.job_key
    );
END;

CREATE TRIGGER pr_monitor_job_au_inactive AFTER UPDATE OF state, target_provenance ON pr_monitor
WHEN old.state = 'active'
  AND old.target_provenance != 'unresolved'
  AND NOT (new.state = 'active' AND new.target_provenance != 'unresolved')
BEGIN
  DELETE FROM job
  WHERE kind = 'pr.monitor'
    AND job_key = (
      old.target_provider || ':' || old.target_instance_base_url || '/' ||
        (CASE WHEN old.target_provider = 'github' THEN lower(old.target_project_path) ELSE old.target_project_path END) ||
        '#' || old.pr_number
    )
    AND NOT EXISTS (
      SELECT 1 FROM pr_monitor m
      WHERE m.state = 'active' AND m.target_provenance != 'unresolved'
        AND (m.target_provider || ':' || m.target_instance_base_url || '/' ||
          (CASE WHEN m.target_provider = 'github' THEN lower(m.target_project_path) ELSE m.target_project_path END) ||
          '#' || m.pr_number) = job.job_key
    );
END;

CREATE TRIGGER pr_monitor_job_ad AFTER DELETE ON pr_monitor
WHEN old.state = 'active' AND old.target_provenance != 'unresolved'
BEGIN
  DELETE FROM job
  WHERE kind = 'pr.monitor'
    AND job_key = (
      old.target_provider || ':' || old.target_instance_base_url || '/' ||
        (CASE WHEN old.target_provider = 'github' THEN lower(old.target_project_path) ELSE old.target_project_path END) ||
        '#' || old.pr_number
    )
    AND NOT EXISTS (
      SELECT 1 FROM pr_monitor m
      WHERE m.state = 'active' AND m.target_provenance != 'unresolved'
        AND (m.target_provider || ':' || m.target_instance_base_url || '/' ||
          (CASE WHEN m.target_provider = 'github' THEN lower(m.target_project_path) ELSE m.target_project_path END) ||
          '#' || m.pr_number) = job.job_key
    );
END;
