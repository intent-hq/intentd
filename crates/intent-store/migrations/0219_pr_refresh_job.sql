-- PR refresh as a keyed job (`pr_refresh_job_repo.rs`): each workspace the
-- background PR refresh serves has one `pr.refresh` job row keyed by its id.
-- These triggers keep the row in the workspace's own write, whatever the
-- write path: an insert or a change that makes the workspace served
-- (unarchive, revive) writes the row due now; a change that makes it not
-- served (archive, retire, delete) or its delete removes it. Served: not
-- archived, not remote, not a plain folder, not retired or deleted, and
-- neither the chief workspace nor a machine's home record. The period
-- (900000 ms, `PR_REFRESH_JOB_PERIOD`) only caps a failed run's retry; each
-- run sets its own next due time. `jobs.reconcile-keyed` repairs drift.
CREATE TRIGGER pr_refresh_job_workspace_ai AFTER INSERT ON workspace
WHEN new.archived = 0 AND new.is_remote = 0 AND new.plain_folder = 0
  AND new.status NOT IN ('Archived', 'Retired', 'Deleted')
  AND new.id <> '__chief__' AND substr(new.id, 1, 9) <> '__home__:'
BEGIN
  INSERT OR IGNORE INTO job (kind, job_key, period_ms, due_at, created_at)
  VALUES ('pr.refresh', new.id, 900000,
    CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER),
    CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER));
END;

CREATE TRIGGER pr_refresh_job_workspace_served AFTER UPDATE OF archived, status, is_remote, plain_folder ON workspace
WHEN new.archived = 0 AND new.is_remote = 0 AND new.plain_folder = 0
  AND new.status NOT IN ('Archived', 'Retired', 'Deleted')
  AND new.id <> '__chief__' AND substr(new.id, 1, 9) <> '__home__:'
  AND NOT (old.archived = 0 AND old.is_remote = 0 AND old.plain_folder = 0
    AND old.status NOT IN ('Archived', 'Retired', 'Deleted'))
BEGIN
  INSERT OR IGNORE INTO job (kind, job_key, period_ms, due_at, created_at)
  VALUES ('pr.refresh', new.id, 900000,
    CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER),
    CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER));
  UPDATE job SET
    due_at = MIN(due_at, CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)),
    wake_due_at = MIN(COALESCE(wake_due_at, CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)),
      CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER))
  WHERE kind = 'pr.refresh' AND job_key = new.id AND state = 'scheduled';
END;

CREATE TRIGGER pr_refresh_job_workspace_unserved AFTER UPDATE OF archived, status, is_remote, plain_folder ON workspace
WHEN NOT (new.archived = 0 AND new.is_remote = 0 AND new.plain_folder = 0
  AND new.status NOT IN ('Archived', 'Retired', 'Deleted'))
BEGIN
  DELETE FROM job WHERE kind = 'pr.refresh' AND job_key = new.id;
END;

CREATE TRIGGER pr_refresh_job_workspace_ad AFTER DELETE ON workspace
BEGIN
  DELETE FROM job WHERE kind = 'pr.refresh' AND job_key = old.id;
END;
