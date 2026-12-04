-- Background jobs (`job_repo.rs`): one row per (kind, job_key), with its
-- schedule. The same columns as the Postgres `job` table, without
-- tenant_id; times are this process's wall clock in Unix milliseconds
-- (one process per database file). The lease that runs a job is the
-- in-process lease ('job.<kind>', job_key). last_token and last_lease_id
-- name the lease of the run that last started the job: in-process tokens
-- start over after a restart, lease ids never repeat.
CREATE TABLE job (
    kind TEXT NOT NULL,
    job_key TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'scheduled' CHECK (state IN ('scheduled', 'dead')),
    period_ms INTEGER,
    due_at INTEGER NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    last_error TEXT,
    last_token INTEGER,
    last_lease_id TEXT,
    last_started_at INTEGER,
    last_finished_at INTEGER,
    payload TEXT,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (kind, job_key)
);
CREATE INDEX idx_job_due ON job (due_at) WHERE state = 'scheduled';
