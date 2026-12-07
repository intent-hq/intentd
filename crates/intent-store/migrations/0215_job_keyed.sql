-- Keyed jobs (`keyed_job_repo.rs`). wake_due_at: the latest due time a
-- wake, a pull or a resource's ensure asked for since the run started;
-- `start_job` clears it, and `finish_job` keeps the row due no later than
-- it, so a run in flight loses none of them. idx_job_kind_due serves the due page
-- read per kind (`Store::due_jobs_fair`).
ALTER TABLE job ADD COLUMN wake_due_at INTEGER;
CREATE INDEX idx_job_kind_due ON job (kind, due_at) WHERE state = 'scheduled';
