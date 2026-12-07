-- Keyed jobs (`keyed_job_repo.rs`). woken_at: when `Store::wake_job` last
-- asked for a run now; `start_job` clears it, so a value at `finish_job`
-- means a wake came during the run, and the finish makes the row due at
-- once rather than losing the wake. idx_job_kind_due serves the due page
-- read per kind (`Store::due_jobs_fair`).
ALTER TABLE job ADD COLUMN woken_at INTEGER;
CREATE INDEX idx_job_kind_due ON job (kind, due_at) WHERE state = 'scheduled';
