-- Hooks as keyed jobs (`hook_job_repo.rs`): pending_wake is the wake outbox,
-- a JSON array of the owner wakes a hook's state write added and delivery
-- has not cleared yet (each wake carries a deterministic id), so a crash
-- between the write and the delivery loses no wake.
ALTER TABLE hook ADD COLUMN pending_wake TEXT;
CREATE INDEX idx_hook_pending_wake ON hook(hook_id) WHERE pending_wake IS NOT NULL;
