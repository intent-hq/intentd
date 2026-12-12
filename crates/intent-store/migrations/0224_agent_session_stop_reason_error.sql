-- Persist the daemon's structured terminal-failure classification and
-- exhausted provider selection alongside stop_reason so quota recovery
-- cards survive app and daemon restarts.
ALTER TABLE agent_session ADD COLUMN stop_reason_error_code TEXT;
ALTER TABLE agent_session ADD COLUMN stop_reason_provider_id TEXT;
