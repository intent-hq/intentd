-- Audit 4A index optimizations:
-- 1. Exclude NULLs from `idx_agent_parent` so post-ANALYZE queries filtering
--    `parent_agent_id IS NULL` never estimate a small equality match and scan
--    every top-level session across all workspaces. Add
--    `idx_agent_workspace_active` for active per-workspace reads while
--    retaining `idx_agent_workspace` for `includeRetired: true` and
--    `list_top_level_sessions_with_unseen_last_message`.
-- 2. Add `idx_event_ws_type_time_id` for `(workspace_id, event_type)` queries
--    ordered by `(timestamp DESC, id DESC)`, add `idx_event_time_id` for
--    unscoped `(timestamp DESC, id DESC)` keyset scans, and drop
--    `idx_event_type` which is redundant with `idx_event_type_time(event_type, timestamp)`.
-- 3. Add `idx_agent_message_payload_compactable` over uncompacted tool payload
--    rows so retention sweeps seek by `(kind, rowid)` instead of scanning the
--    full `agent_message_payload` table.

DROP INDEX IF EXISTS idx_agent_parent;
CREATE INDEX idx_agent_parent
    ON agent_session(parent_agent_id)
    WHERE parent_agent_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_agent_workspace_active
    ON agent_session(workspace_id)
    WHERE retired_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_event_ws_type_time_id
    ON event(workspace_id, event_type, timestamp DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_event_time_id
    ON event(timestamp DESC, id DESC);
DROP INDEX IF EXISTS idx_event_type;

CREATE INDEX IF NOT EXISTS idx_agent_message_payload_compactable
    ON agent_message_payload(kind)
    WHERE kind IN ('tool_use_input', 'tool_result_output');
