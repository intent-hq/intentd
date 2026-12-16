-- Drop four redundant left-prefix indexes flagged by the PlanetScale index
-- audit (intentd#4474 already dropped `idx_event_type`):
-- 1. `idx_diffs_ws(workspace_id)` — covered by `UNIQUE(workspace_id, file_path, staged)`.
-- 2. `idx_note_workspace(workspace_id)` — covered by `idx_note_workspace_updated_at(workspace_id, updated_at)`.
-- 3. `idx_note_line_attribution_workspace(workspace_id)` — covered by `PRIMARY KEY(workspace_id, note_id)`.
-- 4. `idx_task_agent_link_workspace(workspace_id)` — covered by `PRIMARY KEY(workspace_id, note_id, task_key)`
--    and `idx_task_agent_link_agent(workspace_id, agent_id)`.

DROP INDEX IF EXISTS idx_diffs_ws;
DROP INDEX IF EXISTS idx_note_workspace;
DROP INDEX IF EXISTS idx_note_line_attribution_workspace;
DROP INDEX IF EXISTS idx_task_agent_link_workspace;
