-- Daemon-owned per-session preference to automatically approve future
-- `workspace-create` proposals using workspace and daemon defaults.
-- Toggled through `agent.update { autoApproveProposedWorkspaces }`; served as
-- `AgentLite.autoApproveProposedWorkspaces`. A user preference, not agent
-- activity: setting it never advances `updated_at`, and ordinary full-row
-- session writes leave it alone. Existing rows default to disabled (0).
ALTER TABLE agent_session ADD COLUMN auto_approve_proposed_workspaces INTEGER NOT NULL DEFAULT 0;
