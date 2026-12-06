-- Latest context-window occupancy per agent (ACP `usage_update`
-- `used`/`size`) and whether its adapter advertised a `compact` command
-- (ACP `available_commands_update`), so `AgentLite.contextUsage`, its cache
-- expiry and `compactable` survive a daemon restart (intent-hq/intent#10787).
-- One latest-wins row per agent; the usage columns are NULL until the first
-- report. Rows go with the agent.
CREATE TABLE agent_context_usage (
  agent_id     TEXT PRIMARY KEY NOT NULL REFERENCES agent_session(id) ON DELETE CASCADE,
  used         INTEGER,
  size         INTEGER,
  updated_at   TEXT,
  compactable  INTEGER NOT NULL DEFAULT 0
);
