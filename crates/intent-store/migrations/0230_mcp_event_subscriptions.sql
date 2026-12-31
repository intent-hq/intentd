-- Durable MCP Events extension subscriptions (io.modelcontextprotocol/events, SEP-3415).
-- Survives daemon restarts with persisted cursors, eventId deduplication, and
-- atomic pending_wake outbox delivery.

CREATE TABLE mcp_event_subscriptions (
    subscription_id  TEXT PRIMARY KEY,
    workspace_id     TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
    agent_id         TEXT NOT NULL REFERENCES agent_session(id) ON DELETE CASCADE,
    server_id        TEXT NOT NULL,
    event_name       TEXT NOT NULL,
    arguments_json   TEXT NOT NULL,
    delivery_mode    TEXT NOT NULL,
    cursor           TEXT,
    state            TEXT NOT NULL,
    poll_interval_ms INTEGER NOT NULL DEFAULT 5000,
    max_age_ms       INTEGER,
    coalesce_ms      INTEGER NOT NULL DEFAULT 2000,
    expires_at       TEXT NOT NULL,
    event_count      INTEGER NOT NULL DEFAULT 0,
    wake_count       INTEGER NOT NULL DEFAULT 0,
    last_event_at    TEXT,
    last_error       TEXT,
    pending_wake     TEXT,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL
);

CREATE INDEX idx_mcp_event_sub_active ON mcp_event_subscriptions (state);
CREATE INDEX idx_mcp_event_sub_workspace ON mcp_event_subscriptions (workspace_id, state);
CREATE INDEX idx_mcp_event_sub_agent ON mcp_event_subscriptions (agent_id, state);
CREATE INDEX idx_mcp_event_sub_server ON mcp_event_subscriptions (server_id, state);

CREATE TABLE mcp_event_seen_ids (
    subscription_id  TEXT NOT NULL REFERENCES mcp_event_subscriptions(subscription_id) ON DELETE CASCADE,
    event_id         TEXT NOT NULL,
    seen_at          TEXT NOT NULL,
    PRIMARY KEY (subscription_id, event_id)
);

CREATE INDEX idx_mcp_event_seen_at ON mcp_event_seen_ids (subscription_id, seen_at);
