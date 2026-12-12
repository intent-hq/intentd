-- Compact clustered timeline classification index for daemon-side condensed
-- timeline pagination (M1).
--
-- Physically separates narrow per-message classification metadata (~80 bytes/row)
-- from multi-kilobyte `agent_message.content` overflow pages so scanning an
-- enclosing request scope touches only compact contiguous B-tree leaf pages
-- (`WITHOUT ROWID`, PK `(agent_id, seq)`).
--
-- Empty on creation (zero-downtime instant DDL). Existing transcripts backfill
-- lazily per agent on first condensed read; new appends populate this table in
-- the same transaction. Any UPDATE or DELETE on `agent_message` clears its
-- derived row so stale classifications cannot survive.

CREATE TABLE agent_message_timeline_meta (
  agent_id           TEXT NOT NULL REFERENCES agent_session(id) ON DELETE CASCADE,
  seq                INTEGER NOT NULL,
  message_id         TEXT NOT NULL,
  classifier_version INTEGER NOT NULL,
  role               INTEGER NOT NULL,
  entry_kind         INTEGER NOT NULL,
  flags              INTEGER NOT NULL,
  from_agent_id      TEXT,
  sender_kind        INTEGER,
  sender_label       TEXT,
  preview_text       TEXT,
  created_at         TEXT NOT NULL,
  tool_count         INTEGER NOT NULL DEFAULT 0,
  thinking_count     INTEGER NOT NULL DEFAULT 0,
  duration_ms        INTEGER,
  PRIMARY KEY (agent_id, seq)
) WITHOUT ROWID;

-- Partial index for O(log N) request-scope boundary lookups (entry_kind 1=request, 2=parent_request).
CREATE INDEX idx_agent_message_timeline_requests
  ON agent_message_timeline_meta(agent_id, seq)
  WHERE entry_kind IN (1, 2);

CREATE TRIGGER agent_message_timeline_meta_after_delete
AFTER DELETE ON agent_message
BEGIN
  DELETE FROM agent_message_timeline_meta
  WHERE agent_id = old.agent_id AND seq = old.seq;
  UPDATE agent_message_timeline_meta
  SET flags = flags - 256
  WHERE agent_id = old.agent_id AND seq = old.seq - 1
    AND old.role = 'system' AND (flags & 256) <> 0;
END;

CREATE TRIGGER agent_message_timeline_meta_after_update
AFTER UPDATE OF id, agent_id, seq, role, content, metadata ON agent_message
BEGIN
  DELETE FROM agent_message_timeline_meta
  WHERE agent_id = old.agent_id AND seq = old.seq;
  DELETE FROM agent_message_timeline_meta
  WHERE agent_id = new.agent_id AND seq = new.seq;
  UPDATE agent_message_timeline_meta
  SET flags = flags - 256
  WHERE agent_id = old.agent_id AND seq = old.seq - 1
    AND old.role = 'system' AND (flags & 256) <> 0;
END;
