-- Key message search on an explicit search id (intent-hq/intent#10613
-- follow-up). 0074 (`agent_message_fts`) and 0112 (`agent_message_search_ctx`)
-- were keyed on `agent_message`'s implicit rowid. `agent_message` has a TEXT
-- primary key, so a `.dump` + restore or a table-by-table copy renumbers those
-- rowids; the next message then collided with a stale ctx row
-- (UNIQUE constraint failed) and could not be saved. `PRAGMA integrity_check`
-- does not see this.
--
-- Same shape as notes (0141): `agent_message_search_ctx.search_id` is an
-- explicit INTEGER PRIMARY KEY, which every copy keeps, mapped to the
-- message by its TEXT id. The contentless FTS rowid is that search id. A
-- message keeps its search id across content edits; a role or agent change
-- gives it a new one.
--
-- Scope is unchanged from 0112: role IN ('user','assistant') rows whose
-- `agent_session` exists. (0074 also indexed orphaned messages, but search
-- always joined the ctx table, so they were never found.)
--
-- The insert trigger first clears rows for the same message id: an
-- `INSERT OR REPLACE` deletes the old row without firing delete triggers.
-- Both insert paths also delete any full-text row already at the new search
-- id before writing it: this FTS5 table silently merges a duplicate rowid,
-- so a stale row left by a partial restore would otherwise attach its words
-- to the new message. search_id has no AUTOINCREMENT, so the newest id is
-- reused after a delete; the delete triggers clear its rows first.
--
-- The text expression is the one in 0074 and `agent_repo::MESSAGE_FTS_TEXT_SQL`;
-- keep them in sync.

DROP TRIGGER agent_message_fts_after_insert;
DROP TRIGGER agent_message_fts_after_delete;
DROP TRIGGER agent_message_fts_after_update;
DROP TRIGGER agent_message_search_ctx_after_insert;
DROP TRIGGER agent_message_search_ctx_after_delete;
DROP TRIGGER agent_message_search_ctx_after_update;
DROP TABLE agent_message_search_ctx;
DROP TABLE agent_message_fts;

CREATE TABLE agent_message_search_ctx (
  search_id    INTEGER PRIMARY KEY,
  message_id   TEXT NOT NULL UNIQUE,  -- agent_message.id
  agent_id     TEXT NOT NULL,
  workspace_id TEXT NOT NULL,
  role         TEXT NOT NULL
);

CREATE VIRTUAL TABLE agent_message_fts USING fts5(
  text,
  content='',
  contentless_delete=1,
  tokenize='porter unicode61'
);

CREATE TRIGGER agent_message_search_after_insert AFTER INSERT ON agent_message
BEGIN
  DELETE FROM agent_message_fts WHERE rowid =
    (SELECT search_id FROM agent_message_search_ctx WHERE message_id = new.id);
  DELETE FROM agent_message_search_ctx WHERE message_id = new.id;
  INSERT INTO agent_message_search_ctx(message_id, agent_id, workspace_id, role)
  SELECT new.id, new.agent_id, s.workspace_id, new.role
  FROM agent_session s
  WHERE s.id = new.agent_id AND new.role IN ('user', 'assistant');
  DELETE FROM agent_message_fts WHERE rowid =
    (SELECT search_id FROM agent_message_search_ctx WHERE message_id = new.id);
  INSERT INTO agent_message_fts(rowid, text)
  SELECT c.search_id,
    CASE
      WHEN json_valid(new.content) = 0 THEN new.content
      WHEN json_type(new.content) = 'text' THEN new.content ->> '$'
      WHEN json_type(new.content) = 'array' THEN COALESCE(
        (SELECT group_concat(new.content ->> (je.fullkey || '.text'), ' ' ORDER BY je.key)
           FROM json_each(new.content) AS je
          WHERE json_type(new.content, je.fullkey || '.text') = 'text'),
        '')
      ELSE json(new.content)
    END
  FROM agent_message_search_ctx c WHERE c.message_id = new.id;
END;

CREATE TRIGGER agent_message_search_after_delete AFTER DELETE ON agent_message
WHEN old.role IN ('user', 'assistant')
BEGIN
  DELETE FROM agent_message_fts WHERE rowid =
    (SELECT search_id FROM agent_message_search_ctx WHERE message_id = old.id);
  DELETE FROM agent_message_search_ctx WHERE message_id = old.id;
END;

-- Fires on `id` too, so a rewritten id cannot strand its search rows.
CREATE TRIGGER agent_message_search_after_update
AFTER UPDATE OF id, agent_id, role, content ON agent_message
BEGIN
  DELETE FROM agent_message_fts WHERE rowid =
    (SELECT search_id FROM agent_message_search_ctx WHERE message_id = old.id);
  DELETE FROM agent_message_search_ctx
  WHERE message_id = old.id
    AND (old.id IS NOT new.id OR old.agent_id IS NOT new.agent_id OR old.role IS NOT new.role);
  INSERT INTO agent_message_search_ctx(message_id, agent_id, workspace_id, role)
  SELECT new.id, new.agent_id, s.workspace_id, new.role
  FROM agent_session s
  WHERE s.id = new.agent_id AND new.role IN ('user', 'assistant')
    AND NOT EXISTS (SELECT 1 FROM agent_message_search_ctx WHERE message_id = new.id);
  DELETE FROM agent_message_fts WHERE rowid =
    (SELECT search_id FROM agent_message_search_ctx WHERE message_id = new.id);
  INSERT INTO agent_message_fts(rowid, text)
  SELECT c.search_id,
    CASE
      WHEN json_valid(new.content) = 0 THEN new.content
      WHEN json_type(new.content) = 'text' THEN new.content ->> '$'
      WHEN json_type(new.content) = 'array' THEN COALESCE(
        (SELECT group_concat(new.content ->> (je.fullkey || '.text'), ' ' ORDER BY je.key)
           FROM json_each(new.content) AS je
          WHERE json_type(new.content, je.fullkey || '.text') = 'text'),
        '')
      ELSE json(new.content)
    END
  FROM agent_message_search_ctx c WHERE c.message_id = new.id;
END;

-- One pass over existing messages inside the migration transaction. The
-- old index is not reused: it may already be out of step with the rowids.
-- Rowid order keeps the insertion-order tiebreak of the ranking query.
INSERT INTO agent_message_search_ctx(message_id, agent_id, workspace_id, role)
SELECT m.id, m.agent_id, s.workspace_id, m.role
FROM agent_message m
JOIN agent_session s ON s.id = m.agent_id
WHERE m.role IN ('user', 'assistant')
ORDER BY m.rowid;

INSERT INTO agent_message_fts(rowid, text)
SELECT c.search_id,
  CASE
    WHEN json_valid(m.content) = 0 THEN m.content
    WHEN json_type(m.content) = 'text' THEN m.content ->> '$'
    WHEN json_type(m.content) = 'array' THEN COALESCE(
      (SELECT group_concat(m.content ->> (je.fullkey || '.text'), ' ' ORDER BY je.key)
         FROM json_each(m.content) AS je
        WHERE json_type(m.content, je.fullkey || '.text') = 'text'),
      '')
    ELSE json(m.content)
  END
FROM agent_message_search_ctx c
JOIN agent_message m ON m.id = c.message_id;
