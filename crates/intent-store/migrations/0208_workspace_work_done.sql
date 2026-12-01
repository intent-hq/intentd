-- Declared "work is done" flag (PROTOCOL §5.1 `Workspace.workDone`): 1 feeds
-- the `complete` displayStatus rung while the workspace has no counted tasks.
-- Off (0) by default. Additive only: 0 for every existing row, so an older
-- daemon ignores it.
ALTER TABLE workspace ADD COLUMN work_done INTEGER NOT NULL DEFAULT 0;
