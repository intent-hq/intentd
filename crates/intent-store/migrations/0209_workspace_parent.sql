-- Workspace lineage (PROTOCOL §5.1 "Workspace lineage",
-- `Workspace.parentWorkspaceId`): the workspace this one started from.
-- Written only at insert (`workspace.create { parentWorkspaceId }`) and never
-- updated. No foreign key: deleting a parent leaves its children's value, and
-- readers treat an id naming no workspace as no parent. NULL for every
-- existing row, so an older daemon ignores it.
ALTER TABLE workspace ADD COLUMN parent_workspace_id TEXT;
CREATE INDEX idx_workspace_parent ON workspace(parent_workspace_id)
  WHERE parent_workspace_id IS NOT NULL;
