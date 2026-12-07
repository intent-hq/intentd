-- The PRs the parent's monitoring-idle advisories covered in the current
-- wait (a JSON array of `owner/repo#number` keys). A later monitoring idle
-- advises again only when the child monitors a PR outside this set. NULL on
-- rows written before this column: the next idle records the current set
-- without an advisory.
ALTER TABLE advisory_wake_delivery ADD COLUMN advised_prs TEXT;
