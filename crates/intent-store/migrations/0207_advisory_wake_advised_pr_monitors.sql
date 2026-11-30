-- The PR monitor ids the parent's monitoring-idle advisories covered in the
-- current wait (a JSON array of monitor ids). A later monitoring idle advises
-- again only when the child holds an active PR monitor outside this set.
-- NULL on rows written before this column: the next idle records the current
-- set without an advisory.
ALTER TABLE advisory_wake_delivery ADD COLUMN advised_pr_monitor_ids TEXT;
