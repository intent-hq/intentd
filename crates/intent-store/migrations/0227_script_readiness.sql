-- Service readiness contract (`scriptReadiness: 1`, intent-hq/intent#4256):
-- at most one of a loopback health URL or a literal output pattern, only on
-- service scripts. Existing rows have no contract (NULL); readiness results
-- are runtime-only and never stored.
ALTER TABLE script ADD COLUMN health_url TEXT;
ALTER TABLE script ADD COLUMN ready_pattern TEXT;
