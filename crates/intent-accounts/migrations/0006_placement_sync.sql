-- A tenant whose status the tenant database's placement row does not show
-- yet. Suspending a tenant sets it in the same transaction; the provisioner
-- moves the tenant's `tenant_placement` row to match (so servers stop
-- serving it), then clears it. The tenant database is another database, so
-- the two cannot change in one transaction.
ALTER TABLE tenant ADD COLUMN placement_pending boolean NOT NULL DEFAULT false;
CREATE INDEX tenant_placement_pending ON tenant (id) WHERE placement_pending;
