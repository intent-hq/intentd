-- Event subscription catch-up cursor (Jobs slice 4s): tracks the highest
-- stored event seq delivered to the subscriber so startup catch-up can replay
-- durable events missed across a crash or takeover. Existing rows are seeded
-- to the current log head so an upgrade does not replay historical events.
ALTER TABLE event_subscription ADD COLUMN delivered_seq INTEGER NOT NULL DEFAULT 0;

UPDATE event_subscription
SET delivered_seq = COALESCE((SELECT MAX(rowid) FROM event), 0);
