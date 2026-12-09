-- Slice 4b: persist the monitor's last queued `changed` wake so
-- queued-wake replacement survives daemon restarts and owner takeovers.
ALTER TABLE pr_monitor ADD COLUMN queued_wake_message_id TEXT;
ALTER TABLE pr_monitor ADD COLUMN queued_wake_baseline TEXT;
