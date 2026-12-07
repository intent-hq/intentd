-- The shared forge-call budget (`forge_budget_repo.rs`): one row per forge
-- instance (forge_key '<provider>:<instance base URL>'), a token bucket
-- every background forge job draws from, the rate-limit pause and the last
-- quota probe. The same columns as the Postgres table, without tenant_id;
-- times are Unix milliseconds. tokens may go negative after an overrun.
CREATE TABLE forge_budget (
    forge_key TEXT NOT NULL PRIMARY KEY,
    tokens REAL NOT NULL,
    refilled_at INTEGER NOT NULL,
    paused_until INTEGER,
    pause_early_lift INTEGER NOT NULL DEFAULT 1,
    probed_at INTEGER,
    probe_claimed_at INTEGER,
    probe_remaining INTEGER,
    probe_limit INTEGER,
    probe_reset_at INTEGER,
    updated_at INTEGER NOT NULL
);
