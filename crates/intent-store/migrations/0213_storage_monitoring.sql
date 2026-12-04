-- Periodic volume disk-space samples and prioritized cleanup audit log (§5.61).

CREATE TABLE IF NOT EXISTS disk_space_sample (
    sampled_at TEXT PRIMARY KEY,
    available_bytes INTEGER NOT NULL,
    total_bytes INTEGER NOT NULL,
    mount_point TEXT
);

CREATE TABLE IF NOT EXISTS storage_cleanup_log (
    id TEXT PRIMARY KEY,
    deleted_at TEXT NOT NULL,
    path TEXT NOT NULL,
    category TEXT NOT NULL,
    tier INTEGER NOT NULL,
    bytes_freed INTEGER NOT NULL,
    trigger TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_storage_cleanup_log_deleted_at
    ON storage_cleanup_log (deleted_at DESC);
