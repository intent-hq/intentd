-- Intent apps M3 audit log (PROTOCOL §5.60 "Audit log", Labs). One row per
-- privileged app call, prompt answer, path grant, secret provide / forget
-- (name only, never a value) and approval change. `id` is time-ordered
-- (`aud_` + fixed-width hex of the millisecond clock and a counter), so
-- `ORDER BY id DESC` is newest first and a cursor is the last id. The
-- service keeps 30 days and at most 10000 rows per app; uninstall deletes
-- the app's rows.
CREATE TABLE IF NOT EXISTS intent_app_audit (
    app_id TEXT NOT NULL,
    id TEXT NOT NULL,
    at TEXT NOT NULL,
    entry_json TEXT NOT NULL,
    PRIMARY KEY (app_id, id)
);

-- The non-secret index of app secret names whose value is in the OS
-- credential store (PROTOCOL §5.60 "Secret storage"): `provided` is answered
-- from it without a store read, and uninstall finds every item to delete.
-- `pending_delete` = 1 marks an item whose delete has not been confirmed by
-- the store yet ("Deletes that cannot finish"): it is never read or injected,
-- the delete is retried, and the row goes only after the store confirms
-- (uninstall keeps such rows). Never holds a value.
CREATE TABLE IF NOT EXISTS intent_app_secret_index (
    app_id TEXT NOT NULL,
    name TEXT NOT NULL,
    pending_delete INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (app_id, name)
);
