// Vendored from @intent-hq/apps (intent-hq/intent-apps). Do not edit: run `npm run sync-template`.
/**
 * Types and constants of the Intent apps contract (protocol §5.60,
 * docs/protocol/methods/apps.md in intent-hq/intent). Keep in step with it.
 */
export const BRIDGE_VERSION = 1;
export const MANIFEST_VERSION = 1;
export const MANIFEST_FILE = "intent-app.json";
/** Detached signature file at the bundle root. Excluded from the bundle hash; not a bundle file. */
export const SIGNATURE_FILE = "intent-app.sig";
export const SIGNATURE_VERSION = 1;
/** Content-Security-Policy on every `intent-app://` response. */
export const APP_CSP = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; media-src 'self' data: blob:; connect-src 'none'; object-src 'none'; frame-src 'none'; worker-src 'self'; base-uri 'none'; form-action 'none'";
/** Level 2 features. `workspaceRead` is M2 (`intentAppsWorkspaceRead: 1`); the last three are M3 (`intentAppsPrivileged: 1`). */
export const LEVEL2_FEATURES = [
    "notifications",
    "models",
    "workspaceRead",
    "globalShortcuts",
    "alwaysOnTop",
    "clipboardWrite",
    "openExternal",
    "tray",
];
/** Level 3 features (M3, `intentAppsPrivileged: 1`). */
export const LEVEL3_FEATURES = ["network", "exec", "fsRead", "fsWrite", "clipboardRead", "secrets"];
/** Every manifest feature, in the order of the contract's feature table. */
export const FEATURES = [...LEVEL2_FEATURES, ...LEVEL3_FEATURES];
/** Features that need `intentAppsPrivileged: 1` (from `clipboardWrite` down in the feature table). */
export const PRIVILEGED_FEATURES = [
    "clipboardWrite",
    "openExternal",
    "tray",
    ...LEVEL3_FEATURES,
];
/** Features that need an explicit scope in the manifest. */
export const SCOPED_FEATURES = ["network", "exec", "fsRead", "fsWrite", "secrets"];
/** Names reserved for M2: `invalid-manifest` until a docs change defines them. */
export const RESERVED_FEATURES = ["mcp", "agentTasks"];
export const LIMITS = {
    maxFiles: 2000,
    maxFileBytes: 16 * 1024 * 1024,
    maxTotalBytes: 64 * 1024 * 1024,
    maxManifestBytes: 64 * 1024,
    maxSignatureBytes: 16 * 1024,
    maxUrlChars: 2048,
    maxPathBytes: 512,
    storage: {
        maxKeyBytes: 256,
        maxValueBytes: 256 * 1024,
        quotaBytes: 10 * 1024 * 1024,
        listDefaultLimit: 100,
        listMaxLimit: 1000,
    },
    notify: {
        maxTitleChars: 128,
        maxBodyChars: 1024,
        maxTagChars: 64,
        perWindow: 10,
        windowMs: 60_000,
    },
    complete: {
        maxPromptChars: 200_000,
        maxSystemChars: 50_000,
        minTimeoutMs: 1000,
        maxTimeoutMs: 300_000,
        defaultTimeoutMs: 120_000,
        maxInFlight: 2,
        inFlightRetryAfterMs: 1000,
    },
    shortcuts: {
        maxPerApp: 10,
    },
    workspaces: {
        listDefaultLimit: 50,
        listMaxLimit: 200,
        maxInFlight: 4,
        perWindow: 60,
        windowMs: 60_000,
    },
    scopes: {
        maxOrigins: 64,
        maxCommands: 64,
        maxFsEntries: 32,
        maxSecretNames: 16,
        maxHostChars: 253,
        maxCommandNameChars: 255,
        maxPathBytes: 4096,
        maxPicksPerList: 8,
    },
    network: {
        maxUrlChars: 8192,
        maxHeaders: 64,
        maxHeaderBytes: 32 * 1024,
        maxBodyBytes: 16 * 1024 * 1024,
        maxSecretHeaders: 16,
        maxRedirects: 5,
        minTimeoutMs: 1000,
        maxTimeoutMs: 60_000,
        defaultTimeoutMs: 30_000,
        maxResponseBytes: 16 * 1024 * 1024,
        maxInFlight: 4,
        perWindow: 60,
        windowMs: 60_000,
    },
    exec: {
        maxArgs: 1024,
        maxArgBytes: 32 * 1024,
        maxEnv: 128,
        maxEnvValueBytes: 32 * 1024,
        maxSecretEnv: 16,
        maxStdinBytes: 1024 * 1024,
        maxOutputBytes: 1024 * 1024,
        minTimeoutMs: 1000,
        maxTimeoutMs: 120_000,
        defaultTimeoutMs: 30_000,
        maxInFlight: 2,
        inFlightRetryAfterMs: 1000,
        promptTimeoutMs: 5 * 60_000,
        maxPromptDescriptionChars: 2048,
    },
    fs: {
        maxReadBytes: 16 * 1024 * 1024,
        maxWriteBytes: 16 * 1024 * 1024,
        listDefaultLimit: 200,
        listMaxLimit: 1000,
        maxInFlight: 8,
        maxGrantsPerSession: 64,
        maxPickedFiles: 64,
    },
    secrets: {
        maxReasonChars: 280,
        maxValueBytes: 8192,
        maxPendingRequests: 4,
    },
    clipboard: {
        maxTextBytes: 1024 * 1024,
    },
    openExternal: {
        maxMailtoChars: 2048,
        perWindow: 10,
        windowMs: 60_000,
    },
    tray: {
        maxTitleChars: 32,
        maxTooltipChars: 128,
        maxMenuItems: 32,
        maxItemIdChars: 64,
    },
};
/** HTTP methods a `network` scope may list. */
export const HTTP_METHODS = ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"];
export const DEFAULT_NETWORK_METHODS = ["GET", "HEAD"];
/** `exec.cwdMode`, narrowest first. */
export const CWD_MODES = ["temp", "approved-dirs", "any"];
export const OPEN_EXTERNAL_SCHEMES = ["https", "mailto"];
export const DEFAULT_OPEN_EXTERNAL_SCHEMES = ["https"];
/** An `fs` list entry the user fills in with the native folder picker. Never stored in a grant. */
export const USER_PICK = "$USER_PICK";
/** A secret binding `commands` entry for `shell: true` calls. */
export const SHELL_BINDING = "$SHELL";
export const RISK_FLAGS = [
    "exec-any-command",
    "exec-cwd-any",
    "exec-shell",
    "fs-sensitive",
    "fs-write-broad",
    "network-any-origin",
    "network-private",
];
export const BRIDGE_EVENTS = ["shortcut", "session-ended", "tray-action", "secrets-changed"];
/** Bridge call names (the `call` of the `intent-app:invoke` IPC message). */
export const BRIDGE_CALLS = [
    "app.info",
    "storage.get",
    "storage.set",
    "storage.delete",
    "storage.list",
    "notifications.show",
    "models.list",
    "models.complete",
    "workspaces.list",
    "workspaces.get",
    "window.setAlwaysOnTop",
    "window.close",
    "shortcuts.register",
    "shortcuts.unregister",
    "shortcuts.unregisterAll",
    "network.fetch",
    "exec.run",
    "fs.stat",
    "fs.list",
    "fs.read",
    "fs.write",
    "fs.mkdir",
    "fs.delete",
    "fs.pickDirectory",
    "fs.pickFiles",
    "clipboard.writeText",
    "clipboard.readText",
    "secrets.list",
    "secrets.request",
    "os.openExternal",
    "tray.set",
];
/** The IPC channels between the app preload and the host main process. */
export const IPC_CHANNELS = {
    invoke: "intent-app:invoke",
    event: "intent-app:event",
};
