// Vendored from @intent-hq/apps (intent-hq/intent-apps). Do not edit: run `npm run sync-template`.
/**
 * Risk tier and critical flags (contract "Risk tiers", M3). The daemon
 * computes `App.risk` from the requested permissions, and `app.approve`
 * computes the same flags from the granted scopes. This helper gives the
 * same results; the shared vectors are in test-vectors/risk.json.
 */
import { DEFAULT_OPEN_EXTERNAL_SCHEMES, LEVEL3_FEATURES, USER_PICK, } from "./types.js";
/** Sensitive paths, relative to the home directory. `Library/Keychains` is macOS only. */
export const SENSITIVE_HOME_PATHS = [
    ".ssh",
    ".aws",
    ".gnupg",
    ".kube",
    ".azure",
    ".docker",
    ".config/gcloud",
    ".netrc",
    ".git-credentials",
    ".npmrc",
    ".pypirc",
];
export const SENSITIVE_HOME_PATHS_MAC = ["Library/Keychains"];
function splitPath(p, windows) {
    const s = windows ? p.replace(/\\/g, "/").toLowerCase() : p;
    return s.split("/").filter((x) => x !== "" && x !== ".");
}
/** Normalize an entry (after `~` expansion) to comparable segments, or null when it cannot be judged. */
function key(entry, opts) {
    const windows = opts.platform === "windows";
    if (entry === "~" || entry.startsWith("~/")) {
        if (opts.home === undefined)
            return null;
        return { segs: [...splitPath(opts.home, windows), ...splitPath(entry.slice(1), windows)] };
    }
    return { segs: splitPath(entry, windows) };
}
function isPrefix(a, b) {
    return a.length <= b.length && a.every((s, i) => s === b[i]);
}
function sensitiveKeys(opts) {
    if (opts.home === undefined)
        return [];
    const windows = opts.platform === "windows";
    const home = splitPath(opts.home, windows);
    const rel = [...SENSITIVE_HOME_PATHS, ...(opts.platform === "mac" ? SENSITIVE_HOME_PATHS_MAC : [])];
    return rel.map((r) => [...home, ...splitPath(r, windows)]);
}
/** True when `entry` (after `~` expansion) is a sensitive path or inside one. */
export function isSensitivePath(entry, opts = {}) {
    let k = key(entry, opts);
    if (k === null) {
        // No home: judge "~/<sensitive>" entries by their relative part.
        if (!entry.startsWith("~/"))
            return false;
        k = { segs: ["~", ...splitPath(entry.slice(2), opts.platform === "windows")] };
        const rel = [...SENSITIVE_HOME_PATHS, ...(opts.platform === "mac" ? SENSITIVE_HOME_PATHS_MAC : [])];
        return rel.some((r) => isPrefix(["~", ...splitPath(r, opts.platform === "windows")], k.segs));
    }
    return sensitiveKeys(opts).some((s) => isPrefix(s, k.segs));
}
/** True when a write entry is the home directory, an ancestor of it, or a root (`/`, a drive root). */
export function isBroadWritePath(entry, opts = {}) {
    const windows = opts.platform === "windows";
    if (entry === "~" || entry === "~/" || /^~\/+$/.test(entry))
        return true;
    const k = key(entry, opts);
    if (k === null)
        return false;
    if (k.segs.length === 0)
        return true; // "/"
    if (/^[A-Za-z]:[\\/]*$/.test(entry))
        return true; // a drive root
    if (opts.home === undefined)
        return false;
    return isPrefix(k.segs, splitPath(opts.home, windows));
}
/** The critical flags of a set of scopes (requested or granted), sorted. */
export function riskFlags(scopes, opts = {}) {
    const flags = new Set();
    const n = scopes.network;
    if (n !== undefined) {
        if (n.origins.length === 1 && n.origins[0] === "*")
            flags.add("network-any-origin");
        if (n.allowPrivateNet === true)
            flags.add("network-private");
    }
    const e = scopes.exec;
    if (e !== undefined) {
        if (e.commands.length === 1 && e.commands[0] === "*")
            flags.add("exec-any-command");
        if (e.allowShell === true)
            flags.add("exec-shell");
        if (e.cwdMode === "any")
            flags.add("exec-cwd-any");
    }
    const f = scopes.fs;
    if (f !== undefined) {
        for (const w of f.write ?? []) {
            if (w !== USER_PICK && isBroadWritePath(w, opts))
                flags.add("fs-write-broad");
        }
        for (const p of [...(f.read ?? []), ...(f.write ?? [])]) {
            if (p !== USER_PICK && isSensitivePath(p, opts))
                flags.add("fs-sensitive");
        }
    }
    return [...flags].sort();
}
/**
 * `App.risk` from the requested permissions: `critical` with any critical
 * flag, else `scoped` with any level 3 feature or a non-default
 * `openExternal` scope, else `standard`.
 */
export function computeRisk(permissions, opts = {}) {
    const scopes = permissions.scopes ?? {};
    const flags = riskFlags(scopes, opts);
    if (flags.length > 0)
        return { tier: "critical", flags };
    const level3 = permissions.features.some((f) => LEVEL3_FEATURES.includes(f));
    const schemes = scopes.openExternal?.schemes;
    const nonDefaultOpen = schemes !== undefined &&
        !(schemes.length === DEFAULT_OPEN_EXTERNAL_SCHEMES.length && DEFAULT_OPEN_EXTERNAL_SCHEMES.every((s) => schemes.includes(s)));
    return { tier: level3 || nonDefaultOpen ? "scoped" : "standard", flags: [] };
}
/**
 * The default `executionPolicy` of an approval (contract "Approving scopes"):
 * null without an exec grant, `prompt-each-time` when the granted exec scope
 * has `exec-any-command` or `exec-shell`, else `auto`.
 */
export function defaultExecutionPolicy(granted) {
    const e = granted.exec;
    if (e === undefined)
        return null;
    const anyCommand = e.commands.length === 1 && e.commands[0] === "*";
    return { exec: anyCommand || e.allowShell === true ? "prompt-each-time" : "auto" };
}
