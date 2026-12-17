// Vendored from @intent-hq/apps (intent-hq/intent-apps). Do not edit: run `npm run sync-template`.
import { IntentError, toIntentError } from "./errors.js";
import { createMockBridge } from "./mock.js";
import { base64ToBytes, textToBase64 } from "./base64.js";
import { BRIDGE_CALLS, BRIDGE_VERSION } from "./types.js";
function globalBridge() {
    return globalThis.intent;
}
/** True when the app host injected `window.intent`. */
export function hasBridge() {
    const b = globalBridge();
    return b !== null && typeof b === "object";
}
function wrapAsync(fn) {
    return async (...a) => {
        try {
            return await fn(...a);
        }
        catch (e) {
            throw toIntentError(e);
        }
    };
}
/**
 * Wrap each method of a bridge group. Trailing `undefined` arguments are
 * dropped, so the host sees `storage.list()` and not `storage.list(undefined)`.
 * A group the host does not have (an older host) rejects with `not-supported`.
 */
function wrapGroup(b, name, methods) {
    const out = {};
    for (const m of methods) {
        out[m] = wrapAsync(async (...a) => {
            const g = b[name];
            const fn = g?.[m];
            if (typeof fn !== "function")
                throw new IntentError("not-supported", `intent.${name}.${m} is not supported by this host`);
            while (a.length > 0 && a[a.length - 1] === undefined)
                a.pop();
            return fn.apply(g, a);
        });
    }
    return out;
}
/** Bridge call names by group: `{ storage: ["get", "set", …], … }`. */
const GROUPS = {};
for (const call of BRIDGE_CALLS) {
    const [g, m] = call.split(".");
    (GROUPS[g] ??= []).push(m);
}
/** Wrap a bridge object (host or mock) as an `IntentClient`. */
export function wrapBridge(bridge, isMock = false) {
    if (bridge.bridgeVersion !== BRIDGE_VERSION) {
        throw new IntentError("not-supported", `Unsupported bridge version ${String(bridge.bridgeVersion)}`);
    }
    const b = bridge;
    const g = (k) => wrapGroup(b, k, GROUPS[k]);
    const fs = g("fs");
    const readText = async (path) => {
        const chunks = [];
        let offset = 0;
        for (;;) {
            const r = await fs.read(path, offset === 0 ? undefined : { offset });
            const bytes = base64ToBytes(r.contentBase64);
            chunks.push(bytes);
            offset += r.bytesRead;
            if (r.eof || r.bytesRead === 0)
                break;
        }
        const all = new Uint8Array(chunks.reduce((n, c) => n + c.length, 0));
        let i = 0;
        for (const c of chunks) {
            all.set(c, i);
            i += c.length;
        }
        return new TextDecoder("utf-8").decode(all);
    };
    return {
        bridgeVersion: BRIDGE_VERSION,
        isMock,
        mock: isMock ? (bridge.mock ?? null) : null,
        app: g("app"),
        storage: g("storage"),
        notifications: g("notifications"),
        models: g("models"),
        workspaces: g("workspaces"),
        window: g("window"),
        shortcuts: g("shortcuts"),
        network: g("network"),
        exec: g("exec"),
        fs: {
            ...fs,
            readText: wrapAsync(readText),
            writeText: wrapAsync((path, text, opts) => opts === undefined ? fs.write(path, textToBase64(text)) : fs.write(path, textToBase64(text), opts)),
        },
        clipboard: g("clipboard"),
        secrets: g("secrets"),
        os: g("os"),
        tray: g("tray"),
        on(type, listener) {
            try {
                return b.on(type, listener);
            }
            catch (e) {
                throw toIntentError(e);
            }
        },
    };
}
let cached = null;
/**
 * Get the `window.intent` client. Inside the Intent app host this wraps the
 * injected bridge; in a plain browser it falls back to the mock bridge
 * (unless `mock: "never"`). The first call decides; later calls return the
 * same client.
 */
export function connect(opts = {}) {
    if (cached !== null)
        return cached;
    const mode = opts.mock ?? "auto";
    if (mode !== "always" && hasBridge()) {
        cached = wrapBridge(globalBridge(), false);
    }
    else if (mode === "never") {
        throw new IntentError("not-supported", "window.intent is missing: open this app in Intent");
    }
    else {
        if (mode === "auto") {
            console.warn("[intent] window.intent is missing; using the mock bridge (plain browser).");
        }
        cached = wrapBridge(createMockBridge(opts.mockOptions), true);
    }
    return cached;
}
/** Forget the cached client (tests). */
export function resetConnection() {
    cached = null;
}
