// Vendored from @intent-hq/apps (intent-hq/intent-apps). Do not edit: run `npm run sync-template`.
/**
 * The M3 part of the mock bridge: network, exec, fs, clipboard, secrets,
 * openExternal and tray, with the contract's scope checks and denial codes.
 *
 * It never does real network, process, clipboard or file access. Network
 * answers come from `options.fetch`, process answers from `options.exec`, and
 * files live in an in-memory file system (`options.files`). Without a handler a
 * call fails like a dead network (`network-error`) or a missing program
 * (`command-not-found`).
 */
import { base64ToBytes, bytesToBase64 } from "./base64.js";
import { IntentError } from "./errors.js";
import { httpsUrlProblem } from "./manifest.js";
import { bundlePathProblem, charCount, compareUtf8, PRINTABLE_ASCII_RE, utf8, utf8Length } from "./paths.js";
import { isSensitivePath } from "./risk.js";
import { effectiveBinding, originMatches } from "./scopes.js";
import { HTTP_METHODS, LIMITS, SHELL_BINDING, USER_PICK, } from "./types.js";
function invalidParams(detail) {
    return new IntentError("invalid-params", detail, { detail });
}
function scopeDenied(detail) {
    return new IntentError("scope-denied", detail, { detail });
}
function outsideRoot(path, reason) {
    return new IntentError("path-outside-root", reason === "blocked" ? `${path} is blocked` : `${path} is outside every granted root`, { reason, path });
}
function isPlain(v) {
    return v !== null && typeof v === "object" && !Array.isArray(v);
}
function int(v, name, min, max, dflt) {
    if (v === undefined)
        return dflt;
    if (typeof v !== "number" || !Number.isInteger(v) || v < min || v > max) {
        throw invalidParams(`${name} must be an integer ${min}–${max}`);
    }
    return v;
}
const HTTP_TOKEN_RE = /^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/;
const FORBIDDEN_HEADERS = new Set(["host", "content-length", "connection", "keep-alive", "transfer-encoding", "te", "upgrade", "trailer"]);
const ENV_NAME_RE = /^[A-Za-z_][A-Za-z0-9_]{0,127}$/;
const SECRET_TEMPLATE_RE = /\{\{([^{}]*)\}\}/g;
function forbiddenHeader(name) {
    const n = name.toLowerCase();
    return FORBIDDEN_HEADERS.has(n) || n.startsWith("proxy-");
}
function forbiddenEnv(name) {
    return (name === "LD_PRELOAD" ||
        name === "LD_LIBRARY_PATH" ||
        name === "LD_AUDIT" ||
        name.startsWith("DYLD_") ||
        name === "NODE_OPTIONS" ||
        name === "ELECTRON_RUN_AS_NODE" ||
        name.startsWith("INTENTD_") ||
        name.startsWith("INTENT_"));
}
// ---- private network ranges ----
function ipv4ToInt(a) {
    const m = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(a);
    if (m === null)
        return null;
    const parts = m.slice(1).map(Number);
    if (parts.some((p) => p > 255))
        return null;
    return ((parts[0] << 24) >>> 0) + (parts[1] << 16) + (parts[2] << 8) + parts[3];
}
function inV4(ip, base, bits) {
    const b = ipv4ToInt(base);
    const mask = bits === 0 ? 0 : (~0 << (32 - bits)) >>> 0;
    return (ip & mask) >>> 0 === (b & mask) >>> 0;
}
function blockedV4(ip) {
    return (inV4(ip, "127.0.0.0", 8) ||
        inV4(ip, "0.0.0.0", 8) ||
        inV4(ip, "10.0.0.0", 8) ||
        inV4(ip, "172.16.0.0", 12) ||
        inV4(ip, "192.168.0.0", 16) ||
        inV4(ip, "100.64.0.0", 10) ||
        inV4(ip, "169.254.0.0", 16) ||
        inV4(ip, "224.0.0.0", 4) ||
        ip === 0xffffffff);
}
/** Expand an IPv6 address (no brackets) to 8 groups, or null. Handles an embedded IPv4 tail. */
function ipv6Groups(a) {
    let s = a.toLowerCase();
    const zone = s.indexOf("%");
    if (zone >= 0)
        s = s.slice(0, zone);
    let tail = [];
    const v4 = /(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})$/.exec(s);
    if (v4 !== null) {
        const n = ipv4ToInt(v4[1]);
        if (n === null)
            return null;
        tail = [n >>> 16, n & 0xffff];
        s = s.slice(0, -v4[1].length) + (s.endsWith("::" + v4[1]) ? "" : "0");
        if (s.endsWith(":0"))
            s = s.slice(0, -2);
    }
    const halves = s.split("::");
    if (halves.length > 2)
        return null;
    const parse = (x) => (x === "" ? [] : x.split(":").map((g) => (/^[0-9a-f]{1,4}$/.test(g) ? parseInt(g, 16) : NaN)));
    const head = parse(halves[0]);
    const rest = halves.length === 2 ? parse(halves[1]) : [];
    const total = 8 - tail.length;
    let groups;
    if (halves.length === 2) {
        const fill = total - head.length - rest.length;
        if (fill < 0)
            return null;
        groups = [...head, ...new Array(fill).fill(0), ...rest];
    }
    else
        groups = head;
    groups = [...groups, ...tail];
    if (groups.length !== 8 || groups.some((g) => Number.isNaN(g)))
        return null;
    return groups;
}
/** True when the address is loopback, unspecified, private, shared, link-local, multicast or broadcast. */
export function isBlockedAddress(address) {
    const v4 = ipv4ToInt(address);
    if (v4 !== null)
        return blockedV4(v4);
    const g = ipv6Groups(address.replace(/^\[|\]$/g, ""));
    if (g === null)
        return true; // unknown form: refuse
    const zeroHead = g.slice(0, 5).every((x) => x === 0);
    if (zeroHead && (g[5] === 0xffff || g[5] === 0)) {
        // IPv4-mapped (::ffff:a.b.c.d) or IPv4-compatible (::a.b.c.d), also :: and ::1
        if (g[5] === 0 && g[6] === 0 && (g[7] === 0 || g[7] === 1))
            return true;
        return blockedV4(((g[6] << 16) >>> 0) + g[7]);
    }
    if ((g[0] & 0xfe00) === 0xfc00)
        return true; // fc00::/7
    if ((g[0] & 0xffc0) === 0xfe80)
        return true; // fe80::/10
    if ((g[0] & 0xff00) === 0xff00)
        return true; // multicast
    return false;
}
function defaultResolve(host) {
    if (host.startsWith("["))
        return [host.slice(1, -1)];
    if (ipv4ToInt(host) !== null)
        return [host];
    if (host === "localhost" || host.endsWith(".localhost"))
        return ["127.0.0.1", "::1"];
    return ["198.51.100.7"];
}
function parentOf(p) {
    if (p === "/")
        return "/";
    const i = p.lastIndexOf("/");
    return i <= 0 ? "/" : p.slice(0, i);
}
function joinPath(dir, name) {
    return dir === "/" ? `/${name}` : `${dir}/${name}`;
}
/** `a` is `b` or inside it. */
function within(a, b) {
    return a === b || b === "/" || a.startsWith(b + "/");
}
function iso(ms) {
    return new Date(ms).toISOString();
}
/** Lexical normalization of an absolute POSIX path ("." and ".." resolved; used for config paths). */
function normalizeAbs(p) {
    const out = [];
    for (const s of p.split("/")) {
        if (s === "" || s === ".")
            continue;
        if (s === "..")
            out.pop();
        else
            out.push(s);
    }
    return "/" + out.join("/");
}
export function createPrivileged(ctx, o) {
    const home = normalizeAbs(o.home ?? "/home/mock");
    const blocked = (o.blockedPaths ?? [`${home}/.intent`, `${home}/.config/intent`, `${home}/.local/state/intent`]).map(normalizeAbs);
    const granted = ctx.granted;
    const pickFn = o.pick ?? (() => null);
    const vfs = new Map();
    const t0 = ctx.now();
    vfs.set("/", { type: "directory", mtime: t0, ctime: t0 });
    const mkdirs = (dir, t) => {
        if (vfs.has(dir))
            return;
        mkdirs(parentOf(dir), t);
        vfs.set(dir, { type: "directory", mtime: t, ctime: t });
    };
    const putFile = (path, content) => {
        const p = normalizeAbs(path);
        const t = ctx.now();
        mkdirs(parentOf(p), t);
        if (content === null)
            mkdirs(p, t);
        else
            vfs.set(p, { type: "file", data: typeof content === "string" ? utf8(content) : new Uint8Array(content), mtime: t, ctime: t });
    };
    mkdirs(home, t0);
    for (const [p, c] of Object.entries(o.files ?? {}))
        putFile(p, c);
    const pathGrants = [];
    const prompts = new Map();
    /** Provided values, and whether each is in the (fake) credential store. */
    const secretValues = new Map();
    const persistedNames = new Set();
    let storeAvailable = (o.secretStore ?? "available") === "available";
    const secretRequests = [];
    const grantedNames = () => granted?.secrets?.names ?? [];
    for (const [k, v] of Object.entries(o.secrets ?? {})) {
        if (!grantedNames().includes(k))
            continue;
        secretValues.set(k, v);
        if (storeAvailable)
            persistedNames.add(k);
    }
    let clipboard = o.clipboardText ?? "";
    let focused = true;
    const openedUrls = [];
    const openTimes = [];
    let tray = null;
    const netInFlight = new Set();
    const netStarts = [];
    const execInFlight = new Set();
    let fsInFlight = 0;
    let seq = 0;
    // ---- path checks ----
    const isBlocked = (p) => blocked.some((b) => within(p, b));
    /** The roots of an access: granted fs roots (after `~` expansion) and session grants. */
    const roots = (access) => {
        const list = (access === "read" ? granted?.fs?.read : granted?.fs?.write) ?? [];
        const out = list
            .filter((r) => r !== USER_PICK)
            .map((r) => normalizeAbs(r.startsWith("~/") ? home + r.slice(1) : r));
        for (const g of pathGrants)
            if (g.access === access)
                out.push(g.path);
        return out;
    };
    const sensitiveOpts = { home, platform: "linux" };
    /** A path in a root that is not itself at or inside a sensitive path, where the path is sensitive: cut out. */
    const reachable = (p, root) => within(p, root) && (!isSensitivePath(p, sensitiveOpts) || isSensitivePath(root, sensitiveOpts));
    /** Syntax check and resolution of a `path` / `cwd` param (contract "Path resolution"). */
    const resolve = (path, name = "path") => {
        if (typeof path !== "string")
            throw invalidParams(`${name} must be a string`);
        if (!path.startsWith("/"))
            throw invalidParams(`${name} must be an absolute path`);
        if (path.includes("\0"))
            throw invalidParams(`${name} must not contain NUL`);
        if (utf8Length(path) > LIMITS.scopes.maxPathBytes)
            throw invalidParams(`${name} must be at most 4096 bytes`);
        // Resolve like realpath on the existing part; the missing rest must have no "." or ".." segment.
        const segs = path.split("/").filter((s) => s !== "");
        let cur = "/";
        let missing = false;
        for (const s of segs) {
            if (s === "." || s === "..") {
                if (missing)
                    throw invalidParams(`${name}: "." and ".." are not allowed after a missing directory`);
                if (s === "..")
                    cur = parentOf(cur);
                continue;
            }
            cur = joinPath(cur, s);
            if (!vfs.has(cur))
                missing = true;
        }
        return cur;
    };
    /** Check that the resolved path may be used with `access`. */
    const allow = (p, access) => {
        if (isBlocked(p))
            throw outsideRoot(p, "blocked");
        const rs = roots(access);
        if (rs.some((r) => reachable(p, r)))
            return;
        if (rs.some((r) => within(p, r)))
            throw outsideRoot(p, "blocked"); // a sensitive path cut out of a broader root
        throw outsideRoot(p, "outside-root");
    };
    const fsCall = async (feature, fn) => {
        ctx.daemon(3, feature);
        if (fsInFlight >= LIMITS.fs.maxInFlight) {
            throw new IntentError("rate-limited", "Too many fs calls in flight", { retryAfterMs: 100 });
        }
        fsInFlight++;
        try {
            return await fn();
        }
        finally {
            fsInFlight--;
        }
    };
    const nodeType = (n) => n.type;
    const children = (dir) => {
        const out = [];
        for (const p of vfs.keys())
            if (p !== dir && parentOf(p) === dir)
                out.push(p.slice(dir === "/" ? 1 : dir.length + 1));
        return out;
    };
    const touchParent = (p) => {
        const parent = vfs.get(parentOf(p));
        if (parent !== undefined)
            parent.mtime = ctx.now();
    };
    // ---- secrets ----
    const secretFor = (name, check) => {
        if (granted === null || !grantedNames().includes(name) || !check(effectiveBinding(granted, name))) {
            throw new IntentError("secret-not-bound", `Secret ${name} is not bound here`, { name });
        }
        const v = secretValues.get(name);
        if (v === undefined)
            throw new IntentError("secret-missing", `Secret ${name} has no value`, { name });
        return v;
    };
    const changed = (names) => {
        if (names.length > 0)
            ctx.emit("secrets-changed", { names });
    };
    // ---- network ----
    const fillTemplates = (secretHeaders, origin, strict) => {
        const out = {};
        for (const [h, tpl] of Object.entries(secretHeaders)) {
            let ok = true;
            const value = tpl.replace(SECRET_TEMPLATE_RE, (_m, name) => {
                try {
                    return secretFor(name, (b) => b.origins.some((p) => originMatches(p, origin)));
                }
                catch (e) {
                    if (strict)
                        throw e;
                    ok = false;
                    return "";
                }
            });
            if (ok)
                out[h.toLowerCase()] = value;
        }
        return out;
    };
    const checkPrivate = (url) => {
        if (granted?.network?.allowPrivateNet === true)
            return;
        const host = url.hostname;
        for (const a of (o.resolveHost ?? defaultResolve)(host)) {
            if (isBlockedAddress(a)) {
                throw new IntentError("private-network-blocked", `${host} resolves to a blocked address`, { address: a });
            }
        }
    };
    const inNetScope = (url, method) => {
        const n = granted?.network;
        if (n === undefined)
            throw scopeDenied("no network scope is granted");
        if (!n.origins.some((p) => originMatches(p, url.origin)))
            throw scopeDenied(`origin ${url.origin} is not granted`);
        if (!n.methods.includes(method))
            throw scopeDenied(`method ${method} is not granted`);
    };
    const networkFetch = async (req) => {
        ctx.daemon(3, "network");
        if (!isPlain(req))
            throw invalidParams("request must be an object");
        const { url: rawUrl } = req;
        if (typeof rawUrl !== "string" || rawUrl.length > LIMITS.network.maxUrlChars) {
            throw invalidParams("url must be a string of at most 8192 chars");
        }
        let url;
        try {
            url = new URL(rawUrl);
        }
        catch {
            throw invalidParams("url must be an absolute URL");
        }
        if (url.protocol !== "http:" && url.protocol !== "https:")
            throw invalidParams("url must be http or https");
        if (url.username !== "" || url.password !== "")
            throw invalidParams("url must have no userinfo");
        let method = req.method ?? "GET";
        if (typeof method !== "string" || !HTTP_METHODS.includes(method)) {
            throw invalidParams(`method must be one of ${HTTP_METHODS.join(", ")}`);
        }
        const headers = {};
        if (req.headers !== undefined) {
            if (!isPlain(req.headers))
                throw invalidParams("headers must be an object");
            const entries = Object.entries(req.headers);
            if (entries.length > LIMITS.network.maxHeaders)
                throw invalidParams("at most 64 headers");
            let bytes = 0;
            for (const [k, v] of entries) {
                if (!HTTP_TOKEN_RE.test(k))
                    throw invalidParams(`header name ${JSON.stringify(k)} is not an HTTP token`);
                if (typeof v !== "string" || /[\r\n\0]/.test(v))
                    throw invalidParams(`header ${k} must be a string without CR, LF or NUL`);
                if (forbiddenHeader(k))
                    throw invalidParams(`header ${k} is not allowed`);
                bytes += utf8Length(k) + utf8Length(v);
                headers[k.toLowerCase()] = v;
            }
            if (bytes > LIMITS.network.maxHeaderBytes)
                throw invalidParams("headers must be at most 32 KiB in total");
        }
        let secretHeaders = {};
        if (req.secretHeaders !== undefined) {
            if (!isPlain(req.secretHeaders))
                throw invalidParams("secretHeaders must be an object");
            const entries = Object.entries(req.secretHeaders);
            if (entries.length > LIMITS.network.maxSecretHeaders)
                throw invalidParams("at most 16 secretHeaders");
            for (const [k, v] of entries) {
                if (!HTTP_TOKEN_RE.test(k))
                    throw invalidParams(`header name ${JSON.stringify(k)} is not an HTTP token`);
                if (typeof v !== "string" || /[\r\n\0]/.test(v))
                    throw invalidParams(`secret header ${k} must be a string without CR, LF or NUL`);
                if (forbiddenHeader(k))
                    throw invalidParams(`header ${k} is not allowed`);
                if (k.toLowerCase() in headers)
                    throw invalidParams(`header ${k} is in both headers and secretHeaders`);
            }
            secretHeaders = req.secretHeaders;
        }
        if (req.bodyText !== undefined && req.bodyBase64 !== undefined)
            throw invalidParams("give bodyText or bodyBase64, not both");
        let body = null;
        if (req.bodyText !== undefined) {
            if (typeof req.bodyText !== "string")
                throw invalidParams("bodyText must be a string");
            body = utf8(req.bodyText);
        }
        else if (req.bodyBase64 !== undefined) {
            if (typeof req.bodyBase64 !== "string")
                throw invalidParams("bodyBase64 must be a string");
            try {
                body = base64ToBytes(req.bodyBase64);
            }
            catch {
                throw invalidParams("bodyBase64 is not valid base64");
            }
        }
        if (body !== null && body.length > LIMITS.network.maxBodyBytes)
            throw invalidParams("body must be at most 16 MiB");
        if (body !== null && (method === "GET" || method === "HEAD"))
            throw invalidParams(`a ${method} request has no body`);
        const timeoutMs = int(req.timeoutMs, "timeoutMs", LIMITS.network.minTimeoutMs, LIMITS.network.maxTimeoutMs, LIMITS.network.defaultTimeoutMs);
        const maxResponseBytes = int(req.maxResponseBytes, "maxResponseBytes", 1, LIMITS.network.maxResponseBytes, LIMITS.network.maxResponseBytes);
        inNetScope(url, method);
        let filled = fillTemplates(secretHeaders, url.origin, true);
        const t = ctx.now();
        while (netStarts.length > 0 && netStarts[0] <= t - LIMITS.network.windowMs)
            netStarts.shift();
        if (netInFlight.size >= LIMITS.network.maxInFlight) {
            throw new IntentError("rate-limited", "Too many fetches in flight", { retryAfterMs: 1000 });
        }
        if (netStarts.length >= LIMITS.network.perWindow) {
            throw new IntentError("rate-limited", "Too many fetches", { retryAfterMs: Math.max(1, netStarts[0] + LIMITS.network.windowMs - t) });
        }
        checkPrivate(url);
        netStarts.push(t);
        const ac = new AbortController();
        netInFlight.add(ac);
        let timer;
        const run = async () => {
            let cur = url;
            for (let hop = 0;; hop++) {
                if (o.fetch === undefined) {
                    throw new IntentError("network-error", `no fake response for ${cur.origin} (mock bridge: set options.fetch)`, {
                        detail: "mock bridge has no fetch handler",
                    });
                }
                // intentd sets Accept-Encoding itself (an app value is replaced).
                const sendHeaders = {
                    "user-agent": `IntentApp/${ctx.appId}`,
                    ...headers,
                    ...filled,
                    "accept-encoding": "gzip, deflate",
                };
                const res = await o.fetch({ url: cur.href, method, headers: sendHeaders, body }, ac.signal);
                if (ctx.ended())
                    throw new IntentError("disconnected", "The app session ended");
                const resHeaders = {};
                for (const [k, v] of Object.entries(res.headers ?? {})) {
                    const name = k.toLowerCase();
                    const vals = Array.isArray(v) ? v : [v];
                    const prev = resHeaders[name];
                    const sep = name === "set-cookie" ? "\n" : ", ";
                    resHeaders[name] = prev === undefined ? vals.join(sep) : prev + sep + vals.join(sep);
                }
                const enc = resHeaders["content-encoding"];
                if (enc !== undefined && !/^\s*(gzip|deflate|identity)\s*$/i.test(enc)) {
                    throw new IntentError("network-error", `unsupported content encoding ${enc}`, { detail: `unsupported content encoding ${enc}` });
                }
                const loc = resHeaders.location;
                if ([301, 302, 303, 307, 308].includes(res.status) && loc !== undefined) {
                    if (hop >= LIMITS.network.maxRedirects) {
                        throw new IntentError("network-error", "too many redirects", { detail: "too many redirects" });
                    }
                    let next;
                    try {
                        next = new URL(loc, cur);
                    }
                    catch {
                        throw new IntentError("network-error", "bad redirect location", { detail: "bad redirect location" });
                    }
                    if (next.protocol !== "http:" && next.protocol !== "https:")
                        throw scopeDenied(`redirect to ${next.protocol} is not allowed`);
                    if (res.status === 303 || ((res.status === 301 || res.status === 302) && method === "POST")) {
                        method = "GET";
                        body = null;
                    }
                    inNetScope(next, method);
                    if (next.origin !== cur.origin) {
                        delete headers.authorization;
                        delete headers.cookie;
                        filled = fillTemplates(secretHeaders, next.origin, false);
                    }
                    checkPrivate(next);
                    cur = next;
                    continue;
                }
                const raw = res.body === undefined ? new Uint8Array(0) : typeof res.body === "string" ? utf8(res.body) : res.body;
                const truncated = raw.length > maxResponseBytes;
                return {
                    status: res.status,
                    statusText: res.statusText ?? "",
                    headers: resHeaders,
                    bodyBase64: bytesToBase64(truncated ? raw.subarray(0, maxResponseBytes) : raw),
                    truncated,
                    finalUrl: cur.href,
                };
            }
        };
        try {
            const timeout = new Promise((_, reject) => {
                timer = setTimeout(() => {
                    ac.abort();
                    reject(new IntentError("timeout", "The fetch timed out"));
                }, timeoutMs);
            });
            return await Promise.race([run(), timeout]);
        }
        finally {
            clearTimeout(timer);
            netInFlight.delete(ac);
        }
    };
    // ---- exec ----
    const ask = (req, cwd, secretNames) => {
        const answer = o.promptAnswer ?? "allow";
        const n = ++seq;
        const parts = [req.command, ...(req.args ?? [])].join(" ");
        let description = `${parts}${cwd === null ? "" : ` (cwd ${cwd})`}${secretNames.length > 0 ? ` [secrets: ${secretNames.join(", ")}]` : ""}`;
        if (charCount(description) > LIMITS.exec.maxPromptDescriptionChars) {
            description = Array.from(description).slice(0, LIMITS.exec.maxPromptDescriptionChars - 1).join("") + "…";
        }
        const prompt = {
            requestId: `aperm_${ctx.now()}_${n}`,
            appId: ctx.appId,
            sessionId: ctx.sessionId,
            title: req.shell === true ? "Run shell command" : "Run command",
            description,
            riskLevel: "high",
            timestamp: ctx.now(),
        };
        if (answer !== "manual")
            return Promise.resolve(answer === "allow");
        return new Promise((resolve) => {
            const timer = setTimeout(() => done(false), LIMITS.exec.promptTimeoutMs);
            timer.unref?.();
            const done = (allow) => {
                clearTimeout(timer);
                prompts.delete(prompt.requestId);
                resolve(allow);
            };
            prompts.set(prompt.requestId, { prompt, resolve: done });
        });
    };
    const execRun = async (req) => {
        ctx.daemon(3, "exec");
        if (!isPlain(req))
            throw invalidParams("request must be an object");
        if (typeof req.command !== "string" || req.command.length === 0 || req.command.includes("\0")) {
            throw invalidParams("command must be a non-empty string without NUL");
        }
        const shell = req.shell ?? false;
        if (typeof shell !== "boolean")
            throw invalidParams("shell must be a boolean");
        if (shell && req.args !== undefined)
            throw invalidParams("args must be absent with shell: true");
        const args = req.args ?? [];
        if (!Array.isArray(args) || args.length > LIMITS.exec.maxArgs)
            throw invalidParams("args must be an array of at most 1024 strings");
        for (const a of args) {
            if (typeof a !== "string" || a.includes("\0") || utf8Length(a) > LIMITS.exec.maxArgBytes) {
                throw invalidParams("each arg must be a string of at most 32 KiB without NUL");
            }
        }
        const env = {};
        if (req.env !== undefined) {
            if (!isPlain(req.env))
                throw invalidParams("env must be an object");
            const entries = Object.entries(req.env);
            if (entries.length > LIMITS.exec.maxEnv)
                throw invalidParams("at most 128 env entries");
            for (const [k, v] of entries) {
                if (!ENV_NAME_RE.test(k))
                    throw invalidParams(`env name ${JSON.stringify(k)} is not valid`);
                if (forbiddenEnv(k))
                    throw invalidParams(`env name ${k} is not allowed`);
                if (typeof v !== "string" || v.includes("\0") || utf8Length(v) > LIMITS.exec.maxEnvValueBytes) {
                    throw invalidParams(`env ${k} must be a string of at most 32 KiB without NUL`);
                }
                env[k] = v;
            }
        }
        const secretEnv = {};
        if (req.secretEnv !== undefined) {
            if (!isPlain(req.secretEnv))
                throw invalidParams("secretEnv must be an object");
            const entries = Object.entries(req.secretEnv);
            if (entries.length > LIMITS.exec.maxSecretEnv)
                throw invalidParams("at most 16 secretEnv entries");
            for (const [k, v] of entries) {
                if (!ENV_NAME_RE.test(k))
                    throw invalidParams(`env name ${JSON.stringify(k)} is not valid`);
                if (forbiddenEnv(k))
                    throw invalidParams(`env name ${k} is not allowed`);
                if (typeof v !== "string")
                    throw invalidParams(`secretEnv ${k} must name a secret`);
                secretEnv[k] = v;
            }
        }
        const stdin = req.stdin ?? "";
        if (typeof stdin !== "string" || utf8Length(stdin) > LIMITS.exec.maxStdinBytes)
            throw invalidParams("stdin must be at most 1 MiB");
        const timeoutMs = int(req.timeoutMs, "timeoutMs", LIMITS.exec.minTimeoutMs, LIMITS.exec.maxTimeoutMs, LIMITS.exec.defaultTimeoutMs);
        const maxOutputBytes = int(req.maxOutputBytes, "maxOutputBytes", 1, LIMITS.exec.maxOutputBytes, LIMITS.exec.maxOutputBytes);
        // Scope: command or shell.
        const e = granted?.exec;
        if (e === undefined)
            throw scopeDenied("no exec scope is granted");
        let bindingCommand;
        if (shell) {
            if (!e.allowShell)
                throw scopeDenied("shell is not granted");
            bindingCommand = SHELL_BINDING;
        }
        else {
            const anyCommand = e.commands.length === 1 && e.commands[0] === "*";
            if (!anyCommand && !e.commands.includes(req.command))
                throw scopeDenied(`command ${req.command} is not granted`);
            bindingCommand = e.commands.includes(req.command) ? req.command : "*";
        }
        // cwd.
        let cwd = null;
        if (req.cwd !== undefined) {
            if (e.cwdMode === "temp")
                throw scopeDenied('cwd is not allowed with cwdMode "temp"');
            cwd = resolve(req.cwd, "cwd");
            if (isBlocked(cwd))
                throw outsideRoot(cwd, "blocked");
            if (e.cwdMode === "approved-dirs") {
                const rs = [...roots("read"), ...roots("write")];
                if (!rs.some((r) => reachable(cwd, r)))
                    throw outsideRoot(cwd, rs.some((r) => within(cwd, r)) ? "blocked" : "outside-root");
            }
            if (vfs.get(cwd)?.type !== "directory")
                throw invalidParams("cwd must be an existing directory");
        }
        // Secrets.
        const secretValuesForEnv = {};
        for (const [k, name] of Object.entries(secretEnv)) {
            secretValuesForEnv[k] = secretFor(name, (b) => b.commands.includes(bindingCommand) || (bindingCommand !== SHELL_BINDING && b.commands.includes("*")));
        }
        if (execInFlight.size >= LIMITS.exec.maxInFlight) {
            throw new IntentError("rate-limited", "Too many commands in flight", { retryAfterMs: LIMITS.exec.inFlightRetryAfterMs });
        }
        const ac = new AbortController();
        execInFlight.add(ac);
        try {
            if (ctx.executionPolicy?.exec === "prompt-each-time") {
                const allowed = await ask(req, cwd, Object.values(secretEnv));
                if (ctx.ended())
                    throw new IntentError("user-denied", "The session ended before an answer");
                if (!allowed)
                    throw new IntentError("user-denied", "The user denied the command");
            }
            if (o.exec === undefined) {
                const command = shell ? "/bin/sh" : req.command;
                throw new IntentError("command-not-found", `${command} not found (mock bridge: set options.exec)`, { command });
            }
            const start = ctx.now();
            const childEnv = {
                PATH: "/usr/local/bin:/usr/bin:/bin",
                HOME: home,
                USER: "mock",
                LOGNAME: "mock",
                SHELL: "/bin/sh",
                LANG: "en_US.UTF-8",
                TMPDIR: "/tmp",
                TERM: "dumb",
                ...env,
                ...secretValuesForEnv,
            };
            const call = Promise.resolve(o.exec({ command: req.command, args: [...args], shell, cwd: cwd ?? `/tmp/intent-app-mock-${++seq}`, env: childEnv, stdin }, ac.signal));
            let timer;
            const timedOut = new Promise((r) => {
                timer = setTimeout(() => r("timeout"), timeoutMs);
            });
            const killed = new Promise((r) => ac.signal.addEventListener("abort", () => r("killed")));
            let out;
            try {
                out = await Promise.race([call, timedOut, killed]);
            }
            finally {
                clearTimeout(timer);
            }
            if (out === "killed" || ctx.ended())
                throw new IntentError("process-killed", "The session ended during the command");
            const durationMs = Math.max(0, ctx.now() - start);
            if (out === "timeout") {
                ac.abort();
                return { exitCode: null, signal: "SIGTERM", stdout: "", stderr: "", timedOut: true, truncated: false, durationMs };
            }
            let truncated = false;
            const cut = (s) => {
                const b = utf8(s);
                if (b.length <= maxOutputBytes)
                    return s;
                truncated = true;
                return new TextDecoder("utf-8").decode(b.subarray(0, maxOutputBytes));
            };
            const redact = (s) => {
                let r = s;
                for (const [name, v] of secretValues)
                    if (v.length > 0)
                        r = r.split(v).join(`[REDACTED:${name}]`);
                return r;
            };
            const signal = out.signal ?? null;
            return {
                exitCode: signal !== null ? null : (out.exitCode ?? 0),
                signal,
                stdout: redact(cut(out.stdout ?? "")),
                stderr: redact(cut(out.stderr ?? "")),
                timedOut: false,
                truncated,
                durationMs,
            };
        }
        finally {
            execInFlight.delete(ac);
        }
    };
    // ---- pickers ----
    const hasUserPick = (access) => ((access === "read" ? ctx.requested.fs?.read : ctx.requested.fs?.write) ?? []).includes(USER_PICK);
    const addGrant = (path, access) => {
        const p = normalizeAbs(path);
        if (isBlocked(p) || blocked.some((b) => within(b, p)))
            throw outsideRoot(p, "blocked");
        if (pathGrants.length >= LIMITS.fs.maxGrantsPerSession)
            throw invalidParams("at most 64 path grants per session");
        pathGrants.push({ path: p, access });
        return p;
    };
    const groups = {
        network: { fetch: networkFetch },
        exec: { run: execRun },
        fs: {
            stat: (path) => fsCall("fsRead", () => {
                const p = resolve(path);
                allow(p, "read");
                const n = vfs.get(p);
                if (n === undefined)
                    throw new IntentError("file-not-found", `${p} does not exist`);
                return { path: p, type: nodeType(n), sizeBytes: n.type === "file" ? n.data.length : 0, modifiedAt: iso(n.mtime), createdAt: iso(n.ctime) };
            }),
            list: (path, opts) => fsCall("fsRead", () => {
                const p = resolve(path);
                allow(p, "read");
                if (opts !== undefined && !isPlain(opts))
                    throw invalidParams("options must be an object");
                const limit = int(opts?.limit, "limit", 1, LIMITS.fs.listMaxLimit, LIMITS.fs.listDefaultLimit);
                const includeHidden = opts?.includeHidden ?? true;
                if (typeof includeHidden !== "boolean")
                    throw invalidParams("includeHidden must be a boolean");
                const n = vfs.get(p);
                if (n === undefined)
                    throw new IntentError("file-not-found", `${p} does not exist`);
                if (n.type !== "directory")
                    throw invalidParams(`${p} is not a directory`);
                let after = null;
                if (opts?.cursor !== undefined && opts.cursor !== null) {
                    if (typeof opts.cursor !== "string" || !opts.cursor.startsWith("f1."))
                        throw invalidParams("invalid cursor");
                    try {
                        after = new TextDecoder("utf-8", { fatal: true }).decode(base64ToBytes(opts.cursor.slice(3)));
                    }
                    catch {
                        throw invalidParams("invalid cursor");
                    }
                }
                const rs = roots("read");
                const names = children(p)
                    .filter((name) => includeHidden || !name.startsWith("."))
                    // Blocked and sensitive subtrees are cut out of a broader root.
                    .filter((name) => {
                    const c = joinPath(p, name);
                    return !isBlocked(c) && rs.some((r) => reachable(c, r));
                })
                    .sort(compareUtf8)
                    .filter((name) => after === null || compareUtf8(name, after) > 0);
                const page = names.slice(0, limit);
                const entries = page.map((name) => {
                    const c = vfs.get(joinPath(p, name));
                    return { name, type: nodeType(c), sizeBytes: c.type === "file" ? c.data.length : 0, modifiedAt: iso(c.mtime) };
                });
                const nextCursor = names.length > limit ? "f1." + bytesToBase64(utf8(page[page.length - 1])) : null;
                return { entries, nextCursor };
            }),
            read: (path, opts) => fsCall("fsRead", () => {
                const p = resolve(path);
                allow(p, "read");
                if (opts !== undefined && !isPlain(opts))
                    throw invalidParams("options must be an object");
                const offset = int(opts?.offset, "offset", 0, Number.MAX_SAFE_INTEGER, 0);
                const length = int(opts?.length, "length", 1, LIMITS.fs.maxReadBytes, LIMITS.fs.maxReadBytes);
                const n = vfs.get(p);
                if (n === undefined)
                    throw new IntentError("file-not-found", `${p} does not exist`);
                if (n.type !== "file")
                    throw invalidParams(`${p} is a directory`);
                const chunk = n.data.subarray(Math.min(offset, n.data.length), Math.min(offset + length, n.data.length));
                return {
                    contentBase64: bytesToBase64(chunk),
                    sizeBytes: n.data.length,
                    offset,
                    bytesRead: chunk.length,
                    eof: offset + chunk.length >= n.data.length,
                };
            }),
            write: (path, contentBase64, opts) => fsCall("fsWrite", () => {
                const p = resolve(path);
                allow(p, "write");
                if (typeof contentBase64 !== "string")
                    throw invalidParams("contentBase64 must be a string");
                let data;
                try {
                    data = base64ToBytes(contentBase64);
                }
                catch {
                    throw invalidParams("contentBase64 is not valid base64");
                }
                if (data.length > LIMITS.fs.maxWriteBytes)
                    throw invalidParams("content must be at most 16 MiB");
                if (opts !== undefined && !isPlain(opts))
                    throw invalidParams("options must be an object");
                const mode = opts?.mode ?? "overwrite";
                if (mode !== "overwrite" && mode !== "create" && mode !== "append")
                    throw invalidParams("mode must be overwrite, create or append");
                const createParents = opts?.createParents ?? false;
                if (typeof createParents !== "boolean")
                    throw invalidParams("createParents must be a boolean");
                const n = vfs.get(p);
                if (n?.type === "directory")
                    throw invalidParams(`${p} is a directory`);
                if (n !== undefined && mode === "create")
                    throw new IntentError("file-exists", `${p} exists`);
                const parent = vfs.get(parentOf(p));
                if (parent === undefined) {
                    if (!createParents)
                        throw new IntentError("file-not-found", `${parentOf(p)} does not exist`);
                    mkdirs(parentOf(p), ctx.now());
                }
                else if (parent.type !== "directory")
                    throw invalidParams(`${parentOf(p)} is not a directory`);
                const t = ctx.now();
                const next = mode === "append" && n?.type === "file" ? new Uint8Array([...n.data, ...data]) : data;
                vfs.set(p, { type: "file", data: next, mtime: t, ctime: n?.ctime ?? t });
                touchParent(p);
                return { sizeBytes: next.length };
            }),
            mkdir: (path, opts) => fsCall("fsWrite", () => {
                const p = resolve(path);
                allow(p, "write");
                const recursive = opts?.recursive ?? false;
                if (typeof recursive !== "boolean")
                    throw invalidParams("recursive must be a boolean");
                const n = vfs.get(p);
                if (n?.type === "directory")
                    return { created: false };
                if (n !== undefined)
                    throw invalidParams(`${p} is a file`);
                const parent = vfs.get(parentOf(p));
                if (parent === undefined && !recursive)
                    throw new IntentError("file-not-found", `${parentOf(p)} does not exist`);
                if (parent !== undefined && parent.type !== "directory")
                    throw invalidParams(`${parentOf(p)} is not a directory`);
                mkdirs(p, ctx.now());
                touchParent(p);
                return { created: true };
            }),
            delete: (path, opts) => fsCall("fsWrite", () => {
                const p = resolve(path);
                allow(p, "write");
                if (roots("write").includes(p) || roots("read").includes(p))
                    throw outsideRoot(p, "outside-root");
                const recursive = opts?.recursive ?? false;
                if (typeof recursive !== "boolean")
                    throw invalidParams("recursive must be a boolean");
                const n = vfs.get(p);
                if (n === undefined)
                    return { deleted: false };
                if (n.type === "directory") {
                    const inside = [...vfs.keys()].filter((k) => k !== p && within(k, p));
                    if (inside.length > 0 && !recursive)
                        throw invalidParams(`${p} is not empty`);
                    for (const k of inside)
                        vfs.delete(k);
                }
                vfs.delete(p);
                touchParent(p);
                return { deleted: true };
            }),
            async pickDirectory(opts) {
                if (opts !== undefined && !isPlain(opts)) {
                    ctx.host(3, "fsRead");
                    throw invalidParams("options must be an object");
                }
                const access = opts?.access ?? "read";
                if (access !== "read" && access !== "write") {
                    ctx.host(3, "fsRead");
                    throw invalidParams('access must be "read" or "write"');
                }
                ctx.host(3, access === "read" ? "fsRead" : "fsWrite");
                if (o.remoteLibrary === true)
                    throw new IntentError("not-supported", "The native picker is not available for a remote app library");
                if (!hasUserPick(access))
                    throw scopeDenied(`the manifest fs.${access} list has no $USER_PICK`);
                const title = pickerTitle(opts?.title);
                const r = await pickFn({ kind: "directory", access, multiple: false, title });
                if (ctx.ended())
                    throw new IntentError("disconnected", "The app session ended");
                if (r === null || (Array.isArray(r) && r.length === 0))
                    return null;
                const picked = Array.isArray(r) ? r[0] : r;
                const p = normalizeAbs(picked);
                if (!vfs.has(p))
                    mkdirs(p, ctx.now());
                return { path: addGrant(p, access) };
            },
            async pickFiles(opts) {
                ctx.host(3, "fsRead");
                if (opts !== undefined && !isPlain(opts))
                    throw invalidParams("options must be an object");
                if (o.remoteLibrary === true)
                    throw new IntentError("not-supported", "The native picker is not available for a remote app library");
                if (!hasUserPick("read"))
                    throw scopeDenied("the manifest fs.read list has no $USER_PICK");
                const multiple = opts?.multiple ?? false;
                if (typeof multiple !== "boolean")
                    throw invalidParams("multiple must be a boolean");
                const title = pickerTitle(opts?.title);
                const r = await pickFn({ kind: "files", access: "read", multiple, title });
                if (ctx.ended())
                    throw new IntentError("disconnected", "The app session ended");
                if (r === null)
                    return null;
                const list = (Array.isArray(r) ? r : [r]).slice(0, multiple ? undefined : 1);
                if (list.length === 0)
                    return null;
                if (list.length > LIMITS.fs.maxPickedFiles)
                    throw invalidParams("more than 64 picked files; nothing was granted");
                if (pathGrants.length + list.length > LIMITS.fs.maxGrantsPerSession)
                    throw invalidParams("at most 64 path grants per session");
                return { paths: list.map((x) => addGrant(x, "read")) };
            },
        },
        clipboard: {
            async writeText(text) {
                ctx.host(2, "clipboardWrite");
                if (typeof text !== "string")
                    throw invalidParams("text must be a string");
                if (utf8Length(text) > LIMITS.clipboard.maxTextBytes)
                    throw invalidParams("text must be at most 1 MiB");
                clipboard = text;
            },
            async readText() {
                ctx.host(3, "clipboardRead");
                if (!focused)
                    throw new IntentError("forbidden", "clipboard.readText needs the app window to have focus");
                return clipboard;
            },
        },
        secrets: {
            async list() {
                ctx.daemon(3, "secrets");
                const secrets = grantedNames().map((name) => {
                    const b = effectiveBinding(granted, name);
                    return { name, provided: secretValues.has(name), persisted: persistedNames.has(name), origins: b.origins, commands: b.commands };
                });
                return { secrets };
            },
            async request(name, opts) {
                ctx.daemon(3, "secrets");
                if (typeof name !== "string")
                    throw invalidParams("name must be a string");
                if (opts !== undefined && !isPlain(opts))
                    throw invalidParams("options must be an object");
                const reason = opts?.reason ?? null;
                if (reason !== null && (typeof reason !== "string" || charCount(reason) > LIMITS.secrets.maxReasonChars)) {
                    throw invalidParams("reason must be a string of at most 280 chars");
                }
                if (!grantedNames().includes(name))
                    throw new IntentError("secret-not-bound", `Secret ${name} is not granted`, { name });
                if (secretValues.has(name))
                    return { provided: true, requestId: null };
                const existing = secretRequests.find((r) => r.name === name);
                if (existing !== undefined)
                    return { provided: false, requestId: existing.requestId };
                if (secretRequests.length >= LIMITS.secrets.maxPendingRequests) {
                    throw new IntentError("rate-limited", "Too many pending secret requests", { retryAfterMs: 1000 });
                }
                const r = { requestId: `asec_${ctx.now()}_${++seq}`, name, reason };
                secretRequests.push(r);
                changed([name]);
                return { provided: false, requestId: r.requestId };
            },
        },
        os: {
            async openExternal(url) {
                ctx.host(2, "openExternal");
                if (typeof url !== "string")
                    throw invalidParams("url must be a string");
                const schemes = granted?.openExternal?.schemes ?? ["https"];
                const m = /^([a-z][a-z0-9+.-]*):/i.exec(url);
                const scheme = m === null ? "" : m[1].toLowerCase();
                if (!schemes.includes(scheme) || (scheme !== "https" && scheme !== "mailto")) {
                    throw scopeDenied(`scheme ${JSON.stringify(scheme)} is not granted`);
                }
                if (scheme === "https") {
                    const problem = httpsUrlProblem(url);
                    if (problem !== null)
                        throw invalidParams(`url ${problem}`);
                }
                else if (!url.startsWith("mailto:") || url.length > LIMITS.openExternal.maxMailtoChars || !PRINTABLE_ASCII_RE.test(url)) {
                    throw invalidParams("a mailto: URL is at most 2048 printable ASCII chars");
                }
                const t = ctx.now();
                while (openTimes.length > 0 && openTimes[0] <= t - LIMITS.openExternal.windowMs)
                    openTimes.shift();
                if (openTimes.length >= LIMITS.openExternal.perWindow) {
                    throw new IntentError("rate-limited", "Too many openExternal calls", {
                        retryAfterMs: Math.max(1, openTimes[0] + LIMITS.openExternal.windowMs - t),
                    });
                }
                openTimes.push(t);
                openedUrls.push(url);
                o.onOpenExternal?.(url);
            },
        },
        tray: {
            async set(spec) {
                ctx.host(2, "tray");
                if (spec === null) {
                    tray = null;
                    return;
                }
                tray = checkTray(spec);
            },
        },
    };
    const controls = {
        get grantedScopes() {
            return granted;
        },
        get executionPolicy() {
            return ctx.executionPolicy;
        },
        get pathGrants() {
            return pathGrants;
        },
        grantPath(path, access) {
            addGrant(path, access);
        },
        get permissionPrompts() {
            return [...prompts.values()].map((p) => p.prompt);
        },
        respondPermission(requestId, answer) {
            const p = prompts.get(requestId);
            if (p === undefined)
                return false;
            p.resolve(answer === "allow");
            return true;
        },
        get secretRequests() {
            return secretRequests;
        },
        provideSecret(name, value) {
            if (!grantedNames().includes(name))
                throw new IntentError("secret-not-bound", `Secret ${name} is not granted`, { name });
            if (typeof value !== "string" || value.includes("\0") || utf8Length(value) < 1 || utf8Length(value) > LIMITS.secrets.maxValueBytes) {
                throw invalidParams("value must be 1–8192 UTF-8 bytes without NUL");
            }
            const had = secretValues.has(name);
            const wasPersisted = persistedNames.has(name);
            secretValues.set(name, value);
            if (storeAvailable)
                persistedNames.add(name);
            else
                persistedNames.delete(name);
            const i = secretRequests.findIndex((r) => r.name === name);
            if (i >= 0)
                secretRequests.splice(i, 1);
            // app:secrets-changed when provided, persisted or requestId changed.
            changed(!had || wasPersisted !== storeAvailable || i >= 0 ? [name] : []);
            return { provided: true, persisted: storeAvailable };
        },
        dismissSecretRequest(requestId) {
            const i = secretRequests.findIndex((r) => r.requestId === requestId);
            if (i < 0)
                return false;
            const [r] = secretRequests.splice(i, 1);
            changed([r.name]);
            return true;
        },
        setSecretStoreAvailable(available) {
            storeAvailable = available;
        },
        loseSecret(name) {
            if (!secretValues.delete(name))
                return false;
            persistedNames.delete(name);
            changed([name]);
            return true;
        },
        forgetSecret(name) {
            const names = name === undefined ? [...secretValues.keys()] : secretValues.has(name) ? [name] : [];
            for (const n of names) {
                secretValues.delete(n);
                persistedNames.delete(n);
            }
            changed(names);
            return names.length;
        },
        get clipboard() {
            return clipboard;
        },
        setClipboard(text) {
            clipboard = text;
        },
        setFocused(f) {
            focused = f;
        },
        get openedUrls() {
            return openedUrls;
        },
        get tray() {
            return tray;
        },
        clickTray(itemId) {
            if (ctx.ended() || tray === null)
                return false;
            if (itemId !== null && !(tray.menu ?? []).some((m) => m.id === itemId && m.type !== "separator" && m.enabled !== false))
                return false;
            ctx.emit("tray-action", { itemId });
            return true;
        },
        readFile(path) {
            const n = vfs.get(normalizeAbs(path));
            return n?.type === "file" ? n.data : undefined;
        },
        putFile,
    };
    return {
        groups,
        controls,
        end() {
            for (const ac of netInFlight)
                ac.abort();
            for (const ac of execInFlight)
                ac.abort();
            for (const p of [...prompts.values()])
                p.resolve(false);
            pathGrants.length = 0;
            secretRequests.length = 0;
            tray = null;
        },
    };
}
function pickerTitle(t) {
    if (t === undefined)
        return null;
    if (typeof t !== "string")
        throw invalidParams("title must be a string");
    return t;
}
function checkTray(spec) {
    if (!isPlain(spec))
        throw invalidParams("spec must be an object or null");
    for (const k of Object.keys(spec)) {
        if (!["icon", "title", "tooltip", "menu"].includes(k))
            throw invalidParams(`unknown key ${k}`);
    }
    const s = spec;
    if (s.icon === undefined && s.title === undefined)
        throw invalidParams("icon or title is required");
    if (s.icon !== undefined) {
        if (typeof s.icon !== "string" || bundlePathProblem(s.icon) !== null || !/\.png$/i.test(s.icon)) {
            throw invalidParams("icon must be the bundle path of a PNG");
        }
    }
    if (s.title !== undefined) {
        if (typeof s.title !== "string" || charCount(s.title) < 1 || charCount(s.title) > LIMITS.tray.maxTitleChars) {
            throw invalidParams("title must be 1–32 chars");
        }
    }
    if (s.tooltip !== undefined && (typeof s.tooltip !== "string" || charCount(s.tooltip) > LIMITS.tray.maxTooltipChars)) {
        throw invalidParams("tooltip must be at most 128 chars");
    }
    const menu = [];
    if (s.menu !== undefined) {
        if (!Array.isArray(s.menu) || s.menu.length > LIMITS.tray.maxMenuItems)
            throw invalidParams("menu must be an array of at most 32 items");
        const ids = new Set();
        for (const item of s.menu) {
            if (!isPlain(item))
                throw invalidParams("menu items must be objects");
            for (const k of Object.keys(item)) {
                if (!["id", "label", "type", "enabled", "checked"].includes(k))
                    throw invalidParams(`unknown menu item key ${k}`);
            }
            const it = item;
            if (typeof it.id !== "string" || charCount(it.id) < 1 || charCount(it.id) > LIMITS.tray.maxItemIdChars) {
                throw invalidParams("menu item id must be 1–64 chars");
            }
            if (ids.has(it.id))
                throw invalidParams(`duplicate menu item id ${it.id}`);
            ids.add(it.id);
            if (typeof it.label !== "string")
                throw invalidParams("menu item label must be a string");
            if (it.type !== undefined && !["normal", "checkbox", "separator"].includes(it.type))
                throw invalidParams("bad menu item type");
            if (it.enabled !== undefined && typeof it.enabled !== "boolean")
                throw invalidParams("enabled must be a boolean");
            if (it.checked !== undefined && typeof it.checked !== "boolean")
                throw invalidParams("checked must be a boolean");
            menu.push({ ...it });
        }
    }
    const out = {};
    if (s.icon !== undefined)
        out.icon = s.icon;
    if (s.title !== undefined)
        out.title = s.title;
    if (s.tooltip !== undefined)
        out.tooltip = s.tooltip;
    if (s.menu !== undefined)
        out.menu = menu;
    return out;
}
