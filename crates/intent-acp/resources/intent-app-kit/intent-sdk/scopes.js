// Vendored from @intent-hq/apps (intent-hq/intent-apps). Do not edit: run `npm run sync-template`.
/**
 * `permissions.scopes` rules (contract "Permission scopes", M3). intentd, the
 * SDK validator and the mock bridge must agree; the shared vectors are in
 * test-vectors/manifests.json and test-vectors/risk.json.
 */
import { utf8Length } from "./paths.js";
import { CWD_MODES, DEFAULT_NETWORK_METHODS, HTTP_METHODS, LIMITS, OPEN_EXTERNAL_SCHEMES, SCOPED_FEATURES, SHELL_BINDING, USER_PICK, } from "./types.js";
/** A field rule broken: `field` is a JSON pointer, as in `invalid-manifest`. */
export class Invalid extends Error {
    field;
    detail;
    constructor(field, detail) {
        super(detail);
        this.field = field;
        this.detail = detail;
    }
}
export function isObject(v) {
    return v !== null && typeof v === "object" && !Array.isArray(v);
}
export function pointer(...parts) {
    return parts.map((p) => "/" + String(p).replace(/~/g, "~0").replace(/\//g, "~1")).join("");
}
export function checkKeys(obj, allowed, base) {
    for (const k of Object.keys(obj)) {
        if (!allowed.has(k))
            throw new Invalid(pointer(...base, k), `unknown key "${k}"`);
    }
}
/** A secret name (§5.56): 1–64 chars of A–Z, 0–9 and _, starting with a letter. */
export const SECRET_NAME_RE = /^[A-Z][A-Z0-9_]{0,63}$/;
/** A program name for `exec.commands`: 1–255 chars of [A-Za-z0-9._+-], not "." or "..". */
export const PROGRAM_NAME_RE = /^[A-Za-z0-9._+-]{1,255}$/;
const LABEL_RE = /^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$/;
const IPV4_RE = /^\d{1,3}(?:\.\d{1,3}){3}$/;
/**
 * Check a `network.origins` entry (not `"*"`): `<scheme>://<host>[:<port>]`,
 * scheme `https` or `http`, a lowercase ASCII host of [a-z0-9-] labels
 * (IDNA A-labels) or an IP literal (IPv6 in brackets), no userinfo, path,
 * query or fragment, no default port, at most 253 chars of host. `*.` as the
 * first label matches every subdomain of the rest; the rest must have at
 * least two labels and not be an IP. The written form must equal the WHATWG
 * URL origin serialization (so `https://a.com:443`, `https://A.com` and
 * `https://a.com/` are refused).
 */
export function originProblem(o) {
    const m = /^(https?):\/\/(.*)$/.exec(o);
    if (m === null)
        return 'must be "*" or <scheme>://<host>[:<port>] with scheme https or http';
    const rest = m[2];
    if (/[/?#@\\]/.test(rest))
        return "must have no userinfo, path, query or fragment";
    let hostPort = rest;
    let wildcard = false;
    if (hostPort.startsWith("*.")) {
        wildcard = true;
        hostPort = hostPort.slice(2);
    }
    if (hostPort.includes("*"))
        return '"*." is allowed only as the first host label';
    let host;
    let port = null;
    if (hostPort.startsWith("[")) {
        const end = hostPort.indexOf("]");
        if (end < 0)
            return "bad IPv6 literal";
        host = hostPort.slice(0, end + 1);
        const after = hostPort.slice(end + 1);
        if (after !== "") {
            if (!after.startsWith(":"))
                return "bad port";
            port = after.slice(1);
        }
    }
    else {
        const i = hostPort.lastIndexOf(":");
        if (i >= 0) {
            host = hostPort.slice(0, i);
            port = hostPort.slice(i + 1);
        }
        else
            host = hostPort;
    }
    if (host.length === 0)
        return "must have a host";
    const bareHost = host.startsWith("[") ? host.slice(1, -1) : host;
    if (bareHost.length > LIMITS.scopes.maxHostChars)
        return `host must be at most ${LIMITS.scopes.maxHostChars} chars`;
    if (port !== null && !/^[1-9][0-9]{0,4}$/.test(port))
        return "port must be 1–65535 without leading zeros";
    const isIp = host.startsWith("[") || IPV4_RE.test(host);
    if (wildcard) {
        if (isIp)
            return '"*." cannot be followed by an IP literal';
        if (!host.includes("."))
            return '"*." cannot be followed by a one-label public suffix';
    }
    if (!isIp && !host.split(".").every((l) => LABEL_RE.test(l))) {
        return "host must be lowercase ASCII labels of a-z, 0-9 and - (IDNA A-labels)";
    }
    let u;
    try {
        u = new URL(`${m[1]}://${hostPort}`);
    }
    catch {
        return "must parse as an absolute URL";
    }
    if (u.origin !== `${m[1]}://${hostPort}`) {
        return `must be written in its canonical form (${u.origin}): lowercase host, no default port`;
    }
    return null;
}
/** True when `pattern` (a granted origin, `"*"` included) matches the origin of `url`. */
export function originMatches(pattern, origin) {
    if (pattern === "*")
        return true;
    if (!pattern.includes("://*."))
        return pattern === origin;
    const [scheme, rest] = pattern.split("://*.");
    const om = /^(https?):\/\/(.*)$/.exec(origin);
    if (om === null || om[1] !== scheme)
        return false;
    // rest is host[:port]; the origin host must end with "." + rest host and have the same port.
    const pPortIdx = rest.lastIndexOf(":");
    const pHost = pPortIdx >= 0 ? rest.slice(0, pPortIdx) : rest;
    const pPort = pPortIdx >= 0 ? rest.slice(pPortIdx + 1) : "";
    const oRest = om[2];
    if (oRest.startsWith("["))
        return false;
    const oPortIdx = oRest.lastIndexOf(":");
    const oHost = oPortIdx >= 0 ? oRest.slice(0, oPortIdx) : oRest;
    const oPort = oPortIdx >= 0 ? oRest.slice(oPortIdx + 1) : "";
    return oPort === pPort && oHost.endsWith("." + pHost) && oHost.length > pHost.length + 1;
}
/** An absolute path in any platform syntax: `/…`, or a Windows drive path `C:\…` / `C:/…`. */
export function isAbsolutePath(p) {
    return p.startsWith("/") || /^[A-Za-z]:[\\/]/.test(p);
}
/** Check an `exec.commands` entry (not `"*"`). */
export function commandProblem(c) {
    if (isAbsolutePath(c)) {
        if (c.includes("\0"))
            return "must not contain NUL";
        if (utf8Length(c) > LIMITS.scopes.maxPathBytes)
            return `must be at most ${LIMITS.scopes.maxPathBytes} bytes`;
        return null;
    }
    if (!PROGRAM_NAME_RE.test(c) || c === "." || c === "..") {
        return 'must be "*", a program name of 1–255 chars of [A-Za-z0-9._+-] (not "." or ".."), or an absolute path';
    }
    return null;
}
/** Check an `fs.read` / `fs.write` entry (not `"$USER_PICK"`). */
export function fsEntryProblem(e) {
    if (!isAbsolutePath(e) && !e.startsWith("~/"))
        return 'must be "$USER_PICK", an absolute path or a path that starts with "~/"';
    if (e.includes("\0"))
        return "must not contain NUL";
    if (utf8Length(e) > LIMITS.scopes.maxPathBytes)
        return `must be at most ${LIMITS.scopes.maxPathBytes} bytes`;
    if (e.split(/[\\/]/).includes(".."))
        return 'must not contain a ".." segment';
    return null;
}
/** The feature each scope key needs. `fs` needs fsRead (for `read`) or fsWrite (for `write`). */
const SCOPE_KEYS = new Set(["network", "exec", "fs", "secrets", "openExternal"]);
function strList(v, base, min, max, check) {
    const field = pointer(...base);
    if (!Array.isArray(v))
        throw new Invalid(field, "must be an array");
    if (v.length < min || v.length > max)
        throw new Invalid(field, `must have ${min}–${max} entries`);
    const out = [];
    v.forEach((x, i) => {
        const f = pointer(...base, i);
        if (typeof x !== "string")
            throw new Invalid(f, "must be a string");
        if (out.includes(x))
            throw new Invalid(f, `duplicate entry "${x}"`);
        const problem = check(x);
        if (problem !== null)
            throw new Invalid(f, problem);
        out.push(x);
    });
    return out;
}
/** `"*"` must be alone in the list. */
function starAlone(list, base) {
    const i = list.indexOf("*");
    if (i >= 0 && list.length > 1)
        throw new Invalid(pointer(...base, i), '"*" must be alone in the list');
}
function bool(v, field) {
    if (typeof v !== "boolean")
        throw new Invalid(field, "must be a boolean");
    return v;
}
/**
 * Validate `permissions.scopes` for a manifest of `level` with `features`
 * (already checked), and apply the defaults. Throws `Invalid`.
 */
export function normalizeScopes(raw, level, features) {
    const base = ["permissions", "scopes"];
    if (!isObject(raw))
        throw new Invalid(pointer(...base), "must be an object");
    checkKeys(raw, SCOPE_KEYS, base);
    const has = (f) => features.includes(f);
    const out = {};
    // A scope whose feature is not in `features` (level 1 and 2 manifests may only have openExternal).
    const needs = {
        network: ["network"],
        exec: ["exec"],
        fs: ["fsRead", "fsWrite"],
        secrets: ["secrets"],
        openExternal: ["openExternal"],
    };
    for (const k of Object.keys(raw)) {
        if (!needs[k].some(has)) {
            const what = needs[k].length === 1 ? `the "${needs[k][0]}" feature` : 'the "fsRead" or "fsWrite" feature';
            throw new Invalid(pointer(...base, k), `scope "${k}" needs ${what}${level < 3 && k !== "openExternal" ? " (level 3)" : ""}`);
        }
    }
    // A scoped feature without its scope.
    for (const f of SCOPED_FEATURES) {
        if (!has(f))
            continue;
        if (f === "fsRead" || f === "fsWrite") {
            const key = f === "fsRead" ? "read" : "write";
            if (!isObject(raw.fs) || !(key in raw.fs)) {
                throw new Invalid(pointer(...base, "fs", key), `the "${f}" feature needs scopes.fs.${key}`);
            }
        }
        else if (!(f in raw)) {
            throw new Invalid(pointer(...base, f), `the "${f}" feature needs scopes.${f}`);
        }
    }
    if ("network" in raw) {
        const b = [...base, "network"];
        const n = raw.network;
        if (!isObject(n))
            throw new Invalid(pointer(...b), "must be an object");
        checkKeys(n, new Set(["origins", "methods", "allowPrivateNet"]), b);
        if (!("origins" in n))
            throw new Invalid(pointer(...b, "origins"), 'missing required key "origins"');
        const origins = strList(n.origins, [...b, "origins"], 1, LIMITS.scopes.maxOrigins, (o) => o === "*" ? null : originProblem(o));
        starAlone(origins, [...b, "origins"]);
        let methods = [...DEFAULT_NETWORK_METHODS];
        if ("methods" in n) {
            methods = strList(n.methods, [...b, "methods"], 1, HTTP_METHODS.length, (m) => HTTP_METHODS.includes(m) ? null : `must be one of ${HTTP_METHODS.join(", ")}`);
        }
        const allowPrivateNet = "allowPrivateNet" in n ? bool(n.allowPrivateNet, pointer(...b, "allowPrivateNet")) : false;
        out.network = { origins, methods, allowPrivateNet };
    }
    if ("exec" in raw) {
        const b = [...base, "exec"];
        const e = raw.exec;
        if (!isObject(e))
            throw new Invalid(pointer(...b), "must be an object");
        checkKeys(e, new Set(["commands", "allowShell", "cwdMode"]), b);
        if (!("commands" in e))
            throw new Invalid(pointer(...b, "commands"), 'missing required key "commands"');
        const commands = strList(e.commands, [...b, "commands"], 1, LIMITS.scopes.maxCommands, (c) => c === "*" ? null : commandProblem(c));
        starAlone(commands, [...b, "commands"]);
        const allowShell = "allowShell" in e ? bool(e.allowShell, pointer(...b, "allowShell")) : false;
        let cwdMode = "temp";
        if ("cwdMode" in e) {
            if (typeof e.cwdMode !== "string" || !CWD_MODES.includes(e.cwdMode)) {
                throw new Invalid(pointer(...b, "cwdMode"), `must be one of ${CWD_MODES.join(", ")}`);
            }
            cwdMode = e.cwdMode;
        }
        out.exec = { commands, allowShell, cwdMode };
    }
    if ("fs" in raw) {
        const b = [...base, "fs"];
        const f = raw.fs;
        if (!isObject(f))
            throw new Invalid(pointer(...b), "must be an object");
        checkKeys(f, new Set(["read", "write"]), b);
        const fs = {};
        for (const [key, feature] of [["read", "fsRead"], ["write", "fsWrite"]]) {
            if (!(key in f))
                continue;
            if (!has(feature))
                throw new Invalid(pointer(...b, key), `scopes.fs.${key} needs the "${feature}" feature`);
            fs[key] = strList(f[key], [...b, key], 1, LIMITS.scopes.maxFsEntries, (x) => x === USER_PICK ? null : fsEntryProblem(x));
        }
        out.fs = fs;
    }
    if ("secrets" in raw) {
        const b = [...base, "secrets"];
        const s = raw.secrets;
        if (!isObject(s))
            throw new Invalid(pointer(...b), "must be an object");
        checkKeys(s, new Set(["names", "bindings"]), b);
        if (!("names" in s))
            throw new Invalid(pointer(...b, "names"), 'missing required key "names"');
        const names = strList(s.names, [...b, "names"], 1, LIMITS.scopes.maxSecretNames, (x) => SECRET_NAME_RE.test(x) ? null : "must be 1–64 chars of A–Z, 0–9 and _, starting with a letter");
        const secrets = { names };
        if ("bindings" in s) {
            const bb = [...b, "bindings"];
            if (!isObject(s.bindings))
                throw new Invalid(pointer(...bb), "must be an object");
            const bindings = {};
            for (const [name, v] of Object.entries(s.bindings)) {
                if (!names.includes(name))
                    throw new Invalid(pointer(...bb, name), `binding "${name}" is not in names`);
                if (!isObject(v))
                    throw new Invalid(pointer(...bb, name), "must be an object");
                checkKeys(v, new Set(["origins", "commands"]), [...bb, name]);
                const granted = out.network?.origins ?? [];
                const origins = "origins" in v
                    ? strList(v.origins, [...bb, name, "origins"], 0, LIMITS.scopes.maxOrigins, (o) => granted.includes(o) ? null : "must be an entry of scopes.network.origins")
                    : [];
                const cmds = out.exec?.commands ?? [];
                const commands = "commands" in v
                    ? strList(v.commands, [...bb, name, "commands"], 0, LIMITS.scopes.maxCommands + 1, (c) => c === SHELL_BINDING || cmds.includes(c) ? null : 'must be an entry of scopes.exec.commands or "$SHELL"')
                    : [];
                bindings[name] = { origins, commands };
            }
            secrets.bindings = bindings;
        }
        out.secrets = secrets;
    }
    if ("openExternal" in raw) {
        const b = [...base, "openExternal"];
        const o = raw.openExternal;
        if (!isObject(o))
            throw new Invalid(pointer(...b), "must be an object");
        checkKeys(o, new Set(["schemes"]), b);
        if (!("schemes" in o))
            throw new Invalid(pointer(...b, "schemes"), 'missing required key "schemes"');
        const schemes = strList(o.schemes, [...b, "schemes"], 1, OPEN_EXTERNAL_SCHEMES.length, (x) => OPEN_EXTERNAL_SCHEMES.includes(x) ? null : `must be one of ${OPEN_EXTERNAL_SCHEMES.join(", ")}`);
        out.openExternal = { schemes };
    }
    return out;
}
/**
 * The effective binding of a granted secret name: its `bindings` entry, or
 * every granted origin and every granted command (never `"$SHELL"`).
 */
export function effectiveBinding(scopes, name) {
    const b = scopes.secrets?.bindings?.[name];
    if (b !== undefined)
        return { origins: [...b.origins], commands: [...b.commands] };
    return { origins: [...(scopes.network?.origins ?? [])], commands: [...(scopes.exec?.commands ?? [])] };
}
