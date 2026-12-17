---
name: intent-app
description: Build a small static web app that the user can install into Intent's app library and open in its own window (Intent apps, Labs). Use when the user asks for an "app", "tool", "widget" or "utility" to run in Intent, or for an intent-app.json bundle.
---

# Build an Intent app

An Intent app is a folder of static files (HTML, CSS, JavaScript, images) with an
`intent-app.json` manifest at its root. The user installs it into the app library,
approves its permissions and opens it in its own window. The app talks to Intent only
through `window.intent`. Intent apps are a Labs feature: tell the user so.

## 1. Start from a template

Copy `templates/quick-call/` (level 2: model calls) or `templates/repo-glance/`
(level 3: a folder picker plus `git`) from `intent-hq/intent-apps`, or run
`intent-apps init <dir> --id <id> --name "<Name>" [--template repo-glance]`. A
template contains:

| File | Purpose |
| --- | --- |
| `intent-app.json` | Manifest (edit `id`, `name`, `version`, `permissions`) |
| `index.html`, `app.js`, `style.css` | The app |
| `icon.png` | 256 px square PNG icon |
| `intent-sdk/` | The SDK, vendored. Do not edit. Import `./intent-sdk/index.js` |

Put the bundle in its own folder in the workspace, for example `apps/<id>/`.

## 2. Write the manifest

```json
{
  "manifestVersion": 1,
  "id": "pomodoro-timer",
  "name": "Pomodoro Timer",
  "version": "1.0.0",
  "description": "A focus timer.",
  "icon": "icon.png",
  "entry": "index.html",
  "permissions": { "level": 2, "features": ["notifications"] },
  "window": { "width": 480, "height": 360, "resizable": true }
}
```

Rules (an install fails with `invalid-manifest` and a JSON pointer otherwise):

- `id`: 3–64 chars of `a-z`, `0-9`, `-`, not starting or ending with `-`. It is the
  app's identity: keep it when you change the app.
- `name`: 1–64 chars, no control characters. `version`: SemVer such as `1.2.0`.
- `description` at most 280 chars. `icon` a `.png` file and `entry` an `.html` file in
  the bundle (default `index.html`).
- No other keys. `window`: `width` 320–4096 (default 960), `height` 240–4096
  (default 640), optional `minWidth`/`minHeight` up to the size, `resizable`,
  `alwaysOnTop` (needs the `alwaysOnTop` feature).
- Optional `publisher` (`name`, `url`, `keyId`) and `updateUrl` (https URLs) are
  reserved. Intent stores them but does not verify them yet, so leave them out unless
  the user asks.
- Validate with the schema `schema/intent-app.schema.json` or
  `intent-apps validate <dir>`.

## 3. Ask for the least access

| Level | Grants | Use for |
| --- | --- | --- |
| 1 | Browser APIs and per-app storage. `features` must be `[]` | Timers, calculators, notes |
| 2 | Level 1 plus the features you list | Apps that call models, notify, copy text, open links |
| 3 | Level 2 plus network, processes, files, clipboard read and secrets, each limited by a scope | Tools that must reach an API, run a CLI or read files |

Level 2 features: `models` (model calls), `notifications`, `workspaceRead` (read-only
live workspace metadata), `globalShortcuts`, `alwaysOnTop`, `clipboardWrite`,
`openExternal` (open https links in the browser), `tray` (a menu bar or tray item).
Level 3 features: `network`, `exec`, `fsRead`, `fsWrite`, `clipboardRead`, `secrets`.
`workspaceRead` needs an Intent with `intentAppsWorkspaceRead: 1`; `clipboardWrite` and
the features after it need an Intent with privileged apps (`intentAppsPrivileged`); an
older Intent refuses them with `invalid-manifest`, and a level 3 manifest with
`level-unavailable`.

Request only what the app uses. Use level 3 only when level 2 cannot do the job. The
user can decline every feature and narrow every scope, so the app must work, or explain
itself, when a call rejects with `forbidden`, `scope-denied` or `path-outside-root`.

## 3a. Level 3: scopes

A level 3 feature does nothing without a scope in `permissions.scopes`. Intent grants
the scope as written, or narrower, and checks each call against the granted part. A
scope for a feature that is not in `features`, or a scoped feature without its scope, is
`invalid-manifest`.

```json
"permissions": {
  "level": 3,
  "features": ["network", "exec", "fsRead", "secrets"],
  "scopes": {
    "network": { "origins": ["https://api.github.com"], "methods": ["GET"] },
    "exec": { "commands": ["git"], "cwdMode": "approved-dirs" },
    "fs": { "read": ["$USER_PICK"] },
    "secrets": { "names": ["GITHUB_TOKEN"], "bindings": { "GITHUB_TOKEN": { "origins": ["https://api.github.com"] } } }
  }
}
```

| Scope | Keys | Rules |
| --- | --- | --- |
| `network` | `origins` (1–64), `methods` (default `GET`, `HEAD`), `allowPrivateNet` (default false) | Origin: `https://host[:port]` or `http://…`, lowercase, no path, no default port. `*.example.com` matches subdomains only. `"*"` alone means every origin |
| `exec` | `commands` (1–64), `allowShell` (default false), `cwdMode` (`temp` default, `approved-dirs`, `any`) | A program name (`git`) or an absolute path. No shell unless `allowShell`. `"*"` alone means every program |
| `fs` | `read` with `fsRead`, `write` with `fsWrite` (1–32 each) | An absolute path, a `~/` path, or `"$USER_PICK"` (the user chooses folders). No `..`. A write root gives no read access |
| `secrets` | `names` (1–16, `A-Z0-9_`), `bindings` | A binding limits a name to some granted origins and commands (`"$SHELL"` for shell calls). Without a binding, a name is bound to every granted origin and command |
| `openExternal` | `schemes` (`https`, `mailto`; default `https`) | Optional. Also allowed at level 2 |

Ask for exact origins, exact commands, no shell and `cwdMode: "temp"` or
`"approved-dirs"`. Prefer `"$USER_PICK"` to fixed home folders.

## 3b. Risk tiers and approval

Intent computes a risk tier from the scopes and shows it in the approval dialog:

| Tier | When |
| --- | --- |
| `standard` | No level 3 feature, `openExternal` at most `https` |
| `scoped` | A level 3 feature, or `openExternal` with `mailto` |
| `critical` | A critical flag: `network-any-origin` (`"*"`), `network-private` (`allowPrivateNet`), `exec-any-command` (`"*"`), `exec-shell` (`allowShell`), `exec-cwd-any` (`cwdMode: "any"`), `fs-write-broad` (write to home, a parent of home or `/`), `fs-sensitive` (`~/.ssh`, `~/.aws`, `~/.gnupg` and other credential folders) |

Secret values: the user types them in Intent's own UI, never in the app. Intent keeps
them in the OS credential store of the daemon host (macOS Keychain, Windows Credential
Manager, Linux Secret Service), so they survive a restart (`persisted: true`). When no
store is available (often on a remote daemon), the value stays in memory until the daemon
restarts (`persisted: false`). If Intent can no longer read a value, `provided` turns
false and calls are `secret-missing`: ask with `secrets.request` again.

`intent-apps validate <dir>` prints the tier as `risk`. A critical app needs an extra
acknowledgement from the user, and with `exec-any-command` or `exec-shell` Intent asks
the user before each command by default. Avoid the critical flags.

Only the user approves. An agent can install a level 3 app but can never approve it,
grant a folder, give a secret value or answer a command prompt. Approval is bound to
the bundle hash: a change to any file resets it, drops the granted scopes, folders and
secret values, and the user must approve again. Intent always blocks its own data,
config and state folders, its sockets and its tokens, also for `/` roots and
`cwdMode: "any"`.

## 4. Use window.intent

```js
import { connect, IntentError } from "./intent-sdk/index.js";

const intent = connect(); // the host bridge in Intent, the mock bridge in a plain browser

const info = await intent.app.info();                  // appId, name, level, features, platform
await intent.storage.set("settings", { minutes: 25 }); // any JSON, ≤ 256 KiB per value, 10 MiB per app
const settings = await intent.storage.get("settings"); // undefined when missing
const { keys, nextCursor } = await intent.storage.list({ prefix: "notes/" });

await intent.notifications.show({ title: "Break time", body: "5 minutes", tag: "timer" });

const { providers, defaultProvider } = await intent.models.list();
const { text, provider, model } = await intent.models.complete({
  prompt: "Summarize: ...",
  system: "Answer in one paragraph.", // optional; also provider, model, reasoningEffort, timeoutMs
});
// Web search and web fetch (no other tools) on providers with webTools: true in models.list.
// The result then also has tools (["web"], or [] without support) and toolUses ({ name, title }[]).
const { text: answer, toolUses } = await intent.models.complete({ prompt: "Latest Node LTS?", tools: ["web"] });

// Level 2 (workspaceRead): live read-only workspace metadata (does not grant fsRead or exec)
const { workspaces, nextCursor: wsCursor } = await intent.workspaces.list({ includeArchived: false });
const workspace = await intent.workspaces.get(workspaces[0].id);

intent.on("session-ended", ({ reason }) => { /* save state; the window closes */ });

// Level 2 (privileged apps)
await intent.clipboard.writeText("copied text");                  // clipboardWrite, ≤ 1 MiB
await intent.os.openExternal("https://example.com/docs");        // openExternal; https (mailto if granted)
await intent.tray.set({ title: "Build", menu: [{ id: "run", label: "Run" }] }); // tray; null removes it
intent.on("tray-action", ({ itemId }) => { /* itemId null = the icon itself */ });

// Level 3
const res = await intent.network.fetch({
  url: "https://api.github.com/user",
  secretHeaders: { Authorization: "Bearer {{GITHUB_TOKEN}}" }, // Intent fills in the value; the app never sees it
});                                                            // { status, headers, bodyBase64, truncated, finalUrl }
const run = await intent.exec.run({ command: "git", args: ["status", "--short"], cwd: folder });
// { exitCode, signal, stdout, stderr, timedOut, truncated, durationMs }; a non-zero exit is not a rejection
const picked = await intent.fs.pickDirectory({ access: "read" }); // { path } or null; needs "$USER_PICK"
// The pickers reject with not-supported when the app library is on another machine: fall back to "~/" entries.
const text = await intent.fs.readText(`${picked.path}/README.md`); // SDK helper over fs.read
await intent.fs.writeText(`${outDir}/report.txt`, text);         // SDK helper over fs.write (fsWrite)
const { entries } = await intent.fs.list(picked.path);            // also fs.stat, fs.mkdir, fs.delete
const { secrets } = await intent.secrets.list();                  // name, provided, persisted, bindings; never a value
await intent.secrets.request("GITHUB_TOKEN", { reason: "Read your repositories" }); // Intent asks the user
const pasted = await intent.clipboard.readText();                 // clipboardRead, only while focused
```

Every call rejects with `IntentError { code, message, data? }`. Handle at least
`forbidden` (feature not approved), `unavailable` (no model provider signed in),
`rate-limited` (`data.retryAfterMs`), `timeout` and `disconnected`. Model calls are
one-shot (no streaming) and at most 2 run at a time.

Level 3 calls can also reject with these codes. Show the user what to do:

| Code | Meaning | What the app does |
| --- | --- | --- |
| `scope-denied` | The origin, method, command, shell, `cwd` or URL scheme is outside the granted scope | Tell the user the scope; do not retry |
| `private-network-blocked` (`data.address`) | The host resolves to a loopback, private or link-local address | Use a public host, or ask for `allowPrivateNet` |
| `path-outside-root` (`data.reason`, `data.path`) | `outside-root`: no granted folder has the path. `blocked`: Intent protects it | Ask the user to pick the folder again |
| `secret-not-bound` (`data.name`) | The secret is not granted, or not bound to this origin or command | Fix the manifest bindings |
| `secret-missing` (`data.name`) | The user has not given a value yet, or Intent can no longer read it | Call `secrets.request(name)` and wait for `secrets-changed` |
| `user-denied` | The user denied (or did not answer) the command prompt | Stop; do not retry in a loop |
| `process-killed` | The session ended while the command ran | Nothing; the window closes |
| `command-not-found` (`data.command`) | The program is not on the `PATH` | Tell the user to install it |
| `network-error` (`data.detail`) | DNS, connect, TLS or too many redirects | Retry later |
| `file-not-found`, `file-exists` | File system state | Normal handling |
| `not-supported` (from a picker) | The app library is on a daemon of another machine, so there is no native picker | Use literal `~/…` scope entries, or explain it |

## 5. Stay inside the sandbox

The app runs under this Content-Security-Policy, with no network access:

- All code and assets are files in the bundle. No CDN, no remote scripts, fonts or
  images, no `fetch`/XHR/WebSocket (`connect-src 'none'`).
- No inline `<script>` and no `eval`: use `<script type="module" src="app.js">`.
  Inline styles are allowed.
- No forms that submit (`form-action 'none'`), no iframes, no plugins.
- **List `openExternal` if your app has external links.** A link that leaves the app
  (`window.open`, `target="_blank"`, a navigation away) opens in the browser only with
  the `openExternal` feature and a granted scheme (default `https`). Otherwise Intent
  drops it without a message. This applies at every level, so a level 1 app cannot
  open external links: use level 2 with `openExternal`. The app window itself never
  navigates away.
- Use `intent.storage` (or `localStorage`/IndexedDB, which are per app) for state.
- A level 3 app has the same CSP. Its network, process and file access goes only
  through `intent.network`, `intent.exec` and `intent.fs`, which Intent checks.

Bundle limits: at most 2000 files, 16 MiB per file, 64 MiB in total, no symlinks.
Do not add build tools unless the user asks; plain ES modules work. If you do bundle,
commit the built output in the bundle folder.

## 6. Test in a plain browser

Run `intent-apps serve <dir>` (serves the bundle with the app CSP at
`http://127.0.0.1:5179/`). Without `window.intent` the SDK uses its mock bridge: storage
in `localStorage`, a mock model that echoes the prompt, notifications in the console.
Check the console for CSP errors.

The mock never does real network, process or file access. For level 3, give it fake
answers in `connect({ mockOptions })` (they apply only without `window.intent`):

```js
const intent = connect({ mockOptions: {
  manifest,                                             // or level, features, grantedScopes, requestedScopes
  files: { "/home/mock/repo/README.md": "# Demo\n" },   // in-memory files; null = a folder
  pick: () => "/home/mock/repo",                        // the fake folder picker
  fetch: (req) => ({ status: 200, body: "{}" }),        // fake HTTP answers
  exec: (req) => ({ exitCode: 0, stdout: "ok\n" }),     // fake process answers
  secrets: { GITHUB_TOKEN: "test-value" },              // provided values
  secretStore: "available",                             // or "unavailable": persisted false
  promptAnswer: "allow",                                // or "deny", "manual"
} });
```

The mock applies the same scope checks and denial codes as Intent, so you can test each
denial. `templates/repo-glance/app.js` shows a complete example.

## 7. Install

Validate first (`intent-apps validate <dir>`). Then install with `ws.appLibrary.install`
in the Intent workspace API, `dryRun: true` first. `path` is the bundle folder relative to
the workspace root; the tool always installs from your own workspace.

```js
await ws.appLibrary.install({ path: "apps/pomodoro-timer", dryRun: true });
const r = await ws.appLibrary.install({ path: "apps/pomodoro-timer" });
// r.app: { id, name, version, bundleHash, permissions, approval, ... }; r.nextStep says what the user must do
// after a change: { path, replace: true } (the user must approve the new version)
```

`ws.appLibrary.list()` and `ws.appLibrary.get(appId)` read the library, and
`ws.help("appLibrary")` has the full reference. A refusal starts with its code, for
example `invalid-manifest: ... {"field":"/name"}`, `invalid-bundle`, `path-not-found` or
`app-exists` (add `replace: true`). If `ws.appLibrary` is undefined, Intent is older: ask
the user to install the folder from the app library.

Agents cannot approve an app or open it. Tell the user to open the app library in
Intent, review the permissions and approve. For a level 3 app, tell the user the risk
tier and which scopes the app asks for, and why. Every change to any file gives a new
bundle hash, and the user must approve again.
