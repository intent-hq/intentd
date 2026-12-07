# intentd

`intentd` is a local-first, headless Rust daemon that owns the Intent domain model —
workspaces, notes, tasks, comments, agents, git, pull requests, scripts, terminals, files,
and events — and exposes it over a **JSON-RPC 2.0** API. Clients (a desktop UI, a CLI, or an
agent acting as an MCP client) are thin: all business logic lives in the daemon.

This repo is consumed as a git submodule by [intent-hq/intent](https://github.com/intent-hq/intent).

## What it is

- **Local-first.** The default transport is a **Unix-domain socket** (mode `0600`,
  newline-delimited JSON-RPC frames). A secure **WSS/TLS** LAN transport (bearer auth,
  origin allow-list, TLS fingerprint pinning) runs alongside it; there
  is no plaintext TCP product transport.
- **Single source of truth.** The daemon owns all durable state in **SQLite** (via `sqlx`
  with embedded migrations); clients hold only ephemeral UI state.
- **One service layer, many transports.** Transports are thin; the shared `WorkspaceApi`
  service surface is the single code path every listener — and the agent-facing MCP
  server — calls.

## Architecture

A single cargo **workspace** with 12 crates. Dependency direction is enforced per the
"Dependency-direction rules" in the monorepo's `docs/ARCHITECTURE.md`: `intent-core` is
the leaf, `intent-transport` depends only on `intent-services` (never on `intent-store`),
and the `intentd` binary is the only composition root that wires concrete
implementations together.

```text
                       ┌──────────────────────────────┐
                       │     intentd (bin)            │  CLI: serve / call / status / stop / doctor / …
                       │   composition root           │  wires store → services → transport
                       └───────────────┬──────────────┘
                                       │
        ┌──────────────────────────────┼──────────────────────────────┐
        ▼                              ▼                               ▼
┌───────────────┐            ┌──────────────────┐            ┌──────────────────┐
│ intent-store  │  ◄───────  │ intent-services  │  ◄───────  │ intent-transport │
│ SQLite + sqlx │            │  WorkspaceApi    │            │ UDS listener +   │
│  migrations   │            │  implementation  │            │ JSON-RPC router  │
└───────┬───────┘            └────────┬─────────┘            └────────┬─────────┘
        │                             │                               │
        └─────────────────────────────┴───────────────┬───────────────┘
                                                       ▼
                                              ┌──────────────────┐
                                              │   intent-core    │  leaf: ids, errors→codes,
                                              │  domain + traits │  Config/paths, Workspace/Note,
                                              └──────────────────┘  WorkspaceApi trait
```

The diagram shows the core service path. The composition root also wires the ACP agent
runtime, source-control, git, PTY, and search engines into the service layer.

| Crate | Role |
| --- | --- |
| `intent-core` | Leaf domain vocabulary: ids, `Error`→JSON-RPC code mapping, `Config`/path resolution, domain model, the `WorkspaceApi` trait. |
| `intent-store` | SQLite persistence via `sqlx` + embedded migrations. |
| `intent-services` | `WorkspaceApi` implementation (the shared service surface) + the `AgentManager`, MCP callback server, and per-domain ops. |
| `intent-transport` | JSON-RPC router + UDS listener, the WSS/TLS listener, bearer auth + origin allow-list, and heartbeat. |
| `intentd` | Binary composition root + CLI (`serve`/`call`/`status`/`stop`/`doctor`/`settings`/`import`/`mcp-bridge`). |
| `intent-acp` | ACP client core + `AgentManager` orchestration, agent→BE MCP callback server, and the loopback MCP bridge. |
| `intent-providers` | Provider registry + model resolution for spawning agent runtimes. |
| `intent-sourcecontrol` | GitHub/PR via `octocrab` (REST + GraphQL), token resolution, GHE support. |
| `intent-git` | Local git over `libgit2` (status/stage/commit/branches/merge-conflict + worktree/diff helpers). |
| `intent-context` | Ripgrep/symbol-backed context engine (auggie codebase-retrieval is **won't-port**). |
| `intent-pty` | Unified `portable-pty` host for interactive terminals **and** scripts. |
| `intent-search` | Gitignore-aware content + filename search over ripgrep/`ignore`/`globset`. |

## Install

Installing intentd installs the **sitter** — a small self-updating supervisor shim,
packaged and named `intentd` (built from `crates/intentd-sitter`). On the first
`serve` (including one launched by `start`) it downloads the real daemon from the per-channel release manifests (**stable** by
default) — served from the public
[intent-hq/intentd-releases](https://github.com/intent-hq/intentd-releases) mirror
first, with a coded fallback to this repo (see
[Channel manifests](#channel-manifests)) — checks for updates at most once a day on
stable (every 12–24 hours on alpha/beta; see [How updates work](#how-updates-work)), forwards daemon CLI args verbatim, and respawns the daemon
whenever it exits on its own, cleanly or not (a crash, or a stray signal sent to the daemon
alone); only stopping the supervisor (`intentd stop`, or a signal to the supervisor) keeps it
down. Background `start` launches this same supervised `serve`; one-shot
subcommands (`doctor`, `status`, `stop`, `call`, …) run the already-installed daemon immediately
without checking for or installing updates. You never install the daemon binary
directly.

> **Note:** although this repository is private, the install commands below work
> unauthenticated: the daemon's channel manifests and platform archives **and** the
> sitter installer assets (archives, `.deb` packages, the `install.sh` / `install.ps1`
> scripts, and the archives the Homebrew formula downloads) are all mirrored to the
> public [intent-hq/intentd-releases](https://github.com/intent-hq/intentd-releases)
> repo — the permanent public distribution channel for release assets (manifests,
> download URLs, and the Homebrew formula keep pointing at it even after this repo
> goes public). The formula itself lives in the public `intent-hq/homebrew-tap`.

> **Installing for the Intent desktop app?** You don't need to: desktop releases in
> [intent-hq/cloudlands-releases](https://github.com/intent-hq/cloudlands-releases)
> bundle intentd as a sidecar and are self-contained. Install standalone intentd only
> for a **headless** machine (a remote Linux box, a spare Mac) that the desktop/mobile
> apps connect to remotely — see
> [Pairing a remote client](#pairing-a-remote-client-wss). The user-facing install
> guide lives on the
> [intent-hq/intentd-releases README](https://github.com/intent-hq/intentd-releases#readme);
> keep the two in sync when editing this section.

**Anonymous update statistics.** The sitter fetches each channel manifest through
`https://updates.intentapp.dev/channel/<channel>.json` first. The request carries
only the target triple, sitter version, install source (`brew` / `deb` / `script` /
`windows` / `unknown`), check trigger (`startup` / `daily` / `idle` / `manual`), and a once-per-UTC-day flag (from a date in
`state.json`); no IDs are sent and the IP is not stored. The endpoint answers with a
redirect, and the sitter accepts only the official
`github.com/intent-hq/{intentd-releases,intentd}` channel asset (then GitHub's asset
hosts), so manifests always come from GitHub. Any failure — down, 404, slow, or an
unexpected redirect — falls back to GitHub directly. To opt out, set
`DO_NOT_TRACK=1` or `INTENTD_DISABLE_TELEMETRY=1`, or add `telemetry = false` to
`<data-dir>/sitter/config.toml` (kept when `intentd sitter channel` rewrites the pin).

### Requirements

The daemon expects a few tools on the host it runs on:

- **git** — required. Workspace provisioning and daemon-side fetch (including the
  fetch step of pull) shell out to the `git` CLI (local status/stage/commit and
  push use bundled libgit2).
- **Node.js** (with `npm`/`npx`) — required to run the coding-agent provider CLIs:
  several providers are npm-installed or launched via pinned `npx` packages
  (auggie, claude-code, codex, …).
- **gh** (GitHub CLI) — optional. Enables the GitHub integration without a manual
  token: the daemon resolves its GitHub token as secrets store (the in-app GitHub
  connection) → `GITHUB_TOKEN`/`GH_TOKEN` env → `gh auth token`.

### One-line script (macOS / Linux)

```sh
curl -fsSL https://github.com/intent-hq/intentd-releases/releases/download/sitter-latest/install.sh | sh
```

Detects OS and architecture, downloads the matching `sitter-latest` archive, verifies
its `.sha256` sidecar, and installs `intentd` to `/usr/local/bin` when writable, else
`~/.local/bin` (override with `INTENTD_INSTALL_DIR`). Re-running updates in place.

After installing, the script offers to register intentd as a per-user service that
starts at login (systemd user unit on Linux, launchd LaunchAgent on macOS — the same
definitions the `.deb` and Homebrew installs use) and starts it immediately. The
prompt reads from the terminal, so it works with `curl … | sh`; non-interactive runs
skip service setup with a hint. Set `INTENTD_INSTALL_SERVICE=1` (or pass `--service`
on a direct run) to set it up without prompting, `INTENTD_INSTALL_SERVICE=0` /
`--no-service` to skip. On headless Linux boxes, user services only start at boot
once lingering is enabled (`sudo loginctl enable-linger $USER` — the script prints
this hint).

When a service is set up, the script also asks whether it should auto-resume
interrupted agents at startup (see [Auto-resume on start](#auto-resume-on-start);
answering `auto` — the default — writes nothing). `INTENTD_AUTO_RESUME=auto|on|off`
(or `--auto-resume=<value>` on a direct run) answers non-interactively.

```sh
intentd pair   # pairing info for remote clients (URL/token/fingerprint) — skip if only the local desktop app uses this daemon
```

To connect the desktop or iOS app from another machine, run `intentd pair` once the
daemon is running (the service starts it; if you declined service setup, start it
with `intentd start` first) — see
[Pairing a remote client](#pairing-a-remote-client-wss).

### One-line script (Windows)

```powershell
powershell -c "irm https://github.com/intent-hq/intentd-releases/releases/download/sitter-latest/install.ps1 | iex"
```

Installs `intentd.exe` to `%LOCALAPPDATA%\intentd\bin` (override with
`INTENTD_INSTALL_DIR`) and adds that directory to the user `PATH`. After installing,
it offers to register a per-user Scheduled Task that runs `intentd serve`
at logon and starts it now; non-interactive runs skip with a hint. Set
`$env:INTENTD_INSTALL_SERVICE = '1'` (or `-Service` on a direct run) to set it up
without prompting, `'0'` / `-NoService` to skip. When the task is set up, the
installer also asks whether the service should auto-resume interrupted agents at
startup (see [Auto-resume on start](#auto-resume-on-start));
`$env:INTENTD_AUTO_RESUME = 'auto'|'on'|'off'` (or `-AutoResume auto|on|off` on a
direct run) answers non-interactively.

```powershell
intentd pair   # pairing info for remote clients (URL/token/fingerprint) — skip if only the local desktop app uses this daemon
```

To connect the desktop or iOS app from another machine, run `intentd pair` once the
daemon is running (the scheduled task starts it; if you declined task setup, start it
with `intentd start` first) — see
[Pairing a remote client](#pairing-a-remote-client-wss).

### Homebrew (macOS / Linux)

```sh
brew install intent-hq/tap/intentd
# Run as a login service (launchd/systemd) — executes `intentd serve`:
brew services start intentd
# Pairing info for remote clients (URL/token/fingerprint) — skip if only the
# local desktop app uses this daemon; see "Pairing a remote client" below:
intentd pair
```

The formula lives in [intent-hq/homebrew-tap](https://github.com/intent-hq/homebrew-tap),
ships the sitter for both macOS targets (Apple Silicon `aarch64-apple-darwin` and Intel
`x86_64-apple-darwin`) as well as Linux, and is updated automatically by every
`sitter-vX.Y.Z` release. Which **daemon** version you run is decided by the sitter's
release channel (stable by default), not by the formula version.

### Debian / Ubuntu (.deb)

Sitter releases ship Debian packages (`intentd_<version>_amd64.deb` /
`intentd_<version>_arm64.deb`, with constant-named `intentd_amd64.deb` /
`intentd_arm64.deb` copies on the fixed `sitter-latest` release) installing the sitter at
`/usr/bin/intentd` and a systemd **user** unit at
`/usr/lib/systemd/user/intentd.service` (runs `intentd serve`):

```sh
curl -fLO https://github.com/intent-hq/intentd-releases/releases/download/sitter-latest/intentd_amd64.deb
sudo apt install ./intentd_amd64.deb
# The package does not auto-enable the unit (it is per-user); start it at login with:
systemctl --user enable --now intentd
# Pairing info for remote clients (URL/token/fingerprint) — skip if only the
# local desktop app uses this daemon; see "Pairing a remote client" below:
intentd pair
```

### Direct download

Download the archive for your platform from the fixed
[`sitter-latest`](https://github.com/intent-hq/intentd-releases/releases/tag/sitter-latest)
release on the public mirror — `intentd-<triple>.tar.xz` on macOS/Linux,
`intentd-<triple>.zip` on Windows, each with a `.sha256` sidecar — extract it, and put
`intentd` on your `PATH`:

```sh
curl -fLO https://github.com/intent-hq/intentd-releases/releases/download/sitter-latest/intentd-aarch64-apple-darwin.tar.xz
tar -xJf intentd-aarch64-apple-darwin.tar.xz
# → intentd-aarch64-apple-darwin/intentd
```

Once the daemon runs, `intentd pair` prints the pairing info remote clients need
(URL/token/fingerprint) — skip it if only the local desktop app uses this daemon;
see [Pairing a remote client](#pairing-a-remote-client-wss).

### Start, status, stop, and restart

The installed `intentd` launcher supports these commands on **Windows, macOS, and
Linux**. `intentd --help` lists them and `intentd start --help` explains startup;
both work before the daemon is installed and do not start or download anything.

```sh
intentd start                  # detach and wait for readiness
intentd status                 # print live daemon status
intentd restart                # replace the supervised daemon, or start if stopped
intentd stop                   # wait for shutdown; already stopped succeeds
intentd start --resume-all      # start again and resume interrupted agents
```

`start` returns successfully after the daemon answers `system.status`, with a
60-second default readiness budget. The supervisor and daemon keep running after
the invoking terminal closes. Repeating `start` against a healthy daemon succeeds
without restarting it; new launch options apply only when starting a stopped daemon.
Concurrent starts share startup ownership. A failed launch exits nonzero and prints
where to inspect logs: **`<data-dir>/sitter/start.log`**, which appends supervisor and
daemon stdout/stderr. A first launch may need to download the daemon; if it fails,
inspect that log before retrying.

`start` accepts the same options as `serve`: `--mode <local|remote>`, `--insecure`
(development only, disables TLS and bearer authentication on the TCP listener),
`--resume-all`, and `--specialists-dir <PATH>`. It inherits the same configuration
and environment, including `INTENTD_DATA_DIR`, `INTENTD_CONFIG`, and
`INTENTD_CHANNEL`; `--sitter-channel` remains a per-launch channel override.
Use the same data directory/environment for all lifecycle commands. There is no
`--data-dir` startup flag; set `INTENTD_DATA_DIR` instead. Run `intentd help serve`
for the installed daemon's detailed options.

`restart` takes no launch options. For a running supervised daemon it keeps the
supervisor and its original launch options, gracefully stops the child, and respawns
on the installed version/current channel pin. This works for manually launched
supervisors and service-launched supervisors, including Windows Scheduled Tasks.
On macOS/Linux it returns after sending SIGHUP; use `status` to check readiness.
On Windows it waits for replacement readiness and returns nonzero on timeout.
When stopped, `restart` uses the same detached, readiness-checked path as `start`,
with the current invocation's environment/configuration and the same startup log.
It does not replace a healthy unsupervised daemon. To change launch options, stop
first, then use `start` with the desired options.

**Background startup does not install or enable a service or Scheduled Task**, nor
change boot/login persistence. Use the installer or service manager for that.
`stop` confirms shutdown but does not disable an existing login service/task.
`intentd serve` stays in the foreground under the installed launcher. A direct
bare daemon build (`cargo run -p intentd -- serve`) also stays in the foreground,
but has no sitter supervision; `start` and `restart` belong to the installed
launcher, not that binary. Other commands pass through to the daemon; after
installation, `intentd help` lists its full command set.

### Auto-resume on start

Whether the daemon resumes interrupted agents when it starts (as a service or via
`intentd serve` / `intentd start`) is governed by the
`agents.resumeInterruptedOnStart` setting:

- **`auto`** (default) — resume only on headless hosts (no display detected).
  Servers keep resuming on start; desktop hosts (macOS/Windows/Linux with a
  display) do **not** silently resume — the desktop app's resume prompt is the
  resume path there.
- **`on`** — always resume interrupted agents on start.
- **`off`** — never resume on start.

Note for Linux services: a systemd user unit (the `.deb` unit, the one
`install.sh` writes, and `brew services` on Linux) does not inherit the
graphical session's `DISPLAY`/`WAYLAND_DISPLAY`, so under `auto` the daemon
classifies the service as headless and resumes on start even on a desktop.
Set the setting to `off` to keep a Linux desktop service from resuming.

Change it with the settings CLI (applies at the next daemon start):

```sh
intentd settings agents.resumeInterruptedOnStart on|off|auto
```

`intentd serve --resume-all` (or `intentd start --resume-all`) force-enables the
sweep for that single run, regardless of the setting.

**Update-triggered restarts always resume**, regardless of the setting: when the
sitter installs an update and respawns the daemon (periodic mid-run check,
`intentd update` followed by a restart, or an update adopted during failed-start
backoff), it marks the respawn with `INTENTD_UPDATE_RESTART=1` and the daemon
runs the resume sweep so agents interrupted by the update pick up where they
left off. The setting governs all other starts: `intentd restart` with an
unchanged version, crash respawns, service restarts, and fresh boots.

### Channels

The sitter follows the **stable** channel by default. To durably switch a machine to
beta (or back), use the sitter-owned `intentd sitter channel` command:

```sh
intentd sitter channel        # print the effective channel and its origin, e.g. "beta (from config)"
intentd sitter channel beta   # pin beta in <data-dir>/sitter/config.toml
intentd sitter channel beta --redownload && intentd restart   # switch and activate now
```

- **Setting a channel** writes the pin to `<data-dir>/sitter/config.toml`
  (user-editable; unlike `state.json`, never rewritten by the updater). Services
  started via `brew services` or the .deb's systemd user unit pass no channel flag or
  env, so they follow the pin — no formula or unit edits needed. A running service
  picks a new pin up at its next periodic update check; `intentd restart` applies it
  immediately.
- **`--redownload`** (set form only) additionally fetches the new channel's manifest
  right away and force-installs its version, **bypassing the newer-only comparison** —
  this is the explicit downgrade path for beta → stable. It never touches the running
  daemon; the new binary becomes active only after a restart. If the install fails,
  the command exits non-zero but the channel pin is still written.
- **`intentd restart`** replaces a running supervised daemon or starts a stopped
  daemon in the background on all three platforms. See
  [Start, status, stop, and restart](#start-status-stop-and-restart) for readiness
  and launch-option behavior.
- **`intentd update`** forces an update check on the effective channel right now,
  instead of waiting for the periodic serve-mode check. When a newer version is
  available it downloads and installs it (newer-only — never a downgrade), then
  restarts a running supervised daemon via the same SIGHUP path as `intentd restart`
  so the new version takes effect immediately (with no running service, the new
  binary simply takes effect on the next start; on Windows the install still
  happens — run `intentd restart` to activate it). `intentd update --check` is the
  dry-run form: it reports the installed and latest versions without downloading or
  installing anything. Exit 0 means the check succeeded, whether or not an update
  is available — parse stdout to tell the two apart.

Per-launch overrides still work and take precedence over the pin — pass
`--sitter-channel beta` or set `INTENTD_CHANNEL=beta`:

```sh
intentd --sitter-channel beta serve
```

Effective-channel precedence: `--sitter-channel` flag > `INTENTD_CHANNEL` env >
`sitter/config.toml` > stable default. A flag/env selection stays pinned for that
process's lifetime (its periodic checks do not re-read the config file).

`--sitter-*` flags, launcher help, and the intercepted `sitter` / `start` /
`restart` / `update` commands belong to the sitter and are never forwarded; other
arguments (e.g. `serve`, `--resume-all`, `--version`) go to the daemon verbatim. A leading `--` forwards even those
literally (`intentd -- restart` sends `restart` to the daemon).

### How updates work

- On `intentd serve` the sitter checks the channel manifest at startup and then on a
  schedule that depends on the channel; when a newer daemon version lands it
  downloads, sha256-verifies, and installs it atomically, then restarts the daemon on
  the new version. Unless the channel was pinned by flag/env at launch, each check
  re-reads the `config.toml` pin first, so `intentd sitter channel` takes effect on a
  running service without a restart.
- **Stable** makes at most one successful automatic check per UTC day: at startup
  if no check succeeded today (otherwise it starts the installed version with no
  request), then a local tick about every hour checks only once the UTC day has
  rolled over, so most installs check within the first hour after midnight UTC. A
  failed check (offline) is not counted, so the next tick retries. A newer version
  is staged and the daemon restarts into it the next moment no turn is in flight;
  if it still has not 24 h after staging, the sitter forces the restart.
  `last_check_at` in `state.json` records the last successful automatic check.
- **Alpha and beta** keep the randomized 12–24 h cadence, which force-restarts onto
  a found version, plus the idle-triggered checks below.
- Manifest fetches try the public `intent-hq/intentd-releases` mirror first and fall
  back to this repo's release URLs if the mirror fetch fails (see
  [Channel manifests](#channel-manifests)). Archive URLs come from inside the chosen
  manifest, so downloads need no separate fallback.
- Automatic checks are strictly **newer-only** — they never downgrade. The only
  downgrade path is an explicit `intentd sitter channel <channel> --redownload`
  (see [Channels](#channels)).
- On alpha and beta, idle daemons update sooner than that cadence: once no agent has had a turn in
  flight for `updates.idleGraceSeconds` (default 120 s), the daemon asks its sitter to
  check right away (via `SIGUSR2`, at most every `updates.idleCheckIntervalMinutes`,
  default 60), the sitter stages any newer version, and the daemon restarts into it
  the next moment no turn is in flight — so an idle daemon picks up a publish within
  about an hour, while a continuously busy daemon still gets the forced 12–24 h
  restart. `updates.checkOnIdle=false` (a live setting, no restart) disables the
  idle-triggered path and leaves only the periodic one. On stable an idle request
  makes no network check unless the day's check is still due, but it still lets an
  already-staged version restart.
- `intentd update` forces a check right away on every channel (it never counts as
  stable's daily check) — no waiting for the scheduled check and no restart required; `intentd update --check` reports what would happen without
  installing (see [Channels](#channels)).
- One-shot subcommands (`doctor`, `status`, `stop`, `call`, …) never check for or
  install updates: they run the already-installed daemon directly. If no daemon is
  installed yet, they fail fast with guidance to start it first (`intentd start`,
  `intentd serve`, or `brew services start intentd`) so it gets installed.
- Sitter state lives under `<data-dir>/sitter/` (`versions/<version>/intentd`,
  `state.json`, `config.toml` — the channel pin, `sitter.pid` — the serve-mode
  sitter's pid while it runs, `start.log` — background startup/output log, `tmp/`).
  The current and previous daemon versions are kept; older ones are pruned.
- If a `serve` update check fails (e.g. offline), the sitter falls back to the last
  installed daemon; only a first `serve` with nothing installed and no network exits
  with an error.
- The sitter updates **itself** on the same checks (and on `intentd update`): it reads
  `sitter-latest/sitter.json` on the public mirror and, when a newer sitter is
  published, verifies its sha256 and writes it over its own binary. Nothing restarts;
  the new sitter runs the next time the service starts. This applies only to
  `install.sh` / `install.ps1` and direct-download installs in a directory the user
  can write. Homebrew and `.deb` installs log that a newer sitter is available and
  how to upgrade (`brew upgrade intentd`, or the new `.deb`); cargo build outputs are
  never touched. Opt out with `INTENTD_SITTER_SELF_UPDATE=0` or `self_update = false`
  in `<data-dir>/sitter/config.toml`.

## Quickstart

```bash
# 1. Build the workspace
cargo build --workspace

# 2. Start the daemon (UDS) in one shell
cargo run -p intentd -- serve
#   intentd listening on UDS path=~/Library/Application Support/intentd/intentd.sock

# 3. In another shell, make a JSON-RPC call
cargo run -p intentd -- call workspace.list
#   { "workspaces": [] }
cargo run -p intentd -- call note.list --params '{"workspaceId":"ws-1"}'
#   { "notes": [] }

# 4. Probe liveness and run diagnostics
cargo run -p intentd -- status   # intentd: up / workspaces: N
cargo run -p intentd -- doctor   # data-dir writable + SQLite/migrations current
```

Paths are resolved via the `directories` crate and can be overridden with the
`INTENTD_DATA_DIR` and `INTENTD_CONFIG` environment variables. The data dir holds the SQLite
database (`intentd.db`) and the socket (`intentd.sock`).

### Repairing a damaged search index

Notes and chat messages are indexed for search by FTS5 tables (`note_fts`,
`agent_message_fts`) that triggers update on every write. If one is damaged, writes that
touch it fail with `database disk image is malformed` (code 267) although the notes and
messages themselves are intact. The chat message index is keyed on its own search ids,
so a copy or dump/restore keeps it in step; a copy that brings back only some of its
tables does not, and search then misses messages or returns wrong ones. Doctor reports
that as an out-of-step chat message search index. Older versions keyed the index on the
implicit rowid of `agent_message`, which a dump/restore renumbers, and then every new
message failed to save. `intentd doctor` attributes each `integrity_check` problem and
names a damaged index; it exits non-zero while any integrity problem remains. To rebuild
the index:

```bash
intentd stop             # quit the Intent app too; the repair needs exclusive ownership
intentd repair-indexes   # add --all to rebuild every index even when none is damaged
```

The command refuses while a daemon holds the data dir or database lock. It checks the
database read-only first and changes nothing when the schema version differs from the
binary, when the check finds damage outside the search indexes (rebuilding could then
overwrite damaged pages of canonical tables; copy the whole data folder before attempting
recovery), or when no index is damaged. Otherwise it copies `intentd.db` and its WAL to
`<data dir>/backups/intentd.db-<UTC timestamp>/`, rebuilds the damaged indexes from the
canonical tables and runs the integrity check again (exit 0 when clean).

### Installed Codex and Claude CLIs

Install and authenticate the canonical `codex` or `claude` executable on the
execution host. In remote workspaces this is the daemon/worker host, not the desktop.
Intent resolves executable files through PATH, supported installer/version-manager
locations and captured login-shell PATH; aliases and shell functions do not qualify.
Node.js and npx remain prerequisites for the pinned upstream ACP adapters.

Upgrade the installed CLI and refresh the model picker to discover its current model
advertisements. Intent keeps the adapter pin fixed and supplies the resolved absolute
CLI path through `CODEX_PATH` or `CLAUDE_CODE_EXECUTABLE`. Inherited overrides cannot
redirect it. Missing or incompatible CLIs fail explicitly; bundled adapter dependencies
never supply a fallback runtime or model. A future CLI protocol change can still require
an adapter update. Catalog membership does not establish account entitlement.

Provider authentication/configuration and network environment are preserved. Captured
login-shell values are below inherited daemon values (including empty values), then
trusted daemon overrides and the selected runtime/policy take precedence. Codex custom
credential variables referenced by its configuration are included. Login-shell capture
is cached: restart the daemon after changing shell-only environment or PATH. Intent
always enforces its Codex native-subagent denial and Claude tool restrictions.

Codex model probes use private temporary profiles, copy supported auth/routing
configuration, and exclude user MCP servers/hooks. Claude model probes retain user
settings for authentication (`settingSources: ["user"]`), disable tools (`tools: []`),
and enforce `strictMcpConfig: true` with no MCP servers; they do not strip user hooks.
Neither provider's model probes send prompts or initiate login. The installed executable,
bounded version observation, adapter pin and private auth/config fingerprint identify
each cached catalog. Explicit refresh observes changes even behind
an unchanged CLI wrapper. Last-good fallback is confined to that identity. Codex/Claude
catalogs are memory-only; the first request after daemon restart must probe again.
Catalog fingerprinting inspects relevant credential/configuration files with a 1 MiB
limit per file. An unreadable or oversized file makes catalog discovery unavailable
without reusing a previous account's models; these catalog inspection limits do not
block ordinary installed-CLI launches.
Existing sessions retain their process; new/recreated launches resolve the installed CLI
again. Resuming across upgrades remains subject to adapter/CLI compatibility.

The opt-in functional test runs the actual pinned adapters against synthetic installed
CLIs over authenticated, fingerprint-pinned WSS. It replaces only CLI executables, checks
catalog refresh, selected-model turns and same-process continuity across CLI replacements,
and never uses provider accounts. Prepare the exact packages named by `crates/intent-providers/src/config.rs` outside the checkout,
including their optional dependencies. Set `INTENTD_TEST_CODEX_ADAPTER` and
`INTENTD_TEST_CLAUDE_ADAPTER` to their package directories (containing `package.json`), then:

```bash
cargo nextest run -p intentd --test suite_wss_g_r -E 'test(/^e2e_wss_installed_cli::/)' --run-ignored all --test-threads 1
```

This Unix fixture requires Node and Python 3. It excludes host tracing only for its
synthetic processes; production timeouts remain unchanged. It is adapter compatibility
proof with controlled CLIs, not a live account or cross-platform certification.

### Codex diagnostics

`intentd doctor` reports the pinned managed Codex ACP adapter, Node/npx prerequisites,
and the canonical installed Codex path with a bounded `--version` observation. Production
selection ignores `providers.paths.codex`, local `codex-acp` installations and inherited
`CODEX_PATH`; the daemon sets its selected runtime path and fixed `CODEX_CONFIG` policy.

The configured adapter pin is configuration, not a measured version. Ordinary doctor
does not resolve or install its npm package, so the adapter version remains unknown.
Package metadata applies only to an established selected entrypoint and is labeled
**metadata, not measured**. The runtime measurement comes from the installed CLI, never
from a neighboring bundled dependency. Failed version checks remain explicitly unknown.

On Linux, `/bin/bash` is required for private process supervision during both
normal installed-CLI launch version checks and diagnostic probes. If it is unavailable,
normal launch checks fail and diagnostic results remain unknown. Intent does not install
Bash or fall back to another shell.

On macOS, diagnostics report the selected launch and configured managed pin without
resolving the package or inspecting ignored local adapters. Adapter and catalog diagnostic process probes are explicitly unsupported because
detached-child cleanup cannot be guaranteed. The normal installed-CLI version check
remains enabled and bounded, with direct-child/process-group cleanup on a best-effort
basis; escaped detached descendants are not guaranteed to be contained. Even with `--codex-models`, macOS performs no diagnostic
authentication capture, npm resolution, or temporary probe setup; catalog comparison
remains inconclusive. This does not change normal agent/provider execution.

Ordinary doctor adds no npm resolution or live model request. On Linux and Windows,
compare fresh catalogs with:

```bash
intentd doctor --codex-models
```

This opt-in can resolve/download the selected managed npm package. It reports ACP
advertisements and the verified runtime's `model/list` separately, preserving original
IDs, raw model aliases, hidden flags, and each row's source. ACP choices may be
synthesized by the adapter. Missing advertisements, explicitly empty catalogs, withheld
IDs, and failed probes are distinct results; either side can succeed independently.
Membership uses exact IDs/aliases without guessing effort suffixes. Model presence does
not verify entitlement, and absence does not establish an account restriction or fix
model access. No prompts, login, or token-refresh requests are sent.

The probe copies existing file authentication from `CODEX_HOME/auth.json` (otherwise
`$HOME/.codex/auth.json`, with `USERPROFILE` as the home fallback) and selected
`OPENAI_API_KEY`, `CODEX_API_KEY`, or `CODEX_ACCESS_TOKEN` environment credentials into
private temporary state. It also preserves supported provider routing/credential configuration and relevant
provider/network environment. It does not import keyring-only credentials, MCP servers,
hooks, unrelated user/project configuration, or cached model catalogs. Authentication may therefore be
unavailable even when an ordinary session is logged in. Do not paste credentials into
diagnostic commands. Output contains safe report fields and fixed failure messages,
never raw provider errors or account metadata.

Each local inspection/version operation has a three-second deadline and a 16 KiB stdout
limit. ACP startup/conversation and raw startup/conversation each have their own
30-second deadline and 1 MiB limit per output stream. Catalogs are bounded to 2,000 rows;
raw pagination allows at most ten pages and rejects repeated cursors. Authentication and
entrypoint files are bounded to 64 KiB. Local inspection, process startup and cleanup
have separate budgets (cleanup confirmation allows five seconds), so the whole command
can take longer than 30 seconds. Unconfirmed cleanup retains temporary state and reports
that fact. All provider diagnostic failures remain advisory; existing daemon-health
failures, such as an unusable database or occupied port, still make doctor exit nonzero.

### Settings

`intentd settings` reads and changes daemon settings on a running daemon — a friendlier
front for the `settings.list` / `settings.get` / `settings.update` RPCs:

```bash
intentd settings                                    # list every setting: path, type, current value
intentd settings agents.resumeInterruptedOnStart    # print one setting (value, type, default, description)
intentd settings agents.resumeInterruptedOnStart on # validate + apply a change
intentd settings linear.token                       # sensitive: prompt for the value with input hidden
op read op://vault/linear/token | intentd settings linear.token --stdin  # sensitive: read from stdin
```

Values are coerced to the setting's declared type — booleans take `true`/`false`,
numbers a numeric literal, enums one of their allowed strings, and object/array
settings a JSON document. Unknown names, invalid values (bad enum value, out-of-range
number, read-only setting), and a stopped daemon all fail with a clear message and a
non-zero exit; sensitive values are printed pre-redacted by the daemon.

> **Secrets never need to touch argv.** For a `sensitive` setting, omit the value
> to be prompted for it interactively with echo disabled (`read -s` style), or pipe
> it via `--stdin` (equivalently, pass `-` as the value) for scripted use — stdin
> input is read to EOF with exactly one trailing newline trimmed, and empty input
> is rejected (so a failed upstream producer never blanks a stored secret). On a
> non-TTY with no value, the command errors with guidance instead of hanging.
> Passing the plaintext as an argument still works but prints a warning, since
> argv lands in shell history and is visible in process listings (`ps`) while the
> command runs. `--stdin` / `-` are accepted for non-sensitive settings too.
> Because a bare `intentd settings <name>` prompts for sensitive settings instead
> of printing them, view a sensitive setting's redacted value/origin via the list
> (`intentd settings`) or `intentd call settings.get '{"path":"<name>"}'`.

### Pairing a remote client (WSS)

`intentd pair` prints everything a client needs to pair with this machine over the
WSS/TLS listener: the `intent://pair?…` QR code the Intent iOS app scans, followed by
labeled URL, bearer token, and TLS certificate fingerprint lines (each with a short
usage note — the token and fingerprint are what the desktop app's remote-connection
flow takes manually). The payload embeds the machine's LAN IP(s), the WSS port
(`server.wsApi.port`, default **5181**), the TLS certificate fingerprint (clients pin
it), and the bearer token — so the command is local-only (it queries `pairing.getInfo`
over the UDS socket).

```bash
intentd pair                  # QR code + labeled URL/token/fingerprint lines
intentd pair --png pair.png   # also export the QR code as an image (0600)
intentd pair --rotate         # mint a NEW bearer token (invalidates the old one)
```

`--rotate` rotates the token through the daemon (`server.rotateToken`), so live WSS
auth picks up the new token immediately. Rotation only happens once the listener is
confirmed up — declining the enable prompt (or an unattended run without `--yes`)
never invalidates existing clients' tokens. The daemon is the authority on whether
rotation is possible: when the daemon's token is fixed by its `INTENTD_AUTH_TOKEN`
env var it cannot be rotated (a note is printed to stderr).

If external connections (the WSS listener) are disabled, `pair` offers to enable them
on the spot: it persists `server.wsApi.enabled = true` to `config.toml` via the
daemon's `settings.update` pipeline (the same path the settings UI uses), which also
starts the listener immediately — no restart needed. Interactively this is a `[Y/n]`
prompt; unattended runs (non-TTY stdin) must pass `--yes`/`-y` to opt in, otherwise the
command fails with guidance.

The payload only advertises addresses another device can dial, so a daemon listening
on loopback only (the default `server.bindAddress`, `127.0.0.1`) with no tunnel has
nothing to advertise and `pair` refuses. When the client reaches this machine through
a local forward on the same port instead, name the host it dials with `--host` (an IP
address or hostname; the port always comes from the daemon): `pair` then prints the
URL, a `Host:`/`Port:` pair, the token, and the fingerprint for that host (read via
`server.pairingInfo`). `--host` works with `--yes`, `--rotate`, `--png`, and `--svg`.

#### Windows app with intentd in WSL

WSL forwards Windows `localhost` to loopback listeners inside WSL, so keep the default
loopback bind and pair through `localhost`:

```bash
intentd start                              # standalone install; or the systemd user service
intentd pair --yes --host localhost        # enables external connections if needed
```

In the Windows app, choose **Add device** and enter host `localhost` with the printed
port and token (or paste the printed URL into the host field), then confirm the
fingerprint matches the printed one.

### Durable evidence for long saved commands (Unix)

Use the opt-in wrapper for noninteractive validation that must retain its actual
OS exit across daemon loss. Give every invocation a fresh ID and an explicit
execution bound (1–86400 seconds). The same command can be a saved command's body:

```bash
intentd command-run --record-dir "$HOME/command-evidence" \
  --invocation validation-20260930-001 --timeout-seconds 3600 -- make check
intentd command-result --record-dir "$HOME/command-evidence" \
  --invocation validation-20260930-001
```

An independent session owns the child and its wait status. Stopping the saved
script or daemon stops the caller, **but this opted-in worker continues until the
command exits, its timeout expires, or `command-stop` requests termination**. stdin is closed; stdout and stderr go to
`stdout.log` and `stderr.log` inside the invocation directory. Each stream retains at most 8 MiB by default
(`--max-output-bytes`, maximum 64 MiB per stream). Excess output is drained and
discarded; `stdoutTruncated`/`stderrTruncated` report the loss. `invocation.json`
records the exact argv, cwd, start time and timeout. The worker atomically writes
`result.json` only after observing the direct child's OS status (or a spawn
failure). Existing invocation directories are refused; retain them until their
evidence is no longer needed. Arguments are recorded, so use environment variables
or files for secrets.

Both commands print JSON and return 0 for an observed successful exit, 1 for a
known failure, or 2 when evidence is unavailable. `outcome` distinguishes `exited`,
`timedOut`, `stopped`, `spawnFailed`, and `unknown`; actual exit code and terminating signal
are separate fields. After a daemon restart, `script.status` remains honestly
lost: use `command-result` with the original directory and invocation ID. Missing,
partial or mismatched records stay unknown, including a still-running command or
a killed worker. Passing test reports and missing PIDs never establish success.

Use `intentd command-stop --record-dir <dir> --invocation <id>` to request a stop
from the owning worker. It kills and reaps the direct child and its process group,
then records `stopped` with the observed status. The stop client waits up to five
seconds; if the worker is lost or cannot settle, evidence remains unknown. It
never signals a PID recovered from disk.

After exporting needed evidence, run `intentd command-clean --record-dir <dir>
--invocation <id>` to delete that settled run's logs and records. Cleanup refuses
active or unknown runs, and leaves an empty tombstone directory to prevent ID
reuse. Call this at the end of validation to bound retention; no background timer
deletes evidence while a user is reviewing it. A lost worker's files require
manual inspection/cleanup because absence cannot prove settlement.

This boundary covers the direct child, not completion of all descendants. Timeout
kills its process group and direct child; descendants that deliberately escape
that group are outside this guarantee. Machine loss or killing the worker can
still prevent a receipt. Files are local evidence, not protection against another
process running as the same user. These CLI helpers do not open the daemon store
or apply migrations.

## Current status

The backend port is well past a vertical slice: Milestones 1–10 are implemented, plus the
recent-repository registry, ACP session resume-on-respawn, and iOS-driven wire-parity fixes.
The initial porting effort concluded on 2026-07-13; its dated progress log is preserved
in the monorepo's git history.

**Implemented**

- **JSON-RPC surface (~143 request methods + 1 server-initiated `events.event` notification),
  served from SQLite,** across these namespaces:
  - Domain CRUD: `workspace.*` (9), `repo.*` (1, recent-repository registry), `note.*` (12),
    `task.*` (8), `comment.*` (5).
  - Events: `event.*` (7) + the `events.*` subscribe/unsubscribe fast-path and `events.event`
    push notification.
  - Source control & review: `git.*` (6), `pr.*` (12, active-PR gated), `file-tracking.*` (8),
    `metrics.*` (4), `accept-changes.*` (5).
  - Search, terminals & scripts: `search.*` (8), `terminal.*` (6), `script.*` (9).
  - Agent ecosystem: `settings.*` (4), `rules.*` (3), `specialist.*` (5), `mcp.servers.*` (7).
  - intentd transport extensions: `host.status`, `forward.*` (3), `client.hello`,
    `drafts.*` (3).
  - Plus the `agent.*` ACP runtime surface (24).
- **Transports:** UDS (default, mode `0600`) and a **WSS/TLS** LAN listener with bearer auth,
  origin allow-list, and TLS fingerprint pinning.
- **ACP agent runtime:** provider registry, ACP client, `AgentManager`, the agent→BE MCP
  callback server, live spawn-wiring, and the `mcp-bridge` stdio↔TCP proxy.
- **Source control:** GitHub/PR via `octocrab`, local git via `libgit2`, the change-tracking
  / accept-changes pipeline, and ripgrep-backed search.
- **Terminals & scripts:** a unified `intent-pty` host backing both interactive terminals and
  scripts (back-fill-then-tail scrollback, multi-client fan-out, process-group reaping).
- **CLI:** `serve`, `call`, `status`, `stop`, `doctor`, `token`, `pair` (auto-enables the
  WSS listener on demand), `import`, and `mcp-bridge`. The daemon does not manage its own
  service unit: supervision is owned by the platform package manager —
  `brew services start intentd` on macOS, and the .deb's systemd user unit on Linux.
- **Persistence:** SQLite via `sqlx` with embedded migrations through `0012_known_repo`
  (WAL, `foreign_keys`, `busy_timeout`).
- Standard JSON-RPC error codes: `-32700`, `-32600`, `-32601`, `-32602`, `-32603`.

**Won't port**

- auggie codebase-retrieval (no structured CLI; `search.codebase` stays ripgrep/symbol-backed).
- `mcp.servers` **http/sse** transports (stdio only).
- the `accept-changes.execute` **`export`** action and the legacy `memories.*` RPC.

**Planned**

- The Tauri/Svelte desktop frontend (not yet a submodule; will live in the monorepo).

## Releases & channels

Releases are tag-driven and built by [dist (cargo-dist)](https://axodotdev.github.io/cargo-dist/)
(`dist-workspace.toml` + the generated `.github/workflows/v-release.yml`). Pushing a tag
publishes a GitHub Release with per-platform archives and `.sha256` checksums for:
`aarch64-apple-darwin`, `x86_64-apple-darwin`, `x86_64-unknown-linux-musl`,
`aarch64-unknown-linux-musl`, `x86_64-pc-windows-msvc`. User-facing installers
(Homebrew formula, `.deb` packages) ship the sitter and are owned by the sitter
release pipeline (`.github/workflows/release-sitter.yml`); the daemon pipeline
publishes archives, checksums, and channel manifests only.

After each release, when the `INTENTD_RELEASES_TOKEN` secret is configured, the
pipeline also **mirrors** the platform archives and `.sha256` sidecars to an
identically-tagged release on the public
[intent-hq/intentd-releases](https://github.com/intent-hq/intentd-releases) repo
(`scripts/mirror-release-assets.sh`; without the secret the mirror steps are skipped
with a warning), so the daemon can be installed and auto-updated without access to
this private repo. Sitter releases are mirrored the same way: `release-sitter.yml`
copies the `sitter-vX.Y.Z` and refreshed `sitter-latest` assets (archives, `.deb`
packages, `.sha256` sidecars) to identically-tagged releases on intentd-releases,
which the Homebrew formula and the install URLs above point at. The mirror is a
temporary bridge until this repo is open-sourced.

Channels follow a **promotion model** — channel routing does not depend on prerelease
version suffixes (the release process cuts plain `vX.Y.Z` tags, no `-beta.N`):

- **Alpha**: every `vX.Y.Z` tag (e.g. `v0.1.0`) lands on the alpha channel automatically.
  The GitHub release is published as a **Pre-release** (also on the mirror).
- **Beta**: a manual **promotion** of an existing release — run the
  [Promote beta](.github/workflows/promote-beta.yml) workflow (Actions → Promote beta)
  with the version to promote; it validates that the release exists and is not a draft
  and updates the beta channel manifest to point at it. Beta promotion never touches
  the Pre-release/Latest flags — those move only on stable promotion.
- **Stable**: a manual **promotion** of an existing release — run the
  [Promote stable](.github/workflows/promote-stable.yml) workflow (Actions → Promote
  stable) with the version to promote; it validates that the release exists and is not a
  draft, updates the stable channel manifest to point at it, and clears the Pre-release
  flag while marking that release **Latest** on this repo and on the mirror. The Latest
  badge therefore always tracks the newest stable version.

### Cutting a release

Versioning is automated by [release-plz](https://release-plz.dev) in Release-PR mode
(`release-plz.toml` + `.github/workflows/release-plz.yml`):

1. On every push to `main`, release-plz computes the next semver from the conventional
   commits since the last tag (0.x rules: breaking → minor, `feat`/`fix` → patch) and
   opens or updates a **Release PR** that bumps `version` in `crates/intentd/Cargo.toml`
   and updates `CHANGELOG.md` (created on the first run).
2. **Merging the Release PR cuts the release**: release-plz pushes the `vX.Y.Z` tag,
   which triggers the cargo-dist `release.yml` pipeline above. Release timing stays
   human-controlled — merge the Release PR when you want to ship. Only Release-PR
   merges are tagged (`release_always = false`); a manual version bump in a regular
   PR is never tagged automatically.

Because PRs are squash-merged, only the PR title survives as the commit title on
`main`. **Breaking changes must be signaled with `!` in the PR title** (e.g.
`feat!: drop the legacy memories RPC`); a `BREAKING CHANGE:` footer buried in the
squashed body is not a reliable signal.

**One-time bootstrap**: release-plz replays `cargo package` against the latest tag to
diff released contents, so it requires that tag's manifests to carry version specs on
internal path dependencies. The existing `v0.2.0` tag predates those specs, so the
`Release-plz PR` job fails (expected red runs) until a release is cut manually once:
bump `version` in `crates/intentd/Cargo.toml` (plus `Cargo.lock`) in a regular PR,
merge it, and push the matching `vX.Y.Z` tag by hand. With `release_always = false`
the release job never tags that bootstrap bump itself — the manual tag push described
here is guaranteed to be the actual flow. Every subsequent release is fully automated.

The workflow authenticates with the `RELEASE_PLZ_TOKEN` repository secret — a PAT with
`contents` and `pull-requests` write access. It must be a PAT (not the default
`GITHUB_TOKEN`) because tags pushed with `GITHUB_TOKEN` do not trigger other workflows,
and the `vX.Y.Z` tag has to fire `release.yml`. Provisioning/rotating this secret is a
manual step (repo Settings → Secrets and variables → Actions).

### Channel manifests

After each release, CI updates a machine-readable channel manifest on a fixed release:
every tag updates the `alpha.json` asset on the `channel-alpha` release
(`.github/workflows/publish-channel-manifest.yml`, run as a dist post-announce hook),
promoting a version to beta updates `beta.json` on `channel-beta`
(`.github/workflows/promote-beta.yml`), and promoting to stable updates `stable.json`
on `channel-stable` (`.github/workflows/promote-stable.yml`). Each manifest is published **twice**: on the
public [intent-hq/intentd-releases](https://github.com/intent-hq/intentd-releases)
mirror with platform `url`s pointing at the mirrored assets there, and on this repo
with `url`s pointing at this repo's releases (byte-identical to the pre-mirror
manifests). Consumers (the sitter's update checks, cloudlands-fe pin-bump automation)
resolve "latest per channel" from these fixed URLs — the sitter fetches the
`intent-hq/intentd-releases` manifest first and falls back to this repo's copy if the
mirror fetch fails. Schema (version 1):

```json
{
  "schema": 1,
  "channel": "stable",
  "version": "0.1.0",
  "tag": "v0.1.0",
  "published_at": "2026-07-21T00:00:00Z",
  "platforms": {
    "aarch64-apple-darwin": {
      "asset": "intentd-aarch64-apple-darwin.tar.xz",
      "url": "https://github.com/intent-hq/intentd-releases/releases/download/v0.1.0/intentd-aarch64-apple-darwin.tar.xz",
      "sha256": "<hex digest of the archive>"
    }
  }
}
```

`platforms` is keyed by Rust target triple. The mirror repo is public, so the
manifests and archives there download unauthenticated; the copies on this repo need
the GitHub API with a token while the repo is private. The dual publish is temporary —
once this repo is open-sourced the mirror can be retired and the fallback copies serve
directly.

## Development

```bash
cargo fmt --check
cargo clippy --workspace -- -D warnings
cargo build --workspace
cargo test --workspace
```

**Conventional commits** are required (`feat`, `fix`, `chore`, `docs`, `refactor`, `test`,
`ci`, `perf`); PR titles are validated in CI and changelogs are generated with `git-cliff`.

## Documentation

The design docs live in the monorepo under `docs/`:

- `ARCHITECTURE.md` — system overview, crate layout, module responsibilities, and
  dependency-direction rules.
- `protocol/` — the canonical wire contract (current version in `protocol/README.md`),
  split into per-section files: transport, JSON-RPC envelope, full method catalog,
  events, and error codes.

## Related Repositories

- [intent-hq/intent](https://github.com/intent-hq/intent) — engineering monorepo
  that mounts this repo at `packages/intentd` and holds the cross-cutting docs and tooling.

### CI runners and compiler cache

Routed jobs prefer the free self-hosted fleet and burst to the matching WarpBuild
runner when the fleet is unavailable or busy. GitHub's larger runners are off, so
a paid size never runs on GitHub: a job whose route job failed falls back to the
WarpBuild label, and fork pull requests (auto-closed) get free standard runners. `check` takes an 8-CPU heavy slot but bursts as
`gh-linux-16x` (WarpBuild 16x), as do coverage and release compilation; Windows
uses `gh-windows-16x` (WarpBuild 16x) and Apple Silicon uses `macos-26-xlarge`
(WarpBuild 6x). Physical-host pruning remains scheduled.
To bypass self-hosted runners during maintenance, set the repository variable
`CI_LINUX_RUNNER_DISABLED=true`, `CI_WINDOWS_RUNNER_DISABLED=true`, or
`CI_MACOS_RUNNER_DISABLED=true`.
Restore the default self-hosted preference by deleting that variable with
`gh variable delete <VARIABLE> --repo intent-hq/intentd` after recovery.
Each override affects only its named platform.

`scripts/setup-sccache.py` installs pinned, checksum-verified sccache directly,
without Rust cache actions or Actions cache archives. The organization variable
`INTENT_SCCACHE_ENDPOINT` points every Rust CI and release build at the
self-hosted sccache WebDAV cache, authenticated by the `INTENT_SCCACHE_TOKEN`
secret. Every job that receives secrets (main,
releases, the cache producer and same-repo pull requests) reads and writes it;
`INTENT_SCCACHE_MODE=READ_ONLY` overrides that. Fork pull requests get no
token and build uncached, as does every build when the variable is deleted.
The build-only release-cache workflow warms release inputs; the cache smoke
workflow (`cache-smoke.yml`) verifies compiler hits across jobs and invalidation after source changes.

### Windows CI disk cleanup

`windows-prune.yml` maintains 40 GiB of free space on 5090pc twice daily. Manual
runs default to dry-run; `apply=true` deletes only inactive debug artifacts in
the two intentd CI target directories. It preserves Cargo lock files, release
profiles, hardlinked artifacts, toolchains, registry, credentials and sources. Native Windows safety
tests run first. A busy runner, compiler, held lock, in-use marker, reparse point,
unknown owner or insufficient eligible space fails visibly.
Cleanup locks existing Cargo lock files without allocating new ones, so a full
disk can still be recovered. The legacy Cargo lock is required for each profile.

Invoke `windows-prune.yml` directly (dry-run first, then
`-f apply=true -f verify_build=true`). After cleanup,
verify a self-hosted Windows build before removing the maintenance routing
variable documented above. The optional `verify_build=true` input compiles the
real daemon with the pinned Rust toolchain after a successful apply; it has no
effect on dry runs. It uses the same self-hosted compiler cache as CI.
The cleanup log reports actual free bytes before
and after deletion; a rebuild repopulates any evicted debug cache.
