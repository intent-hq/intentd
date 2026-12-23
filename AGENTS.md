# Agents — intentd

Per-package supplement to the [monorepo-root `AGENTS.md`](../../AGENTS.md)
([on GitHub](https://github.com/intent-hq/intent/blob/main/AGENTS.md)). Read the root
guide first for the cross-package workflow (submodule PR → monorepo bump, conventional
commits). This file covers conventions specific to `packages/intentd`, the
Rust backend daemon.

**Assistant app guide:**
[`crates/intent-services/resources/assistant-app-guide.md`](crates/intent-services/resources/assistant-app-guide.md)
covers only major features and workflows. Update it for a new or removed major feature,
or when a human asks; most changes need no guide edit and no "no user-help impact" note.
Describe current behavior without app version numbers, and do not present Labs-only or
unfinished features as normal options. Full rule:
[root `AGENTS.md`](https://github.com/intent-hq/intent/blob/main/AGENTS.md).

> **Merge permission**: never merge a PR or arm auto-merge without explicit permission
> from a human — approved + green is not enough. See the
> [root `AGENTS.md`](../../AGENTS.md)
> ([on GitHub](https://github.com/intent-hq/intent/blob/main/AGENTS.md)) for the full rule.

## Tech stack

- Rust 2021, cargo workspace of crates under `crates/` (see the layout below).
- **Transports**: Unix-domain socket (local-first default) and WSS/TLS (LAN); both speak
  **JSON-RPC 2.0** with identical envelope and method catalog.
- Persistence: SQLite via `sqlx` with embedded migrations (owned by `intent-store`).
- One service layer, many transports: `intent-services` is the single code path every
  listener calls.

## Project layout

```text
crates/
├── intent-core/           # leaf: domain types, errors, Config, WorkspaceApi trait
├── intent-store/          # SQLite + sqlx + migrations
├── intent-services/       # WorkspaceApi implementation (business logic)
├── intent-svc-transfer/   # feature crate: workspace transfer, above intent-services
├── intent-svc-remote/     # feature crate: remote agents on an execution node (head connector, journal ingest)
├── intent-node-connections/ # node-connection service below intent-services: link ownership and fencing
├── intent-node-link/      # backend-to-machine node link (WSS link, git connection, executor side); re-exported as intent_transport::node_link
├── intent-svc-runtime/    # feature crate: scripts, hooks, terminals, browser tabs, sandboxes
├── intent-app/            # registers the feature crates (`compose`)
├── intent-transport/      # UDS + WSS listeners, JSON-RPC router
├── intent-acp/            # ACP client + agent provider plumbing
├── intent-js/             # QuickJS engine for agent-supplied JavaScript
├── intent-context/        # context engines (e.g. Auggie)
├── intent-git/            # git operations
├── intent-linear/         # Linear integration
├── intent-nodes/          # node provider contracts + static host adapter
├── intent-providers/      # provider catalog / config
├── intent-pty/            # PTY / terminal helpers
├── intent-object-store/   # per-tenant object store trait + filesystem and S3 backends (server-only, never shipped)
├── intent-repo-engine/    # central repository service git engine (server-only, never shipped)
├── intent-search/         # search
├── intent-sentry/         # Sentry wiring
├── intent-sourcecontrol/  # source-control helpers
├── intent-voice/          # voice.* speech-to-text engine + providers
├── intent-test-macros/    # test-only attribute macros (bound Caller); never a prod dependency
├── intentd/               # binary: composition root + tests/
├── intentd-router/        # holder-sticky TLS/WebSocket router (`--features postgres`); never shipped
├── intentd-server/  # multi-tenant Postgres orchestrator (`--features postgres`); never shipped
├── intentd-repos/         # central repository service for cloud tenants (`--features postgres`); never shipped
├── intent-accounts/     # cloud account API and `intentd-accounts` binary (`--features postgres` for its store and binary); never shipped
├── intent-cloud-auth/   # cloud access tokens (ES256 JWT, JWKS cache); account API, router and server only
├── intentd-sitter/        # self-updating supervisor shim, shipped as `intentd`
└── intentd-test-support/  # shared e2e test support (GuardedChild, source_lint); never published
```

The `intentd` binary is the only composition root that wires concrete implementations
together; it registers the feature crates through `intent_app::compose`, and tests that
need a feature crate together with `intent-transport` live in `crates/intent-app/tests/`.
Dependency direction is enforced per the "Dependency-direction rules" in
`../../docs/ARCHITECTURE.md` — `intent-core` is the leaf and `intent-transport` depends
only on `intent-services`, never on `intent-store`.

## Where to look

| Working on…                  | Open                                                         |
| ---------------------------- | ------------------------------------------------------------ |
| wire protocol / envelopes    | `../../docs/protocol/`                                     |
| architecture / crate map     | `../../docs/ARCHITECTURE.md`                                 |
| UDS JSON-RPC router          | `crates/intent-transport/`                                   |
| WSS / TLS                    | `crates/intent-transport/` (WSS listener, fingerprint)      |
| domain logic / `WorkspaceApi`| `crates/intent-services/`                                    |
| desktop-only dependency (local whisper, OS secret store, profiler) | Make it optional behind `intent-services`' default-on `desktop` feature, which only `crates/intentd` enables; add it to `DESKTOP_CRATES` in `scripts/check-server-desktop-crates.sh` (CI `check` job), which fails when one reaches `intentd-server` |
| new services feature crate (`crates/intent-svc-<x>`) | Name it `intent-svc-<x>`; depend on `intent-services` (its `test-hooks` feature only from `[dev-dependencies]`), register it in `crates/intent-app` `compose`, and never let `intent-services` or `intent-transport` depend on it (dev-dependencies included). Feature-to-feature edges must be in `ALLOWED` in `scripts/check-feature-crate-deps.py` (CI `check` job; regression test `scripts/test-check-feature-crate-deps.sh`). Also: `[lints] workspace = true`, a `[profile.dev.package.intent-svc-<x>]` entry and a `[workspace.dependencies]` entry (path + version) in the root `Cargo.toml`, which dependents inherit with `{ workspace = true }` plus their features (a versioned path dependency on a `version_group` member in a member manifest fails `scripts/test-version-group.py`), a `release-plz.toml` `[[package]]` plus intentd's `changelog_include`, and a `git grep` of ci.yml, `.config/nextest.toml` and `scripts/` for the moved paths. `scripts/changed-tests.sh` picks the crate up from its directory name |
| SQLite schema + migrations   | `crates/intent-store/`                                       |
| ACP streaming / permissions  | `crates/intent-acp/`                                         |
| user-only agent field (hidden from agents) | `AGENT_HIDDEN_FIELDS` in `crates/intent-core/src/model.rs`; the egress registry `AGENT_EGRESS_CALLS` in `crates/intent-acp/src/egress_registry.rs`, driven by the hidden-field contract (`crates/intent-acp/src/tests_hidden_field_egress.rs`) and the secret-value contract (`crates/intent-services/src/tests_secret_egress.rs`) — a new agent-facing egress that serves session/event data must be registered there |
| queue-entry visibility (who sees which queued message where) | `QueueSurface` + the contract table in `crates/intent-core/src/queue_visibility_contract.rs`, driven by the services harness (`crates/intent-services/src/agent_ops/queue_visibility_contract_tests.rs`) and the transport harness (`crates/intent-transport/src/events/tests.rs`); `queue_entry_egress_lint` fails until a new handler that serializes `queue_snapshot()` / publishes an `agent:queue:*` event is registered against a variant |
| browser tab contract / `ws.browser.docs` text | `crates/intent-acp/src/mcp_server/bindings/browser_docs/*.md` — change together with the cloudlands-fe executor (`src/features/browser/main/browser-action-executor.ts`, `embedded-browser-cdp-service.ts`, the browser-tab-registry saga) and `../../docs/protocol/methods/files-terminal-browser.md`; monorepo `make docs-check` cross-checks the shared `errorCode` / `displayed` tokens |
| a new daemon method (router or fast-path arm) | Run `make method-registries METHOD=<name>` (no build): it lists every table the method must be in (`ROUTER_METHODS`, `PAYLOAD_CLASSES`, `REQUEST_WRITE_LABELS`, the `retired_gate.rs` lists, `REPLICA_RESOURCE_CLASSES`, the eight method goldens, the payload-budget row, the Postgres-only request-write fixture, the client.hello fixture copy) with the fix for each, and prints one `make test-select` for the rows only a run can decide (`minimal_params`, `READ_ONLY_UNRUN`). `make update-method-goldens` (from `packages/intentd` too) rewrites the goldens. Without `METHOD` it reports every gap of every method at once, as CI's release-scripts job does on every PR and in the merge queue (terminal.targets took about eight one-list-at-a-time rounds, intentd#4645) |
| a new `ws.*` command or help-text edit (`crates/intent-acp/src/mcp_server/tools.rs`) | Additive bound `ws.*` commands (and additive options/fields every session can call) or factual all-version fixes go in `WORKSPACE_API_DESCRIPTION` / `WORKSPACE_API_DESCRIPTION_CHIEF`; run `make update-surface-goldens` (from `packages/intentd` too) to refresh `session_surface_goldens.rs`, raise exceeded `CLEAN_CEILING` / `REALISTIC_INJECTED_RULES_CEILING` rows and `CONDENSED_DESCRIPTION_BUDGET`, print the deltas, and verify all four checks pass (record why any raised ceiling or budget grew). Wording, behavioral, or removal changes to existing commands stay frozen for older sessions — cut a new harness version (`make new-harness-version`) and override `WorkspaceApiDocs` instead |
| binary CLI + composition     | `crates/intentd/src/`                                        |
| integration / e2e tests      | `crates/intentd/tests/`                                      |
| deterministic ACP fixture    | `crates/intentd/tests/fixtures/mock-acp-agent.mjs`           |
| writing a source lint (`*_lint.rs`) | `crates/intentd-test-support/src/source_lint.rs` (`workspace_root()` / `package_dir()` to find files — never `env!("CARGO_MANIFEST_DIR")`; lexer, markers, cfg(test) blanking, statement splitter, token reader `tokenize` / `Statement::tokens` with bracket depth and `matching_close` / `skip_group`, file walker, test-code discovery `test_code_files` / `TestCodeText` for a rule that applies only to test code, `read_count_baselines` / `write_count_baselines` for a ratchet baseline kept as one `<crate>.txt` per crate, so PRs fixing different crates never conflict); "Gates → source lints" below |
| CI release / workflow scripts (`scripts/test-*` in ci.yml's `release-scripts` job) | `make test-release-scripts` (from `packages/intentd`; `make -C packages/intentd test-release-scripts` at the monorepo root) runs every test that job runs, in CI order, and skips suites that need CI-only tooling (release-plz, sccache, cargo-dist) with "SKIP <suite>: needs <X>" — a skipped suite is unverified, so install the tool when your change touches it; run it before pushing a change to `.github/workflows/*.yml` or `scripts/` (CI Gate's job list is pinned by `test-retire-obsolete-merge-runs-workflow.py`, intentd#2499) |
| a `.github/workflows/*.yml` edit (YAML, expressions, `run:` shell) | `make lint-workflows` (from `packages/intentd`) runs the pinned actionlint with shellcheck, as ci.yml's `release-scripts` job does on PRs and in the merge queue; main is clean, so fix any finding or add a path- and message-scoped ignore with its reason to `.github/actionlint.yaml` (an inline `# shellcheck disable=` for one intentional line). No local actionlint? `bash scripts/lint-workflows.sh --install DIR` fetches the checksum-verified pin |
| a fake Codex/Claude CLI in a test | `intent_providers::test_support::current_cli_version` / `current_cli_script` (enable the intent-providers `test-support` feature from `[dev-dependencies]`); keep a literal version only for tests about that exact version, marked for `cli_fixture_version_lint` |
| a fake `npx` in a test | `intent_acp::fake_npx::FakeNpx` (enable the intent-acp `test-hooks` feature from `[dev-dependencies]`): it accepts only the production launch argv from `intent_acp::spawn::npx_run_args`, so a flag change reaches every fake; never hand-write an npx argv check (intentd#3827 broke 81 tests across six copies) |
| the fake Northflank, or a live Northflank run that disagrees with a test | `crates/intent-nodes/src/northflank/fake_api.rs` is the one model both fakes use (unit `northflank/fake.rs`, e2e `crates/intentd/tests/e2e_remote_launch/cloud/northflank.rs`); `northflank/contract_tests.rs` holds it to the sanitised recording `northflank/fixtures/northflank.json`, and fails when intentd reads a field the recording lacks. Re-record with `scripts/capture-northflank-fixtures.sh` (a token and project; by hand, never CI; it deletes what it makes) when Northflank changes, a live run disagrees, or a new read needs coverage, then fix `fake_api.rs` until the contract passes |
| the fake Agent37, or a live Agent37 run that disagrees with a test | `crates/intent-nodes/src/agent37/fake_api.rs` is the one model both fakes use (served by `agent37/fake_server.rs`: unit tests and `crates/intentd/tests/e2e_remote_launch/cloud/agent37.rs`); `agent37/contract_tests.rs` holds it to `agent37/fixtures/agent37.json`. Re-record with `scripts/capture-agent37-fixtures.sh` (by hand, never CI; it deletes what it makes); `AGENT37_LIVE=1` runs `agent37/live_tests.rs` |
| the fake Vercel Sandbox, or a live Vercel run that disagrees with a test | `crates/intent-nodes/src/vercel/fake_api.rs` is the one model both fakes use (served by `vercel/fake_server.rs`: unit tests and `crates/intentd/tests/e2e_remote_launch/cloud/vercel.rs`); `vercel/contract_tests.rs` holds it to `vercel/fixtures/vercel.json`. Re-record with `scripts/capture-vercel-fixtures.sh` (a token, team and project; by hand, never CI; it deletes what it makes); `VERCEL_LIVE=1` runs `vercel/live_tests.rs` |
| the fake NoMac, or a live NoMac run that disagrees with a test | `crates/intent-nodes/src/nomac/fake_api.rs` is the one model both fakes use (served by `nomac/fake_server.rs`: unit tests and `crates/intentd/tests/e2e_remote_launch/cloud/nomac.rs`, where each drive is a folder and each job runs for real). NoMac has no tags: a drive's name carries the backend and entry ids (`nomac::drive_name`) |
| a test that needs a provider "installed", or passes locally but fails on CI with "not installed" | `crates/intent-services/src/test_support/provider_installed.rs` (mark a provider installed; Codex and Claude Code ignore `providers.paths` overrides, so `/bin/sh` overrides do nothing); the root `make test` / `test-changed` / `test-select` / `test-stress` hide every provider CLI as on CI (whose `check` job asserts its runners have none) by default on Linux with a working `bwrap` (`HERMETIC=0` opts out); `scripts/test-without-provider-clis.sh <command>` wraps anything else |
| a test that holds an operation mid-way, or running tests from a `ws.script` | `intentd_test_support::PausePoint` (every wait bounded by `test_timeout`); run tests with `make test-select E='<filterset>'` (`FEATURES=<crate>/postgres` for Postgres tests, with `PG=1` as in the Postgres row below), never raw `cargo test`: only nextest's slow-timeout kills a hung test, and a raw `cargo test` waited six hours on 2026-11-27 |
| a Postgres-gated test (`intent-store` `postgres` feature, `intentd-server`), or one that logs "skipping: INTENT_STORE_TEST_PG_URL is unset" | `make test-select PG=1 FEATURES=intentd-server/postgres E='<filterset>'` (also `test-changed`, `test-stress`; `FEATURES=intent-store/postgres` for the store, `FEATURES=intent-accounts/postgres` for the account API) starts a throwaway Postgres, sets `INTENT_STORE_REQUIRE_PG=1` as CI's `store-postgres` does so no `INTENT_STORE_TEST_PG_URL` test skips (the Neki tests still need `INTENT_STORE_NEKI_URL`), and deletes it after the run (a killed run's folder goes on the next run); never set up a database by hand or reuse another agent's (the root CONTRIBUTING.md → Local Rust gates) |
| a test that fails only on a busy host, a flake fix to prove, or "is this CI failure mine?" | `make test-stress E='<nextest filterset>' COUNT=200 LOAD=1` (see the root guide → Resuming local Rust gates); run it before and after a fix for comparable evidence. A TIMEOUT prints the test's kept temp folder and log tails, for folders made by `test_tempdir` / `test_tempdir_in` or listed with `intentd_test_support::record_test_tempdir` |
| RPC performance / cost rules | "Performance — the RPC cost contract" below; durable principles in `../../docs/ARCHITECTURE.md` |
| a new read method, or a read whose reply grows | `crates/intent-app/tests/payload_budget/` — `rows.rs` (one sweep row per `BoundedRead` / `ExternalProxy` method), `seed.rs` (state the large fixture lacks), `baseline.txt` (known offenders); "Payload budget" below |

## Performance — the RPC cost contract

Read paths have bounded-cost expectations; every recent performance regression came from
attaching unbounded-cost work to one of them. Precedent: intent-hq/intent#958
(full-transcript hydration per page), intent-hq/intent#1010 (blob materialization
before window filtering), intent-hq/intent#1061 (N+1 full-workdir git scans in
`git.diffs`), intent-hq/intent#963 (diffSummary rollup loop), and
intent-hq/intent#1396 (diskUsage enrichment on list). The durable version of these
principles lives in `../../docs/ARCHITECTURE.md`; this section is the day-to-day
contract for any PR touching the RPC boundary.

### Hot RPCs and the invariant

`workspace.list` / `workspace.get`, `agent.list` / `agent.get`, `agent.getConversation`,
`note.list`, `git.diffs`, and subscription seq-0 snapshots are on the FE's hot path and
fire constantly during normal use.

**Invariant: handler cost must be O(rows returned).** Concretely:

- No filesystem walks.
- No per-item git operations or subprocess spawns.
- No full-blob hydration — load projections, not whole payloads.
- Paging, filtering, and projection happen in SQL, never in memory after fetching a
  superset.

### Derived fields — the decision ladder

Any derived field on a wire payload must sit on exactly one rung:

1. **Invalidated only by daemon-owned mutations** → compute on write and persist it
   (scoped `UPDATE`); reads just select the column.
2. **Invalidated by external activity (git / filesystem)** → TTL or watch-invalidated
   cache refreshed *off* the read path (stale-while-revalidate), with a global
   concurrency cap on the refresher.
3. **Consumed only on hover / detail / expand** → keep it out of list payloads; expose
   a dedicated on-demand RPC.

### Burden of proof

A PR that adds a field to a list-shaped payload must state which ladder rung the field
sits on. "Computed inline on read" is not an option — that is exactly how the incidents
above happened.

### Payload budget

Every read reply must stay under `READ_PAYLOAD_BUDGET_BYTES` (500 KiB, in
`crates/intent-transport/src/catalog.rs`), measured as the JSON-RPC frame on the wire.
`PAYLOAD_CLASSES` there puts every method in one class; `payload_budget_sweep_ci`
(`crates/intent-app/tests/payload_budget/`) calls every `BoundedRead` and
`ExternalProxy` method in every parameter variation, and subscribes to every
`SNAPSHOT_CHANNELS` channel, over a real UDS connection against the large fixture
(`intent_services::test_support::large_state`). It also checks each `BulkTransfer`
method's declared cap. Run it with `make test-select E='test(/payload_budget/)'`; the
full-scale sweep is `#[ignore]`d and runs with `INTENTD_LARGE_STATE_SCALE=full`.
- **PR vs nightly:** PRs run the `ci` preset; `nightly-payload-sweep.yml` runs the ignored
  full-scale sweep and fixture build, and failures file deduplicated `intent-hq/intent`
  issues (`nightly-payload-report.yml`). Locally (`make test-select` cannot include ignored
  tests): `INTENTD_LARGE_STATE_SCALE=full cargo test -p intent-app --test payload_budget -- --ignored`.

- **New read method:** classify it in `PAYLOAD_CLASSES`, then add a row to `rows.rs`
  (variants: no params, the largest `limit`, every optional param, a `max` variant with
  every include flag on, and a next-page variant for a cursor). Each variant must succeed
  and prove it reached large data (`Items` near the page limit or `Bytes`); `Fixed` is
  for replies small by design, needs the row's reason, and still fails on an empty list or
  object. Missing data goes in `seed.rs`; a method that cannot be driven here goes in a
  reasoned golden that pins its outcome. The static check (`payload_budget_lint`, run in
  `check-lint`, `check-contracts`, `make lint-sources`, and `make test-select`) fails on a
  method with no row and on a param no variant sets: router params are read from `router.rs`,
  a typed params struct from its serde fields, and an arm that hands params on names its
  parser with `parsed_by`.
- **Bulk methods:** a `bulk(...)` row is allowed only for a method the app sends on a
  transfer connection (cloudlands-fe `TRANSFER_METHODS`); the monorepo
  `check-transfer-methods` consumer check fails otherwise. A whole-object read on the main
  connection is capped instead (`router/bounded_read.rs`) with a chunk method for the rest.
- **Baseline:** `baseline.txt` (`baseline-full.txt` for the full preset) lists today's
  offenders as `<method> <variant> <bytes>`. The sweep fails on a new offender, on growth
  over 5% above the recorded size, and on a stale line. Fixing an offender means deleting
  its line; never add one. `PAYLOAD_BUDGET_UPDATE=1` rewrites the file from a run (for
  review, not to admit a regression); `PAYLOAD_BUDGET_PROBE=1` prints every reply.

### Runtime backstop

The daemon profiles each RPC dispatch and logs one WARN (method, statement count,
duration) when a dispatch exceeds the statement-count or duration threshold, and one
when a reply exceeds the 500 KiB payload budget (`RESPONSE_SIZE_WARN_THRESHOLD_BYTES`).
Reviewers should watch dogfooding logs for these warnings after merging anything that
touches a read path — a new WARN on a hot RPC is a regression, not noise.

## Testing — end-to-end against the real WSS transport

**Every feature MUST have an end-to-end test that drives the real WSS transport — not just
crate-level unit tests.** Unit tests around services/stores are necessary but not
sufficient: the wire path that production clients use (HTTPS upgrade → JSON-RPC 2.0 over
WebSocket → router → services → store and back) is the contract the FE and any other
client depends on, and only an e2e test exercises it.

### Required for every new feature

- A WSS e2e test that:
  - Opens a real WebSocket connection to the daemon's `/ws` endpoint (TLS, bearer auth,
    origin allow-list, fingerprint pinning all in play).
  - Sends the JSON-RPC **request** envelope for each new method.
  - Asserts the **response** envelope shape — `id`, `jsonrpc`, `result` / `error` —
    matches what `../../docs/protocol/` defines for that method, byte-for-byte.
  - For methods that emit events, subscribes via `events.subscribe`, drives the action,
    and asserts the resulting `events.event` notifications.
- Crate-level unit tests for non-trivial logic stay alongside the implementation; the WSS
  e2e is **in addition to**, not instead of, unit coverage.

This applies to every new `agent.*`, `chat.*`, `note.*`, `task.*`, `events.*`, `host.*`,
etc. method that lands in the router. If a method is in the catalog and clients call it,
it has a WSS e2e.

### Existing e2e infrastructure — plug into this

New tests should reuse the harness already in `crates/intentd/tests/`:

- **Suite targets** — the crate sets `autotests = false`: each `tests/<file>.rs` that uses
  `common` is a module of one `tests/suite_*.rs` target (the header of each root states
  which files belong to it), because every test executable links the whole daemon. Add a
  new file with `mod <file>;` in its suite root and `use crate::common;` instead of
  `mod common;`; `test_target_registration_lint` fails on an unregistered file. Its tests
  are named `<file>::<test>`. A file that changes process-global state in-process (`set_var`,
  `PR_SET_CHILD_SUBREAPER`, …) gets its own `[[test]]` instead: plain `cargo test` runs a
  suite's tests as threads of one process. Run a file's tests with
  `cargo nextest run -p intentd -E 'test(/^<file>::/)'`, and a test that re-executes
  its own binary with `--exact` must pass `common::exact_test_name(module_path!(), name)`.
- **WSS agent-lifecycle e2e** — `crates/intentd/tests/e2e_wss_agent_lifecycle.rs` drives
  the full agent lifecycle over a real WSS connection using the mock ACP provider.
- **WSS coverage sweep** — `crates/intentd/tests/wss_integration.rs` covers router
  read/lifecycle arms, mid-stream disconnect, subscription filters, and the upgrade head guard.
- **Deterministic mock ACP agent** — `crates/intentd/tests/fixtures/mock-acp-agent.mjs`.
  Use this fixture for any test that needs an ACP provider; it is deterministic and lets
  tests assert exact request/response shapes without external dependencies. There is also
  a mock MCP server fixture next to it (`mock-mcp-server.mjs`) for MCP-touching tests.
- **UDS integration tests** — `uds_*.rs` files exercise the same router over UDS. The
  envelope and method catalog are identical across UDS and WSS (per docs/protocol/01-transport.md §1), so
  the UDS suites are a useful reference for shaping new tests, but they do **not** replace
  the WSS e2e requirement; the WSS path has its own concerns (TLS upgrade, bearer auth,
  origin allow-list, fingerprint pinning, heartbeat) that only the WSS harness covers.
- **Scratch dirs** — create them with `common::test_tempdir(prefix)` /
  `common::test_tempdir_in("/tmp", prefix)` (or `test_support::test_tempdir` inside
  `intent-services`), declared before any guard that kills a daemon child: the `TempDir`
  sweeps on drop (including on panic) and `INTENTD_TEST_KEEP_TMP=1` keeps it for
  debugging. `tmp_hygiene_lint.rs` fails the suite on any raw `PathBuf::from("/tmp")` /
  `Path::new("/tmp")` / `temp_dir().join(..)` in test code unless the line ends with
  `// tmp-hygiene: allow — <reason>` (pure path arithmetic only).
- **Repo-cache paths** — derive them with `intent_git::repo_cache::cache_root_for` /
  `cache_path_for`, never `join(".repo-cache")`. `repo_cache_path_lint.rs` fails the
  suite on a literal `".repo-cache"` in test code unless the line ends with
  `// repo-cache-path: allow — <reason>`.
- **Daemon spawns** — use `common::hermetic_serve_command(data_dir)`, or
  `hermetic_serve_command_fixed_port(data_dir)` when the settings-file port is required.
  Both remove `GITHUB_TOKEN`, `GH_TOKEN`, `GH_ENTERPRISE_TOKEN`,
  `GITHUB_ENTERPRISE_TOKEN`, and `GH_HOST`, and select private gh config/secrets under the
  owned directory; retain it through shutdown. They also pin startup resume of interrupted
  agents off (`INTENTD_TEST_RESUME_ON_START_DEFAULT=off` resolves `auto`, which resumes
  only on display-less hosts such as CI; explicit `on` / `off` still win); a recovery
  test opts back in with `common::opt_into_resume_on_start(&mut cmd)`. Reapply `hermetic_fixture_identity` after
  generic environment overrides. Intentional mock identity uses `common::mock_github_token`
  with a local `// fixture-identity: allow — <private mock reason>` comment.
  `serve_spawn_lint.rs` checks raw/retired builders and identity mutations on simple command
  bindings, including split statements beside safe calls. The wrapper/port marker
  `// serve-spawn: allow — <reason>` never exempts identity. Its module docs describe the
  bounded analysis: no alias, interprocedural, macro, or control-flow proof.

### Asserting the protocol contract

`../../docs/protocol/` in the monorepo is the single source of truth for the wire
contract. When adding or changing a method, the WSS e2e is what proves the daemon meets
that contract:

- Assert the request shape the client sends matches the method's subsection file under docs/protocol/methods/ (§5.x).
- Assert the success response carries the documented `result` payload (field names,
  optional vs required, nested envelope shapes).
- Assert error responses use the codes from docs/protocol/09-error-codes.md §9, not ad-hoc strings.
- For event-emitting methods, assert the `events.event` payload shape from docs/protocol/06-events.md §6.

## Gates — keep them green

Before opening a submodule PR (and before bumping the monorepo gitlink), the gates must
pass. Run them from the monorepo root via the top-level `Makefile` (the same targets also
work from `packages/intentd`, whose `Makefile` forwards them to the monorepo root; in a
standalone clone they exit 2 and name the monorepo command):

```bash
make check    # cargo fmt --check + cargo clippy --workspace --all-targets -- -D warnings
make test     # cargo nextest run --workspace (resumable; hides provider CLIs like CI on Linux with a working bwrap, HERMETIC=0 opts out; see the root AGENTS.md)
make test-changed  # nextest for the crates this branch touched vs origin/main (BASE=<ref>); see the note below
make test-select E='test(/name/)'  # just the tests matching one nextest filterset, with make test's fixtures and gate-run record
make coverage-changed  # the changed selection under cargo llvm-cov (DRY_RUN=1 prints the plan) — CI's coverage-changed job
make gate     # check, then test
make check-windows  # cargo check + clippy for x86_64-pc-windows-gnu (needs MinGW-w64), like CI's windows-cross-lint; see below
make check-macos    # cargo check + clippy for aarch64-apple-darwin from Linux (stub C compiler), like CI's macos-cross-lint; see below
python3 -I -B scripts/check-rdeps-parity.py  # (from packages/intentd) changed-tests.sh's Cargo.toml scanner must match cargo metadata (CI check job)
```

`make test-changed` falls back to `make test` on manifest/lockfile/nextest-config changes.
An intent-core change also selects every crate depending on it, and an intent-js change
the library unit tests of its direct dependents. Any change under `crates/` (src or tests) also
runs every source lint binary (`*_lint`, the CI "Source lints" step) but not the rest of its
crate (intentd#3742); building intentd's lint binaries compiles most of the workspace. It also runs the end-to-end and library
unit-test modules `.config/e2e-test-map.txt` maps changed source to — add an entry when an
end-to-end test or another crate's unit test exercises a crate's source (`<crate>::lib
<module>` names unit tests); `scripts/changed-tests.sh --check-map` validates it, and fails
when a test reads another crate's `src/` (a golden or parity guard naming its path, or resolving
`crates/`) with no entry targeting it — map each file it reads under "Source readers" (intentd#3835).

The raw equivalents in `packages/intentd` are `cargo fmt --check`,
`cargo clippy --workspace --all-targets -- -D warnings`, and
`cargo nextest run --workspace --show-progress none` — except that raw nextest leaves
the callback fixture the `make` targets set unset, so intent-acp/intent-services callback
tests fail in bulk (95 bogus failures while fixing #2559); run those via `make test-select`
(Linux x64 only, like the fixture). Saved `ws.script` runs are
PTY-backed, so raw invocations need `CARGO_TERM_PROGRESS_WHEN=never` in the
environment (all three) and `--show-progress none` on the nextest command (the `make`
targets already set both) or progress-bar redraws flood the output buffer.
Raw invocations must also run under the rustup-managed toolchain pinned in
`rust-toolchain.toml` (`rustup run <pin> cargo ...` when a non-rustup cargo shadows
`PATH` — a Homebrew cargo once ran the gates on the wrong toolchain, see
intent-hq/intentd#1853); the `make` targets are the supported path.

`make check` lints only the host target, so code gated to `cfg(unix)` or `cfg(windows)` can be
clean there and still fail Windows Clippy (an import that only `cfg(unix)` code uses, intentd#2672).
CI's `windows-cross-lint` job runs the same check on every PR and merge-queue entry, on Linux, so
a local run only saves a push round trip; the push-only `windows` job is the native MSVC check.

macOS works the same way on PRs and in the merge queue: CI's `macos-cross-lint` job runs the check
and Clippy for `aarch64-apple-darwin` on Linux (routed to self-hosted `intent-cache` slots, like
`windows-cross-lint`), with `scripts/macos-lint-cc.sh` standing in for the darwin C compiler the
-sys build scripts call (check/clippy never link, so empty objects suffice). `make check-macos` runs
the same thing locally on a Linux host. A macOS-only `unused_async` ejected intentd#2910 and
intentd#3002 from the queue before this job existed. The queue's native macOS `build` job still
compiles and links the runtime proofs against the real macOS SDK. To get a native macOS check and
Clippy on a PR head before queueing — a change to the -sys crates, build scripts or C dependencies,
where the stub compiler proves nothing — add the `ci:macos` label (or
`gh workflow run macos-preflight.yml --ref main -f ref=<branch-or-sha>`): the advisory, opt-in (paid
minutes) `macOS preflight` workflow runs native macOS check and Clippy.

The CI `check` job also runs the **source lints**: every `crates/<crate>/tests/*_lint.rs`
integration test is a source-scanning lint, selected by convention — run them all with
`make lint-sources` from the monorepo root or `cargo test --workspace --test '*_lint'` in
`packages/intentd`. Each lint fails naming `file:line`; its rationale, heuristic, and
limits live in its module doc. A new lint imports `intentd_test_support::source_lint`
rather than copying scaffolding and needs no CI, Makefile, or docs wiring — add the file
and a row below; `source_lint_discovery_lint` enforces all of this (a `*_lint.rs` the glob
does not select, a ci.yml `check` job with no non-comment `run:` line invoking the glob,
copied scaffolding, a lint with no row or a row with no lint, and a crate missing from or
stale in the project layout above). Every opt-out marker requires a reason; baselines only ratchet
down (the lint fails until a fixed file's entry is removed or lowered) and keep one file per crate.

| Lint | Fails on | Opt-out / baseline |
| --- | --- | --- |
| `repo_slug_fold_lint` | a case-fold call on an `owner` / `repo` / `repository` / `slug` identifier outside `intent_core::RepoRef` (intent-hq/intentd#1809 → #1815); route slug identity through `RepoRef` regardless | `// repo-slug-fold: allow — <reason>` on the line above |
| `event_type_lint` | a `note:` / `task:` / `workspace:` / `agent:` string literal outside test code not in `intent_core::events::ALL_EVENT_TYPES`; add the type there, regenerate the golden `crates/intent-core/tests/goldens/event_types.json` with `INTENTD_UPDATE_GOLDENS=1`, and emit via the constant | `// event-type-lint: allow — <reason>` on the line above |
| `running_turn_rule_lint` | an or-pattern outside test code and `crates/intent-core/src/model.rs` spelling exactly `AgentStatus::Pending \| Active \| Processing` (any order, `Self::` / qualified paths, `matches!` or match arm), or a string literal in non-test `crates/intent-store/src/**` containing both `'active'` and `'Processing'` (a hand-written SQL status list) — a fifth copy of the running-turn rule #2058 consolidated onto `AgentStatus::is_running_turn`; call the method, or generate the SQL list from `AgentStatus::ALL` filtered by it as `delegated_counts_sql` does | `// running-turn: allow — <reason>` on the line above the pattern / literal or its statement |
| `fixed_sleep_lint` | `thread::sleep(` / `time::sleep(` / shell `sleep <n>` under `crates/*/tests/**` (intent-hq/intentd#1924); wait on an observable event instead | `// timing-guard: <reason>` on the line or the line above; `crates/intent-core/tests/baselines/fixed_sleep/<crate>.txt` (`<path> <count>`) |
| `fixed_deadline_lint` | a literal `Duration::from_*(…)` (not scaled by a non-literal `.mul_f64(m)` / `* m`), or a test-code `const` / `static` / `let` bound to exactly one (intentd#2649), used as the budget of `timeout(` / `recv_timeout(` / `wait_timeout(` (either argument, for `Condvar`) / `wait_timeout_while(` / `wait_with_timeout(`, or added to `Instant::now()`, in test code (`crates/*/tests/**`, plus `#[cfg(test)]` / `#[cfg(all(test, …))]` items, `tests.rs` / `*_tests.rs` files, `tests/` dirs and test-module files under `src/`) — it ignores `INTENTD_TEST_TIMEOUT_MULTIPLIER` and flakes on slow coverage runners (intentd#2514); wrap it in `intentd_test_support::test_timeout(…)` (a hang-guard const becomes a `fn` returning it) | `// fixed-deadline: allow — <reason>` on the line above (above a binding, it covers every use); `crates/intent-core/tests/baselines/fixed_deadline/<crate>.txt` (`<path> <count>`; none today; `INTENTD_UPDATE_FIXED_DEADLINE_BASELINE=1` only lowers them) |
| `shared_budget_lint` | a use of `uncapped_test_timeout` / `scale_test_timeout` / `test_timeout_multiplier` / `intentd_test_support::timeout_multiplier` (also renamed on import) or an `env::var` read of `INTENTD_TEST_TIMEOUT_MULTIPLIER` anywhere under `crates/` without a marker; in `crates/intentd/tests/common/**` and the suites in its `STRICT_FILES` / `STRICT_DIRS`, any of these even with a marker, plus `mul_f64` / `mul_f32` / `TIMEOUT_MULTIPLIER_ENV` — a stretched wait past nextest's unscaled kill turns a stall into a bare "timed out" (intentd#3972, intentd#4002); use `intentd_test_support::test_timeout` (capped at `STEP_CEILING`) or `TestBudget::step` | `// uncapped-budget: allow — <reason>` above the use or its expression, for a value that is not a wait, a manual `#[ignore]` fixture, or a test under a raised-kill override; none in the strict files |
| `elapsed_assert_lint` | an `assert!` / `debug_assert!` / `prop_assert!` in test code (as `source_lint::test_code_files` defines it) whose condition compares a measured duration as the smaller side — `.elapsed()`, a `duration_since` call, or a name with an `elapsed` / `waited` / `took` part, e.g. `assert!(elapsed < Duration::from_secs(3))` — a loaded CI runner can take seconds for any step, so these eject unrelated PRs from the merge queue (intentd#2917; scaling the limit does not help). Assert what the limit stood for with no clock: rows changed, calls made, an operation finishing while the test holds what the slow path waits on, or event order (intentd#2925) | `// elapsed-assert: allow — <reason>` on the line above the comparison or the assertion (e.g. a paused tokio clock); `crates/intent-core/tests/baselines/elapsed_assert/<crate>.txt` (`<path> <count>`; none today; `INTENTD_UPDATE_ELAPSED_ASSERT_BASELINE=1` only lowers them) |
| `link_protocol_exact_lint` | an `assert_eq!` / `assert_ne!` (or `==` / `!=` in an `assert!`) in test code comparing the agreed node-link protocol (`.protocol`, `.protocol()`, `.last_protocol()`) with a named `*_PROTOCOL` feature constant — a dial agrees on the newest protocol, so the next bump breaks it (intentd#3662 broke two homes tests pinned to `HOMES_PROTOCOL`). Use `intentd_test_support::assert_link_supports(agreed, FEATURE_PROTOCOL)`, or `NODE_LINK_PROTOCOLS.max` for the newest version. Also fails if `NODE_LINK_PROTOCOLS` leaves `intent-core`, the `changed-tests.sh` root whose changes select every link test | `// link-protocol-exact: allow — <reason>` on the line above the assertion or comparison (e.g. a hello that caps the range at the feature's version) |
| `pause_point_lint` | a `struct` in test code named with a pause word (`Gate`, `Pause`, `Park`, `Hold`, `Latch`, `Checkpoint`, `Stall` as a CamelCase word) or with an `entered`-style plus a `release`-style field: a hand-rolled pause point with unbounded waits (one hung a test six hours on 2026-11-27); hold an `intentd_test_support::PausePoint` (`reached(&mut op)` fails with the operation's error if it ends first) | `// pause-point: allow — <reason>` on the line above; `crates/intentd-test-support/tests/baselines/pause_point/<crate>.txt` (`<path> <count>`; `INTENTD_UPDATE_PAUSE_POINT_BASELINE=1` only lowers them) |
| `raw_child_lint` | a test file naming `std::process::Child` as a type instead of holding an `intentd_test_support::GuardedChild` (borrows and `use` paths are not hits) | `// raw-child: allow — <reason>` on the line above (no baseline: every suite is migrated) |
| `shell_wait_loop_lint` | a string literal in test code (`source_lint::test_code_files`) holding a raw shell file-wait loop (`while [ ! -f … ]; do …`, `until [ -e … ]; do …`, `while test ! -e …; do …`, etc.; `while [ -d … ]` stay-alive loops and counter/arg loops are allowed) that can spin forever if a test fails or is killed before writing the marker (intentd#4671); use `intentd_test_support::Barrier::new` / `::at` with `.sh_wait()`, or `Barrier::sh_wait_expr` for a runtime shell variable/argument | `// shell-wait-loop: allow — <reason>` on the line above the loop, literal, or statement (no baseline: every suite is migrated) |
| `tmp_hygiene_lint` | a raw `PathBuf::from("/tmp")` / `Path::new("/tmp")` / `temp_dir().join(..)` in test code instead of `test_tempdir` | trailing `// tmp-hygiene: allow — <reason>` |
| `repo_cache_path_lint` | a literal `".repo-cache"` in test code instead of `intent_git::repo_cache::cache_root_for` / `cache_path_for` | trailing `// repo-cache-path: allow — <reason>` |
| `serve_spawn_lint` | raw/retired daemon builders, missing WSS builder calls, or identity overrides on tracked commands without a later complete reset | `serve-spawn: allow` for launch mechanics only; `fixture-identity: allow` for named mock helper calls only; both require a reason (see module docs) |
| `live_store_write_lint` | a store write in `crates/intentd/tests/**` while a daemon the same function spawned is still running — through a `Store::open` / `open_for_daemon` binding or `Store` parameter (any method but a read such as `get_*` / `list_*` / `count_*`, or `write_pool()` outside a `SELECT` / `PRAGMA`) or a module helper that writes the store, between a `DaemonGuard`, or a `GuardedChild::spawn` / `spawn_guarded` / `.spawn()` beside a serve command (or a helper that leaves a daemon running), and its `drop`, kill or reap (`try_wait` and a graceful signal alone do not stop it) or block end — a second writer racing the daemon fails at random with "database is locked" (SQLite 5/517; intentd#3792, #3799); seed before the spawn or stop the daemon first, reads are fine. A malformed or stale marker also fails | `// live-store-write: allow — <reason>` on the line above or trailing the write or its statement, or above the `let` opening the store (covers every write through it), only when the write cannot race (the running daemon owns another data dir) or the test needs state behind a live daemon no RPC can produce and the write retries busy upgrades or is one autocommit statement |
| `agent_hidden_field_egress_lint` | a `mcp_server/bindings/` file that reads session/event rows (`AgentLite` / `Event`, `agent_get(` / `agent_list(` / `event_query(` …) without a `SCRUBBED_BINDINGS` row (scrubs with `strip_agent_hidden_fields` + `AGENT_EGRESS_CALLS` entries), or an `intent-services` fn copying `.data` wholesale into `json!` without a `WAKE_METADATA_BUILDERS` row; allowlist rows and registry entries are cross-checked for staleness | `HAND_PICKED_BINDINGS` / `SAFE_DATA_COPIES` rows in the lint (reason required) |
| `queue_entry_egress_lint` | a non-test `queue_snapshot(` / `queue_snapshot_preview(` call whose enclosing fn, or an `event_type: <const>` publish of any const whose string value in `crates/intent-core/src/events.rs` starts with `agent:queue:` (the watched set is derived from that file, so a new `agent:queue:*` constant is watched without editing the lint) whose const, is named by no `REGISTERED_EGRESS` row (the row maps it to a `QueueSurface` variant in `crates/intent-core/src/queue_visibility_contract.rs`, so the contract harnesses drive it); outside `events.rs`, any other reference to a watched const (helper argument, local binding, `json!` value, comparison; `use` items excepted) or an `"agent:queue:*"` string literal whose enclosing fn is named by no `Key::Fn` row; a variant no row claims, or a row naming a variant / fn / const that no longer exists, also fails (multiplayer queue visibility, intentd#2068) | `// queue-egress: allow — <reason>` on the line above the call / reference or its statement, only when no entry leaves the daemon (a consumer matching on the type) |
| `source_lint_discovery_lint` | a `*_lint.rs` file the glob does not select, a ci.yml `check` job with no non-comment `run:` line invoking the glob, a `*_lint.rs` file defining its own `fn lex(` / `markers_by_line(` / `blank_cfg_test_items(` / `cfg_test_item_ranges(` / `split_statements(` / `tokenize(` / `tokenize_str(` / `tokenize_from(` / `matching_close(` / `skip_group(` instead of importing `intentd_test_support::source_lint` (the #2073 fixes had to be re-applied per private copy), or its own token reader (`fn tokens(`, or an `enum` / `struct` named `Tok` / `Token` / `TokenKind`; the #2822 reader fixes never reached the other copies); a `*_lint.rs` with no row in this table, a row naming no lint file, a crate directory missing from the project-layout block, or a layout line naming no crate (six crates and one row had drifted, intentd#2853) | `// source-lint-scaffolding: allow — <reason>` on the line above the definition; none for the other rules |
| `test_target_registration_lint` | a top-level `crates/*/tests/*.rs` that is neither a cargo test target nor a bare `mod <file>;` of one (a crate with `autotests = false`, like `intentd`'s `tests/suite_*.rs` grouping, would otherwise never build it), a `tests/suite_*.rs` module list out of sorted order, or a suite module calling `env::set_var(` / `env::remove_var(` / `set_current_dir(` / `set_child_subreaper(` (plain `cargo test` shares one process across a suite; make such a file a standalone `[[test]]`), or a `--test <name>` in `.github/` / `scripts/` / `Makefile` naming a suite module instead of a target (merge-queue-only jobs otherwise fail late, intentd#2635) | `// process-global: allow — <reason>` on the line above, only for a call that runs in a separately exec'd child |
| `harness_version_literal_lint` | a string literal in any `crates/**/*.rs` file whose value is the current `intent_core::CURRENT_HARNESS_VERSION` (intentd#2698, #2717) — it breaks on every bump; read the constant | `ALLOWED` / `is_registry_file` entries in the lint (reason required) |
| `cloud_names_lint` | the production cloud domain anywhere in `src/` of intent-accounts, intent-cloud-auth, intentd-router or intentd-server outside `crates/intent-cloud-auth/src/names.rs` (intentd#4634: staging runs the same images under other names); read it from `intent_cloud_auth::names` | none |
| `default_forge_settings_lint` | a non-test `SourceControlSettings::default` (called or passed as a function; the `settings_file` config type is skipped) or `SourceControlRegistry::from_settings` outside `intent_services::pr_ops::default_forge_registry` (one of each allowed in `crates/intent-services/src/pr_ops.rs`), or a `GitHubSourceControl::new(` / `::anonymous(` with a bare `None` argument — a forge client built that way skips the `INTENTD_GITHUB_API_BASE_URI` seam and sends test daemons' fake tokens to api.github.com (intentd#3712); call the resolver or pass `resolve_api_base_uri(..)` | none |
| `transfer_version_source_lint` | `CARGO_PKG_VERSION` within 20 lines of the transfer manifest's `creating_intentd_version` / `creatingIntentdVersion` field outside `crates/intent-core/src/transfer.rs` — crate versions can drift in a release, so export, the import check and test manifests must all use `intent_core::transfer::CREATING_INTENTD_VERSION` | none |
| `forge_budget_gate_lint` | a non-test identifier in `crates/intent-services/src/**` naming a deleted process-local forge gate (`RateLimitGate`, `sweep_rate_limit`, `paused_remaining`, `exhaust_budget`, or the discovery `Budget` / `Lease` / `ATTEMPTS` / `RECORD_RESERVATION` in `pr_discovery.rs`) — each process kept its own pause and budget, so one kept calling a forge another found rate limited (jobs slice 3a2); read and write the `forge_budget` row through `forge_budget.rs` | none |
| `note_write_path_lint` | a call to the store's versioned note writes (`insert_note_with_version` / `update_note_with_version` / `update_note_with_version_and_children`, as a method or path call) in non-test `crates/intent-services/src/**` outside `note_write.rs` (`test_support/` exempt) — `.config/e2e-test-map.txt` routes only `note_write.rs` to the note e2e suites, so a save in `lib.rs` first fails in the merge queue (intentd#3204); call or add a `note_write.rs` helper | none |
| `provider_spawn_gate_lint` | a non-test `Command::new(` in a `crates/intent-services/src/` file missing from its `SITES` golden list, a listed file that no longer spawns, or an entry point that stops asking `may_spawn_provider_locally()` — an orchestrator must never start a provider process (monorepo nodes.md "Orchestrator mode"); classify a new file as a provider site (with the gate that covers it) or another process | none |
| `cloud_head_execution_lint` | a file that starts a workload (calls `Workload::new(`, `host_exec_workload(` or `pty_launch(`) missing from its `SITES` golden list, a listed file that no longer does, a gate that stops asking `require_head_execution` / `tenant_kind()`, or a `*_JOB_KIND` missing from `JOBS` — a cloud tenant (`TenantKind::Cloud`) runs nothing on the server host; refuse the new path where it would run there and classify it | none |
| `cloud_head_checkout_lint` | a file that clones, checks out or initializes a repository on disk (calls `provision_worktree(`, `provision_cow_checkout(`, `ensure_cached_repo*(`, `perform_clone(`, `clone_exact(`, `initialize_repository_*(`, `QualifiedRepositoryCache`, git2 `Repository::init(` / `::clone(` / `RepoBuilder`, or passes a `"clone"` git argument) missing from its `SITES` golden list, a listed file that no longer does, or a gate that stops asking `require_head_execution` / `tenant_kind().is_cloud()` — a cloud tenant makes no head checkout on the server without a machine or sandbox home; refuse the new path there and classify it | none |
| `workload_spawn_lint` | a non-test `Command::new(` / `CommandBuilder::new(` / PTY `SpawnSpec::new(` in a file missing from its `SITES` golden list (`crates/intent-core/tests/workload_spawn_lint.rs`), a listed file that no longer spawns, or a *workload* file (user, agent or model code) with more unmarked spawn sites than `intent_core::workload::Workload` helper calls — a workload spawned outside the memory box can exhaust a small host's RAM (intent-hq/intent#9809); classify a new file as workload (spawn through the helper) or internal (with why) | `// workload-spawn: allow — <reason>` on the line above a daemon-helper spawn inside a workload file |
| `sqlx_dependency_lint` | a crate other than `intent-store` (or `intent-accounts`, whose separate Postgres account database holds no tenant data) listing `sqlx` under `[dependencies]` or `[target.*.dependencies]` — shipped code must reach the database only through `Store` methods, so a second (Postgres) storage backend can replace the SQLite one; move the query into `intent-store` and keep `sqlx` in `[dev-dependencies]` for tests | none |
| `orchestrator_only_lint` | `OrchestratorOnly::mint_for_intentd_serve` named anywhere in the repository but its definition and one non-test call inside a private `fn` of `crates/intentd/src/store_backend.rs`, or the identifier `for_tests` outside test code (a crate's `tests/`, `tests.rs`, `#[cfg(test)]`, `intentd-test-support`) in a file that names `OrchestratorOnly` — the token on `Store::open_postgres` proves orchestrator mode, so only the binary's store choice may mint it | none |
| `daemon_owned_metadata_key_lint` | a non-test `set_agent_session_metadata_key_json(` / `_if_identity(` call whose key (a string literal or a `&str` const; a variable needs a `FORWARDED` row with its call count and keys) is not in `intent_store::DAEMON_OWNED_METADATA_KEYS` — whole-session writes (`update_agent_session`, `update_agent_session_metadata`) then put a stale snapshot's value back, as a busy agent's rename did to `secretRequestResolutions` (intentd#3741) and the proposal outcomes; add the key there | `NOT_DAEMON_OWNED` rows in the lint (reason required; a row no writer uses is stale) |
| `postgres_tenant_schema_lint` | a table, primary key, unique constraint or index in `crates/intent-store/postgres/migrations/` that does not lead with `tenant_id`, a foreign key that does not pair `tenant_id` on both sides, a trigger statement that reads or writes a table without filtering by the triggering row's tenant (or an INSERT without `tenant_id`), or an `SQLite` migration after the Postgres baseline with no Postgres counterpart (`-- sqlite: <file>` line in `0001_schema.sql`) — tenants share one Postgres database, so any of these leaks or changes another tenant's rows; also a `TRANSFER_TABLES` table whose live `SQLite` columns differ from its `0001_schema.sql` columns (no database needed; a live-Postgres-only check let intentd#3889 pass locally and fail CI) | `GIN_EXCEPTIONS` in the lint for full-text indexes; `postgres/sqlite-noop.txt` (`<file> <reason>`) for an `SQLite` migration with nothing to port |
| `postgres_backend_lint` | a SQL string literal in `crates/intent-store/src/postgres/` that reads or writes a table without `tenant_id = $n` in the same query (not only in a subquery), or an INSERT without `tenant_id`; or a mismatch between the `pending_postgres!` forwarders in `crates/intent-store/src` and `crates/intent-store/postgres/pending/<module>.txt` (one file per `src/` module) — porting a `Store` method to Postgres switches its forwarder to `dispatch!` and removes its line (the module's last port deletes the file), and a new method should ship with its Postgres version | `postgres/pending/` lists methods with no Postgres version yet |
| `caller_binding_lint` | a bare `tokio::spawn(` outside test code (as `source_lint::test_code_files` defines it, so `#[cfg(all(test, …))]` and `#[cfg(any(test, feature = "test-hooks"))]` items count as test code) in `crates/intent-services/src/` or `crates/intentd/src/` — it drops the task-local `Caller`, so the spawned work reaches the fail-closed capability gates unbound; use `intent_core::spawn_daemon` or re-bind with `with_caller` (the merge-queue-only guard it replaces ejected intentd#3391 over a test module); `intent_core::spawn_detached(` / `spawn_detached_on(` count as bare. Its second test fails on a raw `tokio::spawn(` / `tokio::task::spawn(` / `spawn_local(` / `thread::spawn(`, a `.spawn(` on a `runtime` / `handle` / `rt` receiver or `Handle::current()`, or any `JoinSet::` path in non-test `crates/intent-services/src/` or `crates/intent-store/src/`: the task drops the request-write scope (stage C, `intent_core::request_scope`) and writes as the owner unseen; spawn through `spawn_daemon` / `spawn_with_current_caller` / `spawn_detached` / `spawn_detached_on`, which record the tripwire (`spawn_blocking` is not matched) | `// caller-binding: allow — <reason>` on the line above or trailing the spawn, only for a spawn that never reaches a capability gate; `// request-scope: allow — <reason>` in the comment block above or trailing, only for one that cannot write under a scope |
| `workflow_grep_quiet_lint` | a `\| grep -q` / `-Eq` / `--quiet` / `--silent` pipeline in `.github/workflows/*.yml` — under `bash -eo pipefail` a large matched input makes the producer die of SIGPIPE and the step report "no match" (cloudlands-fe#2709); use a here-string for variable input, `\| grep -E pat >/dev/null` for a real producer, or `grep -q pat file` | none |
| `cli_fixture_version_lint` | a hand-written Codex/Claude `--version` output (`codex-cli X`, `X (Claude Code)`, `claude X`, `fixture-cli X`, …) in a string literal of any `crates/**/*.rs` file or in a `.mjs`/`.cjs`/`.js`/`.py`/`.sh` fixture script — old or new, it breaks once an adapter bump moves the minimum (intentd#2567); print `intent_providers::test_support::current_cli_version` or use `current_cli_script`; a marker that covers no version is stale | `// cli-fixture-version: allow — <reason>` (`#` in shell/Python) on the line above, or above a multi-line literal's opening line |
| `npx_launch_flag_lint` | a string literal in any `crates/**/*.rs` file (test code included), or a line of a `.mjs`/`.cjs`/`.js`/`.py`/`.sh` fixture script, holding an npx launch flag (`intent_providers::NPM_INSTALL_ARGS` / `NPM_ALLOW_SCRIPTS_ARG`) outside those constants and the `fake_npx` pin test `production_npx_argv_is_pinned` — every copy breaks on the next flag change (intentd#3827 broke 81 tests); build with `npx_run_args` / `FakeNpx` or read the constants; a marker that covers no flag is stale | `// npx-launch-flags: allow — <reason>` (`#` in shell/Python) on the line above, or above a multi-line literal's opening line |
| `full_literal_lint` | a `Workspace { … }` or `AgentSession { … }` struct expression or pattern in any `crates/**/*.rs` file, test code and `model.rs` included, that names every field of the type with no `..` rest element — each new optional field otherwise means editing ~150 `Workspace` / ~90 `AgentSession` literals (intentd#2605, #2637, #2688, #3289); set only the fields that matter and end with `..Default::default()` or spread `intent_services::test_support::fixtures::workspace` / `session` | `// workspace-literal: allow — <reason>` / `// agent-session-literal: allow — <reason>` on the line above the type token; a marker that covers no full literal is stale |
| `settle_only_wait_lint` | a use of `SubHandle::wait_settled_even_if_failed` in any `crates/**/*.rs` file, test code included — it returns on a registration settled as FAILED, so a test writing next races the shared watch's creation retry and its event wait hangs (intent-hq/intent#4845, #4852, #6128); sync on `wait_established` / `wait_all_established` / `RegistrationProbe::wait_live`, which ride the retry out; one marker covers one use, and a marker that covers no use is stale | `// settle-only-wait: allow — <reason>` on the line above the use or its statement, only for a test that expects the registration to fail |
| `test_helper_track_caller_lint` | a short sync, non-test helper — at most 3 panic points (`assert*!` / `panic!` / `unreachable!` / `todo!` / `unimplemented!` / `.unwrap()` / `.expect(`), at least one of them a macro, not counting closures, `async` blocks or `macro_rules!` — in `crates/*/tests/**`, `crates/*/src/**/test_support{.rs,/**}` or the `intentd-test-support` crate without `#[track_caller]` (or `cfg_attr(…, track_caller)`): a failure then reports the helper's line, not the test step that called it (intentd merge-group run 41006457347 blamed a line inside `success()`). Longer helpers keep their own lines, since the attribute would collapse every `unwrap()` onto the caller. `async fn` is exempt (the attribute is a no-op there); to name the caller, return the future from a sync `#[track_caller]` fn holding `common::CallerOnPanic`, as `expect_ok` in `e2e_wss_rpc_overload_limit.rs` does | `// track-caller: allow — <reason>` in the comment block above the fn or between its attributes; a marker that covers no helper needing the attribute is stale |
| `compile_time_manifest_dir_lint` | `env!("CARGO_MANIFEST_DIR")` / `option_env!(…)` in library code (`crates/*/src/**` outside `#[cfg(test)]` / `#[cfg(all(test, …))]` items and test files; `cfg(any(test, feature = "test-hooks"))` code counts as library; `include_str!` / `include_bytes!` arguments are exempt), or anywhere in a source scanner (a `crates/*/tests/*_lint.rs` source lint, a module it loads by `#[path]`, or an `OTHER_SOURCE_SCANNERS` entry such as `intent-app/tests/payload_budget/`) — it bakes the building checkout's path into the build, and a build reused by another checkout (a shared target dir) then reads that path: `agent_hidden_field_egress_lint` scanned a deleted checkout on intentd#3648. Resolve it at run time with `source_lint::workspace_root()` / `source_lint::package_dir()` | none |
| `hub_entry_points_lint` | an unlisted non-test file touching hub-repository or mirror-worktree primitives (`ensure_cached_repo*`, `provision_*`, `service_command`, `upload_pack_command`, `push::push*`, `remove_index_lock`, `delete_workspace_refs`, `Repository::init_bare`) or `RepositoryHost` methods outside `intent-git` / `repository_host.rs` / `plugins/ops.rs`, a stale or unsorted `ENTRY_POINTS` golden row, or a listed `Route::Port` function that stops calling its `RepositoryHost` method | `Route::Reason` row in the lint (reason required) |
| `job_due_at_lint` | a SQL string literal in test code (outside the `intent-store` job helper files) containing `UPDATE [schema.]job ... SET ... due_at =` or `wake_due_at =` — hand-written `due_at` backdates drift from Tokio time, break Postgres parity, and hide `(due_at, job_key)` ordering races (intentd#4219); use `intent_store::JobTestClock`, `Store::age_all_jobs` / `Store::age_job`, or `Store::make_job_due_before` / `Store::make_jobs_due_in_order` | `// job-due-at: allow — <reason>` on the line above the literal or its statement; malformed or stale markers fail |
| `job_cancel_safety_lint` | a production `impl JobHandler for <Type>` under `crates/*/src/**` with no `#[tokio::test]` in `crates/intent-app/tests/job_cancel_safety.rs` calling `sweep_job_handler_cancellations`, or a missing `cancel_after_pending` sweep for `runner.pass()` / `run_job_now` in `crates/intent-services/src/jobs/tests.rs` — dropping a job mid-await leaked leases and split hook writes (intentd#4306, #4309, #4315); add a cancel-safety test for every new job kind | none |
| `payload_budget_lint` | a `BoundedRead` / `ExternalProxy` method in `PAYLOAD_CLASSES` missing a sweep row (or reasoned `CANNOT_EXERCISE` golden) in `crates/intent-app/tests/payload_budget/rows.rs`, a router / typed-struct / `parsed_by` request param that no variant sets, an unswept `SNAPSHOT_CHANNELS` entry, or a `BulkTransfer` method missing from `bulk.rs` — split out of the heavy daemon sweep so router parameter drift fails in seconds in `check-lint`, `check-contracts`, and `make test-select` instead of minutes into `coverage-changed` (intentd#4680) | `unexercised` / `CANNOT_EXERCISE` rows in `rows.rs` (reason required) |
| `forward_conn_state_lint` | a non-test handler or `conn.rs::process_captured_frame` branch reading per-connection state (`bound_client_id`, `subs.hello`, `client_id`, `reverse_guard`, `desktop::current_connection`, `subs.app`, `subs.pairing`, `subs.presence`, subscriptions, stream pumps, or direct `reverse.request`) without being listed in `crates/intent-transport/src/forward_conn_state.rs` (`CONN_STATE_METHODS`), frozen in `tests/goldens/replica_conn_state.txt`, and exercised by `crates/intentd-server/tests/forward_conn_state_parity.rs` — four forwarded-path bugs escaped until multi-process e2e (intentd#4560, #4562, #4558, #4570) | none |
| `server_disk_roots_lint` | a non-test file in any crate linked into `intentd-server` referencing a disk root (`data_dir.join(`, `tenant_dir(`, `with_*_root(` / `with_*_dir(`, `assets_root`, `workspaces_root`, `chief_cwd_root`, `script_output_config.data_dir`, `apps_root(`, `agent_*_root(`, `default_user_dir(`, or `home_dir(`) missing from its `SITES` golden list, a listed file that no longer does, or a listed `NotOnServer` gate that no longer holds — every server disk-root site must carry its cloud class (`Object`, `Postgres`, `Scratch`, `NotOnServer`, `Process`, or `Repos`) so no durable cloud tenant state silently lands on pod disk (A7 §7.1) | none |

See the [root `AGENTS.md`](../../AGENTS.md)
([on GitHub](https://github.com/intent-hq/intent/blob/main/AGENTS.md)) for the submodule-PR →
monorepo-bump workflow and conventional commits. Never quote the literal breaking-change footer token
(`BREAKING CHANGE:` / `BREAKING-CHANGE:`, or `Release-As:`) in commit messages — branch
commit bodies fold into the squash and trigger a false major bump or pinned version
(intent-hq/intent#2988) — nor in PR titles/bodies or review comments; write "the
breaking-change footer token" instead.

## Filing issues

File bugs on [intent-hq/intent](https://github.com/intent-hq/intent/issues) with labels
`component:intentd` + `agent-filed`; never track issues in markdown files. Put `Fixes
intent-hq/intent#N` on every fix PR: the release notifier comments on a closed issue only
once at least one linked intentd fix PR has merged, every merged one is in the released
tag, and none is still open (PRs closed without merging are ignored); a plain mention
never earns a comment. Dedup and cross-referencing: [root `AGENTS.md` → Filing
Issues](https://github.com/intent-hq/intent/blob/main/AGENTS.md#filing-issues).
