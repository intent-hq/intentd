# Changelog

All notable changes to this project will be documented in this file.

## [0.11.577] - 2027-01-02

### 🐛 Bug Fixes

- *(agents)* Clarify Assistant sender header on chief messages ([#4798](https://github.com/intent-hq/intentd/pull/4798))


## [0.11.576] - 2026-12-31

### 🚀 Features

- *(mcp)* Add MCP 2026-07-28 MRTR elicitation and OAuth issuer/resource binding ([#4795](https://github.com/intent-hq/intentd/pull/4795))


## [0.11.575] - 2026-12-31

### 🚀 Features

- *(status)* Report whole-host CPU usage in system.status ([#4784](https://github.com/intent-hq/intentd/pull/4784))
- *(mcp)* Implement MCP Events extension with push streaming and poll fallback ([#4790](https://github.com/intent-hq/intentd/pull/4790))


## [0.11.574] - 2026-12-31

### 🚀 Features

- *(mcp)* Upgrade MCP client and built-in servers to 2026-07-28 ([#4789](https://github.com/intent-hq/intentd/pull/4789))

### 🐛 Bug Fixes

- Classify initial agent message as request in condensed timeline ([#4786](https://github.com/intent-hq/intentd/pull/4786))


## [0.11.573] - 2026-12-30

### 🐛 Bug Fixes

- *(providers)* Probe bundled CLI and neutral cwd for provider auth status ([#4785](https://github.com/intent-hq/intentd/pull/4785))


## [0.11.572] - 2026-12-30

### 🐛 Bug Fixes

- *(antigravity)* Add prompt-only native-subagent restriction ([#4781](https://github.com/intent-hq/intentd/pull/4781))


## [0.11.571] - 2026-12-30

### 🐛 Bug Fixes

- Bound tokenUsage payloads, make tokenUsage-changed transient, and strip Windows verbatim PATH entries ([#4777](https://github.com/intent-hq/intentd/pull/4777))


## [0.11.570] - 2026-12-30

### 🐛 Bug Fixes

- *(attachments)* Eliminate home mirror eviction race and add home/object fallbacks ([#4775](https://github.com/intent-hq/intentd/pull/4775))


## [0.11.569] - 2026-12-29

### 🧪 Testing

- *(e2e)* Add OpenCode execute proposeSibling and applyProposal regression test ([#4773](https://github.com/intent-hq/intentd/pull/4773))


## [0.11.568] - 2026-12-29

### 🐛 Bug Fixes

- *(secrets)* Batch GitLab secret-store writes and scale write timeout budgets ([#4770](https://github.com/intent-hq/intentd/pull/4770))


## [0.11.567] - 2026-12-28

### 🚀 Features

- *(media)* Implement native HTTP Range binary media streaming (mediaStream: 1) ([#4763](https://github.com/intent-hq/intentd/pull/4763))


## [0.11.566] - 2026-12-28

### 🐛 Bug Fixes

- *(push_relay)* Restrict notices to unmuted top-level agents ([#4750](https://github.com/intent-hq/intentd/pull/4750))


## [0.11.565] - 2026-12-28

### 🚀 Features

- *(pr-monitor)* Surface merge-queue status on overlapping PRs ([#4766](https://github.com/intent-hq/intentd/pull/4766))

### 🔧 Refactor

- *(skills)* Pair isolation policy and bundled-skills root in CatalogScope ([#4765](https://github.com/intent-hq/intentd/pull/4765))


## [0.11.564] - 2026-12-27

### 🐛 Bug Fixes

- *(skills)* Isolate bundled-skills root per tenant and off $HOME under TenantIsolated ([#4761](https://github.com/intent-hq/intentd/pull/4761))


## [0.11.563] - 2026-12-27

### 🔧 Refactor

- *(git)* Enforce validated RefName type across git, repo engine, and transfer import ([#4759](https://github.com/intent-hq/intentd/pull/4759))


## [0.11.562] - 2026-12-26

### 🚀 Features

- *(lint)* Disallow direct reqwest client construction via Clippy ([#4756](https://github.com/intent-hq/intentd/pull/4756))


## [0.11.561] - 2026-12-26

### 🐛 Bug Fixes

- *(skills)* Write bundled skills under the data dir on isolated servers ([#4755](https://github.com/intent-hq/intentd/pull/4755))


## [0.11.560] - 2026-12-26

### 🚀 Features

- *(server)* Import workspace transfer git bundles directly into repository service ([#4752](https://github.com/intent-hq/intentd/pull/4752))


## [0.11.559] - 2026-12-26

### 🚀 Features

- *(server)* Enforce SSRF egress policy on MCP, GitHub, and GitLab HTTP clients ([#4744](https://github.com/intent-hq/intentd/pull/4744))

### 🔧 Refactor

- *(server)* Remove legacy orchestrator storage mode and start-up migration ([#4747](https://github.com/intent-hq/intentd/pull/4747))


## [0.11.558] - 2026-12-26

### 🚀 Features

- *(server)* Add unified SSRF egress guard with operator allowlist and DNS-rebinding proxy ([#4743](https://github.com/intent-hq/intentd/pull/4743))


## [0.11.557] - 2026-12-26

### 🚀 Features

- *(server)* Refuse pod-local head execution and /tunnel by default on self-hosted orchestrators ([#4742](https://github.com/intent-hq/intentd/pull/4742))


## [0.11.556] - 2026-12-25

### 🚀 Features

- *(server)* Isolate self-hosted orchestrators from server $HOME catalogs and watches ([#4739](https://github.com/intent-hq/intentd/pull/4739))


## [0.11.555] - 2026-12-25

### 🧪 Testing

- *(pr-monitor)* Wait for job lease release before asserting sibling merge wakes ([#4735](https://github.com/intent-hq/intentd/pull/4735))


## [0.11.554] - 2026-12-25

### 🚀 Features

- *(server)* Add one-off start-up storage migration and default self-hosted orchestrators to object mode ([#4734](https://github.com/intent-hq/intentd/pull/4734))


## [0.11.553] - 2026-12-25

### 🚀 Features

- *(server)* Wire local object storage for self-hosted orchestrators ([#4727](https://github.com/intent-hq/intentd/pull/4727))

### ⚡ Performance

- Gate idle push-publisher lease and back off NATS tail checks ([#4732](https://github.com/intent-hq/intentd/pull/4732))


## [0.11.552] - 2026-12-24

### 🐛 Bug Fixes

- *(scripts)* Include remote command machine runs in Workspace.scriptsRunning ([#4724](https://github.com/intent-hq/intentd/pull/4724))


## [0.11.551] - 2026-12-24

### 🐛 Bug Fixes

- *(git)* Store forge branch upstream tracking in local repo config ([#4721](https://github.com/intent-hq/intentd/pull/4721))

### ⚡ Performance

- Replace idle per-tenant DB polling with wake-on-write and backoff ([#4722](https://github.com/intent-hq/intentd/pull/4722))


## [0.11.550] - 2026-12-24

### 🚀 Features

- *(server)* Run self-hosted orchestrators on shared git object store ([#4720](https://github.com/intent-hq/intentd/pull/4720))


## [0.11.549] - 2026-12-24

### 🐛 Bug Fixes

- *(steer)* Place steered prompt before open streaming blocks ([#4718](https://github.com/intent-hq/intentd/pull/4718))


## [0.11.548] - 2026-12-23

### 🐛 Bug Fixes

- *(server)* Forward tenant_kind in HeadCheckouts to prevent cloud host inotify leak ([#4715](https://github.com/intent-hq/intentd/pull/4715))


## [0.11.547] - 2026-12-23

### 📚 Documentation

- Update the assistant app guide for the simplified settings pages ([#4711](https://github.com/intent-hq/intentd/pull/4711))


## [0.11.546] - 2026-12-23

### 🧪 Testing

- *(storage)* Add real SIGKILL failover e2e and stop writing config.toml in intentd-server (A7-O10) ([#4710](https://github.com/intent-hq/intentd/pull/4710))


## [0.11.545] - 2026-12-23

### 🧪 Testing

- *(storage)* Add cloud tenant disk census, failover e2e, and fix three cloud leaks (A7-O10) ([#4707](https://github.com/intent-hq/intentd/pull/4707))


## [0.11.544] - 2026-12-23

### 🚀 Features

- *(agents)* Add per-agent auto-approve proposed workspaces switch ([#4705](https://github.com/intent-hq/intentd/pull/4705))


## [0.11.543] - 2026-12-23

### 🚀 Features

- *(storage)* Add workspace/tenant deletion, daily orphan sweep, and staging/quota jobs (A7-O8) ([#4697](https://github.com/intent-hq/intentd/pull/4697))

### 🐛 Bug Fixes

- *(server)* Keep desktop-only crates out of intentd-server ([#4701](https://github.com/intent-hq/intentd/pull/4701))
- *(acp)* Claim proposal cards from opencode execute content and metadata ([#4703](https://github.com/intent-hq/intentd/pull/4703))


## [0.11.542] - 2026-12-23

### 🧪 Testing

- *(payload-budget)* Run static param coverage in fast lint and contract checks ([#4700](https://github.com/intent-hq/intentd/pull/4700))


## [0.11.541] - 2026-12-23

### 🧪 Testing

- Replace raw shell file-wait loops with Barrier and add lint ([#4696](https://github.com/intent-hq/intentd/pull/4696))


## [0.11.540] - 2026-12-23

### 🚀 Features

- *(storage)* Add S3 object implementations for app bundles and script output snapshots (A7-O7) ([#4692](https://github.com/intent-hq/intentd/pull/4692))


## [0.11.539] - 2026-12-22

### 🚀 Features

- *(storage)* Add S3 object implementations for attachments, note assets, publish, and transfer (A7-O6) ([#4690](https://github.com/intent-hq/intentd/pull/4690))


## [0.11.538] - 2026-12-22

### 🚀 Features

- *(store)* Add Postgres object pointers, script snapshots, and object quota (A7-O5) ([#4688](https://github.com/intent-hq/intentd/pull/4688))


## [0.11.537] - 2026-12-22

### 🚀 Features

- *(server)* Store user specialists in Postgres for server tenants (A7-O3b) ([#4686](https://github.com/intent-hq/intentd/pull/4686))


## [0.11.536] - 2026-12-22

### 🚀 Features

- *(storage)* Add storage ports, tenant scratch root, and disk-roots lint ([#4679](https://github.com/intent-hq/intentd/pull/4679))


## [0.11.535] - 2026-12-22

### 🚀 Features

- *(server)* Store provider profiles and remote choices in Postgres (A7-O3) ([#4676](https://github.com/intent-hq/intentd/pull/4676))
- *(workspace)* Bound workspace.get payload and add paged workspace.listPullRequests ([#4675](https://github.com/intent-hq/intentd/pull/4675))

### 🐛 Bug Fixes

- Let tests own the prompt admission deadline on normal launches ([#4682](https://github.com/intent-hq/intentd/pull/4682))

### 🧪 Testing

- Stop e2e tests leaking mock-acp-agent processes ([#4671](https://github.com/intent-hq/intentd/pull/4671))


## [0.11.534] - 2026-12-22

### 🚀 Features

- *(secrets)* Support per-run secretEnv on command-mode ws.script.start and run ([#4680](https://github.com/intent-hq/intentd/pull/4680))


## [0.11.533] - 2026-12-22

### 🚀 Features

- *(server)* Keep a cloud tenant's terminal ids unique across failover ([#4672](https://github.com/intent-hq/intentd/pull/4672))

### 🐛 Bug Fixes

- *(test)* Stop the callback_delivery live_context tests racing the facts budget ([#4674](https://github.com/intent-hq/intentd/pull/4674))
- Harden agent delegation, sub-agent cap, delete/retire cancel-safety, and getSubscriptions size ([#4668](https://github.com/intent-hq/intentd/pull/4668))


## [0.11.532] - 2026-12-22

### 🚀 Features

- *(server)* Route cloud hub operations and accept-changes through intentd-repos ([#4670](https://github.com/intent-hq/intentd/pull/4670))


## [0.11.531] - 2026-12-22

### 🚀 Features

- *(repos)* Compaction, retention, orphan sweep, unused deletion, and quota upkeep (A3d-R8) ([#4663](https://github.com/intent-hq/intentd/pull/4663))
- *(pty)* Never reuse a terminal id after a daemon restart ([#4653](https://github.com/intent-hq/intentd/pull/4653))


## [0.11.530] - 2026-12-22

### 🚀 Features

- *(server)* Route cloud workspaces and git sessions to intentd-repos ([#4664](https://github.com/intent-hq/intentd/pull/4664))


## [0.11.529] - 2026-12-21

### 🚀 Features

- *(repos)* Add intentd-repos service binary, internal HTTP/2 mTLS API, limits, and image packaging ([#4660](https://github.com/intent-hq/intentd/pull/4660))


## [0.11.528] - 2026-12-21

### 🚀 Features

- *(repos)* Add central repository service git engine (intent-repo-engine) ([#4657](https://github.com/intent-hq/intentd/pull/4657))

### 🐛 Bug Fixes

- *(server)* Give each tenant its own user specialists ([#4656](https://github.com/intent-hq/intentd/pull/4656))


## [0.11.527] - 2026-12-21

### 🚀 Features

- *(store)* Add repository tables, CAS ref store, and service grants ([#4654](https://github.com/intent-hq/intentd/pull/4654))


## [0.11.526] - 2026-12-21

### 🚀 Features

- *(cloud)* A cloud tenant reads no plugins or skills from the server's disk ([#4647](https://github.com/intent-hq/intentd/pull/4647))


## [0.11.525] - 2026-12-21

### 🔧 Refactor

- Add RepositoryHost port and hub entry-point golden ([#4649](https://github.com/intent-hq/intentd/pull/4649))


## [0.11.524] - 2026-12-21

### 🚀 Features

- *(terminal)* Open terminals on other machines and sandboxes ([#4645](https://github.com/intent-hq/intentd/pull/4645))

### 🐛 Bug Fixes

- *(test)* Wait for the startup identity refresh before the GitLab unbound-host baseline ([#4637](https://github.com/intent-hq/intentd/pull/4637))


## [0.11.523] - 2026-12-21

### 🐛 Bug Fixes

- Stop git spawns and SQLite memory stats from serializing parallel work ([#4630](https://github.com/intent-hq/intentd/pull/4630))


## [0.11.522] - 2026-12-21

### 🐛 Bug Fixes

- Cap concurrent workspace list reads so they cannot starve the read pool ([#4609](https://github.com/intent-hq/intentd/pull/4609))
- *(node)* Carry the provider's turn usage to head for orchestrator usage stats ([#4626](https://github.com/intent-hq/intentd/pull/4626))
- *(remote)* An unsent stop for an agent not running owes no exit ([#4610](https://github.com/intent-hq/intentd/pull/4610))


## [0.11.521] - 2026-12-21

### 🚀 Features

- *(server)* Close revoked cloud members and reconcile tenant membership ([#4624](https://github.com/intent-hq/intentd/pull/4624))


## [0.11.520] - 2026-12-21

### 🚀 Features

- *(server)* Admit Intent cloud sign-ins on cloud tenants ([#4623](https://github.com/intent-hq/intentd/pull/4623))

### ⚡ Performance

- Start background work at agent CPU and IO priority ([#4613](https://github.com/intent-hq/intentd/pull/4613))


## [0.11.519] - 2026-12-21

### 🚀 Features

- *(store)* Host_member.role and mirrored cloud members ([#4620](https://github.com/intent-hq/intentd/pull/4620))

### 🐛 Bug Fixes

- *(executor)* Stop a slow launch or home stop from freezing the link ([#4615](https://github.com/intent-hq/intentd/pull/4615))


## [0.11.518] - 2026-12-20

### 🐛 Bug Fixes

- *(storage)* Add category/limit filtering and fair selection to storage.status ([#4622](https://github.com/intent-hq/intentd/pull/4622))


## [0.11.517] - 2026-12-20

### 🚀 Features

- *(store)* Provision_tenant for cloud tenants ([#4616](https://github.com/intent-hq/intentd/pull/4616))
- *(server)* Harden cloud tenants: no legacy credentials, invites, tunnel or server-host execution ([#4594](https://github.com/intent-hq/intentd/pull/4594))


## [0.11.516] - 2026-12-20

### 🚀 Features

- *(server)* Dynamic tenant placement (A4) ([#4603](https://github.com/intent-hq/intentd/pull/4603))

### 🐛 Bug Fixes

- Stop the tailcat sidecar when the daemon dies without stopping it ([#4606](https://github.com/intent-hq/intentd/pull/4606))
- *(executor)* Stop one stalled home open from blocking every launch ([#4607](https://github.com/intent-hq/intentd/pull/4607))


## [0.11.515] - 2026-12-20

### 🐛 Bug Fixes

- *(test)* Share one store across explicit-cancellation cases ([#4604](https://github.com/intent-hq/intentd/pull/4604))

### 🧪 Testing

- *(remote)* Fix the flaky remote Antigravity steer test ([#4599](https://github.com/intent-hq/intentd/pull/4599))


## [0.11.514] - 2026-12-20

### 🚀 Features

- *(cloud)* Add NoMac as a cloud machine provider ([#4583](https://github.com/intent-hq/intentd/pull/4583))

### 🧪 Testing

- *(remote)* An outdated machine is update-required until it is updated ([#4595](https://github.com/intent-hq/intentd/pull/4595))


## [0.11.513] - 2026-12-20

### 🚀 Features

- *(acp)* Carry the adapter's MCP server and tool on tool calls ([#4589](https://github.com/intent-hq/intentd/pull/4589))


## [0.11.512] - 2026-12-20

### 🚀 Features

- *(accounts)* Add the account store, sessions and linking ([#4587](https://github.com/intent-hq/intentd/pull/4587))


## [0.11.511] - 2026-12-20

### 🧪 Testing

- Fix npx mid-reap cancel test races (trap order, SIGKILL vs trap) ([#4586](https://github.com/intent-hq/intentd/pull/4586))


## [0.11.510] - 2026-12-20

### 🐛 Bug Fixes

- MacOS PTY slave release and plain_folder dot-tail resolution ([#4580](https://github.com/intent-hq/intentd/pull/4580))
- *(test)* Make the macOS nightly suite portable and report its failures ([#4581](https://github.com/intent-hq/intentd/pull/4581))


## [0.11.509] - 2026-12-19

### 🧪 Testing

- *(forward)* Add per-connection state golden, source lint, and parity suite ([#4577](https://github.com/intent-hq/intentd/pull/4577))


## [0.11.508] - 2026-12-19

### 🚀 Features

- *(workspace)* Rename primary client RPCs and add MCP bindings (v18.2) ([#4575](https://github.com/intent-hq/intentd/pull/4575))


## [0.11.507] - 2026-12-18

### 🚀 Features

- Bundle an Intent view authoring skill and starter kits ([#4565](https://github.com/intent-hq/intentd/pull/4565))


## [0.11.506] - 2026-12-18

### 🚀 Features

- *(linear)* Return structured error.data.code for typed Linear RPC failures ([#4572](https://github.com/intent-hq/intentd/pull/4572))


## [0.11.505] - 2026-12-18

### 🐛 Bug Fixes

- *(deps)* Drop unused octocrab jwt-rust-crypto feature ([#4568](https://github.com/intent-hq/intentd/pull/4568))

### ⚙️ Miscellaneous Tasks

- Update Cargo.lock dependencies


## [0.11.504] - 2026-12-18

### 🐛 Bug Fixes

- *(server)* Per-method forward deadlines and direct-disconnect parity for forwarded calls ([#4562](https://github.com/intent-hq/intentd/pull/4562))
- Enforce exact SDK Claude CLI minimum and tear down failed spawn children ([#4566](https://github.com/intent-hq/intentd/pull/4566))


## [0.11.503] - 2026-12-18

### 🐛 Bug Fixes

- *(forward)* Carry the replica's client.hello to the holder ([#4560](https://github.com/intent-hq/intentd/pull/4560))

### ⚙️ Miscellaneous Tasks

- Bump chacha20poly1305 from 0.10.1 to 0.11.0 ([#4554](https://github.com/intent-hq/intentd/pull/4554))
- Bump rquickjs from 0.14.0 to 0.15.0 ([#4555](https://github.com/intent-hq/intentd/pull/4555))
- Update Cargo.lock dependencies


## [0.11.502] - 2026-12-18

### ⚙️ Miscellaneous Tasks

- Bump croner from 4.0.3 to 5.0.2 ([#4553](https://github.com/intent-hq/intentd/pull/4553))
- Update Cargo.lock dependencies


## [0.11.501] - 2026-12-18

### 🐛 Bug Fixes

- *(forward)* Signal holder loss to traffic captures and clean hand-offs ([#4558](https://github.com/intent-hq/intentd/pull/4558))

### ⚙️ Miscellaneous Tasks

- Bump syn from 2.0.118 to 3.0.10 ([#3819](https://github.com/intent-hq/intentd/pull/3819))
- Update Cargo.lock dependencies


## [0.11.500] - 2026-12-17

### 📚 Documentation

- Explain installing and switching multiple custom views ([#4557](https://github.com/intent-hq/intentd/pull/4557))


## [0.11.499] - 2026-12-17

### 🚀 Features

- *(transport)* Verify RPC policy tables at compile time ([#4548](https://github.com/intent-hq/intentd/pull/4548))

### 🐛 Bug Fixes

- Bump claude-agent-acp pin to v0.118.1 ([#2740](https://github.com/intent-hq/intentd/pull/2740))


## [0.11.498] - 2026-12-17

### 🚀 Features

- *(agent)* Guard ws.agent.retire against agent-ID reasons and add ws.agent.retireChild ([#4545](https://github.com/intent-hq/intentd/pull/4545))

### ⚙️ Miscellaneous Tasks

- Sync the intent-app kit from intent-apps@d247264e18ff ([#3965](https://github.com/intent-hq/intentd/pull/3965))
- Bump the cargo-minor-patch group across 1 directory with 14 updates ([#4490](https://github.com/intent-hq/intentd/pull/4490))


## [0.11.497] - 2026-12-17

### ⚙️ Miscellaneous Tasks

- Update Cargo.toml dependencies
- Update Cargo.lock dependencies


## [0.11.496] - 2026-12-17

### 🚀 Features

- *(agents)* Hint sender machine in remote and orchestrator chats ([#4540](https://github.com/intent-hq/intentd/pull/4540))


## [0.11.495] - 2026-12-17

### 🚀 Features

- *(server)* Record NATS health and forwarding in server_process (P5a) ([#4542](https://github.com/intent-hq/intentd/pull/4542))


## [0.11.494] - 2026-12-17

### 🐛 Bug Fixes

- *(executor)* Bound remote plain Stop -> StopAck critical path ([#4539](https://github.com/intent-hq/intentd/pull/4539))


## [0.11.493] - 2026-12-17

### 🚀 Features

- *(desktop)* Add desktop.pushFrame, volatile 0-RTT stream cache, and frameDiff support ([#4536](https://github.com/intent-hq/intentd/pull/4536))


## [0.11.492] - 2026-12-17

### 🐛 Bug Fixes

- *(executor)* Wake remote run_turn immediately on cancel during startup ([#4537](https://github.com/intent-hq/intentd/pull/4537))


## [0.11.491] - 2026-12-17

### 🐛 Bug Fixes

- Include persisted client host identity in workspace.getBrowserClient ([#4538](https://github.com/intent-hq/intentd/pull/4538))


## [0.11.490] - 2026-12-17

### 🐛 Bug Fixes

- *(desktop)* Document batch step kind discriminator in ws.desktop.batch help ([#4533](https://github.com/intent-hq/intentd/pull/4533))
- *(mcp)* Scope bound_methods scanner to dispatch function ([#4534](https://github.com/intent-hq/intentd/pull/4534))


## [0.11.489] - 2026-12-17

### 🐛 Bug Fixes

- *(node-connections)* Avoid hydrating transcripts in HeadLease::lease_agents ([#4522](https://github.com/intent-hq/intentd/pull/4522))
- *(git)* Enrich PATH for git commands and fix LFS clone error classification ([#4523](https://github.com/intent-hq/intentd/pull/4523))


## [0.11.488] - 2026-12-16

### 📚 Documentation

- Explain when Bench marks workspace replies read ([#4530](https://github.com/intent-hq/intentd/pull/4530))


## [0.11.487] - 2026-12-16

### 📚 Documentation

- Explain Bench ZIP and GitHub installs in Intent Web ([#4495](https://github.com/intent-hq/intentd/pull/4495))


## [0.11.486] - 2026-12-16

### 🚀 Features

- *(server)* Forward streams and /internal/tunnel over ServerPeerMtls (P3b) ([#4527](https://github.com/intent-hq/intentd/pull/4527))


## [0.11.485] - 2026-12-16

### 🚀 Features

- *(server)* Forward channels and app sessions over /internal/forward (P3a) ([#4518](https://github.com/intent-hq/intentd/pull/4518))
- *(desktop)* Add 1-RTT executeCommand, inline JPEG screenshots, batching, and accessibility actions ([#4519](https://github.com/intent-hq/intentd/pull/4519))


## [0.11.484] - 2026-12-16

### 🚀 Features

- *(notes)* Add note.move RPC and ws.note.move workspace tool ([#4516](https://github.com/intent-hq/intentd/pull/4516))


## [0.11.483] - 2026-12-16

### 🚀 Features

- *(server)* Forward reverse RPCs to desktops on other processes (P4) ([#4517](https://github.com/intent-hq/intentd/pull/4517))
- *(settings)* Add agents.maxDelegationDepth config setting ([#4512](https://github.com/intent-hq/intentd/pull/4512))
- *(settings)* Add agentFeatures.crossWorkspaceSearch for read-only all-workspace search ([#4514](https://github.com/intent-hq/intentd/pull/4514))


## [0.11.482] - 2026-12-16

### 🚀 Features

- *(server)* Add resource resolver and machine-link routing (P2) ([#4515](https://github.com/intent-hq/intentd/pull/4515))


## [0.11.481] - 2026-12-16

### 🐛 Bug Fixes

- *(node)* Count starting agents, home ops, one-shots, and WIP pushes in idle-update work ([#4509](https://github.com/intent-hq/intentd/pull/4509))
- *(executor)* Resolve home checkout for remote agent script_start ([#4510](https://github.com/intent-hq/intentd/pull/4510))


## [0.11.480] - 2026-12-16

### 🚀 Features

- Make the user the final arbiter in Assistant instructions ([#4508](https://github.com/intent-hq/intentd/pull/4508))

### ⚡ Performance

- *(store)* Drop four redundant left-prefix workspace indexes ([#4504](https://github.com/intent-hq/intentd/pull/4504))

### ⚙️ Miscellaneous Tasks

- Enable clippy::significant_drop_in_scrutinee across workspace ([#4501](https://github.com/intent-hq/intentd/pull/4501))


## [0.11.479] - 2026-12-16

### 🚀 Features

- *(server)* Wire replica-to-holder unary forwarding over /internal/forward (P1b) ([#4505](https://github.com/intent-hq/intentd/pull/4505))


## [0.11.478] - 2026-12-16

### 🚀 Features

- *(server)* Add ServerPeerMtls peer role SANs and /internal/forward mux (P1a) ([#4503](https://github.com/intent-hq/intentd/pull/4503))


## [0.11.477] - 2026-12-16

### ⚡ Performance

- Reuse repo handle in build_diffs and optimize search binary/ASCII paths ([#4494](https://github.com/intent-hq/intentd/pull/4494))


## [0.11.476] - 2026-12-16

### ⚙️ Miscellaneous Tasks

- Update Cargo.lock dependencies


## [0.11.475] - 2026-12-15

### 📚 Documentation

- Describe experimental desktop views and Bench permissions ([#4460](https://github.com/intent-hq/intentd/pull/4460))


## [0.11.474] - 2026-12-15

### 🚀 Features

- *(router)* Add intentd-router holder-sticky TLS/WebSocket router ([#4492](https://github.com/intent-hq/intentd/pull/4492))


## [0.11.473] - 2026-12-15

### 🚀 Features

- *(store,server)* Add server_process address registry and two-step holder lookup ([#4485](https://github.com/intent-hq/intentd/pull/4485))


## [0.11.472] - 2026-12-15

### 🚀 Features

- *(server)* Multi-tenant listener with SNI/Host and router mTLS selection ([#4486](https://github.com/intent-hq/intentd/pull/4486))

### 🐛 Bug Fixes

- Skip local provider install check on placed remote delegate and create ([#4470](https://github.com/intent-hq/intentd/pull/4470))
- Resume in-flight remote runner agents after orchestrator update ([#4477](https://github.com/intent-hq/intentd/pull/4477))


## [0.11.471] - 2026-12-15

### ⚡ Performance

- *(transport)* Single-query MembershipGate access and auth_epoch cache ([#4481](https://github.com/intent-hq/intentd/pull/4481))


## [0.11.470] - 2026-12-15

### ⚡ Performance

- Tune SQLite pools, replace sqlx::query tracing, and eliminate N+1s ([#4476](https://github.com/intent-hq/intentd/pull/4476))
- Single-open branch diff and offload blocking git and sysinfo work ([#4483](https://github.com/intent-hq/intentd/pull/4483))


## [0.11.469] - 2026-12-15

### 🔧 Refactor

- Rename intentd-orchestrator to intentd-server ([#4479](https://github.com/intent-hq/intentd/pull/4479))

### ⚡ Performance

- Incremental per-agent live_turns and zero-clone event fanout ([#4480](https://github.com/intent-hq/intentd/pull/4480))


## [0.11.468] - 2026-12-15

### ⚡ Performance

- *(store,services)* Optimize SQLite/Postgres indexes and chunked search.events pushdown ([#4474](https://github.com/intent-hq/intentd/pull/4474))


## [0.11.467] - 2026-12-15

### ⚡ Performance

- *(services)* Short-circuit local attachment reads on orchestrator ([#4469](https://github.com/intent-hq/intentd/pull/4469))


## [0.11.466] - 2026-12-15

### 🐛 Bug Fixes

- *(services)* Gate test-only helpers for standalone clippy ([#4472](https://github.com/intent-hq/intentd/pull/4472))

### 🔧 Refactor

- Add ProviderCapability constructor for test helpers ([#4468](https://github.com/intent-hq/intentd/pull/4468))

### 🧪 Testing

- *(executor)* Wait for home setup_done before purging idle homes ([#4471](https://github.com/intent-hq/intentd/pull/4471))


## [0.11.465] - 2026-12-15

### 🐛 Bug Fixes

- *(workspace)* Protect shared checkouts across lifecycle and ownership boundaries ([#4453](https://github.com/intent-hq/intentd/pull/4453))


## [0.11.464] - 2026-12-15

### ⚡ Performance

- *(intent-pty)* Replace 20ms idle PTY polling with event-driven wakeups ([#4466](https://github.com/intent-hq/intentd/pull/4466))
- *(intentd)* Use mimalloc global allocator on Linux musl ([#4464](https://github.com/intent-hq/intentd/pull/4464))


## [0.11.463] - 2026-12-15

### 🚀 Features

- Report modelEffortLevels in machine capabilities ([#4463](https://github.com/intent-hq/intentd/pull/4463))


## [0.11.462] - 2026-12-14

### 🚀 Features

- Make workspace labels discoverable to the Assistant ([#4439](https://github.com/intent-hq/intentd/pull/4439))


## [0.11.461] - 2026-12-14

### 🐛 Bug Fixes

- *(chat)* Preserve resource blocks longest in oversized slim rows ([#4457](https://github.com/intent-hq/intentd/pull/4457))


## [0.11.460] - 2026-12-14

### 🐛 Bug Fixes

- *(events)* Attach event subscription receiver before returning ([#4454](https://github.com/intent-hq/intentd/pull/4454))

### 🧪 Testing

- *(jobs)* Make cancel-safety sweeps deterministic under CI load ([#4455](https://github.com/intent-hq/intentd/pull/4455))


## [0.11.459] - 2026-12-14

### 🐛 Bug Fixes

- *(agents)* Fence local concurrent-prompt steers against cancellation ([#4451](https://github.com/intent-hq/intentd/pull/4451))


## [0.11.458] - 2026-12-14

### 🐛 Bug Fixes

- *(provider-profiles)* Require a set env var for remoteCompatible ([#4448](https://github.com/intent-hq/intentd/pull/4448))


## [0.11.457] - 2026-12-14

### 🚀 Features

- *(agents)* Steer remote Antigravity agents via concurrent prompt ([#4446](https://github.com/intent-hq/intentd/pull/4446))

### 🐛 Bug Fixes

- *(chat)* Preserve final answer in oversized slim rows and hydrate single block payloads ([#4443](https://github.com/intent-hq/intentd/pull/4443))


## [0.11.456] - 2026-12-14

### 🚀 Features

- *(specialists)* Add projectOnly option to specialist.list ([#4442](https://github.com/intent-hq/intentd/pull/4442))


## [0.11.455] - 2026-12-14

### 🐛 Bug Fixes

- Discover new Codex reasoning levels from bracketed catalog IDs ([#4441](https://github.com/intent-hq/intentd/pull/4441))


## [0.11.454] - 2026-12-13

### 🚀 Features

- *(remote)* Add per-runner placement roles (auto, overflow, onRequest) ([#4432](https://github.com/intent-hq/intentd/pull/4432))


## [0.11.453] - 2026-12-13

### 🚀 Features

- *(workspace)* Make workspace.create a single atomic RPC ([#4435](https://github.com/intent-hq/intentd/pull/4435))

### ⚡ Performance

- *(transport)* Send chat.subscribe seq-0 on priority lane and spawn drafts.get ([#4434](https://github.com/intent-hq/intentd/pull/4434))


## [0.11.452] - 2026-12-13

### 🐛 Bug Fixes

- *(acp)* Filter ws.help() index and compact tool description by bridge ([#4428](https://github.com/intent-hq/intentd/pull/4428))


## [0.11.451] - 2026-12-13

### 🐛 Bug Fixes

- A missing file or folder reads as not found, not an internal error ([#4430](https://github.com/intent-hq/intentd/pull/4430))


## [0.11.450] - 2026-12-13

### 🚀 Features

- *(executor)* Default remoteAgents.workDir to <workspace.worktreesLocation>/w ([#4423](https://github.com/intent-hq/intentd/pull/4423))
- *(complete-once)* Serve quick actions on every ACP provider ([#4420](https://github.com/intent-hq/intentd/pull/4420))


## [0.11.449] - 2026-12-13

### 🚀 Features

- *(settings)* Add providers.order setting ([#4424](https://github.com/intent-hq/intentd/pull/4424))

### 🐛 Bug Fixes

- Name only callable ws methods in agent help text ([#4419](https://github.com/intent-hq/intentd/pull/4419))


## [0.11.448] - 2026-12-13

### 🐛 Bug Fixes

- *(host-exec)* Bound ws.host.exec timeouts to eval budget and tighten post-timeout reap ([#4417](https://github.com/intent-hq/intentd/pull/4417))


## [0.11.447] - 2026-12-13

### 🚀 Features

- *(acp)* Always say where ws.git.commit saved the commit ([#4416](https://github.com/intent-hq/intentd/pull/4416))


## [0.11.446] - 2026-12-13

### 🚀 Features

- *(voice)* Enable local Whisper by default on orchestrators ([#4414](https://github.com/intent-hq/intentd/pull/4414))


## [0.11.445] - 2026-12-13

### 🐛 Bug Fixes

- *(secrets)* Quarantine forge credentials after timed-out secret-store writes ([#4409](https://github.com/intent-hq/intentd/pull/4409))
- *(quota-failover)* Classify Fable limit text, defer limit-notice confirmation, and disable recorded session reload on remote failover ([#4404](https://github.com/intent-hq/intentd/pull/4404))
- *(acp)* Name where ws.git.commit saved the commit ([#4391](https://github.com/intent-hq/intentd/pull/4391))

### 🧪 Testing

- *(transfer)* Log import worker progress per case on timeout ([#4397](https://github.com/intent-hq/intentd/pull/4397))


## [0.11.444] - 2026-12-12

### 🐛 Bug Fixes

- *(events)* Place the NATS reconnect's lost marker once the server has the resubscribes ([#4411](https://github.com/intent-hq/intentd/pull/4411))


## [0.11.443] - 2026-12-12

### 🚀 Features

- *(discovery)* Prewarm provider discovery caches at daemon startup ([#4407](https://github.com/intent-hq/intentd/pull/4407))

### 🐛 Bug Fixes

- *(remote)* Share new machine home checkout with initial agent and skip duplicate local setup ([#4406](https://github.com/intent-hq/intentd/pull/4406))


## [0.11.442] - 2026-12-12

### 🧪 Testing

- *(events)* Prove the NATS fabric under the fleet subject permissions ([#4403](https://github.com/intent-hq/intentd/pull/4403))


## [0.11.441] - 2026-12-12

### 🚀 Features

- *(services)* Settings follower wakes on settings:changed over the NATS fabric ([#4387](https://github.com/intent-hq/intentd/pull/4387))
- *(agent)* Persist stopReasonErrorCode and stopReasonProviderId across restarts ([#4399](https://github.com/intent-hq/intentd/pull/4399))

### 🧪 Testing

- *(orchestrator)* Pin that monitor and history lanes have no cross-process recipient ([#4389](https://github.com/intent-hq/intentd/pull/4389))


## [0.11.440] - 2026-12-12

### 🐛 Bug Fixes

- *(models)* Emit auth-required warningKind and retry Codex probe after in-home renewal ([#4395](https://github.com/intent-hq/intentd/pull/4395))


## [0.11.439] - 2026-12-12

### 🚀 Features

- *(voice)* Allow local Whisper on orchestrator with local opt-in ([#4393](https://github.com/intent-hq/intentd/pull/4393))

### 🐛 Bug Fixes

- *(events)* Wait for NATS server to confirm subscription before bus starts ([#4392](https://github.com/intent-hq/intentd/pull/4392))

### 🧪 Testing

- *(auto-commit)* Wait for the job to finish before counting auto-commits ([#4360](https://github.com/intent-hq/intentd/pull/4360))


## [0.11.438] - 2026-12-12

### 🚀 Features

- *(chat)* Implement daemon-side condensed timeline pagination and subscriptions ([#4390](https://github.com/intent-hq/intentd/pull/4390))


## [0.11.437] - 2026-12-12

### 🐛 Bug Fixes

- A new sandbox's notice says its copy is taken when it starts ([#4383](https://github.com/intent-hq/intentd/pull/4383))


## [0.11.436] - 2026-12-12

### 🐛 Bug Fixes

- *(providers)* Bump pi-acp to 0.0.36 and PI_CLI_MIN_VERSION to 0.99.0 ([#4382](https://github.com/intent-hq/intentd/pull/4382))

### 📚 Documentation

- *(guide)* Say HTML file previews run scripts ([#4339](https://github.com/intent-hq/intentd/pull/4339))

### ⚡ Performance

- *(build)* Cache prebuilt Cargo deps, cache CMake builds with sccache, and stamp git HEAD in leaf binaries ([#4371](https://github.com/intent-hq/intentd/pull/4371))

### 🧪 Testing

- *(transport)* Add future-size budgets for request dispatchers ([#4385](https://github.com/intent-hq/intentd/pull/4385))


## [0.11.435] - 2026-12-12

### 📚 Documentation

- *(guide)* Say the condensed view can be turned off ([#4384](https://github.com/intent-hq/intentd/pull/4384))


## [0.11.434] - 2026-12-12

### 📚 Documentation

- *(guide)* Agents on the local runner show as on the host ([#4356](https://github.com/intent-hq/intentd/pull/4356))
- *(guide)* Guests can open browsers in shared workspaces ([#4363](https://github.com/intent-hq/intentd/pull/4363))


## [0.11.433] - 2026-12-12

### 🚀 Features

- *(browser)* Let workspace guests use the browser tab registry ([#4373](https://github.com/intent-hq/intentd/pull/4373))


## [0.11.432] - 2026-12-11

### 🚀 Features

- *(events)* NATS event fabric for the orchestrator ([#4368](https://github.com/intent-hq/intentd/pull/4368))


## [0.11.431] - 2026-12-11

### 📚 Documentation

- *(guide)* Update agent more menu settings description ([#4367](https://github.com/intent-hq/intentd/pull/4367))


## [0.11.430] - 2026-12-11

### 🚀 Features

- *(skills)* Install the intent-app skill only while labs.intentApps is on ([#4366](https://github.com/intent-hq/intentd/pull/4366))


## [0.11.429] - 2026-12-11

### 🐛 Bug Fixes

- *(sitter)* Activate already-staged newer version on exact update ([#4362](https://github.com/intent-hq/intentd/pull/4362))


## [0.11.428] - 2026-12-11

### 🚀 Features

- *(store)* Chain each Postgres event to the tenant's previous event ([#4361](https://github.com/intent-hq/intentd/pull/4361))


## [0.11.427] - 2026-12-11

### 🚀 Features

- *(events)* Local-origin filter for owner bus consumers ([#4357](https://github.com/intent-hq/intentd/pull/4357))


## [0.11.426] - 2026-12-11

### ⚡ Performance

- *(discovery)* Cache and parallelize provider CLI probes ([#4350](https://github.com/intent-hq/intentd/pull/4350))


## [0.11.425] - 2026-12-11

### 🚀 Features

- Sub-agents start from the parent's commits only ([#4348](https://github.com/intent-hq/intentd/pull/4348))

### 🧪 Testing

- *(store)* Attach the paused job clock before the first store write ([#4345](https://github.com/intent-hq/intentd/pull/4345))


## [0.11.424] - 2026-12-11

### 🧪 Testing

- *(jobs)* Add cancel-at-every-waiting-point harness and fix delivery claim leaks ([#4335](https://github.com/intent-hq/intentd/pull/4335))


## [0.11.423] - 2026-12-11

### 🐛 Bug Fixes

- *(remote)* Leave the local runner out of runner transfers ([#4344](https://github.com/intent-hq/intentd/pull/4344))


## [0.11.422] - 2026-12-11

### 🐛 Bug Fixes

- The sub-agent notice says when its head ref is updated ([#4337](https://github.com/intent-hq/intentd/pull/4337))


## [0.11.421] - 2026-12-11

### 🚀 Features

- *(orchestrator)* Replicas report the owner's agent counts ([#4346](https://github.com/intent-hq/intentd/pull/4346))
- Add intentd uninstall and enforce daemon.mode transition guards ([#4336](https://github.com/intent-hq/intentd/pull/4336))


## [0.11.420] - 2026-12-11

### 🔧 Refactor

- *(remote)* Read the local runner id once per machine list ([#4342](https://github.com/intent-hq/intentd/pull/4342))


## [0.11.419] - 2026-12-11

### 🚀 Features

- *(remote)* Mark the local runner's machine row ([#4334](https://github.com/intent-hq/intentd/pull/4334))

### 🐛 Bug Fixes

- *(orchestrator)* Guest connection caps follow the tenant's sharing settings ([#4329](https://github.com/intent-hq/intentd/pull/4329))

### 📚 Documentation

- *(guide)* Say the agent setup bar shows above the panel header ([#4332](https://github.com/intent-hq/intentd/pull/4332))


## [0.11.418] - 2026-12-11

### 📚 Documentation

- *(guide)* Describe the Questions category of the watch tray ([#4331](https://github.com/intent-hq/intentd/pull/4331))


## [0.11.417] - 2026-12-11

### 🚀 Features

- *(voice)* Log voice.transcribe steps with a client request ID ([#4323](https://github.com/intent-hq/intentd/pull/4323))


## [0.11.416] - 2026-12-11

### 🚀 Features

- *(remote)* Keep the local runner out of the ordered machine list ([#4326](https://github.com/intent-hq/intentd/pull/4326))

### 🐛 Bug Fixes

- A parent on the same machine can merge its isolated child's head ([#4328](https://github.com/intent-hq/intentd/pull/4328))

### 📚 Documentation

- *(guide)* Describe the condensed conversation as the default ([#4327](https://github.com/intent-hq/intentd/pull/4327))


## [0.11.415] - 2026-12-10

### 🚀 Features

- *(assistant)* Add diff previews and guide support for editing global instructions ([#4208](https://github.com/intent-hq/intentd/pull/4208))


## [0.11.414] - 2026-12-10

### 🚀 Features

- *(tunnel)* Let workspace guests forward service ports ([#4321](https://github.com/intent-hq/intentd/pull/4321))


## [0.11.413] - 2026-12-10

### 📚 Documentation

- *(guide)* Describe hover-to-open for the condensed watch tray ([#4320](https://github.com/intent-hq/intentd/pull/4320))


## [0.11.412] - 2026-12-10

### 🐛 Bug Fixes

- *(jobs)* Release a dropped run_job_now call's lease by its id ([#4315](https://github.com/intent-hq/intentd/pull/4315))
- *(agents)* Resend a remote steer whose answer a link drop lost (nodeProtocol 28) ([#4281](https://github.com/intent-hq/intentd/pull/4281))

### 🧪 Testing

- *(remote)* Wait for relaunch and ack in either order ([#4317](https://github.com/intent-hq/intentd/pull/4317))
- Prove the two-daemon replica contract end to end ([#4312](https://github.com/intent-hq/intentd/pull/4312))


## [0.11.411] - 2026-12-10

### 🐛 Bug Fixes

- Reap the local runner as soon as it exits ([#4308](https://github.com/intent-hq/intentd/pull/4308))


## [0.11.410] - 2026-12-10

### 🧪 Testing

- Take a lost lease in one step so a retrying standby cannot win it ([#4310](https://github.com/intent-hq/intentd/pull/4310))


## [0.11.409] - 2026-12-10

### 🐛 Bug Fixes

- *(jobs)* Release a job lease a stopped take committed ([#4309](https://github.com/intent-hq/intentd/pull/4309))


## [0.11.408] - 2026-12-10

### 🚀 Features

- *(executor)* Automatically purge idle remote runner workspaces ([#4301](https://github.com/intent-hq/intentd/pull/4301))

### 🐛 Bug Fixes

- *(orchestrator)* Count guest connections in the store across processes ([#4304](https://github.com/intent-hq/intentd/pull/4304))
- Record a hook run's outcome in one transaction ([#4306](https://github.com/intent-hq/intentd/pull/4306))


## [0.11.407] - 2026-12-10

### 📚 Documentation

- *(assistant)* Document Cmd+W closing workspace tab on last panel ([#4302](https://github.com/intent-hq/intentd/pull/4302))


## [0.11.406] - 2026-12-10

### 🐛 Bug Fixes

- *(agents)* Agent help names a cloud sandbox, not an E2B sandbox ([#4297](https://github.com/intent-hq/intentd/pull/4297))


## [0.11.405] - 2026-12-10

### 📚 Documentation

- Drop the removed Wait action from the home-unavailable guide ([#4289](https://github.com/intent-hq/intentd/pull/4289))


## [0.11.404] - 2026-12-10

### 🐛 Bug Fixes

- Bound a replica's legacy token cache to 2 s ([#4293](https://github.com/intent-hq/intentd/pull/4293))


## [0.11.403] - 2026-12-10

### 🐛 Bug Fixes

- Re-read guest event visibility per event on a replica ([#4292](https://github.com/intent-hq/intentd/pull/4292))
- *(agents)* The runner start refusal quotes its cause without the internal-error prefix ([#4291](https://github.com/intent-hq/intentd/pull/4291))

### 🧪 Testing

- *(jobs)* Add JobTestClock, due-order helpers, due_at lint, and e2e map ([#4290](https://github.com/intent-hq/intentd/pull/4290))


## [0.11.402] - 2026-12-10

### 🐛 Bug Fixes

- *(antigravity)* Serve compact workspace_api description and mark workspace-mcp eager ([#4278](https://github.com/intent-hq/intentd/pull/4278))


## [0.11.401] - 2026-12-10

### 📚 Documentation

- Explain video preview recovery and saved-media links ([#2524](https://github.com/intent-hq/intentd/pull/2524))


## [0.11.400] - 2026-12-09

### 🚀 Features

- *(push)* Mark relay rows while someone is at a computer ([#4253](https://github.com/intent-hq/intentd/pull/4253))
- *(skills)* Add read-only skill.read for listed skills ([#4286](https://github.com/intent-hq/intentd/pull/4286))


## [0.11.399] - 2026-12-09

### 🚀 Features

- *(jobs)* Move interrupted-agent startup resumes onto keyed RuntimeHost job ([#4283](https://github.com/intent-hq/intentd/pull/4283))

### 🧪 Testing

- *(store)* Make forge_budget refill-rate test deterministic ([#4284](https://github.com/intent-hq/intentd/pull/4284))


## [0.11.398] - 2026-12-09

### 🐛 Bug Fixes

- *(agents)* The cloud Default refusal names no single cloud provider ([#4279](https://github.com/intent-hq/intentd/pull/4279))


## [0.11.397] - 2026-12-09

### 🐛 Bug Fixes

- *(remote)* Clean refs on delete, reset state on revive, and overlay live runningAgents ([#4227](https://github.com/intent-hq/intentd/pull/4227))


## [0.11.396] - 2026-12-09

### 🚀 Features

- *(jobs)* Move auto-commit-on-idle onto keyed RuntimeHost job ([#4276](https://github.com/intent-hq/intentd/pull/4276))


## [0.11.395] - 2026-12-09

### 🚀 Features

- *(jobs)* Move idle PR refresh trigger and PR-monitor queued-wake record onto jobs ([#4274](https://github.com/intent-hq/intentd/pull/4274))


## [0.11.394] - 2026-12-09

### 🧪 Testing

- *(pr-monitor)* Wait for first GitHub job lease release in qualified_isolation ([#4272](https://github.com/intent-hq/intentd/pull/4272))


## [0.11.393] - 2026-12-09

### 🐛 Bug Fixes

- *(remote)* Coalesce concurrent DaemonReport refreshes ([#4265](https://github.com/intent-hq/intentd/pull/4265))


## [0.11.392] - 2026-12-09

### 🚀 Features

- *(jobs)* Move completion delivery and startup recovery onto jobs ([#4261](https://github.com/intent-hq/intentd/pull/4261))


## [0.11.391] - 2026-12-09

### 🚀 Features

- *(events)* Add event subscription delivered_seq and startup catch-up job ([#4263](https://github.com/intent-hq/intentd/pull/4263))


## [0.11.390] - 2026-12-09

### 🐛 Bug Fixes

- *(agents)* Parallelize runner capability probes and stabilize startup report e2e ([#4264](https://github.com/intent-hq/intentd/pull/4264))


## [0.11.389] - 2026-12-09

### 🚀 Features

- *(jobs)* Run tracked-changes sweep as a RuntimeHost periodic job ([#4260](https://github.com/intent-hq/intentd/pull/4260))


## [0.11.388] - 2026-12-09

### 🚀 Features

- *(push)* Guard push publisher with per-tenant lease and add takeover tests ([#4262](https://github.com/intent-hq/intentd/pull/4262))


## [0.11.387] - 2026-12-09

### 🚀 Features

- *(jobs)* Add placement guard, Agent class, retry_base, keyed payload helpers, and seed_startup_jobs ([#4257](https://github.com/intent-hq/intentd/pull/4257))

### 📚 Documentation

- *(guide)* Update chat selection quote guide for show-on-select ([#4256](https://github.com/intent-hq/intentd/pull/4256))


## [0.11.386] - 2026-12-09

### 🐛 Bug Fixes

- *(agents)* A stuck local runner's refusal no longer quotes its old log ([#4254](https://github.com/intent-hq/intentd/pull/4254))


## [0.11.385] - 2026-12-09

### 🚀 Features

- *(lint)* Disallow raw canonicalize via Clippy and route through dunce helper ([#4236](https://github.com/intent-hq/intentd/pull/4236))

### 🔧 Refactor

- *(agents)* Unify turn-end transcript finalization and stream:end builder ([#4239](https://github.com/intent-hq/intentd/pull/4239))


## [0.11.384] - 2026-12-08

### 🚀 Features

- Run PR monitor flush under job lease and delete cadence planner ([#4251](https://github.com/intent-hq/intentd/pull/4251))


## [0.11.383] - 2026-12-08

### 🚀 Features

- Run PR monitors as keyed jobs ([#4247](https://github.com/intent-hq/intentd/pull/4247))

### 🐛 Bug Fixes

- *(agents)* Stamp steer submission correlation and emit queue:processing before agent:message ([#4249](https://github.com/intent-hq/intentd/pull/4249))


## [0.11.382] - 2026-12-08

### 📚 Documentation

- *(guide)* Region screenshots on Windows and Linux ([#4246](https://github.com/intent-hq/intentd/pull/4246))


## [0.11.381] - 2026-12-08

### 🚀 Features

- *(transport)* Advertise chiefAttachments in hello ([#4244](https://github.com/intent-hq/intentd/pull/4244))


## [0.11.380] - 2026-12-08

### 🐛 Bug Fixes

- *(shutdown)* Make task drain, listeners stop, and replica shutdown cancel-safe with per-step budgets ([#4240](https://github.com/intent-hq/intentd/pull/4240))
- *(remote)* Reconcile plain-stop exit push with stop-ack wait and distinguish stop-ack timeout ([#4225](https://github.com/intent-hq/intentd/pull/4225))


## [0.11.379] - 2026-12-08

### 🚀 Features

- *(jobs)* Run the background PR refresh as keyed pr.refresh jobs ([#4219](https://github.com/intent-hq/intentd/pull/4219))
- *(agents)* Steer agents on remote machines over the machine link ([#4232](https://github.com/intent-hq/intentd/pull/4232))


## [0.11.378] - 2026-12-08

### 🐛 Bug Fixes

- *(agents)* A batch delegate started row carries its agent's start notice ([#4238](https://github.com/intent-hq/intentd/pull/4238))
- *(store,services)* Serialize cross-process note writes in NoteWriteTx ([#4229](https://github.com/intent-hq/intentd/pull/4229))
- *(agents)* Isolated sub-agents place on a fresh runner and copy cloud work at create ([#4231](https://github.com/intent-hq/intentd/pull/4231))

### 🔧 Refactor

- *(remote)* Make recorded session reload explicit on LaunchCommand ([#4235](https://github.com/intent-hq/intentd/pull/4235))

### 📚 Documentation

- *(guide)* Document chat selection quote-by-typing ([#4237](https://github.com/intent-hq/intentd/pull/4237))


## [0.11.377] - 2026-12-08

### 🐛 Bug Fixes

- Drain turn-end attachments on harness-wake turns ([#4230](https://github.com/intent-hq/intentd/pull/4230))


## [0.11.376] - 2026-12-08

### 🐛 Bug Fixes

- *(services)* Flush debouncers on shutdown instead of sleeping out windows ([#4223](https://github.com/intent-hq/intentd/pull/4223))


## [0.11.375] - 2026-12-08

### 🐛 Bug Fixes

- *(events)* Replay missed idle events on lagged bus for auto-commit and PR refresh ([#4224](https://github.com/intent-hq/intentd/pull/4224))


## [0.11.374] - 2026-12-08

### 🚀 Features

- *(settings)* Default agents.resumePromptEnabled to false ([#4218](https://github.com/intent-hq/intentd/pull/4218))

### 🐛 Bug Fixes

- *(remote)* Defer self-archive HomeStop and restore home on unarchive ([#4220](https://github.com/intent-hq/intentd/pull/4220))

### 📚 Documentation

- *(guide)* Document blank Cmd+Enter queued message send ([#4214](https://github.com/intent-hq/intentd/pull/4214))


## [0.11.373] - 2026-12-08

### 🚀 Features

- *(store)* Forge budget holds small takes while a list waits ([#4206](https://github.com/intent-hq/intentd/pull/4206))
- *(specialists)* PR Reviewer submits a GitHub review verdict (harness 3.23) ([#4216](https://github.com/intent-hq/intentd/pull/4216))
- *(services)* Run git-root maintenance as a periodic job ([#4205](https://github.com/intent-hq/intentd/pull/4205))
- *(machines)* Add copy-only machine transfer RPCs, nodeProtocol 25, and CLI ([#4172](https://github.com/intent-hq/intentd/pull/4172))

### 🐛 Bug Fixes

- *(node-link)* Enforce exhaustive LinkFrame test coverage and sync EXECUTOR_LINK_REQUESTS ([#4212](https://github.com/intent-hq/intentd/pull/4212))
- Cover remote scripts and background workers in idle detection and restart recovery ([#4198](https://github.com/intent-hq/intentd/pull/4198))
- *(agents)* Isolated sub-agents wait for a starting local runner and get the right notice ([#4192](https://github.com/intent-hq/intentd/pull/4192))
- Make the intentd test suite pass on macOS ([#4199](https://github.com/intent-hq/intentd/pull/4199))
- *(remote)* Resume remote agents after a node intentd restart ([#4197](https://github.com/intent-hq/intentd/pull/4197))
- *(tests)* Strip Windows verbatim prefix from canonical test temp dirs ([#4221](https://github.com/intent-hq/intentd/pull/4221))

### 🔧 Refactor

- *(executor)* Centralize replaced-link admission gate in serve_link ([#4213](https://github.com/intent-hq/intentd/pull/4213))

### 📚 Documentation

- *(guide)* Note queued-message controls in Notch conversations ([#4203](https://github.com/intent-hq/intentd/pull/4203))
- *(guide)* Describe the composer's Browser screenshot option ([#4169](https://github.com/intent-hq/intentd/pull/4169))
- *(guide)* Document condensed conversation view and watch tray ([#4200](https://github.com/intent-hq/intentd/pull/4200))
- *(guide)* Note that Lineage view shows descendants as context ([#4209](https://github.com/intent-hq/intentd/pull/4209))

### 🧪 Testing

- Fire a job lease fence on demand; cover git-root maintenance lease loss ([#4215](https://github.com/intent-hq/intentd/pull/4215))

### ⚙️ Miscellaneous Tasks

- Parallelize check, store-postgres, coverage-all, Windows post-merge, and skip release-plz verify compiles ([#4217](https://github.com/intent-hq/intentd/pull/4217))


## [0.11.372] - 2026-12-07

### 🚀 Features

- *(services)* Background sweeps draw from the shared forge budget ([#4201](https://github.com/intent-hq/intentd/pull/4201))


## [0.11.371] - 2026-12-07

### 🚀 Features

- *(store)* Shared forge-call budget in the store ([#4189](https://github.com/intent-hq/intentd/pull/4189))
- *(remote)* Add ws.file.publish, general assets, and automatic remote artifact transfer ([#4185](https://github.com/intent-hq/intentd/pull/4185))
- *(hooks)* Run background hooks as keyed jobs ([#4194](https://github.com/intent-hq/intentd/pull/4194))

### 🐛 Bug Fixes

- *(store)* Open SQLite on a plain path on Windows ([#4190](https://github.com/intent-hq/intentd/pull/4190))
- *(pr-monitor)* Clean up finished PR monitor rows on retire and retention sweep ([#4195](https://github.com/intent-hq/intentd/pull/4195))
- *(providers)* Omit prompt cache expiry when exact provider TTL is unknown ([#4191](https://github.com/intent-hq/intentd/pull/4191))
- *(services)* Replay completions a lagged event bus dropped ([#4196](https://github.com/intent-hq/intentd/pull/4196))

### 📚 Documentation

- *(guide)* Describe archived and purged card footers on board and lineage ([#4187](https://github.com/intent-hq/intentd/pull/4187))


## [0.11.370] - 2026-12-07

### 🚀 Features

- *(jobs)* Keyed jobs, job classes and wakes in the runner and store ([#4181](https://github.com/intent-hq/intentd/pull/4181))
- *(apps)* Implement M2 workspaceRead capability ([#4184](https://github.com/intent-hq/intentd/pull/4184))
- *(executor)* Add remoteAgents.workDir config setting and workspace home pointers ([#4178](https://github.com/intent-hq/intentd/pull/4178))


## [0.11.369] - 2026-12-07

### 🚀 Features

- *(unsloth)* Show live model download progress ([#4175](https://github.com/intent-hq/intentd/pull/4175))
- *(agents)* Isolated sub-agents with their own checkout, including on this computer ([#4165](https://github.com/intent-hq/intentd/pull/4165))
- *(status)* Report host load averages in system.status ([#4179](https://github.com/intent-hq/intentd/pull/4179))
- *(storage)* Include workspace title and targeted git repository on cleanup items ([#4168](https://github.com/intent-hq/intentd/pull/4168))
- *(jobs)* Run the startup identity refresh as a one-shot job ([#4171](https://github.com/intent-hq/intentd/pull/4171))

### 🐛 Bug Fixes

- *(remote)* Clear prior placement_error when retrying a peer-machine launch ([#4176](https://github.com/intent-hq/intentd/pull/4176))
- *(store)* Report every intentd SQLite connection when the WAL stays pinned outside the read pool ([#4167](https://github.com/intent-hq/intentd/pull/4167))
- *(jobs)* Wake the runner when a held job lease expires ([#4156](https://github.com/intent-hq/intentd/pull/4156))
- *(unsloth)* Extract llama_model_load errors and suggest updating Unsloth ([#4173](https://github.com/intent-hq/intentd/pull/4173))

### 🔧 Refactor

- *(app)* Derive tenant background loop counts from loop list ([#4177](https://github.com/intent-hq/intentd/pull/4177))

### 📚 Documentation

- Clarify Home workspace click shortcuts ([#4127](https://github.com/intent-hq/intentd/pull/4127))
- *(guide)* Document Remove from iCloud Keychain under Mobile Advanced ([#4170](https://github.com/intent-hq/intentd/pull/4170))
- *(guide)* Describe the agent status bar at the top of the chat ([#4180](https://github.com/intent-hq/intentd/pull/4180))
- Document downloading specs and notes as Markdown in assistant app guide ([#4182](https://github.com/intent-hq/intentd/pull/4182))
- *(guide)* Describe composer context usage ring and popover ([#4183](https://github.com/intent-hq/intentd/pull/4183))


## [0.11.368] - 2026-12-07

### 🚀 Features

- Run the automatic purge as an hourly job ([#4163](https://github.com/intent-hq/intentd/pull/4163))

### 🐛 Bug Fixes

- *(agents)* Tell remote agents their files do not reach the app ([#4160](https://github.com/intent-hq/intentd/pull/4160))
- *(agent)* Take the steer hold baseline before sending the steer ([#4162](https://github.com/intent-hq/intentd/pull/4162))


## [0.11.367] - 2026-12-07

### 🚀 Features

- *(agents)* Show resume cost and add compaction and hand-off for large idle agents ([#4151](https://github.com/intent-hq/intentd/pull/4151))


## [0.11.366] - 2026-12-07

### 🚀 Features

- Run the auto-archive sweep as an hourly job ([#4159](https://github.com/intent-hq/intentd/pull/4159))

### 📚 Documentation

- *(app-guide)* Document inline-code file paths and loading indicator for file links ([#4150](https://github.com/intent-hq/intentd/pull/4150))

### 🧪 Testing

- *(intent-services)* Eliminate load and stall flakes in npx launch-dir lifetime tests ([#4149](https://github.com/intent-hq/intentd/pull/4149))
- Isolate host git config in hermetic runs and seed submodule identity ([#4148](https://github.com/intent-hq/intentd/pull/4148))


## [0.11.365] - 2026-12-06

### 🚀 Features

- Run the attachment idempotency sweep as a daily job ([#4157](https://github.com/intent-hq/intentd/pull/4157))


## [0.11.364] - 2026-12-06

### 🚀 Features

- *(remote)* Rename RemoteMachineState::Disconnected to Standby ([#4144](https://github.com/intent-hq/intentd/pull/4144))
- *(providers)* Add daemon-owned guided Claude auth flow (providers.authFlow.*) ([#4138](https://github.com/intent-hq/intentd/pull/4138))
- *(providers)* Add Gemini API key profile support for Antigravity ([#4135](https://github.com/intent-hq/intentd/pull/4135))
- Run the token-usage scan as a job on both daemons ([#4141](https://github.com/intent-hq/intentd/pull/4141))

### 🐛 Bug Fixes

- *(spawn)* Strip launchd-inherited XPC_FLAGS from child processes ([#4140](https://github.com/intent-hq/intentd/pull/4140))

### 📚 Documentation

- *(app-guide)* Describe the terminal link default action setting ([#4154](https://github.com/intent-hq/intentd/pull/4154))

### 🧪 Testing

- Take the explicit Check/Flush time from the provider clock ([#4146](https://github.com/intent-hq/intentd/pull/4146))
- *(guidance)* Share live fixture across harness versions in continuation test ([#4143](https://github.com/intent-hq/intentd/pull/4143))


## [0.11.363] - 2026-12-06

### 🐛 Bug Fixes

- *(store)* Log the statements that opened a stale read connection's transaction ([#4134](https://github.com/intent-hq/intentd/pull/4134))
- *(models)* Pin Unix ConfigLock folder identity instead of relying on mtime ([#4142](https://github.com/intent-hq/intentd/pull/4142))
- *(acp)* Map Antigravity Run mcp_ tool call titles ([#4139](https://github.com/intent-hq/intentd/pull/4139))
- Resolve workspace IDs, git rebase/commit, repo config, rules, scripts, PRs, and push relay bugs ([#4115](https://github.com/intent-hq/intentd/pull/4115))

### 🧪 Testing

- Give the stalled config lock its old stamp ([#4147](https://github.com/intent-hq/intentd/pull/4147))

### ⚙️ Miscellaneous Tasks

- Update Cargo.toml dependencies


## [0.11.362] - 2026-12-06

### 🐛 Bug Fixes

- Resolve agent replay, ACP read/terminals, skills env, seen CAS, and usage stats bugs ([#4114](https://github.com/intent-hq/intentd/pull/4114))

### 🧪 Testing

- Judge every GitLab quota deadline on the injected clock ([#4137](https://github.com/intent-hq/intentd/pull/4137))


## [0.11.361] - 2026-12-06

### 🚀 Features

- *(sitter)* Update the sitter binary itself when a new sitter release ships ([#4132](https://github.com/intent-hq/intentd/pull/4132))
- *(models)* Warn and reset stale Claude account models ([#4128](https://github.com/intent-hq/intentd/pull/4128))
- *(surface)* Codify help-text policy and support one-step surface refresh ([#4133](https://github.com/intent-hq/intentd/pull/4133))

### 🐛 Bug Fixes

- *(autocomplete)* Strip replies that repeat the last words of the draft ([#4129](https://github.com/intent-hq/intentd/pull/4129))
- *(node)* Log remote start timings and use NPX_INITIALIZE_TIMEOUT for warm npx starts ([#4130](https://github.com/intent-hq/intentd/pull/4130))

### 📚 Documentation

- *(assistant)* Document terminal web link menu and tab-window fallback ([#4131](https://github.com/intent-hq/intentd/pull/4131))


## [0.11.360] - 2026-12-06

### 🚀 Features

- *(settings)* Add the setupScriptBanner.state setting ([#4120](https://github.com/intent-hq/intentd/pull/4120))
- *(assistant)* Return whole sections from the guide search ([#4122](https://github.com/intent-hq/intentd/pull/4122))

### 🐛 Bug Fixes

- *(store)* Close idle read connections that still hold a read transaction ([#4118](https://github.com/intent-hq/intentd/pull/4118))
- Refuse git root and submodule paths in git.agentCommit explicit files ([#4125](https://github.com/intent-hq/intentd/pull/4125))

### 🔧 Refactor

- *(node)* Box the launch frame once instead of its members ([#4121](https://github.com/intent-hq/intentd/pull/4121))

### 📚 Documentation

- *(assistant)* Document terminal and script link handling ([#4123](https://github.com/intent-hq/intentd/pull/4123))
- *(app-guide)* Document diff routing for changed file links ([#4126](https://github.com/intent-hq/intentd/pull/4126))

### 🧪 Testing

- Share one clock between the polling scheduler and GitLab client ([#4110](https://github.com/intent-hq/intentd/pull/4110))


## [0.11.359] - 2026-12-06

### 🚀 Features

- *(assistant)* Serve the app guide on demand through ws.help ([#4095](https://github.com/intent-hq/intentd/pull/4095))


## [0.11.358] - 2026-12-05

### 🐛 Bug Fixes

- Harden attachment cleanup, repo init, Linux CoW modes, and log scan ([#4112](https://github.com/intent-hq/intentd/pull/4112))
- *(security)* Harden asset paths, comment scope, git discard, ACP fs, Sentry URLs, and relay URL ([#4111](https://github.com/intent-hq/intentd/pull/4111))
- Resolve note, task, comment, timestamp, and event bus bugs ([#4113](https://github.com/intent-hq/intentd/pull/4113))


## [0.11.357] - 2026-12-05

### 🚀 Features

- *(orchestrator)* Hand the tenant off to a replica on a graceful stop ([#4100](https://github.com/intent-hq/intentd/pull/4100))
- Let agents list and dismiss their own structured questions ([#4106](https://github.com/intent-hq/intentd/pull/4106))


## [0.11.356] - 2026-12-05

### 🚀 Features

- *(voice)* Build local Whisper into the Windows MSVC daemon ([#4105](https://github.com/intent-hq/intentd/pull/4105))

### 🐛 Bug Fixes

- *(store)* Drain the read pool when a forced WAL checkpoint stays busy ([#4104](https://github.com/intent-hq/intentd/pull/4104))
- *(guidance)* Send repository guidance once per live session ([#4103](https://github.com/intent-hq/intentd/pull/4103))

### 📚 Documentation

- *(guide)* Describe remote agents and cloud machines as standard ([#3991](https://github.com/intent-hq/intentd/pull/3991))

### 🧪 Testing

- *(orchestrator)* Two-process job tests with a test-only job kind ([#4101](https://github.com/intent-hq/intentd/pull/4101))


## [0.11.355] - 2026-12-05

### 🚀 Features

- *(orchestrator)* Run tenant retention and idempotency reap as jobs ([#4089](https://github.com/intent-hq/intentd/pull/4089))
- *(node)* Give remote machines the backend's GitLab token ([#4087](https://github.com/intent-hq/intentd/pull/4087))

### 🐛 Bug Fixes

- *(steer)* Keep finished blocks above the steered row ([#4086](https://github.com/intent-hq/intentd/pull/4086))


## [0.11.354] - 2026-12-05

### 🚀 Features

- *(storage)* Add disk space monitor and prioritized cleanup ([#4068](https://github.com/intent-hq/intentd/pull/4068))

### 📚 Documentation

- Explain the runner order switch ([#4069](https://github.com/intent-hq/intentd/pull/4069))


## [0.11.353] - 2026-12-04

### 🚀 Features

- *(services)* Job runner for the job table ([#4084](https://github.com/intent-hq/intentd/pull/4084))
- *(node)* Start new remote checkouts with warm build output ([#4083](https://github.com/intent-hq/intentd/pull/4083))

### 🧪 Testing

- *(node)* Cover GitHub seeding of a submodule cache ([#4081](https://github.com/intent-hq/intentd/pull/4081))


## [0.11.352] - 2026-12-04

### 🚀 Features

- *(store)* Job table and job store API ([#4078](https://github.com/intent-hq/intentd/pull/4078))
- *(notes)* Allow renaming the spec title ([#4074](https://github.com/intent-hq/intentd/pull/4074))
- *(voice)* Local Whisper transcription with in-process whisper.cpp ([#4046](https://github.com/intent-hq/intentd/pull/4046))
- *(node)* Seed a new remote checkout's caches from GitHub ([#4079](https://github.com/intent-hq/intentd/pull/4079))

### 🔧 Refactor

- *(agents)* Build every agent:idle payload from one helper ([#4080](https://github.com/intent-hq/intentd/pull/4080))

### 📚 Documentation

- *(guide)* Describe workspace tab close actions and Close all archived ([#4076](https://github.com/intent-hq/intentd/pull/4076))


## [0.11.351] - 2026-12-04

### 🚀 Features

- Support fal.ai dictation ([#4065](https://github.com/intent-hq/intentd/pull/4065))
- *(startup)* Name the slow preparing steps in startup status ([#4075](https://github.com/intent-hq/intentd/pull/4075))

### 🐛 Bug Fixes

- *(skills)* List global skills in the Assistant's prompt ([#4067](https://github.com/intent-hq/intentd/pull/4067))
- *(sitter)* Respawn intentd after any exit the sitter did not request ([#4072](https://github.com/intent-hq/intentd/pull/4072))


## [0.11.350] - 2026-12-04

### 🚀 Features

- *(agents)* Remind delegated agents that end a turn with unwatched background jobs ([#4070](https://github.com/intent-hq/intentd/pull/4070))

### 🔧 Refactor

- Keep daemon-only message metadata fields in one list ([#4071](https://github.com/intent-hq/intentd/pull/4071))


## [0.11.349] - 2026-12-03

### 🚀 Features

- *(orchestrator)* A replica claims a freed lease on an open tenant ([#4061](https://github.com/intent-hq/intentd/pull/4061))
- *(transport)* Route methods on an orchestrator replica ([#4060](https://github.com/intent-hq/intentd/pull/4060))

### 🐛 Bug Fixes

- Retry unversioned restoreVersion and note.update text writes, bump rev on stray spec adoption ([#4056](https://github.com/intent-hq/intentd/pull/4056))


## [0.11.348] - 2026-12-03

### 🚀 Features

- *(services)* Request-safe replies on a replica read no owner memory ([#4051](https://github.com/intent-hq/intentd/pull/4051))

### 🐛 Bug Fixes

- *(store)* Key message search on an explicit search id ([#4052](https://github.com/intent-hq/intentd/pull/4052))


## [0.11.347] - 2026-12-03

### 🚀 Features

- *(pr-monitor)* Report open PRs that edit the same files as a watched PR ([#4045](https://github.com/intent-hq/intentd/pull/4045))
- *(orchestrator)* Serve a held tenant as a replica behind a switch ([#4053](https://github.com/intent-hq/intentd/pull/4053))

### 🐛 Bug Fixes

- Retry unversioned note metadata writes after another process's write ([#4050](https://github.com/intent-hq/intentd/pull/4050))
- *(lineage)* Mark composed lineage messages with senderVerified ([#4047](https://github.com/intent-hq/intentd/pull/4047))

### 📚 Documentation

- *(guide)* Related lists the parent's children oldest first ([#4049](https://github.com/intent-hq/intentd/pull/4049))
- *(guide)* Describe the sender line on messages from another workspace ([#4030](https://github.com/intent-hq/intentd/pull/4030))


## [0.11.346] - 2026-12-03

### 🐛 Bug Fixes

- *(store)* Force a TRUNCATE WAL checkpoint when overlapping readers starve PASSIVE ([#4029](https://github.com/intent-hq/intentd/pull/4029))
- *(store)* Checkpoint a leftover WAL before opening the pools ([#4039](https://github.com/intent-hq/intentd/pull/4039))
- *(lineage)* Only daemon-composed sends may claim another workspace ([#4037](https://github.com/intent-hq/intentd/pull/4037))
- *(git)* Count commits a remote advertises as pushed in the standalone purge check ([#4035](https://github.com/intent-hq/intentd/pull/4035))
- Purge stops a standalone workspace's remote agents first ([#4042](https://github.com/intent-hq/intentd/pull/4042))
- *(acp)* Strip leading Codex ::browser-complete directive from assistant text ([#4033](https://github.com/intent-hq/intentd/pull/4033))
- *(store)* Detect renumbered message search rows in doctor and repair-indexes ([#4041](https://github.com/intent-hq/intentd/pull/4041))

### 📚 Documentation

- Describe Replace Agent's model list for remote agents ([#4032](https://github.com/intent-hq/intentd/pull/4032))

### 🧪 Testing

- Cap test_timeout below the nextest kill everywhere ([#4036](https://github.com/intent-hq/intentd/pull/4036))

### ⚙️ Miscellaneous Tasks

- Declare rust-version 1.96 to match the pinned toolchain ([#4040](https://github.com/intent-hq/intentd/pull/4040))


## [0.11.345] - 2026-12-03

### 📚 Documentation

- *(guide)* Related rows also open Related in the target sidebar ([#4026](https://github.com/intent-hq/intentd/pull/4026))

### ⚙️ Miscellaneous Tasks

- Update Cargo.toml dependencies


## [0.11.344] - 2026-12-03

### 🚀 Features

- Add canonical MCP agent/message/note links and harness v3.20 guidance ([#4019](https://github.com/intent-hq/intentd/pull/4019))
- Warm and evict repo cache slots with cacheWarmScript ([#4024](https://github.com/intent-hq/intentd/pull/4024))

### 🐛 Bug Fixes

- Fence guest agent.appendMessage against member removal ([#4027](https://github.com/intent-hq/intentd/pull/4027))

### 📚 Documentation

- Describe the tidy-up and Replace Agent dialogs in the app guide ([#4023](https://github.com/intent-hq/intentd/pull/4023))

### 🧪 Testing

- *(e2e)* Cap shared daemon waits below nextest's kill ([#4018](https://github.com/intent-hq/intentd/pull/4018))


## [0.11.343] - 2026-12-03

### 🚀 Features

- *(request-scope)* Check every ReadOnly method and run the switch on in orchestrator CI ([#4016](https://github.com/intent-hq/intentd/pull/4016))
- Allow follow-up workspace proposals in other repositories ([#4014](https://github.com/intent-hq/intentd/pull/4014))

### 🐛 Bug Fixes

- *(hooks)* Fit a hook's first run inside the scheduling call's budget ([#4021](https://github.com/intent-hq/intentd/pull/4021))

### 📚 Documentation

- Describe content-gated Browsers and Shells sidebar tabs in the app guide ([#4007](https://github.com/intent-hq/intentd/pull/4007))
- *(guide)* List sibling workspaces in the Related tree ([#4017](https://github.com/intent-hq/intentd/pull/4017))

### 🧪 Testing

- *(fixtures)* Give every test daemon a clean git environment ([#4020](https://github.com/intent-hq/intentd/pull/4020))


## [0.11.342] - 2026-12-02

### 🚀 Features

- *(request-scope)* Request-safe host invite revoke, agent markSeen and app storage writes ([#4013](https://github.com/intent-hq/intentd/pull/4013))

### 🐛 Bug Fixes

- *(agent)* Keep a steered message where it was sent ([#4012](https://github.com/intent-hq/intentd/pull/4012))


## [0.11.341] - 2026-12-02

### 🚀 Features

- *(agents)* Tell a child workspace's agent about its parent on the first turn ([#4004](https://github.com/intent-hq/intentd/pull/4004))
- *(request-scope)* Request-safe discussion rename, react and delete ([#4009](https://github.com/intent-hq/intentd/pull/4009))
- *(lineage)* Let agents read lineage siblings ([#4010](https://github.com/intent-hq/intentd/pull/4010))

### 🐛 Bug Fixes

- Fence workspace member removal against in-flight instructions ([#4008](https://github.com/intent-hq/intentd/pull/4008))


## [0.11.340] - 2026-12-02

### 🐛 Bug Fixes

- *(hooks)* Keep a hook scheduled when its run hits daemon shutdown ([#4000](https://github.com/intent-hq/intentd/pull/4000))

### 🧪 Testing

- *(transport)* Derive method lists from the catalog ([#4003](https://github.com/intent-hq/intentd/pull/4003))
- *(e2e)* Start remote test machines with a clean git environment ([#4001](https://github.com/intent-hq/intentd/pull/4001))
- *(remote-launch)* Cap every step wait below nextest's kill ([#4002](https://github.com/intent-hq/intentd/pull/4002))

### ⚙️ Miscellaneous Tasks

- *(scripts)* Run the frozen help-text goldens first when tools.rs changes ([#4006](https://github.com/intent-hq/intentd/pull/4006))


## [0.11.339] - 2026-12-02

### 🚀 Features

- *(request-scope)* Request-safe workspace context, member and invite writes ([#3996](https://github.com/intent-hq/intentd/pull/3996))
- *(remote)* Let top-level agents in a workspace home push to GitHub ([#3992](https://github.com/intent-hq/intentd/pull/3992))
- *(agent)* Steer a running turn ([#3985](https://github.com/intent-hq/intentd/pull/3985))
- *(snapshot)* Name PR block reasons and flag unpushed local commits ([#3997](https://github.com/intent-hq/intentd/pull/3997))

### 📚 Documentation

- *(guide)* Closing a tab from another computer closes it there ([#3993](https://github.com/intent-hq/intentd/pull/3993))
- Describe the notes tidy-up agent in the app guide ([#3995](https://github.com/intent-hq/intentd/pull/3995))
- *(guide)* Describe the Home lineage view ([#3998](https://github.com/intent-hq/intentd/pull/3998))


## [0.11.338] - 2026-12-02

### 🚀 Features

- *(remote)* Pick the least busy runner for unplaced agents ([#3972](https://github.com/intent-hq/intentd/pull/3972))
- *(request-scope)* Request-safe note, task, comment and primitive writes ([#3944](https://github.com/intent-hq/intentd/pull/3944))
- Workspace lineage with parent links and parent/child agent access ([#3976](https://github.com/intent-hq/intentd/pull/3976))

### 🐛 Bug Fixes

- *(executor)* Keep an agent's script runs on a plain stop ([#3988](https://github.com/intent-hq/intentd/pull/3988))

### 📚 Documentation

- *(guide)* Describe the unified workspace menu order ([#3979](https://github.com/intent-hq/intentd/pull/3979))
- *(app-guide)* Describe Import a session as its own codebase picker step ([#3986](https://github.com/intent-hq/intentd/pull/3986))

### 🧪 Testing

- *(transport)* Let the hello capabilities fixture lead the daemon ([#3989](https://github.com/intent-hq/intentd/pull/3989))


## [0.11.337] - 2026-12-02

### 🔧 Refactor

- *(providers)* Give provider enablement one daemon-owned rule ([#3980](https://github.com/intent-hq/intentd/pull/3980))


## [0.11.336] - 2026-12-02

### 🚀 Features

- *(agent-session)* Stamp the turn window on assistant rows ([#3978](https://github.com/intent-hq/intentd/pull/3978))


## [0.11.335] - 2026-12-02

### 📚 Documentation

- *(guide)* Open daemon.localhost links in the workspace browser ([#3975](https://github.com/intent-hq/intentd/pull/3975))


## [0.11.334] - 2026-12-01

### 🚀 Features

- *(status)* Declared workDone flag and optional Developer tasks (harness 3.19) ([#3966](https://github.com/intent-hq/intentd/pull/3966))

### 🐛 Bug Fixes

- *(executor)* Report a timed-out model listing as not listed yet ([#3968](https://github.com/intent-hq/intentd/pull/3968))


## [0.11.333] - 2026-12-01

### 🐛 Bug Fixes

- *(providers)* Fall back to the catalog default for a foreign default model ([#3962](https://github.com/intent-hq/intentd/pull/3962))


## [0.11.332] - 2026-12-01

### 🚀 Features

- *(apps)* Enable M3 privileged capabilities on Windows ([#3909](https://github.com/intent-hq/intentd/pull/3909))
- *(browser)* List a host's tabs across workspaces with listTabs hosted ([#3961](https://github.com/intent-hq/intentd/pull/3961))
- *(antigravity)* Send instructions through agy's native system prompt ([#3963](https://github.com/intent-hq/intentd/pull/3963))

### 🔧 Refactor

- *(services)* One shared probe for whether an idle agent is still waiting ([#3960](https://github.com/intent-hq/intentd/pull/3960))


## [0.11.331] - 2026-12-01

### 🐛 Bug Fixes

- Accept Windows workspace roots with mixed path separators ([#3954](https://github.com/intent-hq/intentd/pull/3954))

### 📚 Documentation

- *(guide)* Describe image popup zoom ([#3956](https://github.com/intent-hq/intentd/pull/3956))


## [0.11.330] - 2026-12-01

### 🐛 Bug Fixes

- *(scripts)* Refuse a restart of a remote run removed during the link lookup ([#3947](https://github.com/intent-hq/intentd/pull/3947))


## [0.11.329] - 2026-11-30

### 🚀 Features

- *(apps)* Let app.complete use web search and web fetch ([#3952](https://github.com/intent-hq/intentd/pull/3952))
- *(acp)* Make Intent Apps discoverable through the workspace API ([#3949](https://github.com/intent-hq/intentd/pull/3949))
- Create GitHub/GitLab repositories and refuse local folders on orchestrators ([#3933](https://github.com/intent-hq/intentd/pull/3933))
- *(request-scope)* Tripwire every process-local Services field and detached spawn ([#3939](https://github.com/intent-hq/intentd/pull/3939))

### 🐛 Bug Fixes

- *(orchestrator)* Bind the tenant's local socket before announcing the listeners ([#3934](https://github.com/intent-hq/intentd/pull/3934))
- *(scripts)* Answer a removed remote run's output with an error, not null ([#3945](https://github.com/intent-hq/intentd/pull/3945))
- *(watch)* Stop a boot watch when a workspace opens homed on a machine ([#3941](https://github.com/intent-hq/intentd/pull/3941))
- *(scripts)* Let agents read a remote agent's script run ([#3938](https://github.com/intent-hq/intentd/pull/3938))
- *(providers)* Map DSH bare model names to the session's opaque value ([#3937](https://github.com/intent-hq/intentd/pull/3937))
- *(services)* Defer completion watches while the child holds event subscriptions ([#3942](https://github.com/intent-hq/intentd/pull/3942))

### 🔧 Refactor

- *(principal)* Route queued edits through one sender step ([#3943](https://github.com/intent-hq/intentd/pull/3943))

### 📚 Documentation

- *(guide)* Describe the PR status icon on Monitoring PR rows ([#3936](https://github.com/intent-hq/intentd/pull/3936))
- *(guide)* Describe remote agents' script runs and update waits ([#3940](https://github.com/intent-hq/intentd/pull/3940))
- *(guide)* Describe the queued PR hourglass as blue ([#3946](https://github.com/intent-hq/intentd/pull/3946))
- *(guide)* Full screen on Intent OS without main-process pages ([#3948](https://github.com/intent-hq/intentd/pull/3948))
- *(guide)* Describe the Intent Apps launcher ([#3951](https://github.com/intent-hq/intentd/pull/3951))


## [0.11.328] - 2026-11-30

### 🚀 Features

- *(services)* Advise again when a child adds a PR monitor ([#3927](https://github.com/intent-hq/intentd/pull/3927))

### 🐛 Bug Fixes

- *(remote)* Explain machine state in the machineModels help ([#3928](https://github.com/intent-hq/intentd/pull/3928))
- Make settings rollbacks guarded restores ([#3929](https://github.com/intent-hq/intentd/pull/3929))
- *(node)* Keep remote agents alive across idle updates and link drops ([#3932](https://github.com/intent-hq/intentd/pull/3932))

### 📚 Documentation

- *(guide)* Default profile row and provider menu in Settings → Providers ([#3931](https://github.com/intent-hq/intentd/pull/3931))


## [0.11.327] - 2026-11-30

### 🚀 Features

- Request-write scope for the first four RPCs (stage C slice 1) ([#3920](https://github.com/intent-hq/intentd/pull/3920))

### 🐛 Bug Fixes

- *(stats)* Count Code Written lines from agent edit-tool diffs ([#3924](https://github.com/intent-hq/intentd/pull/3924))


## [0.11.326] - 2026-11-30

### 🐛 Bug Fixes

- *(services)* Backfill a restarted tenant's repository in the same process ([#3914](https://github.com/intent-hq/intentd/pull/3914))
- Drop forged agent fields from unattributed agent messages ([#3922](https://github.com/intent-hq/intentd/pull/3922))
- *(transfer)* Give imported workspaces a home and their agents runners ([#3901](https://github.com/intent-hq/intentd/pull/3901))
- *(acp)* Keep npm's PATH additions out of agent shells ([#3915](https://github.com/intent-hq/intentd/pull/3915))
- *(providers)* Survive DSH's first-run download when listing models ([#3925](https://github.com/intent-hq/intentd/pull/3925))

### 🔧 Refactor

- *(test)* Bound the purge and export pauses and lint Notify pairs ([#3917](https://github.com/intent-hq/intentd/pull/3917))
- *(test)* Bound built-in test parks with PausePoint and lint production seams ([#3912](https://github.com/intent-hq/intentd/pull/3912))
- Attach every agent turn's sender in one step ([#3905](https://github.com/intent-hq/intentd/pull/3905))
- *(test)* Move the remaining Notify pairs onto PausePoint ([#3923](https://github.com/intent-hq/intentd/pull/3923))

### 📚 Documentation

- *(guide)* DeepSeek Harness Set API key, Add profile and Environment variables ([#3903](https://github.com/intent-hq/intentd/pull/3903))
- *(guide)* Set API key for Grok and Cursor ([#3916](https://github.com/intent-hq/intentd/pull/3916))

### 🧪 Testing

- *(store)* Check transfer column parity without Postgres ([#3911](https://github.com/intent-hq/intentd/pull/3911))


## [0.11.325] - 2026-11-30

### 🐛 Bug Fixes

- Explain agent startup failures in plain language ([#3910](https://github.com/intent-hq/intentd/pull/3910))


## [0.11.324] - 2026-11-29

### 🚀 Features

- *(apps)* Persist app secrets in the Linux Secret Service ([#3898](https://github.com/intent-hq/intentd/pull/3898))
- *(apps)* Intent apps M3 privileged capabilities ([#3896](https://github.com/intent-hq/intentd/pull/3896))

### 🐛 Bug Fixes

- *(store)* Share task projection baselines across processes ([#3906](https://github.com/intent-hq/intentd/pull/3906))
- *(services)* Send monitoring-idle advisories only for PR waits ([#3904](https://github.com/intent-hq/intentd/pull/3904))


## [0.11.323] - 2026-11-29

### 🐛 Bug Fixes

- Commit write-then-publish gate events with their rows ([#3897](https://github.com/intent-hq/intentd/pull/3897))

### 🧪 Testing

- *(svc-runtime)* Read unparenthesised single-test override filters ([#3900](https://github.com/intent-hq/intentd/pull/3900))


## [0.11.322] - 2026-11-29

### 🚀 Features

- *(store)* Claimed agent queue rows and claimed pops across processes ([#3880](https://github.com/intent-hq/intentd/pull/3880))
- *(store)* Append events in the writer transaction and hand them off after commit ([#3863](https://github.com/intent-hq/intentd/pull/3863))

### 🐛 Bug Fixes

- *(release)* Let release-plz package intent-services again ([#3884](https://github.com/intent-hq/intentd/pull/3884))
- *(scripts)* New-harness-version leaves no stale latest-version test ([#3894](https://github.com/intent-hq/intentd/pull/3894))
- Attribute initial and delegated first messages to their real sender ([#3890](https://github.com/intent-hq/intentd/pull/3890))
- *(acp)* Keep npx's npm settings out of agent shells ([#3877](https://github.com/intent-hq/intentd/pull/3877))
- *(test)* Clear clippy errors in repository fixture tests ([#3846](https://github.com/intent-hq/intentd/pull/3846))

### 🔧 Refactor

- *(pty)* Wait for exit and final output in one host method ([#3892](https://github.com/intent-hq/intentd/pull/3892))

### ⚡ Performance

- *(store)* Move agent system prompts out of the agent_session row ([#3889](https://github.com/intent-hq/intentd/pull/3889))

### 🧪 Testing

- *(intent-services)* Move hand-rolled test pause points to PausePoint ([#3855](https://github.com/intent-hq/intentd/pull/3855))
- Record test temp folders so make test-stress can report timeouts ([#3891](https://github.com/intent-hq/intentd/pull/3891))
- Lint hand-typed npx launch flags ([#3893](https://github.com/intent-hq/intentd/pull/3893))


## [0.11.321] - 2026-11-28

### 🐛 Bug Fixes

- *(store)* Check read-modify-write gates in the write's own transaction ([#3867](https://github.com/intent-hq/intentd/pull/3867))


## [0.11.320] - 2026-11-28

### 🚀 Features

- *(apps)* Install an app from an uploaded package ([#3868](https://github.com/intent-hq/intentd/pull/3868))

### 🧪 Testing

- *(intent-svc-runtime)* Move hand-rolled test pause points to PausePoint ([#3851](https://github.com/intent-hq/intentd/pull/3851))
- *(intent-store)* Move hand-rolled test pause points to PausePoint ([#3853](https://github.com/intent-hq/intentd/pull/3853))


## [0.11.319] - 2026-11-28

### 🐛 Bug Fixes

- *(store)* Rebuild intent-store when a migration is added or renamed ([#3876](https://github.com/intent-hq/intentd/pull/3876))
- *(services)* Restore stack headroom on the workspace.create path ([#3874](https://github.com/intent-hq/intentd/pull/3874))
- *(terminal)* Stream trailing output before terminal:exit ([#3856](https://github.com/intent-hq/intentd/pull/3856))

### 📚 Documentation

- *(guide)* Describe set-aside workspaces in the HUD and Dock ([#3873](https://github.com/intent-hq/intentd/pull/3873))
- *(app-guide)* State the 30 MB image limits for one message ([#3870](https://github.com/intent-hq/intentd/pull/3870))

### ⚡ Performance

- *(workspace)* Scope paged workspace.list reads to the page ([#3872](https://github.com/intent-hq/intentd/pull/3872))

### 🧪 Testing

- *(intent-acp)* Move hand-rolled test pause points to PausePoint ([#3849](https://github.com/intent-hq/intentd/pull/3849))

### ⚙️ Miscellaneous Tasks

- Smoke-test the pinned ACP adapters over npx ([#3875](https://github.com/intent-hq/intentd/pull/3875))


## [0.11.318] - 2026-11-28

### 🚀 Features

- *(specialists)* Developer writes task blocks for its own work (harness 3.18) ([#3847](https://github.com/intent-hq/intentd/pull/3847))

### 🐛 Bug Fixes

- Stop the E2B lifecycle test timing out after a refused resume or a slow first dial ([#3860](https://github.com/intent-hq/intentd/pull/3860))

### 🧪 Testing

- *(intent-transport)* Move hand-rolled test pause points to PausePoint ([#3852](https://github.com/intent-hq/intentd/pull/3852))
- *(intent-sourcecontrol)* Move hand-rolled test pause points to PausePoint ([#3850](https://github.com/intent-hq/intentd/pull/3850))
- Add one seed-before-start helper for daemon tests ([#3845](https://github.com/intent-hq/intentd/pull/3845))
- Share one fake npx whose argv comes from npx_run_args ([#3844](https://github.com/intent-hq/intentd/pull/3844))
- *(intentd)* Move hand-rolled test pause points to PausePoint ([#3854](https://github.com/intent-hq/intentd/pull/3854))


## [0.11.317] - 2026-11-27

### 🚀 Features

- *(store)* Convert the quota gates to quota row locks ([#3861](https://github.com/intent-hq/intentd/pull/3861))


## [0.11.316] - 2026-11-27

### 🚀 Features

- *(store)* Convert dedupe and idempotency gates to unique keys ([#3865](https://github.com/intent-hq/intentd/pull/3865))
- *(acp)* Ws.appLibrary tools so agents install the Intent apps they build ([#3862](https://github.com/intent-hq/intentd/pull/3862))

### 🐛 Bug Fixes

- *(services)* Give test-built Services a scratch workspaces root ([#3864](https://github.com/intent-hq/intentd/pull/3864))


## [0.11.315] - 2026-11-27

### 🚀 Features

- *(store)* Add a write role per Postgres store handle ([#3859](https://github.com/intent-hq/intentd/pull/3859))


## [0.11.314] - 2026-11-27

### 🐛 Bug Fixes

- *(providers)* Require npm 7.7+ for npx provider launches ([#3839](https://github.com/intent-hq/intentd/pull/3839))

### 🔧 Refactor

- *(tests)* Enforce backend-before-fake drop order in cloud e2e helpers ([#3843](https://github.com/intent-hq/intentd/pull/3843))

### 🧪 Testing

- Golden-check client.hello capabilities against the protocol fixture ([#3830](https://github.com/intent-hq/intentd/pull/3830))

### ⚙️ Miscellaneous Tasks

- Nightly smoke test of pinned npm provider packages ([#3840](https://github.com/intent-hq/intentd/pull/3840))


## [0.11.313] - 2026-11-27

### 🚀 Features

- *(scripts)* Exact stream positions for script output ([#3837](https://github.com/intent-hq/intentd/pull/3837))

### 🐛 Bug Fixes

- *(store)* Stop the Postgres feature from overflowing intent-services test stacks ([#3815](https://github.com/intent-hq/intentd/pull/3815))
- *(remote)* Apply the requested model and effort to remote agents ([#3833](https://github.com/intent-hq/intentd/pull/3833))


## [0.11.312] - 2026-11-27

### 🚀 Features

- *(store)* Add a tenant state to the tenant_writer row ([#3836](https://github.com/intent-hq/intentd/pull/3836))

### 🐛 Bug Fixes

- *(store)* Fence lifecycle work with its lease ([#3835](https://github.com/intent-hq/intentd/pull/3835))


## [0.11.311] - 2026-11-27

### 🐛 Bug Fixes

- Bump Codex ACP fallback to v2.12.1 ([#3831](https://github.com/intent-hq/intentd/pull/3831))

### 🧪 Testing

- Write the store only while no daemon runs, and lint it ([#3824](https://github.com/intent-hq/intentd/pull/3824))


## [0.11.310] - 2026-11-27

### 🚀 Features

- *(apps)* Intent apps M1 — app principal, level allowlists, library, approval per bundle hash ([#3826](https://github.com/intent-hq/intentd/pull/3826))


## [0.11.309] - 2026-11-27

### 🐛 Bug Fixes

- *(providers)* Reinstall npm-run CLIs whose native binary was never installed ([#3827](https://github.com/intent-hq/intentd/pull/3827))


## [0.11.308] - 2026-11-27

### 🐛 Bug Fixes

- *(cloud)* Stop the E2B lifecycle test racing the run cap and a stale supervisor row ([#3817](https://github.com/intent-hq/intentd/pull/3817))

### 🔧 Refactor

- *(providers)* Reserve Codex INITIAL_AGENT_MODE through its profile spec ([#3816](https://github.com/intent-hq/intentd/pull/3816))


## [0.11.307] - 2026-11-26

### 📚 Documentation

- *(guide)* Describe window cycling in the screenshot picker ([#3822](https://github.com/intent-hq/intentd/pull/3822))


## [0.11.306] - 2026-11-26

### 🐛 Bug Fixes

- *(services)* Guard the delivery wake send with its lease ([#3810](https://github.com/intent-hq/intentd/pull/3810))


## [0.11.305] - 2026-11-26

### 🚀 Features

- *(services)* Make PR refresh, PR monitor polls and the GitLab refresh single-flight on leases ([#3809](https://github.com/intent-hq/intentd/pull/3809))

### 📚 Documentation

- *(providers)* List the pinned tests a new profile base must update ([#3813](https://github.com/intent-hq/intentd/pull/3813))

### 🧪 Testing

- *(providers)* Guard the hermetic provider home hide list ([#3812](https://github.com/intent-hq/intentd/pull/3812))


## [0.11.304] - 2026-11-26

### 🚀 Features

- *(services)* Hold lifecycle gates as leases across processes ([#3808](https://github.com/intent-hq/intentd/pull/3808))


## [0.11.303] - 2026-11-26

### 🚀 Features

- *(providers)* DeepSeek API key profiles for DeepSeek Harness ([#3804](https://github.com/intent-hq/intentd/pull/3804))

### 🐛 Bug Fixes

- Route the GitHub device-code sign-in through the proxy ([#3806](https://github.com/intent-hq/intentd/pull/3806))


## [0.11.302] - 2026-11-26

### 🚀 Features

- *(store)* Hold completion-watch and delegation-group delivery claims as leases ([#3801](https://github.com/intent-hq/intentd/pull/3801))
- *(store)* Express tenant ownership as a lease of scope tenant ([#3800](https://github.com/intent-hq/intentd/pull/3800))
- *(acp)* Reopen sessions with session/resume when loadSession is absent ([#3802](https://github.com/intent-hq/intentd/pull/3802))

### 🧪 Testing

- Make a new provider's missed lists fail once, locally ([#3798](https://github.com/intent-hq/intentd/pull/3798))
- Seed legacy private discussion before the daemon starts ([#3799](https://github.com/intent-hq/intentd/pull/3799))


## [0.11.301] - 2026-11-26

### 🚀 Features

- *(node-connections)* Own machine links through store leases ([#3794](https://github.com/intent-hq/intentd/pull/3794))
- *(providers)* Add DeepSeek Harness (DSH) as an ACP provider ([#3790](https://github.com/intent-hq/intentd/pull/3790))

### 🐛 Bug Fixes

- Honor proxy settings in the GitHub client and extend the test egress guard ([#3792](https://github.com/intent-hq/intentd/pull/3792))


## [0.11.300] - 2026-11-26

### 🚀 Features

- *(store)* Add an owner-agnostic lease primitive and move work claims onto it ([#3793](https://github.com/intent-hq/intentd/pull/3793))


## [0.11.299] - 2026-11-25

### 🐛 Bug Fixes

- *(orchestrator)* A stopped tenant releases its Services ([#3788](https://github.com/intent-hq/intentd/pull/3788))


## [0.11.298] - 2026-11-25

### 🐛 Bug Fixes

- *(orchestrator)* Status extras, Assistant ws.rpc and public-address invite links ([#3769](https://github.com/intent-hq/intentd/pull/3769))
- *(orchestrator)* Restore repository context and file watchers per tenant ([#3766](https://github.com/intent-hq/intentd/pull/3766))


## [0.11.297] - 2026-11-25

### 🚀 Features

- *(settings)* Add the providerSwitch.state setting ([#3786](https://github.com/intent-hq/intentd/pull/3786))
- *(orchestrator)* Keep tenant settings and the GitLab pair in Postgres ([#3780](https://github.com/intent-hq/intentd/pull/3780))
- Report model display labels in machine capabilities ([#3764](https://github.com/intent-hq/intentd/pull/3764))
- *(stats)* Record tool calls, sub-agents and run time for usage stats cards ([#3785](https://github.com/intent-hq/intentd/pull/3785))

### 🧪 Testing

- *(services)* Block real network egress in intent-services lib tests ([#3787](https://github.com/intent-hq/intentd/pull/3787))


## [0.11.296] - 2026-11-25

### 🚀 Features

- *(store)* Return the per-tenant event seq and add a seq cursor read ([#3778](https://github.com/intent-hq/intentd/pull/3778))
- *(store)* Add generic work claims, adopted by the token-usage loop ([#3779](https://github.com/intent-hq/intentd/pull/3779))
- *(services)* Make agent queues a cache of the stored queue ([#3782](https://github.com/intent-hq/intentd/pull/3782))
- *(orchestrator)* Start a tenant's HTTP/SSE MCP servers and refuse stdio ([#3768](https://github.com/intent-hq/intentd/pull/3768))

### 🐛 Bug Fixes

- *(orchestrator)* Resume interrupted agents when a tenant is claimed ([#3765](https://github.com/intent-hq/intentd/pull/3765))
- *(orchestrator)* Raise the fd limit, probe CoW and contain workloads at start ([#3773](https://github.com/intent-hq/intentd/pull/3773))
- *(executor)* Remote launches take back idle local agents ([#3775](https://github.com/intent-hq/intentd/pull/3775))
- *(orchestrator)* Apply intentd's agent limits per tenant ([#3771](https://github.com/intent-hq/intentd/pull/3771))

### 🔧 Refactor

- *(events)* Put EventBus behind an EventFabric trait ([#3783](https://github.com/intent-hq/intentd/pull/3783))


## [0.11.295] - 2026-11-25

### 🐛 Bug Fixes

- Bump Codex ACP fallback to v2.12.0 ([#3776](https://github.com/intent-hq/intentd/pull/3776))
- *(orchestrator)* Drain a tenant's agents and writers before its fence fires ([#3770](https://github.com/intent-hq/intentd/pull/3770))

### 🔧 Refactor

- *(agent)* Every turn teardown names the admission it targets ([#3772](https://github.com/intent-hq/intentd/pull/3772))


## [0.11.294] - 2026-11-25

### 📚 Documentation

- *(app-guide)* Describe the single Move home machine list ([#3767](https://github.com/intent-hq/intentd/pull/3767))


## [0.11.293] - 2026-11-25

### 🐛 Bug Fixes

- *(store)* Keep proposal outcomes through stale whole-session writes ([#3760](https://github.com/intent-hq/intentd/pull/3760))
- *(services)* Point test services at dead GitHub login and GitLab API bases ([#3758](https://github.com/intent-hq/intentd/pull/3758))
- *(orchestrator)* Quiet the fence's own refusals at stop; desktop-unsupported for incapable clients ([#3751](https://github.com/intent-hq/intentd/pull/3751))
- *(orchestrator)* Attach the agent manager and run intentd's startup recovery per tenant ([#3750](https://github.com/intent-hq/intentd/pull/3750))


## [0.11.292] - 2026-11-25

### 🐛 Bug Fixes

- *(agent)* Try again no longer cancels a turn whose Active write failed ([#3749](https://github.com/intent-hq/intentd/pull/3749))

### 📚 Documentation

- *(guide)* Hidden sidebar icons apply to the collapsed rail only ([#3757](https://github.com/intent-hq/intentd/pull/3757))
- *(guide)* Full screen for browser pages on Intent OS ([#3756](https://github.com/intent-hq/intentd/pull/3756))


## [0.11.291] - 2026-11-24

### 🐛 Bug Fixes

- *(agent)* A message sent while Try again starts still follows the failed one ([#3754](https://github.com/intent-hq/intentd/pull/3754))

### 📚 Documentation

- *(guide)* Intent OS has no Notch dock ([#3752](https://github.com/intent-hq/intentd/pull/3752))
- *(guide)* Hide sidebar section icons ([#3753](https://github.com/intent-hq/intentd/pull/3753))


## [0.11.290] - 2026-11-24

### 🚀 Features

- *(secrets)* Persist secret request resolutions ([#3741](https://github.com/intent-hq/intentd/pull/3741))

### 🐛 Bug Fixes

- *(agent)* Try again no longer cancels a turn a new message started ([#3747](https://github.com/intent-hq/intentd/pull/3747))
- *(agent-manager)* Release a dropped turn slot claim ([#3742](https://github.com/intent-hq/intentd/pull/3742))
- *(services)* Point isolated test services at a dead GitHub API base ([#3743](https://github.com/intent-hq/intentd/pull/3743))


## [0.11.289] - 2026-11-24

### 🐛 Bug Fixes

- Bump Codex ACP fallback to v2.10.0 ([#3745](https://github.com/intent-hq/intentd/pull/3745))


## [0.11.288] - 2026-11-24

### 🐛 Bug Fixes

- *(orchestrator)* Serve system.status on the client listeners ([#3736](https://github.com/intent-hq/intentd/pull/3736))
- *(orchestrator)* Wait out a live tenant lease at start instead of exiting ([#3737](https://github.com/intent-hq/intentd/pull/3737))
- *(agent)* A new message after a failed turn carries the failed one ([#3739](https://github.com/intent-hq/intentd/pull/3739))
- Interrupt and preempt cancel on the live runtime's session ([#3738](https://github.com/intent-hq/intentd/pull/3738))

### 🧪 Testing

- Make node-test-agent directives whole-prompt @ commands ([#3735](https://github.com/intent-hq/intentd/pull/3735))


## [0.11.287] - 2026-11-24

### 🐛 Bug Fixes

- *(orchestrator)* Install head's git receive hooks so machine pushes land ([#3734](https://github.com/intent-hq/intentd/pull/3734))


## [0.11.286] - 2026-11-24

### 🐛 Bug Fixes

- *(agents)* Finish claimed queue drains when the caller is cancelled ([#3723](https://github.com/intent-hq/intentd/pull/3723))
- Route every default forge registry build through the API-base seam ([#3725](https://github.com/intent-hq/intentd/pull/3725))

### 📚 Documentation

- *(guide)* Describe settings search ([#3730](https://github.com/intent-hq/intentd/pull/3730))
- *(guide)* The dock sits at the top-left on Intent OS ([#3731](https://github.com/intent-hq/intentd/pull/3731))
- Describe HTML file previews ([#3727](https://github.com/intent-hq/intentd/pull/3727))


## [0.11.285] - 2026-11-23

### 📚 Documentation

- *(app-guide)* Settings → Machines with Hosts and Runners sections ([#3728](https://github.com/intent-hq/intentd/pull/3728))


## [0.11.284] - 2026-11-23

### 📚 Documentation

- *(guide)* Describe discussion images and People opening first ([#3590](https://github.com/intent-hq/intentd/pull/3590))


## [0.11.283] - 2026-11-23

### 🐛 Bug Fixes

- *(orchestrator)* Run event retention and the idempotency reaper per Postgres tenant ([#3724](https://github.com/intent-hq/intentd/pull/3724))


## [0.11.282] - 2026-11-23

### 🚀 Features

- *(orchestrator)* Serve the default tenant's clients over intentd's UDS and WSS listeners ([#3718](https://github.com/intent-hq/intentd/pull/3718))
- *(orchestrator)* Release each tenant lease on a clean shutdown ([#3715](https://github.com/intent-hq/intentd/pull/3715))
- *(store)* Encrypted tenant secrets in Postgres ([#3690](https://github.com/intent-hq/intentd/pull/3690))
- *(remote)* Retry a remote agent's failed setup in its kept checkout ([#3721](https://github.com/intent-hq/intentd/pull/3721))

### 🐛 Bug Fixes

- Interrupt and stop reach an agent running on a runner ([#3707](https://github.com/intent-hq/intentd/pull/3707))
- Link a PR an agent opens to its submodule git root ([#3712](https://github.com/intent-hq/intentd/pull/3712))


## [0.11.281] - 2026-11-23

### 🐛 Bug Fixes

- Ask for names again after a first turn failed with no output ([#3714](https://github.com/intent-hq/intentd/pull/3714))
- *(secrets)* Keep orchestrator tenants off host credentials ([#3709](https://github.com/intent-hq/intentd/pull/3709))
- Give runner agents the provider session a local agent gets ([#3717](https://github.com/intent-hq/intentd/pull/3717))

### 🔧 Refactor

- *(blob)* Keep script output logs behind a BlobStorage trait ([#3719](https://github.com/intent-hq/intentd/pull/3719))

### 📚 Documentation

- *(guide)* Disk field for Northflank and Agent37 cloud machine entries ([#3711](https://github.com/intent-hq/intentd/pull/3711))


## [0.11.280] - 2026-11-23

### 🚀 Features

- *(cloud)* Report each provider's disk setting in cloudMachines.list ([#3710](https://github.com/intent-hq/intentd/pull/3710))

### 🐛 Bug Fixes

- *(store)* Number Postgres row_seq from a per-tenant counter ([#3642](https://github.com/intent-hq/intentd/pull/3642))
- *(quota-failover)* The backup sees the user's message after a first-turn failover ([#3708](https://github.com/intent-hq/intentd/pull/3708))
- Run remote setup after a launch stopped mid-checkout ([#3700](https://github.com/intent-hq/intentd/pull/3700))
- *(secrets)* Route every secret reader through the tenant's SecretStore ([#3705](https://github.com/intent-hq/intentd/pull/3705))

### 🔧 Refactor

- *(settings)* Name the Sentry organization known path by its constant ([#3704](https://github.com/intent-hq/intentd/pull/3704))
- *(node-connections)* Hand the domain a MachineConnection handle, not RemoteNode ([#3713](https://github.com/intent-hq/intentd/pull/3713))


## [0.11.279] - 2026-11-23

### 🚀 Features

- *(orchestrator)* Serve several Postgres tenants in one process (intentd-orchestrator) ([#3682](https://github.com/intent-hq/intentd/pull/3682))
- *(app)* Run one tenant's work under its self-fence (TenantRuntime) ([#3681](https://github.com/intent-hq/intentd/pull/3681))
- Record and serve who set the conversation goal (goalSetBy) ([#3699](https://github.com/intent-hq/intentd/pull/3699))

### 🐛 Bug Fixes

- *(provider-profiles)* Keep profiles of unknown bases instead of rejecting the file ([#3698](https://github.com/intent-hq/intentd/pull/3698))

### 🔧 Refactor

- *(sentry)* Drop the legacy secrets-store credential lookup ([#3701](https://github.com/intent-hq/intentd/pull/3701))

### 📚 Documentation

- *(guide)* An orchestrator is never a runner ([#3675](https://github.com/intent-hq/intentd/pull/3675))

### 🧪 Testing

- *(node-link)* Assert link protocol floors, lint exact matches ([#3695](https://github.com/intent-hq/intentd/pull/3695))


## [0.11.278] - 2026-11-23

### 🚀 Features

- Conversation goal (/goal, agent.setGoal, per-turn goal block) ([#3683](https://github.com/intent-hq/intentd/pull/3683))

### 🐛 Bug Fixes

- *(agents)* Finish claimed turn starts when the caller is cancelled ([#3694](https://github.com/intent-hq/intentd/pull/3694))

### 🔧 Refactor

- *(node-connections)* Give homes, home terminals and scripts calls on the connector, not its state ([#3689](https://github.com/intent-hq/intentd/pull/3689))
- *(settings)* Share saved credential names with their readers ([#3696](https://github.com/intent-hq/intentd/pull/3696))
- *(store)* Fold the Postgres migrations into one schema file ([#3691](https://github.com/intent-hq/intentd/pull/3691))
- *(app)* Move one backend's startup restores, sweeps and loops into intent_app::tenant ([#3680](https://github.com/intent-hq/intentd/pull/3680))

### ⚡ Performance

- *(unsloth)* Request the Hugging Face catalog gzipped ([#3688](https://github.com/intent-hq/intentd/pull/3688))


## [0.11.277] - 2026-11-23

### 🐛 Bug Fixes

- *(cloud)* Restart a resumed E2B tunnel that never joins its relay ([#3679](https://github.com/intent-hq/intentd/pull/3679))


## [0.11.276] - 2026-11-23

### 🚀 Features

- *(remote)* Give each backend its own link session and machine-list lock ([#3678](https://github.com/intent-hq/intentd/pull/3678))
- *(memory)* Contain workloads in a memory-limited cgroup on Linux ([#3662](https://github.com/intent-hq/intentd/pull/3662))

### 🐛 Bug Fixes

- *(test-support)* Resolve the source-lint workspace root at run time ([#3673](https://github.com/intent-hq/intentd/pull/3673))
- *(sentry)* Use the saved Sentry account for sentry.* calls ([#3674](https://github.com/intent-hq/intentd/pull/3674))
- *(remote)* Detach homes and give a reason when an orchestrator leaves ([#3672](https://github.com/intent-hq/intentd/pull/3672))

### 🔧 Refactor

- *(node-connections)* Give launch and machine methods calls on the connector, not its state ([#3687](https://github.com/intent-hq/intentd/pull/3687))

### 📚 Documentation

- *(guide)* Document View → Darken Websites in the desktop browser ([#3677](https://github.com/intent-hq/intentd/pull/3677))
- *(guide)* Provider profiles for Grok, Droid, Auggie and Cursor ([#3654](https://github.com/intent-hq/intentd/pull/3654))


## [0.11.275] - 2026-11-22

### 🐛 Bug Fixes

- *(store)* Reserve idempotency keys before the keyed operation runs ([#3656](https://github.com/intent-hq/intentd/pull/3656))
- *(store)* Persist delete grace deadlines so a pending delete commits once ([#3657](https://github.com/intent-hq/intentd/pull/3657))

### 🔧 Refactor

- *(node-connections)* Put the machine connectors behind a NodeConnections trait ([#3670](https://github.com/intent-hq/intentd/pull/3670))
- *(node-connections)* Give the cloud lifecycle calls on the connector, not its state ([#3686](https://github.com/intent-hq/intentd/pull/3686))


## [0.11.274] - 2026-11-22

### 🐛 Bug Fixes

- *(store)* Claim completion watches and delegation groups before delivery ([#3649](https://github.com/intent-hq/intentd/pull/3649))


## [0.11.273] - 2026-11-22

### 🚀 Features

- *(scripts)* Record startedBy on script runs ([#3660](https://github.com/intent-hq/intentd/pull/3660))

### 🐛 Bug Fixes

- *(store)* Make Postgres agent queue replaces a compare-and-swap ([#3647](https://github.com/intent-hq/intentd/pull/3647))


## [0.11.272] - 2026-11-22

### 🐛 Bug Fixes

- *(pr-monitor)* Wake when a re-run of a failed check fails again ([#3648](https://github.com/intent-hq/intentd/pull/3648))
- *(deps)* Bump sysinfo to 0.40 and handle fallible constructors ([#3663](https://github.com/intent-hq/intentd/pull/3663))

### 🔧 Refactor

- *(node-connections)* Move the connector and link halves into intent-node-connections ([#3668](https://github.com/intent-hq/intentd/pull/3668))
- *(remote)* Take the last domain calls out of the link side ([#3666](https://github.com/intent-hq/intentd/pull/3666))

### ⚙️ Miscellaneous Tasks

- Bump toon-format from 0.6.1 to 0.7.0 ([#3317](https://github.com/intent-hq/intentd/pull/3317))


## [0.11.271] - 2026-11-22

### 🐛 Bug Fixes

- *(test)* Run intent-store trybuild cases one at a time under nextest ([#3664](https://github.com/intent-hq/intentd/pull/3664))

### 🔧 Refactor

- *(remote)* Put the cloud dial gate and forge token behind link-side halves ([#3665](https://github.com/intent-hq/intentd/pull/3665))


## [0.11.270] - 2026-11-22

### 🚀 Features

- *(remote)* Report runner load and host CPU/memory, and expose them to agents ([#3633](https://github.com/intent-hq/intentd/pull/3633))
- *(profiles)* Profiles for Grok, Droid, Auggie and Cursor ([#3640](https://github.com/intent-hq/intentd/pull/3640))
- *(store)* Self-fence a tenant when its lease is lost ([#3652](https://github.com/intent-hq/intentd/pull/3652))

### 🐛 Bug Fixes

- *(store)* Bind new Neki tenant tables before use and retry migrate on broken pipes ([#3661](https://github.com/intent-hq/intentd/pull/3661))
- Bump Codex ACP fallback to v2.9.0 ([#3650](https://github.com/intent-hq/intentd/pull/3650))

### 🔧 Refactor

- *(remote)* Split home terminals and home scripts into link and domain halves ([#3655](https://github.com/intent-hq/intentd/pull/3655))
- *(remote)* Split home state and homes into link and domain halves ([#3659](https://github.com/intent-hq/intentd/pull/3659))

### 📚 Documentation

- *(guide)* Describe the clone size and rate caption under the Create button ([#3651](https://github.com/intent-hq/intentd/pull/3651))
- *(app-guide)* Describe the Micro prompt ring on Home's preview chat ([#3653](https://github.com/intent-hq/intentd/pull/3653))


## [0.11.269] - 2026-11-22

### 🚀 Features

- *(unsloth)* Stop managed servers no agent has used for 15 minutes ([#3629](https://github.com/intent-hq/intentd/pull/3629))
- *(input)* Add composer autocomplete via input.autocomplete ([#3617](https://github.com/intent-hq/intentd/pull/3617))
- *(store)* Fenced tenant lease for Postgres orchestrators ([#3636](https://github.com/intent-hq/intentd/pull/3636))

### 🐛 Bug Fixes

- *(push-relay)* End running on any notice, not only done ([#3584](https://github.com/intent-hq/intentd/pull/3584))
- *(unsloth)* Size catalog models by their real parameter count ([#3637](https://github.com/intent-hq/intentd/pull/3637))
- *(store)* Make every Postgres note write a compare-and-swap on rev ([#3646](https://github.com/intent-hq/intentd/pull/3646))
- *(remote)* Keep a new sandbox's starting tunnel; show the relay reason on resume ([#3632](https://github.com/intent-hq/intentd/pull/3632))
- *(remote)* Probe a self-hosted relay over HTTP; one resume per refused relay ([#3635](https://github.com/intent-hq/intentd/pull/3635))
- *(antigravity)* Seed file-backed auth into isolated probe gemini-dir ([#3643](https://github.com/intent-hq/intentd/pull/3643))

### 🔧 Refactor

- *(remote)* Route connector callbacks through NodeInbound ([#3627](https://github.com/intent-hq/intentd/pull/3627))
- *(remote)* Move journal ingest and the ack cursor into intent-node-connections ([#3639](https://github.com/intent-hq/intentd/pull/3639))
- *(remote)* Put head-side agent and home refs behind GitStorage ([#3644](https://github.com/intent-hq/intentd/pull/3644))

### 📚 Documentation

- *(guide)* Onboarding enables OpenCode as a free backup ([#3630](https://github.com/intent-hq/intentd/pull/3630))
- *(guide)* Describe Settings → Hosts, runners and Switch to ([#3631](https://github.com/intent-hq/intentd/pull/3631))
- *(guide)* Describe Suggest as you type autocomplete ([#3618](https://github.com/intent-hq/intentd/pull/3618))

### 🧪 Testing

- *(store)* Run the Neki sharded suite in a topology-bound schema ([#3641](https://github.com/intent-hq/intentd/pull/3641))
- *(goldens)* Refresh doctrine rows with INTENTD_UPDATE_GOLDENS=1 ([#3628](https://github.com/intent-hq/intentd/pull/3628))


## [0.11.268] - 2026-11-22

### 🚀 Features

- *(store)* Check the Postgres schema before serving ([#3621](https://github.com/intent-hq/intentd/pull/3621))

### 🐛 Bug Fixes

- *(store)* Drop the advisory lock from Postgres tenant provisioning ([#3626](https://github.com/intent-hq/intentd/pull/3626))

### 🔧 Refactor

- *(transport)* Move the node link into its own crate ([#3624](https://github.com/intent-hq/intentd/pull/3624))
- *(remote)* Add node-connection crate with a link ownership seam ([#3619](https://github.com/intent-hq/intentd/pull/3619))

### 🧪 Testing

- *(goldens)* Refresh session-surface rows with INTENTD_UPDATE_GOLDENS=1 ([#3622](https://github.com/intent-hq/intentd/pull/3622))
- *(assistant)* A guest connection cannot report backends for ws.rpc ([#3625](https://github.com/intent-hq/intentd/pull/3625))


## [0.11.267] - 2026-11-21

### 🚀 Features

- *(intentd)* Refuse Postgres outside orchestrator mode ([#3613](https://github.com/intent-hq/intentd/pull/3613))
- *(remote)* Cloud sandboxes use the backend's self-hosted relay ([#3614](https://github.com/intent-hq/intentd/pull/3614))

### 🐛 Bug Fixes

- *(unsloth)* Tell a start its server was stopped, not that the daemon is shutting down ([#3612](https://github.com/intent-hq/intentd/pull/3612))
- *(providers)* Run provider CLI probes from a readable folder ([#3609](https://github.com/intent-hq/intentd/pull/3609))

### 📚 Documentation

- Let the Assistant card workspaces on other backends ([#3616](https://github.com/intent-hq/intentd/pull/3616))

### 🧪 Testing

- *(providers)* Keep provider registry facts in one golden snapshot ([#3611](https://github.com/intent-hq/intentd/pull/3611))


## [0.11.266] - 2026-11-21

### 🚀 Features

- *(workspace)* Report the start of a placed first agent as a create progress step ([#3610](https://github.com/intent-hq/intentd/pull/3610))


## [0.11.265] - 2026-11-21

### 🚀 Features

- *(unsloth)* Run one managed server per model within a memory budget ([#3605](https://github.com/intent-hq/intentd/pull/3605))
- Default Codex login hint to device auth ([#3606](https://github.com/intent-hq/intentd/pull/3606))
- *(unsloth)* Let unsloth.stop stop one model's server ([#3608](https://github.com/intent-hq/intentd/pull/3608))


## [0.11.264] - 2026-11-21

### 🐛 Bug Fixes

- Bump Codex ACP fallback to v2.8.0 ([#3562](https://github.com/intent-hq/intentd/pull/3562))

### 📚 Documentation

- *(app-guide)* Describe machine name tooltips ([#3603](https://github.com/intent-hq/intentd/pull/3603))
- *(guide)* Intent OS defaults, hidden actions and in-app notifications ([#3598](https://github.com/intent-hq/intentd/pull/3598))


## [0.11.263] - 2026-11-21

### 🚀 Features

- *(assistant)* Follow the reorganized Settings tabs ([#3599](https://github.com/intent-hq/intentd/pull/3599))
- Route native browser navigation ([#3053](https://github.com/intent-hq/intentd/pull/3053))


## [0.11.262] - 2026-11-21

### 🚀 Features

- Turn on agent secret requests by default ([#3589](https://github.com/intent-hq/intentd/pull/3589))

### 🐛 Bug Fixes

- Keep monitoring-idle advisory period across harness-wake turns ([#3597](https://github.com/intent-hq/intentd/pull/3597))

### 📚 Documentation

- Explain screenshot markup in desktop chat ([#3592](https://github.com/intent-hq/intentd/pull/3592))


## [0.11.261] - 2026-11-21

### 🚀 Features

- *(providers)* Run providers from npm when their CLI is not installed ([#3577](https://github.com/intent-hq/intentd/pull/3577))
- *(assistant)* Retire older bindings that ws.rpc fully replaces ([#3593](https://github.com/intent-hq/intentd/pull/3593))

### 🐛 Bug Fixes

- *(unsloth)* Confirm model switches that would unload other agents ([#3588](https://github.com/intent-hq/intentd/pull/3588))

### 📚 Documentation

- *(assistant)* Describe dock history list sizing ([#3585](https://github.com/intent-hq/intentd/pull/3585))
- *(guide)* Describe the live dictation pill ([#3587](https://github.com/intent-hq/intentd/pull/3587))
- *(guide)* List browser and terminal tabs in the recent switcher ([#3594](https://github.com/intent-hq/intentd/pull/3594))
- *(secrets)* Describe the redesigned secret request card ([#3595](https://github.com/intent-hq/intentd/pull/3595))

### 🧪 Testing

- *(remote-launch)* Wait for the home to open and the stop ack in home e2e tests ([#3586](https://github.com/intent-hq/intentd/pull/3586))


## [0.11.260] - 2026-11-20

### 📚 Documentation

- Describe current behavior in the app guide, without app versions ([#3575](https://github.com/intent-hq/intentd/pull/3575))


## [0.11.259] - 2026-11-20

### 🐛 Bug Fixes

- Hide owned capture metadata from search previews ([#3581](https://github.com/intent-hq/intentd/pull/3581))


## [0.11.258] - 2026-11-20

### 📚 Documentation

- *(assistant)* Describe default dock capture editing ([#3579](https://github.com/intent-hq/intentd/pull/3579))
- Describe collapsed tool activity on iOS ([#3578](https://github.com/intent-hq/intentd/pull/3578))

### 🧪 Testing

- *(store)* Harden the Postgres multi-statement-read lint ([#3574](https://github.com/intent-hq/intentd/pull/3574))


## [0.11.257] - 2026-11-20

### 🚀 Features

- *(scripts)* Make new-harness-version mints a harness version in one step ([#3572](https://github.com/intent-hq/intentd/pull/3572))
- *(assistant)* Ws.rpc generic daemon RPC with approval cards ([#3561](https://github.com/intent-hq/intentd/pull/3561))
- *(pair)* Ask about the Tailcat tunnel first; keep saved choices on re-install ([#3566](https://github.com/intent-hq/intentd/pull/3566))
- *(cloud)* Vercel Sandbox cloud machine provider ([#3560](https://github.com/intent-hq/intentd/pull/3560))
- *(scripts)* Stop remote agents' machine runs on workspace archive ([#3573](https://github.com/intent-hq/intentd/pull/3573))
- *(assistant)* Ws.rpc reaches remote backends through owner desktop apps ([#3570](https://github.com/intent-hq/intentd/pull/3570))

### 🐛 Bug Fixes

- *(store)* Shard-routable tenant writer lock and Neki single-shard transactions ([#3559](https://github.com/intent-hq/intentd/pull/3559))
- *(test)* Read the probe-owner status frame up to its newline ([#3568](https://github.com/intent-hq/intentd/pull/3568))
- *(test)* Stop the size-cap test streaming 200 MiB through a 30 s budget ([#3576](https://github.com/intent-hq/intentd/pull/3576))

### 📚 Documentation

- *(guide)* The Setting up home banner while a workspace home opens ([#3537](https://github.com/intent-hq/intentd/pull/3537))
- *(guide)* Name v2.359.0 for removing deleted local folders from the sidebar ([#3564](https://github.com/intent-hq/intentd/pull/3564))
- *(guide)* Auto-start scripts show a lightning bolt ([#3571](https://github.com/intent-hq/intentd/pull/3571))


## [0.11.256] - 2026-11-20

### 🐛 Bug Fixes

- *(scripts)* Register a repo-config bootstrap atomically ([#3565](https://github.com/intent-hq/intentd/pull/3565))


## [0.11.255] - 2026-11-20

### 🚀 Features

- *(specialists)* Rename Maintenance Coordinator to Maintainer (harness 3.15) ([#3553](https://github.com/intent-hq/intentd/pull/3553))
- *(scripts)* Restart running and autoStart services after a daemon restart ([#3549](https://github.com/intent-hq/intentd/pull/3549))
- *(services)* Finish pending Postgres deletes on startup ([#3551](https://github.com/intent-hq/intentd/pull/3551))
- *(scripts)* Run autoStart scripts while a local workspace is active ([#3558](https://github.com/intent-hq/intentd/pull/3558))

### 📚 Documentation

- *(guide)* Describe Delete removing local folders from the Home sidebar ([#3544](https://github.com/intent-hq/intentd/pull/3544))
- *(browser)* Document listTools and callTool WebMCP actions ([#3546](https://github.com/intent-hq/intentd/pull/3546))

### ⚙️ Miscellaneous Tasks

- *(store-postgres)* Run Postgres store tests under nextest with a per-test timeout ([#3548](https://github.com/intent-hq/intentd/pull/3548))


## [0.11.254] - 2026-11-19

### 🐛 Bug Fixes

- *(store)* Consistent multi-read snapshots and provisioning under the writer lock ([#3547](https://github.com/intent-hq/intentd/pull/3547))

### 📚 Documentation

- Describe the redesigned failed-response states ([#3550](https://github.com/intent-hq/intentd/pull/3550))


## [0.11.253] - 2026-11-19

### 🐛 Bug Fixes

- *(store)* Bounded, resumable workspace and agent deletes on Postgres ([#3543](https://github.com/intent-hq/intentd/pull/3543))


## [0.11.252] - 2026-11-19

### 📚 Documentation

- Note Intent OS in-app web links in the app guide ([#3541](https://github.com/intent-hq/intentd/pull/3541))


## [0.11.251] - 2026-11-19

### 🐛 Bug Fixes

- *(store)* Share per-tenant process state across Postgres opens ([#3533](https://github.com/intent-hq/intentd/pull/3533))
- *(store)* Stop one tenant's writers from starving the shared Postgres pool ([#3531](https://github.com/intent-hq/intentd/pull/3531))

### 📚 Documentation

- Describe the recent-agent switcher in the assistant app guide ([#3538](https://github.com/intent-hq/intentd/pull/3538))

### ⚙️ Miscellaneous Tasks

- *(deps)* Inherit internal crates from workspace dependencies ([#3534](https://github.com/intent-hq/intentd/pull/3534))


## [0.11.250] - 2026-11-19

### 🐛 Bug Fixes

- *(clone)* Run clone and repo-cache git with English messages ([#3528](https://github.com/intent-hq/intentd/pull/3528))

### 📚 Documentation

- *(guide)* Describe the hidden single-machine rail ([#3532](https://github.com/intent-hq/intentd/pull/3532))

### 🧪 Testing

- *(store)* Find Postgres SQL by use and make the parsed tenant rule the only one ([#3527](https://github.com/intent-hq/intentd/pull/3527))
- *(store)* Add a concurrency suite for the Postgres tenant writer lock ([#3529](https://github.com/intent-hq/intentd/pull/3529))


## [0.11.249] - 2026-11-19

### 🚀 Features

- *(clone)* Stream git download counters on receiving progress frames ([#3521](https://github.com/intent-hq/intentd/pull/3521))
- *(homes)* Report a workspace home's opening as home.setup ([#3525](https://github.com/intent-hq/intentd/pull/3525))

### 🧪 Testing

- *(profiles)* Keep local and machine profile launches in step ([#3524](https://github.com/intent-hq/intentd/pull/3524))


## [0.11.248] - 2026-11-19

### 🔧 Refactor

- *(store)* Compile the raw SQLite pools only for tests ([#3522](https://github.com/intent-hq/intentd/pull/3522))

### 📚 Documentation

- *(guide)* Point agent settings to the Agent defaults Advanced section ([#3523](https://github.com/intent-hq/intentd/pull/3523))


## [0.11.247] - 2026-11-18

### 📚 Documentation

- Mark font picker search as released ([#3520](https://github.com/intent-hq/intentd/pull/3520))
- Align inline visual guidance with controls ([#3517](https://github.com/intent-hq/intentd/pull/3517))


## [0.11.246] - 2026-11-18

### 📚 Documentation

- Describe settings font picker search ([#3516](https://github.com/intent-hq/intentd/pull/3516))


## [0.11.245] - 2026-11-18

### 🚀 Features

- *(store)* Port workspace and agent delete cascades and the last workspace writers to Postgres ([#3512](https://github.com/intent-hq/intentd/pull/3512))


## [0.11.244] - 2026-11-18

### 🚀 Features

- *(profiles)* Sign Codex in with a profile's CODEX_API_KEY ([#3509](https://github.com/intent-hq/intentd/pull/3509))

### 🧪 Testing

- *(store)* Check the Postgres tenant rule on parsed SQL ([#3510](https://github.com/intent-hq/intentd/pull/3510))


## [0.11.243] - 2026-11-18

### 🚀 Features

- *(store)* Port workspace home stop, rebuild, move and archive store methods to Postgres ([#3505](https://github.com/intent-hq/intentd/pull/3505))
- *(store)* Port repository lifecycle, authority, selection, known repo and transfer store methods to Postgres ([#3508](https://github.com/intent-hq/intentd/pull/3508))
- *(store)* Port attachment, diff and tracked change store methods to Postgres ([#3506](https://github.com/intent-hq/intentd/pull/3506))
- *(store)* Port subscription projections and migration status to Postgres, mark SQLite-only maintenance methods ([#3507](https://github.com/intent-hq/intentd/pull/3507))

### 🐛 Bug Fixes

- *(services)* Start unsloth from its studio dir and surface the root cause ([#3499](https://github.com/intent-hq/intentd/pull/3499))

### 📚 Documentation

- *(guide)* Move the machine rail out of Labs and note tool activity collapse default ([#3501](https://github.com/intent-hq/intentd/pull/3501))


## [0.11.242] - 2026-11-18

### 🚀 Features

- *(store)* Port event and event subscription store methods to Postgres ([#3493](https://github.com/intent-hq/intentd/pull/3493))


## [0.11.241] - 2026-11-18

### 🚀 Features

- *(store)* Port client, idempotency, MCP OAuth and presence focus store methods to Postgres ([#3494](https://github.com/intent-hq/intentd/pull/3494))

### 📚 Documentation

- Agent Install and Log in buttons have shipped; note drawer sign-in links ([#3488](https://github.com/intent-hq/intentd/pull/3488))

### 🧪 Testing

- *(store)* Check tables written right before a closing parenthesis ([#3498](https://github.com/intent-hq/intentd/pull/3498))


## [0.11.240] - 2026-11-18

### 🚀 Features

- *(store)* Port usage and metrics store methods to Postgres ([#3485](https://github.com/intent-hq/intentd/pull/3485))
- *(store)* Port the PR monitor store methods to Postgres ([#3486](https://github.com/intent-hq/intentd/pull/3486))
- *(store)* Port completion watch, delegation group and stop redelivery store methods to Postgres ([#3487](https://github.com/intent-hq/intentd/pull/3487))
- *(store)* Port owner_queue_permit to Postgres ([#3489](https://github.com/intent-hq/intentd/pull/3489))
- *(store)* Port desktop and browser tab store methods to Postgres ([#3490](https://github.com/intent-hq/intentd/pull/3490))

### 🐛 Bug Fixes

- Start after an unclean shutdown whose pidfile pid was reused ([#3482](https://github.com/intent-hq/intentd/pull/3482))
- *(harness)* Harness 3.14 asks for the workspace title through workspace_api ([#3491](https://github.com/intent-hq/intentd/pull/3491))

### 📚 Documentation

- *(guide)* Note the notch dock and machine rail are on by default ([#3492](https://github.com/intent-hq/intentd/pull/3492))
- Drop desktop Browser access from the assistant app guide ([#3497](https://github.com/intent-hq/intentd/pull/3497))


## [0.11.239] - 2026-11-18

### 🚀 Features

- *(cloud)* Agent37 cloud machine provider ([#3477](https://github.com/intent-hq/intentd/pull/3477))

### 🔧 Refactor

- *(store)* Split the Postgres pending-methods list per module ([#3481](https://github.com/intent-hq/intentd/pull/3481))


## [0.11.238] - 2026-11-17

### 🚀 Features

- *(store)* Port principal and host membership store methods to Postgres ([#3476](https://github.com/intent-hq/intentd/pull/3476))
- *(store)* Port workspaces_with_active_hooks_or_script_monitors to Postgres ([#3479](https://github.com/intent-hq/intentd/pull/3479))


## [0.11.237] - 2026-11-17

### 🚀 Features

- *(store)* Port node assignment, checkpoint and remote agent store methods to Postgres ([#3472](https://github.com/intent-hq/intentd/pull/3472))
- *(store)* Port agent transcript store methods to Postgres ([#3473](https://github.com/intent-hq/intentd/pull/3473))
- *(store)* Port hook store methods to Postgres ([#3474](https://github.com/intent-hq/intentd/pull/3474))
- *(store)* Port script monitor and notification store methods to Postgres ([#3475](https://github.com/intent-hq/intentd/pull/3475))

### 🐛 Bug Fixes

- *(executor)* Push the machine report when a background refresh changes it ([#3471](https://github.com/intent-hq/intentd/pull/3471))


## [0.11.236] - 2026-11-17

### 🚀 Features

- *(store)* Port node and executor store methods to Postgres ([#3463](https://github.com/intent-hq/intentd/pull/3463))
- *(store)* Port script store methods to Postgres ([#3464](https://github.com/intent-hq/intentd/pull/3464))

### 🐛 Bug Fixes

- *(nodes)* Report an exec on a missing Northflank service as not found ([#3468](https://github.com/intent-hq/intentd/pull/3468))

### 📚 Documentation

- *(guide)* Describe frame windows in the machine rail Labs note ([#3430](https://github.com/intent-hq/intentd/pull/3430))
- Match the trimmed iPhone share sheet in the app guide ([#3446](https://github.com/intent-hq/intentd/pull/3446))

### 🧪 Testing

- *(store)* Tenant-leak trap and decoy coverage check for Postgres parity tests ([#3461](https://github.com/intent-hq/intentd/pull/3461))
- *(e2e)* Wait for the archived home's E2B delete ([#3467](https://github.com/intent-hq/intentd/pull/3467))
- *(northflank)* Hold the fakes to a recording of the real API ([#3465](https://github.com/intent-hq/intentd/pull/3465))


## [0.11.235] - 2026-11-17

### 🚀 Features

- *(store)* Port discussion store methods to Postgres ([#3455](https://github.com/intent-hq/intentd/pull/3455))
- *(store)* Port agent message store methods to Postgres ([#3456](https://github.com/intent-hq/intentd/pull/3456))
- *(store)* Port agent session store methods to Postgres ([#3457](https://github.com/intent-hq/intentd/pull/3457))

### 🐛 Bug Fixes

- *(skills)* Rescan workspaces only when the user-tier catalog changes ([#3454](https://github.com/intent-hq/intentd/pull/3454))
- *(specialists)* Recheck workspaces only when the user-tier set changes ([#3462](https://github.com/intent-hq/intentd/pull/3462))

### 📚 Documentation

- *(guide)* Describe onboarding on an orchestrator ([#3460](https://github.com/intent-hq/intentd/pull/3460))


## [0.11.234] - 2026-11-17

### 🐛 Bug Fixes

- Bump Codex ACP fallback to v2.7.0 ([#3458](https://github.com/intent-hq/intentd/pull/3458))


## [0.11.233] - 2026-11-17

### 🚀 Features

- *(store)* Port workspace store methods to Postgres ([#3442](https://github.com/intent-hq/intentd/pull/3442))
- *(store)* Port note, comment and draft store methods to Postgres ([#3445](https://github.com/intent-hq/intentd/pull/3445))
- *(browser)* Document trusted input actions for agents ([#3437](https://github.com/intent-hq/intentd/pull/3437))

### 🐛 Bug Fixes

- *(store)* Connect to and migrate on PlanetScale Neki ([#3449](https://github.com/intent-hq/intentd/pull/3449))
- *(events)* Drop read-access events in the shared watch hub ([#3451](https://github.com/intent-hq/intentd/pull/3451))
- *(nodes)* Raise the Northflank disk minimum to 6 GiB ([#3448](https://github.com/intent-hq/intentd/pull/3448))
- *(remote)* A final stop ends the turn in flight as stopped ([#3452](https://github.com/intent-hq/intentd/pull/3452))

### 📚 Documentation

- Describe installed Intent invitation routing ([#3441](https://github.com/intent-hq/intentd/pull/3441))
- Describe onboarding Install and Log in buttons in the app guide ([#3453](https://github.com/intent-hq/intentd/pull/3453))

### 🧪 Testing

- *(store)* Run store tests on both backends; per-tenant Postgres writer lock ([#3440](https://github.com/intent-hq/intentd/pull/3440))


## [0.11.232] - 2026-11-17

### 🚀 Features

- *(store)* Tenant-scoped Postgres backend behind the postgres feature ([#3428](https://github.com/intent-hq/intentd/pull/3428))
- *(push)* Publish workspace activity to the push relay ([#3323](https://github.com/intent-hq/intentd/pull/3323))

### 🐛 Bug Fixes

- *(northflank)* Ask for no terminal so the home setup is detected ([#3434](https://github.com/intent-hq/intentd/pull/3434))
- *(northflank)* Find machines by tag again and clean up the live test ([#3443](https://github.com/intent-hq/intentd/pull/3443))

### 📚 Documentation

- Describe sharing and joining workspaces on iPhone in the app guide ([#3436](https://github.com/intent-hq/intentd/pull/3436))
- Clarify device rail recovery and app-wide notices ([#3439](https://github.com/intent-hq/intentd/pull/3439))
- Explain live experimental Notch dock updates ([#3438](https://github.com/intent-hq/intentd/pull/3438))
- *(diagrams)* Explain automatic flowchart layout and routing ([#3435](https://github.com/intent-hq/intentd/pull/3435))


## [0.11.231] - 2026-11-16

### 📚 Documentation

- Explain the Labs tab group color picker ([#3432](https://github.com/intent-hq/intentd/pull/3432))


## [0.11.230] - 2026-11-16

### 🐛 Bug Fixes

- *(remote)* An orchestrator leaves the backends that used it ([#3429](https://github.com/intent-hq/intentd/pull/3429))


## [0.11.229] - 2026-11-16

### 🚀 Features

- *(store)* Multi-tenant Postgres baseline schema ([#3424](https://github.com/intent-hq/intentd/pull/3424))


## [0.11.228] - 2026-11-16

### 🐛 Bug Fixes

- *(node-git)* Never leave a half-made checkout cache behind a cancelled launch ([#3425](https://github.com/intent-hq/intentd/pull/3425))

### 🔧 Refactor

- *(store)* Put Store in front of a SQLite backend ([#3422](https://github.com/intent-hq/intentd/pull/3422))


## [0.11.227] - 2026-11-16

### 🐛 Bug Fixes

- *(remote)* Redial a cloud sandbox quickly right after it resumes ([#3418](https://github.com/intent-hq/intentd/pull/3418))
- *(agent)* Tell the model a message preemption was not the user ([#3416](https://github.com/intent-hq/intentd/pull/3416))
- *(pr-monitor)* Route parents to sub-agent reports instead of PR polling ([#3413](https://github.com/intent-hq/intentd/pull/3413))

### 🔧 Refactor

- *(store)* Keep production SQL inside intent-store ([#3420](https://github.com/intent-hq/intentd/pull/3420))

### ⚡ Performance

- *(northflank)* Faster readiness after the container runs ([#3419](https://github.com/intent-hq/intentd/pull/3419))


## [0.11.226] - 2026-11-16

### 🚀 Features

- *(remote)* Run gitRootId calls on a workspace home ([#3409](https://github.com/intent-hq/intentd/pull/3409))

### 🐛 Bug Fixes

- *(pr-monitor)* Keep workspaces with an active monitor off the settled tier ([#3415](https://github.com/intent-hq/intentd/pull/3415))

### 🧪 Testing

- *(e2e)* Share one submodule source-repo fixture ([#3412](https://github.com/intent-hq/intentd/pull/3412))


## [0.11.225] - 2026-11-16

### 🚀 Features

- Installer orchestrator choice ([#3408](https://github.com/intent-hq/intentd/pull/3408))
- Homes follow orchestrator mode ([#3407](https://github.com/intent-hq/intentd/pull/3407))

### 📚 Documentation

- *(guide)* Note Run and file errors while a workspace home is away ([#3406](https://github.com/intent-hq/intentd/pull/3406))


## [0.11.224] - 2026-11-16

### 🚀 Features

- *(remote)* Move a workspace's home to a cloud entry or an agent's sandbox ([#3403](https://github.com/intent-hq/intentd/pull/3403))
- *(nodes)* Remote sub-agents fetch submodule repositories through the backend ([#3399](https://github.com/intent-hq/intentd/pull/3399))

### 🐛 Bug Fixes

- Split router dispatch into per-namespace functions ([#3401](https://github.com/intent-hq/intentd/pull/3401))

### ⚙️ Miscellaneous Tasks

- Drop caller-binding markers on test-only spawns ([#3404](https://github.com/intent-hq/intentd/pull/3404))


## [0.11.223] - 2026-11-16

### 🧪 Testing

- Run the caller-binding check as a source lint ([#3398](https://github.com/intent-hq/intentd/pull/3398))


## [0.11.222] - 2026-11-15

### 🚀 Features

- *(remote)* Rebuild a cloud home whose sandbox was deleted while paused ([#3397](https://github.com/intent-hq/intentd/pull/3397))


## [0.11.221] - 2026-11-15

### 🚀 Features

- *(remote)* A cloud home's sandbox is co-owned by its workspace ([#3395](https://github.com/intent-hq/intentd/pull/3395))


## [0.11.220] - 2026-11-15

### 🚀 Features

- *(remote)* A cloud entry can be a workspace home that starts lazily ([#3393](https://github.com/intent-hq/intentd/pull/3393))

### 🐛 Bug Fixes

- *(services)* Order retirement gate, turn-start gate, archive fence ([#3391](https://github.com/intent-hq/intentd/pull/3391))


## [0.11.219] - 2026-11-15

### 🔧 Refactor

- *(services)* One per-agent resource registry for lifecycle cleanup ([#3390](https://github.com/intent-hq/intentd/pull/3390))


## [0.11.218] - 2026-11-15

### 📚 Documentation

- *(assistant-guide)* Describe workspace homes on an orchestrator ([#3376](https://github.com/intent-hq/intentd/pull/3376))


## [0.11.217] - 2026-11-15

### 🚀 Features

- Move a workspace's home with workspace.setHome ([#3385](https://github.com/intent-hq/intentd/pull/3385))
- Relaunch a home's sharing agents isolated after a move ([#3386](https://github.com/intent-hq/intentd/pull/3386))

### 🐛 Bug Fixes

- Remove agent temp folders on retire and workspace archive ([#3384](https://github.com/intent-hq/intentd/pull/3384))


## [0.11.216] - 2026-11-15

### 🚀 Features

- Durable home final stop on archive, delete and move ([#3379](https://github.com/intent-hq/intentd/pull/3379))


## [0.11.215] - 2026-11-15

### 🐛 Bug Fixes

- A home's autoStart runs once per checkout across restarts ([#3368](https://github.com/intent-hq/intentd/pull/3368))
- *(linux)* Confirm probe cleanup without proc children ([#3382](https://github.com/intent-hq/intentd/pull/3382))


## [0.11.214] - 2026-11-14

### 🚀 Features

- Detach a home whose machine's link stays down, and warn on failing backups ([#3377](https://github.com/intent-hq/intentd/pull/3377))


## [0.11.213] - 2026-11-14

### 🚀 Features

- Relay a home's file and git events to the orchestrator's clients ([#3373](https://github.com/intent-hq/intentd/pull/3373))


## [0.11.212] - 2026-11-14

### 🚀 Features

- Run host.exec and host.execStream on the workspace home ([#3371](https://github.com/intent-hq/intentd/pull/3371))

### 🐛 Bug Fixes

- *(installed-cli)* Keep a reported version when probe cleanup is unconfirmed ([#3374](https://github.com/intent-hq/intentd/pull/3374))
- *(settings)* Run boot settings migrations as one tested chain ([#3372](https://github.com/intent-hq/intentd/pull/3372))


## [0.11.211] - 2026-11-14

### 🐛 Bug Fixes

- Search.cancel ends a search running on the workspace's home ([#3370](https://github.com/intent-hq/intentd/pull/3370))


## [0.11.210] - 2026-11-14

### 🚀 Features

- Route a home workspace's files and git to its machine ([#3363](https://github.com/intent-hq/intentd/pull/3363))


## [0.11.209] - 2026-11-14

### 🚀 Features

- Answer home calls on the machine (nodeProtocol 19) ([#3360](https://github.com/intent-hq/intentd/pull/3360))

### 📚 Documentation

- *(guide)* Describe Delete for local folders in the Home sidebar ([#3362](https://github.com/intent-hq/intentd/pull/3362))


## [0.11.208] - 2026-11-14

### 🚀 Features

- Run home runs of saved scripts and autoStart on the workspace home ([#3361](https://github.com/intent-hq/intentd/pull/3361))


## [0.11.207] - 2026-11-14

### 🔧 Refactor

- *(settings)* Retire the shared quick action model and effort ([#3349](https://github.com/intent-hq/intentd/pull/3349))

### 📚 Documentation

- Describe shipped invitation dialog behavior ([#3354](https://github.com/intent-hq/intentd/pull/3354))
- *(guide)* Needs Node.js on machine rows ([#3347](https://github.com/intent-hq/intentd/pull/3347))


## [0.11.206] - 2026-11-13

### 📚 Documentation

- Explain browser errors shown in the preview ([#3356](https://github.com/intent-hq/intentd/pull/3356))


## [0.11.205] - 2026-11-13

### 📚 Documentation

- Explain machine rail device icon recovery ([#3350](https://github.com/intent-hq/intentd/pull/3350))
- Clarify supported workspace image links ([#3353](https://github.com/intent-hq/intentd/pull/3353))
- Explain recovery when inline visuals cannot start ([#3352](https://github.com/intent-hq/intentd/pull/3352))


## [0.11.204] - 2026-11-13

### 🚀 Features

- Terminals on the workspace home, machine side ([#3342](https://github.com/intent-hq/intentd/pull/3342))
- Terminals on the workspace home, orchestrator side ([#3343](https://github.com/intent-hq/intentd/pull/3343))

### 🐛 Bug Fixes

- Log the redrive after a disk restart at info, not warn ([#3346](https://github.com/intent-hq/intentd/pull/3346))

### 📚 Documentation

- *(guide)* Machine rows show status, platform and providers ([#3345](https://github.com/intent-hq/intentd/pull/3345))


## [0.11.203] - 2026-11-13

### 📚 Documentation

- *(guide)* Describe per-action quick action model pickers ([#3340](https://github.com/intent-hq/intentd/pull/3340))


## [0.11.202] - 2026-11-13

### 🚀 Features

- Agents share the workspace's home checkout ([#3337](https://github.com/intent-hq/intentd/pull/3337))

### 📚 Documentation

- *(guide)* Note voice transcription retries ([#3334](https://github.com/intent-hq/intentd/pull/3334))
- *(guide)* Idle remote machine rows show their providers ([#3338](https://github.com/intent-hq/intentd/pull/3338))


## [0.11.201] - 2026-11-13

### 🚀 Features

- Workspace homes on the orchestrator ([#3331](https://github.com/intent-hq/intentd/pull/3331))

### 🐛 Bug Fixes

- *(session-import)* Keep partial listings and reuse them across calls ([#3333](https://github.com/intent-hq/intentd/pull/3333))
- Keep the conversation, idle timer and fast relaunch after a Northflank disk resume ([#3336](https://github.com/intent-hq/intentd/pull/3336))

### 📚 Documentation

- *(guide)* Say the model picker waits for a cloud machine's next start ([#3335](https://github.com/intent-hq/intentd/pull/3335))


## [0.11.200] - 2026-11-13

### 📚 Documentation

- *(guide)* Ordered machine list shows status badges only for exceptions ([#3325](https://github.com/intent-hq/intentd/pull/3325))


## [0.11.199] - 2026-11-13

### 🚀 Features

- Workspace home checkouts on the machine (nodeProtocol 19) ([#3314](https://github.com/intent-hq/intentd/pull/3314))

### 📚 Documentation

- *(guide)* Import a session from the codebase selector ([#3329](https://github.com/intent-hq/intentd/pull/3329))
- *(guide)* SSH setup pairs computers that already run intentd ([#3324](https://github.com/intent-hq/intentd/pull/3324))
- *(guide)* Start on offers First available machine on an orchestrator ([#3313](https://github.com/intent-hq/intentd/pull/3313))


## [0.11.198] - 2026-11-13

### 🚀 Features

- *(agents)* List the git repository root of importable sessions ([#3326](https://github.com/intent-hq/intentd/pull/3326))

### 📚 Documentation

- Explain device and workspace number shortcuts ([#3327](https://github.com/intent-hq/intentd/pull/3327))


## [0.11.197] - 2026-11-12

### 📚 Documentation

- *(browser)* Explain compact browser status controls ([#3321](https://github.com/intent-hq/intentd/pull/3321))


## [0.11.196] - 2026-11-12

### 📚 Documentation

- *(assistant-guide)* Point Labs switches to Settings > Advanced ([#3319](https://github.com/intent-hq/intentd/pull/3319))


## [0.11.195] - 2026-11-12

### 🚀 Features

- Orchestrator mode — a backend that runs no agents itself ([#3308](https://github.com/intent-hq/intentd/pull/3308))

### 📚 Documentation

- *(guide)* Add machine opens the Set up a new machine wizard ([#3311](https://github.com/intent-hq/intentd/pull/3311))


## [0.11.194] - 2026-11-12

### 🚀 Features

- *(remote)* Ordered machine list for agent placement ([#3307](https://github.com/intent-hq/intentd/pull/3307))


## [0.11.193] - 2026-11-12

### 🚀 Features

- *(install)* Pair option and link marker for the Add machine wizard ([#3304](https://github.com/intent-hq/intentd/pull/3304))

### 🧪 Testing

- Share an AgentSession default and lint full literals ([#3305](https://github.com/intent-hq/intentd/pull/3305))


## [0.11.192] - 2026-11-12

### 🚀 Features

- *(permissions)* Send option kind and allow_always scope ([#3298](https://github.com/intent-hq/intentd/pull/3298))
- *(agents)* Import existing provider sessions into a workspace ([#3293](https://github.com/intent-hq/intentd/pull/3293))

### 🐛 Bug Fixes

- *(remote)* Keep the last known tailcat address when a bind omits it ([#3301](https://github.com/intent-hq/intentd/pull/3301))
- *(store)* Size transfer plans without loading large values ([#3302](https://github.com/intent-hq/intentd/pull/3302))
- *(remote)* Accept Northflank API tokens longer than 512 bytes ([#3300](https://github.com/intent-hq/intentd/pull/3300))


## [0.11.191] - 2026-11-12

### 📚 Documentation

- Update panel move and Full width help ([#3297](https://github.com/intent-hq/intentd/pull/3297))


## [0.11.190] - 2026-11-12

### 🚀 Features

- *(agents)* Per-chat permission policy and daemon-wide default ([#3289](https://github.com/intent-hq/intentd/pull/3289))


## [0.11.189] - 2026-11-11

### 🐛 Bug Fixes

- *(quota)* A machine sign-in quota failure does not mark this backend's account ([#3288](https://github.com/intent-hq/intentd/pull/3288))

### 📚 Documentation

- *(app-guide)* Describe owner groups in the starting context ([#3287](https://github.com/intent-hq/intentd/pull/3287))


## [0.11.188] - 2026-11-11

### 🚀 Features

- Run Northflank agents as an unprivileged user ([#3290](https://github.com/intent-hq/intentd/pull/3290))


## [0.11.187] - 2026-11-11

### 🚀 Features

- Northflank cloud machines with disk-only resume ([#3283](https://github.com/intent-hq/intentd/pull/3283))

### 🐛 Bug Fixes

- *(quota)* Machine sign-in remote launches ignore this backend's quota mark ([#3285](https://github.com/intent-hq/intentd/pull/3285))

### 📚 Documentation

- Say a marked Default is always sent to remote machines ([#3282](https://github.com/intent-hq/intentd/pull/3282))


## [0.11.186] - 2026-11-11

### 📚 Documentation

- *(guide)* Describe bulk transfer from Home ([#3280](https://github.com/intent-hq/intentd/pull/3280))


## [0.11.185] - 2026-11-11

### 🔧 Refactor

- Put cloud machines behind a provider interface with E2B as its adapter ([#3279](https://github.com/intent-hq/intentd/pull/3279))


## [0.11.184] - 2026-11-11

### 🚀 Features

- Stamp the proposer's placement on workspace proposals ([#3276](https://github.com/intent-hq/intentd/pull/3276))
- Remote-compatible profiles as a saved choice, machine sign-in first, auto-pick ([#3272](https://github.com/intent-hq/intentd/pull/3272))

### 🐛 Bug Fixes

- *(breakdown)* Say which rule files a section includes; drop the specialist hint ([#3274](https://github.com/intent-hq/intentd/pull/3274))


## [0.11.183] - 2026-11-11

### 📚 Documentation

- *(guide)* Describe Shift-click range selection on Home ([#3273](https://github.com/intent-hq/intentd/pull/3273))


## [0.11.182] - 2026-11-11

### 📚 Documentation

- *(app-guide)* Describe starting context in the harness dialog ([#3268](https://github.com/intent-hq/intentd/pull/3268))
- *(guide)* Describe Home multi-select and bulk workspace actions ([#3270](https://github.com/intent-hq/intentd/pull/3270))


## [0.11.181] - 2026-11-11

### 🚀 Features

- Run Antigravity through agy acp ([#3267](https://github.com/intent-hq/intentd/pull/3267))


## [0.11.180] - 2026-11-11

### 🚀 Features

- Let agents rename a titled workspace on explicit user request ([#3265](https://github.com/intent-hq/intentd/pull/3265))


## [0.11.179] - 2026-11-11

### ⚙️ Miscellaneous Tasks

- *(deps)* Bump toon-format from 0.5.0 to 0.6.1 ([#3258](https://github.com/intent-hq/intentd/pull/3258))
- Update Cargo.lock dependencies


## [0.11.178] - 2026-11-10

### 📚 Documentation

- Clarify inline title editing ([#3262](https://github.com/intent-hq/intentd/pull/3262))


## [0.11.177] - 2026-11-10

### 🐛 Bug Fixes

- *(proposals)* Never report a resolved proposal as pending ([#3260](https://github.com/intent-hq/intentd/pull/3260))


## [0.11.176] - 2026-11-10

### ⚙️ Miscellaneous Tasks

- *(deps)* Bump tower-http from 0.6 to 0.7 ([#3256](https://github.com/intent-hq/intentd/pull/3256))


## [0.11.175] - 2026-11-10

### 🐛 Bug Fixes

- *(cli)* Make intentd agents work on nodes, hide cmdline secrets, title archived workspaces ([#3255](https://github.com/intent-hq/intentd/pull/3255))

### ⚙️ Miscellaneous Tasks

- Update Cargo.toml dependencies


## [0.11.174] - 2026-11-10

### 🚀 Features

- *(harness)* Release the 3.10 context cuts as harness 3.12 ([#3252](https://github.com/intent-hq/intentd/pull/3252))


## [0.11.173] - 2026-11-10

### 🚀 Features

- *(acp)* Document delegate occupancy refusal in harness 3.10 ([#3248](https://github.com/intent-hq/intentd/pull/3248))

### 🧪 Testing

- *(services)* Keep versioned note writes in note_write.rs with a source lint ([#3250](https://github.com/intent-hq/intentd/pull/3250))


## [0.11.172] - 2026-11-10

### 🚀 Features

- *(workspace)* Run archiveScript when a workspace leaves Active ([#3245](https://github.com/intent-hq/intentd/pull/3245))

### 🐛 Bug Fixes

- Keep a git session's service alive until it ends on its own ([#3246](https://github.com/intent-hq/intentd/pull/3246))


## [0.11.171] - 2026-11-10

### 🚀 Features

- *(cli)* Add intentd agents to list running agents ([#3242](https://github.com/intent-hq/intentd/pull/3242))
- *(remote)* Intentd pair --node and remoteMachines.claim ([#3241](https://github.com/intent-hq/intentd/pull/3241))

### 🔧 Refactor

- *(notes)* Move note write paths into note_write.rs ([#3244](https://github.com/intent-hq/intentd/pull/3244))


## [0.11.170] - 2026-11-10

### 🚀 Features

- *(specialists)* Add bundled Maintenance Coordinator specialist (harness 3.10) ([#3236](https://github.com/intent-hq/intentd/pull/3236))
- *(node-link)* Send display labels on launch and show them for hosted agents ([#3238](https://github.com/intent-hq/intentd/pull/3238))

### 🐛 Bug Fixes

- Enable released inline visuals for new agents ([#3240](https://github.com/intent-hq/intentd/pull/3240))

### 🧪 Testing

- Wait for the agent's own stream end in remote launch e2e tests ([#3237](https://github.com/intent-hq/intentd/pull/3237))


## [0.11.169] - 2026-11-10

### 🐛 Bug Fixes

- *(specialists)* UI Designer reports via ws.agent.reportToParent (harness 3.10) ([#3230](https://github.com/intent-hq/intentd/pull/3230))

### 📚 Documentation

- *(guide)* Describe iOS read-only mode while reconnecting ([#3140](https://github.com/intent-hq/intentd/pull/3140))

### ⚙️ Miscellaneous Tasks

- Update Cargo.lock dependencies


## [0.11.168] - 2026-11-10

### 🚀 Features

- *(specialists)* Expose the bundled baseline on overrides ([#3208](https://github.com/intent-hq/intentd/pull/3208))
- *(harness)* Stable 3.10 machine list and remoteMachines.models lookup ([#3222](https://github.com/intent-hq/intentd/pull/3222))

### 🐛 Bug Fixes

- *(remote)* Ws.git.commit on a remote agent uses the backend's git identity ([#3231](https://github.com/intent-hq/intentd/pull/3231))
- *(remote)* Turn off fetch recursion into a machine checkout's submodules ([#3232](https://github.com/intent-hq/intentd/pull/3232))

### 🔧 Refactor

- Remove cowCloneExclude and the dead CoW clone exclude path ([#3233](https://github.com/intent-hq/intentd/pull/3233))

### 📚 Documentation

- *(assistant-guide)* Describe the Auto-archive switch and Markdown preview label ([#3224](https://github.com/intent-hq/intentd/pull/3224))

### 🧪 Testing

- Make provider discovery payload tests hermetic ([#3227](https://github.com/intent-hq/intentd/pull/3227))


## [0.11.167] - 2026-11-09

### 🚀 Features

- *(remote)* List provider profiles in the remote placement help ([#3219](https://github.com/intent-hq/intentd/pull/3219))
- *(agents)* Record the spawn prompt breakdown and serve it on agent.getSession ([#3216](https://github.com/intent-hq/intentd/pull/3216))
- *(acp)* Compact ws.* reference for harness 3.10 ([#3221](https://github.com/intent-hq/intentd/pull/3221))

### 🐛 Bug Fixes

- *(remote)* Start a slow provider once more, and allow a cold first start after a machine wakes ([#3223](https://github.com/intent-hq/intentd/pull/3223))


## [0.11.166] - 2026-11-09

### 🚀 Features

- *(harness)* Trim the 3.10 doctrine ([#3214](https://github.com/intent-hq/intentd/pull/3214))
- *(harness)* Skip repo rule files the provider loads natively (3.10) ([#3211](https://github.com/intent-hq/intentd/pull/3211))
- *(workspace)* Retire cowIsolation, cowSupported and workspace.duplicate ([#3205](https://github.com/intent-hq/intentd/pull/3205))
- *(remote)* Build a remote agent's workspace_api description for its harness version ([#3220](https://github.com/intent-hq/intentd/pull/3220))

### 🐛 Bug Fixes

- *(notes)* Trim edge whitespace on agent and tool note writes ([#3204](https://github.com/intent-hq/intentd/pull/3204))
- *(executor)* Keep remote agent checkouts in a short path without spaces ([#3206](https://github.com/intent-hq/intentd/pull/3206))
- *(remote)* Turn off Claude Code background tasks for remote agents ([#3209](https://github.com/intent-hq/intentd/pull/3209))
- *(remote)* Say why a remote agent did not start, and word the failover error by cause ([#3217](https://github.com/intent-hq/intentd/pull/3217))
- *(nodes)* Push a remote agent's commits when it commits or reports ([#3215](https://github.com/intent-hq/intentd/pull/3215))

### 🧪 Testing

- *(harness)* Context budget test with realistic and clean fixtures ([#3213](https://github.com/intent-hq/intentd/pull/3213))


## [0.11.165] - 2026-11-09

### 🚀 Features

- *(acp)* Self-correcting ws.* errors for invented names and bad arguments ([#3197](https://github.com/intent-hq/intentd/pull/3197))

### 🐛 Bug Fixes

- *(tunnel)* Restart tailcat when the host resumes ([#3207](https://github.com/intent-hq/intentd/pull/3207))


## [0.11.164] - 2026-11-09

### 🚀 Features

- *(harness)* Stage harness 3.10 and gate spawn context on the session's version ([#3199](https://github.com/intent-hq/intentd/pull/3199))
- *(nodes)* Sub-agents fetch GitHub through the backend; their push is refused (nodeProtocol 17) ([#3190](https://github.com/intent-hq/intentd/pull/3190))

### 🔧 Refactor

- *(quota)* Tie quota marks to the settings they read ([#3203](https://github.com/intent-hq/intentd/pull/3203))

### 📚 Documentation

- *(guide)* Describe hiding repositories on Home ([#3194](https://github.com/intent-hq/intentd/pull/3194))
- *(guide)* Note the sidebar token total excludes cached tokens ([#3195](https://github.com/intent-hq/intentd/pull/3195))


## [0.11.163] - 2026-11-09

### 🚀 Features

- *(remote)* Tell a remote agent when it resumes on a new machine ([#3192](https://github.com/intent-hq/intentd/pull/3192))

### 🐛 Bug Fixes

- *(file)* Cap ws.file.getAttachment copies at 200 MiB ([#3182](https://github.com/intent-hq/intentd/pull/3182))

### 🧪 Testing

- Stop E2B e2e tests leaking sandbox daemons ([#3193](https://github.com/intent-hq/intentd/pull/3193))


## [0.11.162] - 2026-11-09

### 🚀 Features

- *(providers)* Report display CLI versions in provider discovery ([#3176](https://github.com/intent-hq/intentd/pull/3176))
- *(services)* Fail quick actions over to backup profiles on quota ([#3180](https://github.com/intent-hq/intentd/pull/3180))
- *(scripts)* Render remote agents' script wakes as script-run cards ([#3183](https://github.com/intent-hq/intentd/pull/3183))
- *(remote)* Agents pull workspace files from each other ([#3181](https://github.com/intent-hq/intentd/pull/3181))
- *(specialists)* Add bundled Product Manager specialist (harness 3.9) ([#3188](https://github.com/intent-hq/intentd/pull/3188))

### 🐛 Bug Fixes

- *(scripts)* Settle a remote agent's deferred watch when its script monitor ends silently ([#3189](https://github.com/intent-hq/intentd/pull/3189))
- *(pr-monitor)* Stay quiet when mergeability settles back after an unknown blip ([#3179](https://github.com/intent-hq/intentd/pull/3179))
- Bump Codex ACP fallback to v2.6.0 ([#3187](https://github.com/intent-hq/intentd/pull/3187))
- *(retire)* Purge archived standalone (cow/direct) checkouts ([#3174](https://github.com/intent-hq/intentd/pull/3174))
- *(settings)* Drop quick tasks from quick-action help text ([#3178](https://github.com/intent-hq/intentd/pull/3178))
- *(scripts)* Show remote agents' script monitors with the workspace's ([#3177](https://github.com/intent-hq/intentd/pull/3177))
- Retire per-agent CoW sandboxes (protocol 16) ([#3186](https://github.com/intent-hq/intentd/pull/3186))

### 📚 Documentation

- *(guide)* Agent browser tabs open beside the agent's chat ([#3184](https://github.com/intent-hq/intentd/pull/3184))


## [0.11.161] - 2026-11-09

### 🚀 Features

- *(acp)* Add ws.search for notes and agent messages in the current workspace ([#3172](https://github.com/intent-hq/intentd/pull/3172))

### 🐛 Bug Fixes

- *(pr-monitor)* Stay quiet when a known requirement blips to unknown ([#3169](https://github.com/intent-hq/intentd/pull/3169))

### 📚 Documentation

- *(assistant-guide)* Describe Micro key chat focus and joystick prompt ring ([#3171](https://github.com/intent-hq/intentd/pull/3171))

### 🧪 Testing

- *(scripts)* Cover monitor wake when a running script is deleted ([#3170](https://github.com/intent-hq/intentd/pull/3170))


## [0.11.160] - 2026-11-09

### 🚀 Features

- *(remote)* Remote agents commit with the backend's git identity ([#3165](https://github.com/intent-hq/intentd/pull/3165))

### 🐛 Bug Fixes

- Report runsOn from the placement before the machine is bound ([#3166](https://github.com/intent-hq/intentd/pull/3166))
- *(e2b)* Send Content-Length: 0 on sandbox pause ([#3167](https://github.com/intent-hq/intentd/pull/3167))


## [0.11.159] - 2026-11-08

### 🚀 Features

- *(nodes)* Top-level remote agents push the workspace branch with a live git credential helper ([#3163](https://github.com/intent-hq/intentd/pull/3163))


## [0.11.158] - 2026-11-08

### 🚀 Features

- *(plugins)* Let the Assistant link to Settings → Plugins ([#3113](https://github.com/intent-hq/intentd/pull/3113))
- *(nodes)* Hand the backend's GitHub token to remote agents as GH_TOKEN (nodeProtocol 15) ([#3160](https://github.com/intent-hq/intentd/pull/3160))


## [0.11.157] - 2026-11-08

### 🐛 Bug Fixes

- *(pr-monitor)* Word a merge-queue CI failure as a CI failure, not a conflict ([#3159](https://github.com/intent-hq/intentd/pull/3159))


## [0.11.156] - 2026-11-08

### 🐛 Bug Fixes

- *(agent)* Refuse misplaced placement options; let parents stop and delete sub-agents ([#3155](https://github.com/intent-hq/intentd/pull/3155))
- *(remote)* Let a remote agent that retires itself finish its turn ([#3154](https://github.com/intent-hq/intentd/pull/3154))

### 📚 Documentation

- Add Cmd+K section to assistant app guide ([#3150](https://github.com/intent-hq/intentd/pull/3150))


## [0.11.155] - 2026-11-08

### 🐛 Bug Fixes

- Probe 3 small fixes (task not-found, comment.list help, setupStatus after restart) ([#3153](https://github.com/intent-hq/intentd/pull/3153))


## [0.11.154] - 2026-11-08

### 🐛 Bug Fixes

- *(browser)* Route unassigned agent browser ops to the client that last focused the workspace ([#3145](https://github.com/intent-hq/intentd/pull/3145))


## [0.11.153] - 2026-11-08

### 🐛 Bug Fixes

- *(scripts)* Give agents plain text for script output and hook wakes ([#3143](https://github.com/intent-hq/intentd/pull/3143))

### ⚙️ Miscellaneous Tasks

- *(deps)* Migrate to zip 9 ([#3146](https://github.com/intent-hq/intentd/pull/3146))


## [0.11.152] - 2026-11-08

### 🚀 Features

- *(agents)* Let users retire the last top-level agent ([#3138](https://github.com/intent-hq/intentd/pull/3138))

### 🐛 Bug Fixes

- *(nodes)* Bootstrap E2B intentd in one data dir ([#3141](https://github.com/intent-hq/intentd/pull/3141))


## [0.11.151] - 2026-11-08

### 📚 Documentation

- *(guide)* Describe Assistant chat list actions ([#3137](https://github.com/intent-hq/intentd/pull/3137))


## [0.11.150] - 2026-11-07

### 🚀 Features

- *(remote)* Named E2B entries, each with its own key ([#3134](https://github.com/intent-hq/intentd/pull/3134))


## [0.11.149] - 2026-11-07

### 🚀 Features

- Report daemon mode and set up nodes from the installers ([#3128](https://github.com/intent-hq/intentd/pull/3128))
- *(remote)* Place sub-agents of remote agents on new sandboxes, machines or the backend ([#3129](https://github.com/intent-hq/intentd/pull/3129))

### 🐛 Bug Fixes

- Keep an agent's temp folder across relaunches ([#3131](https://github.com/intent-hq/intentd/pull/3131))
- *(nodes)* Read E2B template sizes from the release manifest, not the key ([#3133](https://github.com/intent-hq/intentd/pull/3133))


## [0.11.148] - 2026-11-07

### 🚀 Features

- *(nodes)* Delete an E2B sandbox that cannot link after an update ([#3122](https://github.com/intent-hq/intentd/pull/3122))

### 🐛 Bug Fixes

- *(nodes)* Keep the E2B e2e sockets answered and drop links to paused sandboxes ([#3126](https://github.com/intent-hq/intentd/pull/3126))

### 📚 Documentation

- Describe the None agent picker entry in the guide ([#3123](https://github.com/intent-hq/intentd/pull/3123))
- *(guide)* Describe agent browser tab notices ([#3127](https://github.com/intent-hq/intentd/pull/3127))


## [0.11.147] - 2026-11-07

### 🚀 Features

- *(nodes)* Pause, resume and delete E2B sandboxes ([#3121](https://github.com/intent-hq/intentd/pull/3121))


## [0.11.146] - 2026-11-07

### 🚀 Features

- *(nodes)* Start remote agents on new E2B sandboxes ([#3117](https://github.com/intent-hq/intentd/pull/3117))


## [0.11.145] - 2026-11-07

### 🚀 Features

- *(nodes)* Add an E2B client for sandboxes and commands ([#3097](https://github.com/intent-hq/intentd/pull/3097))


## [0.11.144] - 2026-11-07

### 📚 Documentation

- Describe New Workspace prompt focus ([#3115](https://github.com/intent-hq/intentd/pull/3115))


## [0.11.143] - 2026-11-06

### 📚 Documentation

- Explain running work before PR approval reminders ([#3111](https://github.com/intent-hq/intentd/pull/3111))
- Update MCP settings guidance ([#2414](https://github.com/intent-hq/intentd/pull/2414))
- Describe conditional Set aside column ([#3112](https://github.com/intent-hq/intentd/pull/3112))


## [0.11.142] - 2026-11-06

### 🚀 Features

- App-wide Agent Plugins with skills and MCP servers for every provider ([#3101](https://github.com/intent-hq/intentd/pull/3101))

### 📚 Documentation

- Clarify codebase selection and branch recovery ([#3108](https://github.com/intent-hq/intentd/pull/3108))

### 🧪 Testing

- Make specialists burst debounce test load-independent ([#3106](https://github.com/intent-hq/intentd/pull/3106))


## [0.11.141] - 2026-11-06

### 🐛 Bug Fixes

- *(remote)* Settle a final stop once when its ack races its expiry ([#3102](https://github.com/intent-hq/intentd/pull/3102))
- Update assistant help for refreshed panel menus ([#3104](https://github.com/intent-hq/intentd/pull/3104))

### 🧪 Testing

- *(scripts)* Wait for the producer before draining in the dropped-output test ([#3105](https://github.com/intent-hq/intentd/pull/3105))


## [0.11.140] - 2026-11-06

### 🚀 Features

- Classified base-refresh-failed error, skipBaseRefresh, base-refresh progress ([#3091](https://github.com/intent-hq/intentd/pull/3091))
- Tell a remote agent about submodules its setup script added on the machine ([#3092](https://github.com/intent-hq/intentd/pull/3092))

### 🐛 Bug Fixes

- *(remote)* Settle an expired final stop once and bind no link after shutdown ([#3098](https://github.com/intent-hq/intentd/pull/3098))
- *(remote)* Refuse images too large for a remote agent's link before any effect ([#3087](https://github.com/intent-hq/intentd/pull/3087))
- List a remote agent's git roots at their paths on its machine ([#3089](https://github.com/intent-hq/intentd/pull/3089))
- *(remote)* Copy attachments of any size to a remote agent in pieces ([#3088](https://github.com/intent-hq/intentd/pull/3088))

### 🧪 Testing

- *(store)* Stamp the unrelated insert in the large-save row test ([#8616](https://github.com/intent-hq/intentd/pull/8616)) ([#3100](https://github.com/intent-hq/intentd/pull/3100))
- Serve the payload sweep's account search from a loopback directory ([#3095](https://github.com/intent-hq/intentd/pull/3095))

### ⚙️ Miscellaneous Tasks

- Update Cargo.toml dependencies
- *(deps)* Upgrade sqlx to 0.9 and bundled SQLite to 3.51.3 ([#3074](https://github.com/intent-hq/intentd/pull/3074))


## [0.11.139] - 2026-11-06

### 🐛 Bug Fixes

- *(store)* Detect and repair damaged search indexes; make the read pool read-only ([#3070](https://github.com/intent-hq/intentd/pull/3070))


## [0.11.138] - 2026-11-06

### 🐛 Bug Fixes

- Persist revoked before ending a machine's agents ([#3028](https://github.com/intent-hq/intentd/pull/3028))


## [0.11.137] - 2026-11-06

### 🚀 Features

- *(providers)* Add Cursor as an ACP agent provider ([#3073](https://github.com/intent-hq/intentd/pull/3073))
- *(remote)* Keep a remote agent's secrets on its machine (nodeProtocol 14) ([#3081](https://github.com/intent-hq/intentd/pull/3081))

### 🐛 Bug Fixes

- Treat a blank agent.create model as absent ([#3069](https://github.com/intent-hq/intentd/pull/3069))
- *(agent)* Let a batch delegation choose a machine ([#3082](https://github.com/intent-hq/intentd/pull/3082))

### 📚 Documentation

- List Cmd+Shift+[ / ] for workspace tabs in assistant guide ([#3068](https://github.com/intent-hq/intentd/pull/3068))
- Describe workspace creation progress ([#3080](https://github.com/intent-hq/intentd/pull/3080))
- Describe full width chat controls ([#3079](https://github.com/intent-hq/intentd/pull/3079))


## [0.11.136] - 2026-11-05

### 🚀 Features

- *(remote)* Discover a remote agent's skills on its machine ([#3072](https://github.com/intent-hq/intentd/pull/3072))

### 🐛 Bug Fixes

- Resolve Assistant workspace file root to chief cwd ([#3077](https://github.com/intent-hq/intentd/pull/3077))
- *(remote)* Sub-agents share the parent's checkout on its machine and copy its work elsewhere (nodeProtocol 13) ([#3071](https://github.com/intent-hq/intentd/pull/3071))


## [0.11.135] - 2026-11-05

### 🚀 Features

- Proxy a remote agent's user MCP servers to head's hub (nodeProtocol 11) ([#3075](https://github.com/intent-hq/intentd/pull/3075))


## [0.11.134] - 2026-11-05

### 🐛 Bug Fixes

- *(remote)* Run the workspace setup script on the machine ([#3064](https://github.com/intent-hq/intentd/pull/3064))
- Run a remote agent's forwarded script frames as the agent ([#3066](https://github.com/intent-hq/intentd/pull/3066))
- *(remote)* Private temp folder and attachments for remote agents ([#3065](https://github.com/intent-hq/intentd/pull/3065))


## [0.11.133] - 2026-11-05

### 🐛 Bug Fixes

- *(acp)* Report earlier ws.* call outcomes when a workspace_api script fails ([#3052](https://github.com/intent-hq/intentd/pull/3052))
- *(remote)* Give remote agents the same workspace_api reference as local ones ([#3058](https://github.com/intent-hq/intentd/pull/3058))
- *(remote)* Forward remote agents' backend-data calls and placement help ([#3059](https://github.com/intent-hq/intentd/pull/3059))
- *(remote)* Forward remote agents' hooks, questions, browser and desktop calls ([#3060](https://github.com/intent-hq/intentd/pull/3060))
- *(remote)* Check out a remote agent's submodules on the machine and push them back ([#3062](https://github.com/intent-hq/intentd/pull/3062))


## [0.11.132] - 2026-11-05

### 🐛 Bug Fixes

- *(remote)* Pin a remote agent's submodules and serve module git sessions ([#3057](https://github.com/intent-hq/intentd/pull/3057))


## [0.11.131] - 2026-11-05

### 🐛 Bug Fixes

- Use "run agents" wording in the app guide and machine-revoked error ([#3051](https://github.com/intent-hq/intentd/pull/3051))
- Let remote agents set the workspace title, their name and status, and propose siblings ([#3054](https://github.com/intent-hq/intentd/pull/3054))


## [0.11.130] - 2026-11-05

### 🐛 Bug Fixes

- *(remote)* Report switched-off providers as disabled in model-unavailable ([#3050](https://github.com/intent-hq/intentd/pull/3050))


## [0.11.129] - 2026-11-05

### 🚀 Features

- Streamline Developer and default delegation to general agents ([#2840](https://github.com/intent-hq/intentd/pull/2840))

### 📚 Documentation

- Describe workspace picker refinements ([#3048](https://github.com/intent-hq/intentd/pull/3048))


## [0.11.128] - 2026-11-04

### 🐛 Bug Fixes

- *(transfer)* Export named workspace-wide discussions ([#3045](https://github.com/intent-hq/intentd/pull/3045))
- *(acp)* Give specialist, settings and bulk-op proposal cards unique ids ([#3043](https://github.com/intent-hq/intentd/pull/3043))
- Keep a stopped remote agent's late exit record off its relaunch ([#3044](https://github.com/intent-hq/intentd/pull/3044))


## [0.11.127] - 2026-11-04

### 🐛 Bug Fixes

- Describe the Machines list in the assistant guide and rename the Settings: Devices UI target ([#3032](https://github.com/intent-hq/intentd/pull/3032))
- *(executor)* Push a fresh capabilities report when enabled providers change ([#3040](https://github.com/intent-hq/intentd/pull/3040))


## [0.11.126] - 2026-11-04

### 🐛 Bug Fixes

- *(search)* Page search.notes within the read payload budget ([#3033](https://github.com/intent-hq/intentd/pull/3033))
- *(core)* Keep a single huge chat message under the page budget ([#3037](https://github.com/intent-hq/intentd/pull/3037))


## [0.11.125] - 2026-11-04

### 🐛 Bug Fixes

- Page the task.subscribe snapshot through a paged task.list ([#3029](https://github.com/intent-hq/intentd/pull/3029))
- Page agent.listUserMessages by default under the 500 KiB budget ([#3031](https://github.com/intent-hq/intentd/pull/3031))
- Tighten file.placeAttachment sourcePath and MCP bridge admission ([#3034](https://github.com/intent-hq/intentd/pull/3034))


## [0.11.124] - 2026-11-04

### 🚀 Features

- *(harness)* Steer scratch files to the agent's private TMPDIR (harness 3.7) ([#3022](https://github.com/intent-hq/intentd/pull/3022))

### 🐛 Bug Fixes

- *(core)* Fit slim conversation pages in the 500 KiB frame budget ([#3025](https://github.com/intent-hq/intentd/pull/3025))

### 🔧 Refactor

- Make cheap agent-session lookups the default ([#3021](https://github.com/intent-hq/intentd/pull/3021))

### 📚 Documentation

- *(assistant-guide)* Describe sign-in codes and lasting browser sessions ([#3024](https://github.com/intent-hq/intentd/pull/3024))


## [0.11.123] - 2026-11-04

### 📚 Documentation

- *(assistant-guide)* Mention the web build's experimental notice ([#3019](https://github.com/intent-hq/intentd/pull/3019))


## [0.11.122] - 2026-11-04

### 🚀 Features

- *(acp)* Give each agent launch its own TMPDIR ([#3011](https://github.com/intent-hq/intentd/pull/3011))
- Run remote agents' saved scripts on their machine from the backend (remoteScripts, part 2) ([#3005](https://github.com/intent-hq/intentd/pull/3005))

### 🐛 Bug Fixes

- *(skills)* Warn about each skill name collision once per daemon run ([#3014](https://github.com/intent-hq/intentd/pull/3014))
- *(agents)* Leave signed-out or disabled providers pending on unattended resume ([#3013](https://github.com/intent-hq/intentd/pull/3013))
- *(agents)* Delegated agents inherit their creator's provider ([#3016](https://github.com/intent-hq/intentd/pull/3016))


## [0.11.121] - 2026-11-04

### 🐛 Bug Fixes

- Bound git.diffs and git.branchDiff reads under the 500 KiB budget ([#3015](https://github.com/intent-hq/intentd/pull/3015))
- Push remote agents' work before the machine's links close on shutdown ([#3002](https://github.com/intent-hq/intentd/pull/3002))


## [0.11.120] - 2026-11-03

### 🚀 Features

- *(terminal)* Report the foreground program on terminal.list and terminal:process ([#3010](https://github.com/intent-hq/intentd/pull/3010))

### ⚡ Performance

- *(agents)* Read agent_ops session metadata without the transcript ([#3001](https://github.com/intent-hq/intentd/pull/3001))


## [0.11.119] - 2026-11-03

### 🐛 Bug Fixes

- *(acp)* Give workspace-create cards unique ids and link them to the created workspace ([#3007](https://github.com/intent-hq/intentd/pull/3007))
- Durable final stop for remote agents: push, then remove the checkout ([#2998](https://github.com/intent-hq/intentd/pull/2998))


## [0.11.118] - 2026-11-03

### 🚀 Features

- Saved-script frames and machine runs for remote agents (nodeProtocol 8, part 1) ([#3004](https://github.com/intent-hq/intentd/pull/3004))

### 🐛 Bug Fixes

- Agent.delete stops the agent's runtime before removing its rows ([#3000](https://github.com/intent-hq/intentd/pull/3000))


## [0.11.117] - 2026-11-03

### 🚀 Features

- *(remote)* Sub-agents of remote agents inherit the machine; read-only workspace details ([#2999](https://github.com/intent-hq/intentd/pull/2999))


## [0.11.116] - 2026-11-03

### 🐛 Bug Fixes

- Bound file, blob and asset reads under the 500 KiB budget ([#2993](https://github.com/intent-hq/intentd/pull/2993))
- Bound note and comment reads under the 500 KiB budget ([#2991](https://github.com/intent-hq/intentd/pull/2991))


## [0.11.115] - 2026-11-03

### 🚀 Features

- Capture executor-link traffic for the owner ([#2992](https://github.com/intent-hq/intentd/pull/2992))

### 🐛 Bug Fixes

- Bound script, terminal and hook reads under the 500 KiB budget ([#2978](https://github.com/intent-hq/intentd/pull/2978))

### 📚 Documentation

- *(assistant-guide)* Describe GitLab as a supported forge ([#2996](https://github.com/intent-hq/intentd/pull/2996))
- *(assistant-guide)* Cover running Intent in a browser with @intent-hq/web ([#2997](https://github.com/intent-hq/intentd/pull/2997))

### ⚡ Performance

- *(agents)* Start turns without loading the full transcript ([#2994](https://github.com/intent-hq/intentd/pull/2994))


## [0.11.114] - 2026-11-03

### 🚀 Features

- *(workspace)* Accept a remote placement for workspace.create's initial agent ([#2982](https://github.com/intent-hq/intentd/pull/2982))

### 🐛 Bug Fixes

- Bind the git connection before a remote launch can check out ([#2986](https://github.com/intent-hq/intentd/pull/2986))
- *(providers)* Omit host profile names from a guest's providers.catalog ([#2990](https://github.com/intent-hq/intentd/pull/2990))
- Page specialist, rules and skill lists by default ([#2976](https://github.com/intent-hq/intentd/pull/2976))
- Bound GitHub and Linear proxy reads under the 500 KiB budget ([#2975](https://github.com/intent-hq/intentd/pull/2975))
- Bound workspace and agent lists, queues, sessions and diagnostics ([#2979](https://github.com/intent-hq/intentd/pull/2979))

### 📚 Documentation

- *(guide)* Note that guests see agents without the host's profile names ([#2985](https://github.com/intent-hq/intentd/pull/2985))
- *(guide)* Explain leaving a shared workspace from the workspace menu ([#2987](https://github.com/intent-hq/intentd/pull/2987))

### ⚡ Performance

- *(agents)* Check first-turn naming without loading the full transcript ([#2988](https://github.com/intent-hq/intentd/pull/2988))


## [0.11.113] - 2026-11-03

### 🚀 Features

- Report executor-run agents' memory and connected-daemon counts ([#2980](https://github.com/intent-hq/intentd/pull/2980))

### 🐛 Bug Fixes

- Bound search, event and discussion reads under the 500 KiB budget ([#2977](https://github.com/intent-hq/intentd/pull/2977))
- Require a connected owner forge to create or redeem invites ([#2974](https://github.com/intent-hq/intentd/pull/2974))
- Run workspace setup scripts with the enhanced PATH ([#2983](https://github.com/intent-hq/intentd/pull/2983))


## [0.11.112] - 2026-11-03

### 🐛 Bug Fixes

- *(workspace-status)* Any merge-queued PR wins the displayStatus PR rung ([#2972](https://github.com/intent-hq/intentd/pull/2972))
- *(intentd)* Run every hook ws.* call as the owning agent ([#2965](https://github.com/intent-hq/intentd/pull/2965))
- *(rpc_profile)* Budget agent.dismissQuestions / agent.queueMessage on the per-method tier ([#2960](https://github.com/intent-hq/intentd/pull/2960))
- *(agents)* Refuse user retire of the last top-level agent ([#2963](https://github.com/intent-hq/intentd/pull/2963))

### 📚 Documentation

- *(guide)* Note the same-provider Retry on the usage-limit banner ([#2959](https://github.com/intent-hq/intentd/pull/2959))
- Update new workspace form guide ([#2969](https://github.com/intent-hq/intentd/pull/2969))
- *(guide)* Describe Update for outdated Claude Code CLI ([#2970](https://github.com/intent-hq/intentd/pull/2970))

### 🧪 Testing

- Keep ratchet lint baselines in one file per crate ([#2971](https://github.com/intent-hq/intentd/pull/2971))
- Replace the last four elapsed-time assertions with timing-free checks ([#2962](https://github.com/intent-hq/intentd/pull/2962))


## [0.11.111] - 2026-11-02

### 📚 Documentation

- Explain workspace sidebar controls and unread dots ([#2967](https://github.com/intent-hq/intentd/pull/2967))


## [0.11.110] - 2026-11-02

### 🚀 Features

- *(remote)* Remote-compatible profiles and model switching for remote agents ([#2961](https://github.com/intent-hq/intentd/pull/2961))


## [0.11.109] - 2026-11-02

### 🐛 Bug Fixes

- *(remote)* Fail over a remote agent only to a backup its machine can run ([#2957](https://github.com/intent-hq/intentd/pull/2957))


## [0.11.108] - 2026-11-02

### 🚀 Features

- *(harness)* Steer long-running work to Intent scripts (harness 3.6) ([#2955](https://github.com/intent-hq/intentd/pull/2955))

### 🐛 Bug Fixes

- Keep placement fields on agent list rows and announce isolation changes ([#2956](https://github.com/intent-hq/intentd/pull/2956))

### 📚 Documentation

- *(assistant-guide)* Browser access now lives under Settings > Mobile ([#2954](https://github.com/intent-hq/intentd/pull/2954))

### 🧪 Testing

- Replace elapsed-time assertions in core crates with timing-free checks ([#2948](https://github.com/intent-hq/intentd/pull/2948))
- *(intentd)* Replace elapsed-time assertions with timing-free checks ([#2947](https://github.com/intent-hq/intentd/pull/2947))
- Sweep every read RPC against a large state with a 500 KiB budget ([#2950](https://github.com/intent-hq/intentd/pull/2950))


## [0.11.107] - 2026-11-02

### 🚀 Features

- Cap and page agent.getMessageBlock, regenerate by block reference ([#2949](https://github.com/intent-hq/intentd/pull/2949))

### 🐛 Bug Fixes

- *(agents)* Refuse self-retire of the last top-level agent ([#2951](https://github.com/intent-hq/intentd/pull/2951))

### 🧪 Testing

- *(sitter)* Replace elapsed-time assertions with timing-free checks ([#2946](https://github.com/intent-hq/intentd/pull/2946))
- *(services)* Replace elapsed-time assertions with timing-free checks ([#2945](https://github.com/intent-hq/intentd/pull/2945))


## [0.11.106] - 2026-11-02

### 📚 Documentation

- *(assistant-guide)* Describe Browser access from the desktop app ([#2944](https://github.com/intent-hq/intentd/pull/2944))


## [0.11.105] - 2026-11-02

### 🚀 Features

- Remove git and PR instructions and tools in plain-folder workspaces ([#2929](https://github.com/intent-hq/intentd/pull/2929))
- *(agents)* Persist a per-agent sidebar pin ([#2938](https://github.com/intent-hq/intentd/pull/2938))

### 🐛 Bug Fixes

- *(pr-monitor)* Verify an unmergeable queue entry before fixing the branch ([#2942](https://github.com/intent-hq/intentd/pull/2942))

### 🧪 Testing

- Lint and replace elapsed-time assertions in tests ([#2941](https://github.com/intent-hq/intentd/pull/2941))


## [0.11.104] - 2026-11-02

### 🚀 Features

- Daemon-to-daemon remote agents ([#2910](https://github.com/intent-hq/intentd/pull/2910))

### 📚 Documentation

- *(guide)* Describe the renamed New Workspace source tabs ([#2926](https://github.com/intent-hq/intentd/pull/2926))

### 🧪 Testing

- Refuse out-of-range PR monitor test overrides ([#2937](https://github.com/intent-hq/intentd/pull/2937))


## [0.11.103] - 2026-11-02

### 🐛 Bug Fixes

- *(agent)* Project listUserMessages metadata and add newest-first paging ([#2928](https://github.com/intent-hq/intentd/pull/2928))
- *(intentd)* Defer the retention loop's first tick so shutdown never waits on a startup vacuum chunk ([#2924](https://github.com/intent-hq/intentd/pull/2924))

### 🧪 Testing

- Make three daemon tests independent of runner speed ([#2925](https://github.com/intent-hq/intentd/pull/2925))
- Refuse PR monitor debounce overrides below the floor ([#2923](https://github.com/intent-hq/intentd/pull/2923))


## [0.11.102] - 2026-11-01

### 🐛 Bug Fixes

- *(agent-queue)* Reconcile durable queues at shutdown so a cancelled write-through cannot lose a row ([#2918](https://github.com/intent-hq/intentd/pull/2918))


## [0.11.101] - 2026-11-01

### 🐛 Bug Fixes

- *(pr-monitor)* Wake when a queued PR's merge-queue entry turns unmergeable ([#2915](https://github.com/intent-hq/intentd/pull/2915))

### 🧪 Testing

- Drive attachment reclaim test expiry with the paused clock ([#2917](https://github.com/intent-hq/intentd/pull/2917))


## [0.11.100] - 2026-11-01

### 📚 Documentation

- *(guide)* Mention the Workspace purged pill on archived rows ([#2907](https://github.com/intent-hq/intentd/pull/2907))

### 🧪 Testing

- *(services)* Split two callback-delivery loop tests into per-mode cases ([#2909](https://github.com/intent-hq/intentd/pull/2909))


## [0.11.99] - 2026-11-01

### 🚀 Features

- Suppress git events and PR monitoring in plain-folder workspaces ([#2902](https://github.com/intent-hq/intentd/pull/2902))


## [0.11.98] - 2026-11-01

### 🚀 Features

- Plain-folder workspaces — persisted field and create path ([#2883](https://github.com/intent-hq/intentd/pull/2883))


## [0.11.97] - 2026-11-01

### 🐛 Bug Fixes

- *(pr-monitor)* Poll a monitored PR as soon as another read sees it move ([#2891](https://github.com/intent-hq/intentd/pull/2891))
- *(pr-monitor)* Replace a queued PR monitor wake instead of stacking a stale one ([#2897](https://github.com/intent-hq/intentd/pull/2897))

### 🧪 Testing

- *(services)* Fix two timing-flaky intent-services tests ([#2895](https://github.com/intent-hq/intentd/pull/2895))


## [0.11.96] - 2026-10-31

### 🐛 Bug Fixes

- *(services)* Name the stderr capture dir when the settle bound expires ([#2893](https://github.com/intent-hq/intentd/pull/2893))

### 🧪 Testing

- Report held settings gates when the GitLab ABA settings.update stalls ([#2898](https://github.com/intent-hq/intentd/pull/2898))


## [0.11.95] - 2026-10-31

### 📚 Documentation

- Record Set aside alpha availability ([#2892](https://github.com/intent-hq/intentd/pull/2892))


## [0.11.94] - 2026-10-31

### 🐛 Bug Fixes

- *(acp)* Fail requests registered after agent stdout EOF immediately ([#2879](https://github.com/intent-hq/intentd/pull/2879))


## [0.11.93] - 2026-10-31

### 🚀 Features

- *(pr-monitor)* Name the head commit in every PR monitor checklist ([#2889](https://github.com/intent-hq/intentd/pull/2889))
- *(acp)* Add ws.app.workspaces.search for the Assistant workspace ([#2874](https://github.com/intent-hq/intentd/pull/2874))

### 🐛 Bug Fixes

- *(settings)* Mark which settings chat cards may change (proposable) ([#2886](https://github.com/intent-hq/intentd/pull/2886))

### 📚 Documentation

- *(guide)* Note Disable auto-archive shows only while auto-archive is on ([#2868](https://github.com/intent-hq/intentd/pull/2868))
- *(browser)* Describe the idle hidden-tab rate as throttled and uneven ([#2869](https://github.com/intent-hq/intentd/pull/2869))

### 🧪 Testing

- *(runtime)* Wait for running before the shutdown sweep in shutdown_pty_sessions_stops_scripts_and_kills_all_ptys ([#2876](https://github.com/intent-hq/intentd/pull/2876))
- *(services)* Wait for saved completion watches in idle_three_cycle_does_not_defer ([#2885](https://github.com/intent-hq/intentd/pull/2885))
- *(intentd)* Share the id-correlating UDS reply reader across e2e helpers ([#2881](https://github.com/intent-hq/intentd/pull/2881))


## [0.11.92] - 2026-10-31

### 🐛 Bug Fixes

- *(providers)* Clear shared quota state when a provider configuration is edited ([#2878](https://github.com/intent-hq/intentd/pull/2878))

### 🧪 Testing

- *(lint)* Fail when AGENTS.md crate layout or lint table drifts ([#2875](https://github.com/intent-hq/intentd/pull/2875))


## [0.11.91] - 2026-10-31

### 🧪 Testing

- Report caller lines from assertion helpers and lint for track_caller ([#2850](https://github.com/intent-hq/intentd/pull/2850))
- *(intentd)* Correlate the shutdown reaper's UDS reply by id ([#2870](https://github.com/intent-hq/intentd/pull/2870))


## [0.11.90] - 2026-10-31

### 🚀 Features

- *(acp)* Add ws.crossWorkspace.search across sibling workspaces ([#2865](https://github.com/intent-hq/intentd/pull/2865))

### 📚 Documentation

- *(guide)* Describe guided provider-profile setup ([#2862](https://github.com/intent-hq/intentd/pull/2862))

### 🧪 Testing

- *(runtime)* Wait for the recorded pty in service_pty_is_released_after_its_supervisor_settles ([#2867](https://github.com/intent-hq/intentd/pull/2867))
- *(services)* Make migrate_queue_rearms_hold_timers_for_target independent of setup time ([#2866](https://github.com/intent-hq/intentd/pull/2866))


## [0.11.89] - 2026-10-31

### 🚀 Features

- *(providers)* Return profile folder paths unmasked ([#2848](https://github.com/intent-hq/intentd/pull/2848))

### 🐛 Bug Fixes

- *(services)* Keep workspace.create poll frames off the debug stack ([#2860](https://github.com/intent-hq/intentd/pull/2860))

### 🔧 Refactor

- Share one token reader across intentd source lints ([#2855](https://github.com/intent-hq/intentd/pull/2855))

### ⚡ Performance

- *(services)* Store the execution_call inner future once and budget workspace.create ([#2847](https://github.com/intent-hq/intentd/pull/2847))


## [0.11.88] - 2026-10-31

### 🐛 Bug Fixes

- *(selection)* Report invalid remote names with the right error ([#2854](https://github.com/intent-hq/intentd/pull/2854))

### 📚 Documentation

- *(guide)* Mention the Assistant sidebar New chat action ([#2836](https://github.com/intent-hq/intentd/pull/2836))


## [0.11.87] - 2026-10-31

### 🔧 Refactor

- *(transport)* Let client.hello take its client id from the reservation ([#2835](https://github.com/intent-hq/intentd/pull/2835))

### 📚 Documentation

- *(assistant-guide)* Drop guide text and pointers for code that is not in the app ([#2849](https://github.com/intent-hq/intentd/pull/2849))


## [0.11.86] - 2026-10-30

### 🐛 Bug Fixes

- Refresh remote base before creating local workspaces ([#2841](https://github.com/intent-hq/intentd/pull/2841))

### 📚 Documentation

- Describe personal workspace Set aside controls ([#2845](https://github.com/intent-hq/intentd/pull/2845))


## [0.11.85] - 2026-10-30

### 📚 Documentation

- Explain sidebar multi-pane selection ([#2839](https://github.com/intent-hq/intentd/pull/2839))


## [0.11.84] - 2026-10-30

### 📚 Documentation

- *(app-guide)* Explain how to turn on secret requests ([#2833](https://github.com/intent-hq/intentd/pull/2833))


## [0.11.83] - 2026-10-30

### 🚀 Features

- Per-workspace auto-archive opt-out ([#2825](https://github.com/intent-hq/intentd/pull/2825))

### 🐛 Bug Fixes

- *(selection)* Free the operation lane before a public reply is sent ([#2824](https://github.com/intent-hq/intentd/pull/2824))

### 🔧 Refactor

- *(transport)* Require a binding reservation to bind a browser host ([#2823](https://github.com/intent-hq/intentd/pull/2823))

### 📚 Documentation

- Point the startup-progress guide sources at the connection-layer files ([#2831](https://github.com/intent-hq/intentd/pull/2831))
- *(browser)* State full frame rate during agent use ([#2830](https://github.com/intent-hq/intentd/pull/2830))

### 🧪 Testing

- *(core)* Split repo-slug fold lint at top-level && / || operands ([#2822](https://github.com/intent-hq/intentd/pull/2822))


## [0.11.82] - 2026-10-30

### 🧪 Testing

- Prove no secret value survives any agent-facing egress ([#2827](https://github.com/intent-hq/intentd/pull/2827))


## [0.11.81] - 2026-10-30

### 🐛 Bug Fixes

- *(agent)* Redrive a prompt the provider cancelled before any output ([#2817](https://github.com/intent-hq/intentd/pull/2817))
- Resolve card-applied proposals inside workspace.create ([#2819](https://github.com/intent-hq/intentd/pull/2819))


## [0.11.80] - 2026-10-30

### 🚀 Features

- Surface pending secret requests and advertise secretRequests ([#2813](https://github.com/intent-hq/intentd/pull/2813))

### 🐛 Bug Fixes

- *(services)* Stop the native review monitor from refusing stage checks ([#2815](https://github.com/intent-hq/intentd/pull/2815))
- Bump Codex ACP fallback to v2.5.0 ([#2818](https://github.com/intent-hq/intentd/pull/2818))


## [0.11.79] - 2026-10-30

### 🐛 Bug Fixes

- *(workspace)* Auto-purge lets merged PRs cover nested unpushed commits ([#2814](https://github.com/intent-hq/intentd/pull/2814))
- *(js)* Refuse values JSON cannot represent at the host() bridge ([#2811](https://github.com/intent-hq/intentd/pull/2811))

### 📚 Documentation

- *(app-guide)* Describe which agent the Home preview opens ([#2812](https://github.com/intent-hq/intentd/pull/2812))


## [0.11.78] - 2026-10-30

### 🚀 Features

- Let agents request memory-held secrets for ws.host.exec ([#2804](https://github.com/intent-hq/intentd/pull/2804))

### 🐛 Bug Fixes

- *(workspace)* Auto-archive merged-PR workspaces after the branch is pruned ([#2810](https://github.com/intent-hq/intentd/pull/2810))
- *(browser)* Rehome tabs stranded under a device's superseded client id ([#2799](https://github.com/intent-hq/intentd/pull/2799))
- Enforce disabled providers for quick actions ([#2806](https://github.com/intent-hq/intentd/pull/2806))


## [0.11.77] - 2026-10-30

### 🧪 Testing

- *(services)* Isolate tests from the user's ~/intent ([#2790](https://github.com/intent-hq/intentd/pull/2790))


## [0.11.76] - 2026-10-29

### 🚀 Features

- Guide visual authoring with screenshot feedback ([#2611](https://github.com/intent-hq/intentd/pull/2611))

### 🐛 Bug Fixes

- *(sourcecontrol)* Scope PR discovery to the repository owner's heads ([#2801](https://github.com/intent-hq/intentd/pull/2801))
- *(acp)* Add a line-bounded ws.note.read so large notes can be read without OOM ([#2800](https://github.com/intent-hq/intentd/pull/2800))

### 📚 Documentation

- Explain workspace sidebar tabs and previews ([#2783](https://github.com/intent-hq/intentd/pull/2783))

### 🧪 Testing

- *(store)* Await cancelled renewal release before opening the doctor observer ([#2803](https://github.com/intent-hq/intentd/pull/2803))


## [0.11.75] - 2026-10-29

### 🧪 Testing

- Drain orphan fixture stderr before the cleanup report ([#2796](https://github.com/intent-hq/intentd/pull/2796))


## [0.11.74] - 2026-10-29

### 🐛 Bug Fixes

- *(workspace)* Default auto-archive to off and skip workspaces with local git work ([#2795](https://github.com/intent-hq/intentd/pull/2795))

### 🧪 Testing

- *(desktop)* Wait for the native end call in the watchdog lifecycle test ([#2794](https://github.com/intent-hq/intentd/pull/2794))


## [0.11.73] - 2026-10-29

### 🔧 Refactor

- Remove unused provider access-token settings ([#2751](https://github.com/intent-hq/intentd/pull/2751))


## [0.11.72] - 2026-10-29

### 🚀 Features

- *(browser)* Report the routed client as target on workspace.getBrowserClient ([#2788](https://github.com/intent-hq/intentd/pull/2788))

### 🐛 Bug Fixes

- *(models)* Report warningKind for missing CLI and npx on models.list ([#2787](https://github.com/intent-hq/intentd/pull/2787))
- *(test)* Await one-off settlement before listing in out-of-band kill e2e ([#2785](https://github.com/intent-hq/intentd/pull/2785))


## [0.11.71] - 2026-10-28

### 📚 Documentation

- *(assistant-guide)* Describe the primary client in the workspace menu ([#2778](https://github.com/intent-hq/intentd/pull/2778))


## [0.11.70] - 2026-10-28

### 🧪 Testing

- Verify four protocol fixture copies with the shared lock tool ([#2774](https://github.com/intent-hq/intentd/pull/2774))


## [0.11.69] - 2026-10-28

### 🚀 Features

- Persist and serve Workspace.label ([#2760](https://github.com/intent-hq/intentd/pull/2760))


## [0.11.68] - 2026-10-28

### 📚 Documentation

- Explain local HTTP browsing on iOS ([#2691](https://github.com/intent-hq/intentd/pull/2691))


## [0.11.67] - 2026-10-28

### ⚙️ Miscellaneous Tasks

- *(acp)* Win back room in the condensed ws.* prompt reference ([#2770](https://github.com/intent-hq/intentd/pull/2770))


## [0.11.66] - 2026-10-27

### 🔧 Refactor

- *(services)* Move runtime into intent-svc-runtime ([#2767](https://github.com/intent-hq/intentd/pull/2767))

### 📚 Documentation

- Describe Multiplayer as always on in the assistant guide ([#2753](https://github.com/intent-hq/intentd/pull/2753))


## [0.11.65] - 2026-10-27

### 🧪 Testing

- *(services)* Prepare runtime-side tests for the runtime crate move ([#2761](https://github.com/intent-hq/intentd/pull/2761))


## [0.11.64] - 2026-10-27

### 🚀 Features

- Teach agents to link other workspaces instead of naming their IDs ([#2754](https://github.com/intent-hq/intentd/pull/2754))
- Auto-archive idle workspaces and purge archived folders ([#2756](https://github.com/intent-hq/intentd/pull/2756))

### 🧪 Testing

- *(transport)* Run the shared browser-routing cases against the router ([#2752](https://github.com/intent-hq/intentd/pull/2752))


## [0.11.63] - 2026-10-27

### 🚀 Features

- *(browser)* Add ws.browser.clients() to show live client connections and routes ([#2749](https://github.com/intent-hq/intentd/pull/2749))


## [0.11.62] - 2026-10-27

### 🐛 Bug Fixes

- *(pr-monitor)* Report GitHub's updatedAt for monitor-only PR pool entries ([#2745](https://github.com/intent-hq/intentd/pull/2745))


## [0.11.61] - 2026-10-27

### 🧪 Testing

- *(services)* Run core agent/watch tests against a runtime test double ([#2736](https://github.com/intent-hq/intentd/pull/2736))


## [0.11.60] - 2026-10-27

### 🚀 Features

- *(desktop)* Accept windowId targets and add focusWindow ([#2734](https://github.com/intent-hq/intentd/pull/2734))

### 🐛 Bug Fixes

- Bump Codex ACP fallback to v2.3.0 ([#2739](https://github.com/intent-hq/intentd/pull/2739))
- *(transport)* Route unpinned browser.exec to the client's newest connection ([#2733](https://github.com/intent-hq/intentd/pull/2733))

### 🧪 Testing

- *(pr-monitor)* Check every optional saved field survives an upgrade ([#2735](https://github.com/intent-hq/intentd/pull/2735))


## [0.11.59] - 2026-10-27

### 🧪 Testing

- *(core)* Lint against hard-coded current harness version literals ([#2726](https://github.com/intent-hq/intentd/pull/2726))


## [0.11.58] - 2026-10-26

### 🚀 Features

- *(discussions)* Add workspace-wide creation and role management ([#2616](https://github.com/intent-hq/intentd/pull/2616))


## [0.11.57] - 2026-10-26

### 🔧 Refactor

- *(services)* Gather runtime-dependent core tests beside the runtime ([#2730](https://github.com/intent-hq/intentd/pull/2730))


## [0.11.56] - 2026-10-26

### 🔧 Refactor

- *(services)* Route remaining runtime calls through ports before the crate move ([#2728](https://github.com/intent-hq/intentd/pull/2728))


## [0.11.55] - 2026-10-26

### 🔧 Refactor

- *(services)* Route runtime through public core accessors ([#2719](https://github.com/intent-hq/intentd/pull/2719))
- *(core)* Define harness guidance version sets in intent-core ([#2717](https://github.com/intent-hq/intentd/pull/2717))

### 📚 Documentation

- *(guide)* Describe the pinned Default profile in Settings → Providers ([#2718](https://github.com/intent-hq/intentd/pull/2718))


## [0.11.54] - 2026-10-26

### 🐛 Bug Fixes

- *(agent)* Attach context notes by reference instead of inlining images ([#2710](https://github.com/intent-hq/intentd/pull/2710))

### 🔧 Refactor

- *(services)* Cut remaining lifecycle references into runtime ([#2714](https://github.com/intent-hq/intentd/pull/2714))


## [0.11.53] - 2026-10-26

### 🔧 Refactor

- *(services)* Cut agent-side inbound references into runtime ([#2712](https://github.com/intent-hq/intentd/pull/2712))


## [0.11.52] - 2026-10-26

### 🔧 Refactor

- *(services)* Add an agent-wake port for runtime ([#2707](https://github.com/intent-hq/intentd/pull/2707))


## [0.11.51] - 2026-10-26

### 🔧 Refactor

- *(core)* Build Workspace rows with a shared Default ([#2699](https://github.com/intent-hq/intentd/pull/2699))


## [0.11.50] - 2026-10-26

### 🚀 Features

- *(pr-monitor)* Report every new review and which commit it covers ([#2695](https://github.com/intent-hq/intentd/pull/2695))

### 🐛 Bug Fixes

- *(harness)* Stop duplicating the workspace block for default agents ([#2698](https://github.com/intent-hq/intentd/pull/2698))

### 🔧 Refactor

- *(services)* Route scripts and hooks through a runtime port ([#2697](https://github.com/intent-hq/intentd/pull/2697))
- *(services)* Route terminals and browser tabs through the runtime port ([#2702](https://github.com/intent-hq/intentd/pull/2702))


## [0.11.49] - 2026-10-26

### 🐛 Bug Fixes

- *(mcp)* State when ws.pr.unmonitor may stop a monitor in its summary ([#2694](https://github.com/intent-hq/intentd/pull/2694))
- Bump claude-agent-acp pin to v0.95.0 ([#2543](https://github.com/intent-hq/intentd/pull/2543))


## [0.11.48] - 2026-10-26

### 🚀 Features

- *(workspace)* Add backgroundTasksRunning flag for agent background tasks ([#2688](https://github.com/intent-hq/intentd/pull/2688))

### 🧪 Testing

- *(catalog)* Freeze protocol methods with a golden name list ([#2692](https://github.com/intent-hq/intentd/pull/2692))
- Own every e2e daemon through GuardedChild so none outlives its test ([#2689](https://github.com/intent-hq/intentd/pull/2689))


## [0.11.47] - 2026-10-25

### 🚀 Features

- Add consented desktop control sessions and agent API ([#2245](https://github.com/intent-hq/intentd/pull/2245))

### 🐛 Bug Fixes

- *(workspace-api)* Keep large-note reads and committed writes within the script heap ([#2685](https://github.com/intent-hq/intentd/pull/2685))


## [0.11.46] - 2026-10-25

### 🚀 Features

- Add the Retired workspace state and workspace.retire ([#2605](https://github.com/intent-hq/intentd/pull/2605))

### 🔧 Refactor

- *(services)* Add a feature port registry and startup check ([#2682](https://github.com/intent-hq/intentd/pull/2682))

### 🧪 Testing

- *(intent-services)* Put every 64-record budget control on one load-proof script budget ([#2686](https://github.com/intent-hq/intentd/pull/2686))


## [0.11.45] - 2026-10-25

### 🐛 Bug Fixes

- *(notes)* Serialize metadata writes on the note write lane ([#2683](https://github.com/intent-hq/intentd/pull/2683))

### 🧪 Testing

- *(intent-services)* Give the 64-record quota controls a load-proof script budget ([#2669](https://github.com/intent-hq/intentd/pull/2669))


## [0.11.44] - 2026-10-25

### 🚀 Features

- Refresh PR state when agents go idle ([#2665](https://github.com/intent-hq/intentd/pull/2665))
- *(agents)* Include nameExplicitlySet in agent:renamed events ([#2668](https://github.com/intent-hq/intentd/pull/2668))
- *(agents)* Report persisted nameExplicitlySet on name-bearing agent:updated ([#2677](https://github.com/intent-hq/intentd/pull/2677))

### 🔧 Refactor

- *(services)* Move workspace transfer into intent-svc-transfer ([#2660](https://github.com/intent-hq/intentd/pull/2660))
- *(notes)* Require the note write lock to save note content ([#2673](https://github.com/intent-hq/intentd/pull/2673))
- *(services)* Add the intent-app composition root ([#2675](https://github.com/intent-hq/intentd/pull/2675))

### 🧪 Testing

- *(events)* Make the live watch wait the default and lint the settle-only one ([#2671](https://github.com/intent-hq/intentd/pull/2671))
- Stop sitter fake daemons leaking past their tests ([#2667](https://github.com/intent-hq/intentd/pull/2667))
- Catch fixed test waits held in consts and lets ([#2663](https://github.com/intent-hq/intentd/pull/2663))
- Pin hermetic test daemons to resume-on-start off ([#2672](https://github.com/intent-hq/intentd/pull/2672))


## [0.11.43] - 2026-10-25

### 🐛 Bug Fixes

- *(store)* Retry write-pool acquire timeouts in delete sweeps ([#2658](https://github.com/intent-hq/intentd/pull/2658))


## [0.11.42] - 2026-10-25

### 🚀 Features

- *(scripts)* Arm a completion monitor when an agent starts a script ([#2617](https://github.com/intent-hq/intentd/pull/2617))

### 📚 Documentation

- *(guide)* Finished-agent toast skips the chat you're viewing ([#2654](https://github.com/intent-hq/intentd/pull/2654))

### 🧪 Testing

- *(intentd)* Wait for persisted idle before SIGKILL in codex effort e2e ([#2652](https://github.com/intent-hq/intentd/pull/2652))


## [0.11.41] - 2026-10-24

### 🐛 Bug Fixes

- *(notes)* Serialize content writes per note so parallel edits stop conflicting ([#2649](https://github.com/intent-hq/intentd/pull/2649))

### 🔧 Refactor

- *(services)* Expose a feature API and test-hooks feature ([#2650](https://github.com/intent-hq/intentd/pull/2650))

### 🧪 Testing

- *(intent-services)* Share the liveness budget with git-metadata event waits ([#2655](https://github.com/intent-hq/intentd/pull/2655))


## [0.11.40] - 2026-10-24

### 🚀 Features

- *(profiles)* Name and environment overrides for the Codex/Claude Code Default configuration ([#2640](https://github.com/intent-hq/intentd/pull/2640))

### 🐛 Bug Fixes

- Keep embedded arrows from ending a previewed prompts block ([#2625](https://github.com/intent-hq/intentd/pull/2625))

### 🧪 Testing

- *(intent-services)* Wait for live watches through a creation retry ([#2648](https://github.com/intent-hq/intentd/pull/2648))


## [0.11.39] - 2026-10-24

### 🚀 Features

- *(failover)* Share provider quota state across conversations ([#2624](https://github.com/intent-hq/intentd/pull/2624))
- *(workspace)* Add scriptsRunning flag and count script monitors as waiting ([#2637](https://github.com/intent-hq/intentd/pull/2637))

### 🔧 Refactor

- *(services)* Route workspace transfer through a feature port ([#2647](https://github.com/intent-hq/intentd/pull/2647))

### ⚡ Performance

- Shrink agent-turn poll frames to restore stack headroom ([#2642](https://github.com/intent-hq/intentd/pull/2642))

### ⚙️ Miscellaneous Tasks

- *(intentd)* Build integration tests as a few suite executables ([#2635](https://github.com/intent-hq/intentd/pull/2635))


## [0.11.38] - 2026-10-23

### 🐛 Bug Fixes

- *(agents)* Interrupt idle agents whose background workers a restart kills ([#2638](https://github.com/intent-hq/intentd/pull/2638))


## [0.11.37] - 2026-10-23

### 🚀 Features

- *(acp)* Lower agent IO priority and demote ephemeral adapter runs ([#2634](https://github.com/intent-hq/intentd/pull/2634))


## [0.11.36] - 2026-10-23

### 📚 Documentation

- *(guide)* Mention the in-app agent-finished notification ([#2629](https://github.com/intent-hq/intentd/pull/2629))

### 🧪 Testing

- Scale native request acquire and frame waits with the test timeout multiplier ([#2626](https://github.com/intent-hq/intentd/pull/2626))


## [0.11.35] - 2026-10-23

### 🐛 Bug Fixes

- Report skipped PR checks separately from passed ([#2623](https://github.com/intent-hq/intentd/pull/2623))
- *(store)* Create the database file before the write pool connects ([#2633](https://github.com/intent-hq/intentd/pull/2633))

### 📚 Documentation

- *(guide)* Drop the removed Collapse tool activity setting ([#2628](https://github.com/intent-hq/intentd/pull/2628))


## [0.11.34] - 2026-10-23

### 🐛 Bug Fixes

- *(pr-monitor)* Report merge-queue ejections on cheap polls ([#2622](https://github.com/intent-hq/intentd/pull/2622))


## [0.11.33] - 2026-10-23

### 🚀 Features

- *(sitter)* Send weekly/monthly/install flags and install age ([#2600](https://github.com/intent-hq/intentd/pull/2600))

### 🐛 Bug Fixes

- *(pr-monitor)* Ignore merge-queue ejections older than the current queue entry ([#2595](https://github.com/intent-hq/intentd/pull/2595))

### 🧪 Testing

- Classify every fixed test wait and empty the fixed-deadline baseline ([#2603](https://github.com/intent-hq/intentd/pull/2603))


## [0.11.32] - 2026-10-23

### 🐛 Bug Fixes

- *(history)* Tell replayed models the XML escaping is not part of the text ([#2614](https://github.com/intent-hq/intentd/pull/2614))

### 🧪 Testing

- Check the quota classifier against real ACP adapter errors ([#2612](https://github.com/intent-hq/intentd/pull/2612))


## [0.11.31] - 2026-10-23

### 🚀 Features

- *(pr-monitor)* Flag a PR head on which CI never started ([#2604](https://github.com/intent-hq/intentd/pull/2604))


## [0.11.30] - 2026-10-22

### 🚀 Features

- Add workspace discussions, agent messaging and guest roles ([#2432](https://github.com/intent-hq/intentd/pull/2432))


## [0.11.29] - 2026-10-22

### 🐛 Bug Fixes

- Treat Claude Code weekly/session limit errors as quota ([#7615](https://github.com/intent-hq/intentd/pull/7615)) ([#2607](https://github.com/intent-hq/intentd/pull/2607))

### 📚 Documentation

- *(browser)* Document background hosting and snapshot mount-on-demand ([#2541](https://github.com/intent-hq/intentd/pull/2541))


## [0.11.28] - 2026-10-22

### 🚀 Features

- Serve large notes truncated on request ([#2592](https://github.com/intent-hq/intentd/pull/2592))


## [0.11.27] - 2026-10-22

### 🚀 Features

- Provider profile order, backup flag and automatic quota failover ([#2581](https://github.com/intent-hq/intentd/pull/2581))


## [0.11.26] - 2026-10-22

### 🔧 Refactor

- Remove the unused note paging system ([#2588](https://github.com/intent-hq/intentd/pull/2588))


## [0.11.25] - 2026-10-22

### 🐛 Bug Fixes

- Log why repo-less PR reads are refused ([#2590](https://github.com/intent-hq/intentd/pull/2590))
- Deliver unsupported image attachments as retrievable files ([#2582](https://github.com/intent-hq/intentd/pull/2582))

### 📚 Documentation

- *(assistant-guide)* Describe provider profiles as a supported feature ([#2587](https://github.com/intent-hq/intentd/pull/2587))

### 🧪 Testing

- Bootstrap the transfer import contract DB once per worker ([#2589](https://github.com/intent-hq/intentd/pull/2589))


## [0.11.24] - 2026-10-22

### 🐛 Bug Fixes

- *(test)* Wait for durable idle before restart in assistant restart e2e ([#2585](https://github.com/intent-hq/intentd/pull/2585))

### 🧪 Testing

- Scale fixed test deadlines of 1s or more in the remaining crates ([#2583](https://github.com/intent-hq/intentd/pull/2583))


## [0.11.23] - 2026-10-21

### 🚀 Features

- *(sitter)* Check for updates through updates.intentapp.dev, once a day on stable ([#2566](https://github.com/intent-hq/intentd/pull/2566))
- Launch Intent's bundled Codex/Claude CLI when the installed one is too old ([#2567](https://github.com/intent-hq/intentd/pull/2567))

### 🐛 Bug Fixes

- *(test)* Gate LogCapture helper to unix for Windows clippy ([#2579](https://github.com/intent-hq/intentd/pull/2579))
- Clear daemon-raised provider-stall blockers after a later successful turn ([#2572](https://github.com/intent-hq/intentd/pull/2572))
- *(agents)* Keep idle agents with running background workers alive ([#2573](https://github.com/intent-hq/intentd/pull/2573))
- Pause worktree work for workspaces whose checkout folder is missing ([#2574](https://github.com/intent-hq/intentd/pull/2574))

### 📚 Documentation

- *(guide)* Describe provider background tasks in the chat card ([#2564](https://github.com/intent-hq/intentd/pull/2564))
- *(guide)* Document double-click opening in Home ([#2561](https://github.com/intent-hq/intentd/pull/2561))
- *(assistant-guide)* Idle agents with running background tasks stay open ([#2577](https://github.com/intent-hq/intentd/pull/2577))
- Explain safe return from raw Markdown ([#2394](https://github.com/intent-hq/intentd/pull/2394))

### 🧪 Testing

- *(intent-services)* Scale fixed test deadlines with the timeout multiplier ([#2568](https://github.com/intent-hq/intentd/pull/2568))
- Share a current Codex/Claude CLI version across test fixtures ([#2578](https://github.com/intent-hq/intentd/pull/2578))
- *(intentd)* Scale fixed test deadlines of 1s or more with the timeout multiplier ([#2576](https://github.com/intent-hq/intentd/pull/2576))


## [0.11.22] - 2026-10-21

### 🧪 Testing

- *(intent-services)* Wait for exec before judging fixture HOME ([#2563](https://github.com/intent-hq/intentd/pull/2563))
- Point fixture-test failures at make test-select ([#2565](https://github.com/intent-hq/intentd/pull/2565))


## [0.11.21] - 2026-10-21

### 🚀 Features

- Add qualified GitLab repository pages and child Git policy ([#2431](https://github.com/intent-hq/intentd/pull/2431))


## [0.11.20] - 2026-10-21

### 🚀 Features

- *(scripts)* Persist script output to disk with retention GC ([#2545](https://github.com/intent-hq/intentd/pull/2545))
- Observe and stop provider background workers (agent.workers) ([#2550](https://github.com/intent-hq/intentd/pull/2550))
- *(agents)* Ask Assistant chats to name themselves on the first turn ([#2558](https://github.com/intent-hq/intentd/pull/2558))

### 🐛 Bug Fixes

- *(services)* Resolve repo-less GitHub PR reads from fetch remotes ([#2552](https://github.com/intent-hq/intentd/pull/2552))
- Expect unused_mut on non-unix in script output store no_follow ([#2555](https://github.com/intent-hq/intentd/pull/2555))
- *(store)* Default new repository roots to never-saved selection ([#2559](https://github.com/intent-hq/intentd/pull/2559))
- *(git)* Stop history reads walking the whole first-parent chain ([#2560](https://github.com/intent-hq/intentd/pull/2560))
- *(intentd)* Pace incremental vacuum by time so it never stalls the write pool ([#2549](https://github.com/intent-hq/intentd/pull/2549))
- *(intentd)* Wait for running command scripts before a staged update restart ([#2533](https://github.com/intent-hq/intentd/pull/2533))
- Restore the Windows build on main ([#2556](https://github.com/intent-hq/intentd/pull/2556))

### 📚 Documentation

- *(assistant-guide)* Describe the Codex CLI Update toast action ([#2557](https://github.com/intent-hq/intentd/pull/2557))

### 🧪 Testing

- *(intent-services)* Give the Claude adapter contract a CI-sized startup budget ([#2548](https://github.com/intent-hq/intentd/pull/2548))
- Shared provider-installed helper and a no-provider-CLI test guard ([#2551](https://github.com/intent-hq/intentd/pull/2551))
- Lint fixed test deadlines that bypass the timeout multiplier ([#2531](https://github.com/intent-hq/intentd/pull/2531))


## [0.11.19] - 2026-10-20

### 🚀 Features

- *(pr)* Carry merge-queue position and time-to-merge estimate ([#2542](https://github.com/intent-hq/intentd/pull/2542))

### 📚 Documentation

- *(assistant-guide)* The proposal card no longer shows the agent setup ([#2538](https://github.com/intent-hq/intentd/pull/2538))


## [0.11.18] - 2026-10-20

### 🧪 Testing

- *(agents)* Budget the turn-start future sizes ([#2535](https://github.com/intent-hq/intentd/pull/2535))


## [0.11.17] - 2026-10-20

### 🐛 Bug Fixes

- *(pr)* Don't report a merged queue removal as mergeQueueEjection ([#2530](https://github.com/intent-hq/intentd/pull/2530))

### 📚 Documentation

- *(guide)* Mention Collapse tool activity under Appearance settings ([#2522](https://github.com/intent-hq/intentd/pull/2522))

### ⚡ Performance

- Batch note page index descriptor writes ([#2387](https://github.com/intent-hq/intentd/pull/2387))


## [0.11.16] - 2026-10-20

### 🧪 Testing

- *(intent-services)* Run the pinned Claude adapter in CI against a stand-in CLI ([#2521](https://github.com/intent-hq/intentd/pull/2521))


## [0.11.15] - 2026-10-19

### 🐛 Bug Fixes

- *(agents)* Always pin provider, model and reasoning level on conversations ([#2453](https://github.com/intent-hq/intentd/pull/2453))

### 📚 Documentation

- Tell the Assistant how to show other workspaces' images ([#2520](https://github.com/intent-hq/intentd/pull/2520))
- Explain Home board pin indicators ([#2526](https://github.com/intent-hq/intentd/pull/2526))


## [0.11.14] - 2026-10-19

### 🚀 Features

- *(provider-profiles)* Expand ~ in account dirs and per-profile fast mode ([#2518](https://github.com/intent-hq/intentd/pull/2518))

### 🐛 Bug Fixes

- *(store)* Retry write-pool acquire timeouts for client hello and note writes ([#2512](https://github.com/intent-hq/intentd/pull/2512))


## [0.11.13] - 2026-10-19

### 🚀 Features

- *(token-usage)* Include agentNames in the TokenUsage snapshot ([#2508](https://github.com/intent-hq/intentd/pull/2508))

### 🐛 Bug Fixes

- *(agent)* Reject unknown model ids at agent creation ([#7121](https://github.com/intent-hq/intentd/pull/7121)) ([#2510](https://github.com/intent-hq/intentd/pull/2510))

### 📚 Documentation

- *(guide)* Note relative image paths in Markdown file previews ([#2500](https://github.com/intent-hq/intentd/pull/2500))

### 🧪 Testing

- *(store)* Scale note-page test waits with the timeout multiplier ([#2514](https://github.com/intent-hq/intentd/pull/2514))

### ⚙️ Miscellaneous Tasks

- Auto-pin claude-agent-acp alongside codex-acp (merge on green) ([#2502](https://github.com/intent-hq/intentd/pull/2502))


## [0.11.12] - 2026-10-19

### 🐛 Bug Fixes

- *(agents)* Declassify all-idle completion-watch cycles of any length ([#2509](https://github.com/intent-hq/intentd/pull/2509))
- Match visible text around comment anchors in note.edit ([#2507](https://github.com/intent-hq/intentd/pull/2507))


## [0.11.11] - 2026-10-19

### 🐛 Bug Fixes

- *(agent)* Reject agent.delegate with a nonexistent task note ([#2501](https://github.com/intent-hq/intentd/pull/2501))
- *(pr)* Find workspace PRs on repos with >1,000 open PRs ([#2503](https://github.com/intent-hq/intentd/pull/2503))
- *(serve)* Never panic on a closed stderr pipe ([#7119](https://github.com/intent-hq/intentd/pull/7119)) ([#2504](https://github.com/intent-hq/intentd/pull/2504))


## [0.11.10] - 2026-10-19

### 📚 Documentation

- *(app-guide)* Remembered agent setup per repository ([#2498](https://github.com/intent-hq/intentd/pull/2498))


## [0.11.9] - 2026-10-19

### 🚀 Features

- *(providers)* Profile-aware execution context ([#2460](https://github.com/intent-hq/intentd/pull/2460))
- *(agent)* Flag list-row previews the list cap shortened ([#2480](https://github.com/intent-hq/intentd/pull/2480))
- *(cli)* Add intentd pair --host for loopback-only daemons ([#2486](https://github.com/intent-hq/intentd/pull/2486))
- *(providers)* Store named provider profiles and add providers.profiles.* RPCs ([#2459](https://github.com/intent-hq/intentd/pull/2459))
- *(providers)* Route named profile selections through every selection path ([#2462](https://github.com/intent-hq/intentd/pull/2462))
- *(providers)* Profile switches, native-session ownership and settings activation ([#2465](https://github.com/intent-hq/intentd/pull/2465))

### 🐛 Bug Fixes

- *(events)* Broadcast persisted events before waking the publisher ([#2487](https://github.com/intent-hq/intentd/pull/2487))
- Bump Codex ACP fallback to v2.2.2 ([#2382](https://github.com/intent-hq/intentd/pull/2382))
- *(file-tracking)* Stop keeping attribution rows for git-ignored and clean paths ([#2479](https://github.com/intent-hq/intentd/pull/2479))
- *(release)* Keep the intentd version group in lockstep on sitter-only releases ([#2485](https://github.com/intent-hq/intentd/pull/2485))

### 📚 Documentation

- *(guide)* Single Open in original workspace item shows only its label ([#2494](https://github.com/intent-hq/intentd/pull/2494))


## [0.11.8] - 2026-10-18

### 🚀 Features

- Record PR-to-workspace links and add workspace.findByPullRequest ([#2476](https://github.com/intent-hq/intentd/pull/2476))
- Stamp workspace:created origin for proposal-created workspaces ([#2470](https://github.com/intent-hq/intentd/pull/2470))
- *(specialists)* Add INTENTD_USER_SPECIALISTS_DIR user-tier override ([#2457](https://github.com/intent-hq/intentd/pull/2457))

### 🐛 Bug Fixes

- *(intent-services)* Do not resume settled turns after graceful shutdown ([#2458](https://github.com/intent-hq/intentd/pull/2458))
- *(pr-refresh)* Log one budget-deferral WARN per repository per sweep ([#2474](https://github.com/intent-hq/intentd/pull/2474))
- *(events)* Stop watching git-ignored and non-tier trees on Linux ([#2471](https://github.com/intent-hq/intentd/pull/2471))
- Report the intentd binary version in client.hello ([#2473](https://github.com/intent-hq/intentd/pull/2473))

### 🧪 Testing

- *(store)* Make pool-timeout fixture setup and release checks deterministic ([#2456](https://github.com/intent-hq/intentd/pull/2456))


## [0.11.7] - 2026-10-18

### 🐛 Bug Fixes

- Realign library crate versions with intentd 0.11.6 ([#2472](https://github.com/intent-hq/intentd/pull/2472))

### 🧪 Testing

- Use one version source for transfer manifests ([#2469](https://github.com/intent-hq/intentd/pull/2469))


## [0.11.6] - 2026-10-17

### ⚙️ Miscellaneous Tasks

- Updated the following local packages: intent-core, intent-core, intent-git, intent-js, intent-providers, intent-providers, intent-acp, intent-acp, intent-context, intent-linear, intent-sentry, intent-sourcecontrol, intent-sourcecontrol, intent-store, intent-store, intent-services, intent-services, intent-transport


## [0.11.5] - 2026-10-17


## [0.11.4] - 2026-10-17

### 🚀 Features

- *(acp)* Clone sibling proposals from a GitHub origin ([#2452](https://github.com/intent-hq/intentd/pull/2452))


## [0.11.3] - 2026-10-17

### 🧪 Testing

- Synchronize retirement fixture progress and ordering ([#2448](https://github.com/intent-hq/intentd/pull/2448))


## [0.11.2] - 2026-10-17

### 🐛 Bug Fixes

- Recover shell credentials for Claude auth checks ([#2445](https://github.com/intent-hq/intentd/pull/2445))
- Surface generic event loss with ordered recovery fences ([#2404](https://github.com/intent-hq/intentd/pull/2404))


## [0.11.1] - 2026-10-17

### 🐛 Bug Fixes

- Restore legacy PR monitor visibility on re-registration ([#2441](https://github.com/intent-hq/intentd/pull/2441))


## [0.11.0] - 2026-10-16

### 🔧 Refactor

- [**breaking**] Retire legacy workspace importer ([#1630](https://github.com/intent-hq/intentd/pull/1630))


## [0.10.50] - 2026-10-15

### 🐛 Bug Fixes

- Preserve unfinished PRs in workspace summaries ([#2435](https://github.com/intent-hq/intentd/pull/2435))


## [0.10.49] - 2026-10-15

### 🐛 Bug Fixes

- Keep Home PR queue status synchronized ([#2416](https://github.com/intent-hq/intentd/pull/2416))
- Show login guidance for expired Claude OAuth sessions ([#2420](https://github.com/intent-hq/intentd/pull/2420))
- Report protected daemon startup status ([#2419](https://github.com/intent-hq/intentd/pull/2419))

### 🧪 Testing

- Guard restart readiness and bootstrap signal registration ([#2408](https://github.com/intent-hq/intentd/pull/2408))


## [0.10.48] - 2026-10-15

### 📚 Documentation

- Explain current workspace toast suppression ([#2374](https://github.com/intent-hq/intentd/pull/2374))


## [0.10.47] - 2026-10-15

### 🚀 Features

- Rebuild stale note indexes on demand ([#2417](https://github.com/intent-hq/intentd/pull/2417))
- Push complete task and workspace statistics updates ([#2409](https://github.com/intent-hq/intentd/pull/2409))

### 🐛 Bug Fixes

- *(store)* Avoid note index rebuilds on release-only changes ([#2415](https://github.com/intent-hq/intentd/pull/2415))
- Make Intel Mac artifacts optional and release-only ([#2411](https://github.com/intent-hq/intentd/pull/2411))

### 📚 Documentation

- Describe queued message controls in the assistant guide ([#2428](https://github.com/intent-hq/intentd/pull/2428))
- Describe Home workspace list status groups ([#2423](https://github.com/intent-hq/intentd/pull/2423))
- Explain repository labels on Home ([#2424](https://github.com/intent-hq/intentd/pull/2424))
- Explain Home PR and waiting indicators ([#2406](https://github.com/intent-hq/intentd/pull/2406))

### ⚙️ Miscellaneous Tasks

- Migrate hosted builds and compiler caching to Depot ([#2421](https://github.com/intent-hq/intentd/pull/2421))


## [0.10.46] - 2026-10-13

### 📚 Documentation

- Describe Mermaid diagrams in Markdown file previews ([#2402](https://github.com/intent-hq/intentd/pull/2402))


## [0.10.45] - 2026-10-13

### 📚 Documentation

- Clarify browser primary selection and switching ([#2391](https://github.com/intent-hq/intentd/pull/2391))


## [0.10.44] - 2026-10-13

### 🚀 Features

- *(scripts)* Add compact active lists and durable monitor cleanup ([#2393](https://github.com/intent-hq/intentd/pull/2393))
- Let Assistant manage MCP servers and chats ([#2384](https://github.com/intent-hq/intentd/pull/2384))

### 🐛 Bug Fixes

- Preserve note index lockfile inputs during packaging ([#2399](https://github.com/intent-hq/intentd/pull/2399))
- Publish sufficient state for push-driven client updates ([#2392](https://github.com/intent-hq/intentd/pull/2392))

### 📚 Documentation

- Explain workspace cycling from Home ([#2390](https://github.com/intent-hq/intentd/pull/2390))
- Explain composer prompt recall ([#7068](https://github.com/intent-hq/intentd/pull/7068)) ([#2388](https://github.com/intent-hq/intentd/pull/2388))

### 🧪 Testing

- Preserve final Pi child evidence during fixture cleanup ([#2398](https://github.com/intent-hq/intentd/pull/2398))


## [0.10.43] - 2026-10-11

### 🚀 Features

- Add bounded note viewing and cancellable deletion ([#2298](https://github.com/intent-hq/intentd/pull/2298))


## [0.10.42] - 2026-10-10

### 🐛 Bug Fixes

- Emit compact monitor required-check counts ([#2380](https://github.com/intent-hq/intentd/pull/2380))

### 📚 Documentation

- Explain unsupported binary artifact downloads ([#2373](https://github.com/intent-hq/intentd/pull/2373))


## [0.10.41] - 2026-10-10

### 📚 Documentation

- Explain hardware workspace numbering and assignment ([#2369](https://github.com/intent-hq/intentd/pull/2369))


## [0.10.40] - 2026-10-10

### 🧪 Testing

- Retain bounded Pi startup diagnostics in CI ([#2370](https://github.com/intent-hq/intentd/pull/2370))


## [0.10.39] - 2026-10-10

### 📚 Documentation

- Explain browser recovery after reconnect ([#7004](https://github.com/intent-hq/intentd/pull/7004)) ([#2371](https://github.com/intent-hq/intentd/pull/2371))

### 🧪 Testing

- Wait for durable idle before model recreation ([#2377](https://github.com/intent-hq/intentd/pull/2377))


## [0.10.38] - 2026-10-09

### 🐛 Bug Fixes

- Enforce adapter-derived Codex CLI compatibility ([#2372](https://github.com/intent-hq/intentd/pull/2372))


## [0.10.37] - 2026-10-09

### 🚀 Features

- Add cross-platform daemon lifecycle commands ([#2355](https://github.com/intent-hq/intentd/pull/2355))


## [0.10.36] - 2026-10-09

### 🐛 Bug Fixes

- Fall back to permitted Codex sandbox modes ([#2366](https://github.com/intent-hq/intentd/pull/2366))

### 📚 Documentation

- Explain confirmed script deletion controls ([#2364](https://github.com/intent-hq/intentd/pull/2364))


## [0.10.35] - 2026-10-09

### 🐛 Bug Fixes

- Downscale images before provider delivery ([#2361](https://github.com/intent-hq/intentd/pull/2361))

### 📚 Documentation

- Explain image paste in question answers ([#2362](https://github.com/intent-hq/intentd/pull/2362))


## [0.10.34] - 2026-10-08

### 🚀 Features

- Deliver initial chat history progressively ([#2339](https://github.com/intent-hq/intentd/pull/2339))


## [0.10.33] - 2026-10-08

### 🐛 Bug Fixes

- Clear recovered agent blockers explicitly ([#2350](https://github.com/intent-hq/intentd/pull/2350))

### 🧪 Testing

- Separate report wake text from event metadata ([#2353](https://github.com/intent-hq/intentd/pull/2353))


## [0.10.32] - 2026-10-08

### 🐛 Bug Fixes

- Support Windows Pi tools and headless workspace setup ([#2346](https://github.com/intent-hq/intentd/pull/2346))

### 📚 Documentation

- Explain Home pull request previews ([#2348](https://github.com/intent-hq/intentd/pull/2348))


## [0.10.31] - 2026-10-07

### 📚 Documentation

- Explain assistant thread title editing ([#2345](https://github.com/intent-hq/intentd/pull/2345))


## [0.10.30] - 2026-10-07

### 📚 Documentation

- Explain conversation failure recovery ([#2341](https://github.com/intent-hq/intentd/pull/2341))


## [0.10.29] - 2026-10-07

### 🚀 Features

- Add optional provider access token settings ([#2342](https://github.com/intent-hq/intentd/pull/2342))

### 🐛 Bug Fixes

- Reconnect enabled MCP servers when saving edits ([#2340](https://github.com/intent-hq/intentd/pull/2340))


## [0.10.28] - 2026-10-07

### 📚 Documentation

- Explain primary browser client offline recovery ([#2337](https://github.com/intent-hq/intentd/pull/2337))


## [0.10.27] - 2026-10-06

### 🚀 Features

- Ground Assistant answers in a maintained app guide ([#2315](https://github.com/intent-hq/intentd/pull/2315))


## [0.10.26] - 2026-10-06

### 🐛 Bug Fixes

- Carry trusted assistant navigation sender ([#2333](https://github.com/intent-hq/intentd/pull/2333))


## [0.10.25] - 2026-10-06

### 🚀 Features

- Read GitLab checkout repository configuration ([#2325](https://github.com/intent-hq/intentd/pull/2325))

### 🧪 Testing

- Stabilize repository reader paths and native review clock ([#2329](https://github.com/intent-hq/intentd/pull/2329))

### ⚙️ Miscellaneous Tasks

- Revert daemon-owned provider configuration and personal skill restoration ([#2331](https://github.com/intent-hq/intentd/pull/2331))


## [0.10.24] - 2026-10-06

### 🧪 Testing

- Make detached CLI identity and publication observations reliable ([#2326](https://github.com/intent-hq/intentd/pull/2326))


## [0.10.23] - 2026-10-06

### 🐛 Bug Fixes

- Prevent doctor from mutating daemon databases ([#2318](https://github.com/intent-hq/intentd/pull/2318))


## [0.10.22] - 2026-10-06

### 🐛 Bug Fixes

- Bump Codex ACP fallback to v2.1.1 ([#2232](https://github.com/intent-hq/intentd/pull/2232))


## [0.10.21] - 2026-10-06

### 🚀 Features

- Expose negotiated GitLab owner avatars ([#2316](https://github.com/intent-hq/intentd/pull/2316))

### 🐛 Bug Fixes

- Defer completion retries while script notifications are pending ([#2314](https://github.com/intent-hq/intentd/pull/2314))
- Reject invalid script cwd before replacing definitions ([#2311](https://github.com/intent-hq/intentd/pull/2311))
- Preserve queued message attachment groups ([#2321](https://github.com/intent-hq/intentd/pull/2321))
- Preserve automatic recovery during native compaction ([#2313](https://github.com/intent-hq/intentd/pull/2313))

### 🧪 Testing

- Isolate daemon fixture identities by default ([#2312](https://github.com/intent-hq/intentd/pull/2312))


## [0.10.20] - 2026-10-05

### 🐛 Bug Fixes

- Restore personal skills in new and resumed sessions ([#2317](https://github.com/intent-hq/intentd/pull/2317))


## [0.10.19] - 2026-10-05

### 🐛 Bug Fixes

- Keep deliberately emptied workspace scripts empty ([#2309](https://github.com/intent-hq/intentd/pull/2309))
- Make provider MCP and skill configuration daemon-owned ([#2306](https://github.com/intent-hq/intentd/pull/2306))

### 🧪 Testing

- Await provider prompt receipt before WSS interrupt ([#2305](https://github.com/intent-hq/intentd/pull/2305))


## [0.10.18] - 2026-10-05

### 🚀 Features

- Add collaborator-facing machine names ([#2304](https://github.com/intent-hq/intentd/pull/2304))

### 🐛 Bug Fixes

- Preserve repository context on unchanged config reload ([#2303](https://github.com/intent-hq/intentd/pull/2303))


## [0.10.17] - 2026-10-05

### 🐛 Bug Fixes

- Correlate local CLI replies before completing calls ([#2300](https://github.com/intent-hq/intentd/pull/2300))

### 🧪 Testing

- Preserve routing authority across identity drift ([#2301](https://github.com/intent-hq/intentd/pull/2301))


## [0.10.16] - 2026-10-05

### 🚀 Features

- Prepare detected provider adapters before first launch ([#2292](https://github.com/intent-hq/intentd/pull/2292))
- Back off GitHub checks for idle workspaces ([#2294](https://github.com/intent-hq/intentd/pull/2294))

### 🐛 Bug Fixes

- Resolve transfer consumer fixtures by physical path ([#2296](https://github.com/intent-hq/intentd/pull/2296))
- Retain native driver startup failure evidence ([#2295](https://github.com/intent-hq/intentd/pull/2295))


## [0.10.15] - 2026-10-05

### 🚀 Features

- Add host-bound GitLab checkout ([#2281](https://github.com/intent-hq/intentd/pull/2281))

### 🐛 Bug Fixes

- Preserve useful adapter failure diagnostics ([#2290](https://github.com/intent-hq/intentd/pull/2290))


## [0.10.14] - 2026-10-05

### 🐛 Bug Fixes

- Resume suspend-interrupted turns that fail with provider timeout/terminated errors ([#2288](https://github.com/intent-hq/intentd/pull/2288))


## [0.10.13] - 2026-10-04

### 🐛 Bug Fixes

- Avoid transcript reads for chat snapshot activity ([#2282](https://github.com/intent-hq/intentd/pull/2282))
- Keep structured ACP notices out of assistant replies ([#2285](https://github.com/intent-hq/intentd/pull/2285))
- Hide agents own pending queue contents ([#2284](https://github.com/intent-hq/intentd/pull/2284))


## [0.10.12] - 2026-10-04

### 🐛 Bug Fixes

- Allow admitted guests to read global rules safely ([#6728](https://github.com/intent-hq/intentd/pull/6728)) ([#2286](https://github.com/intent-hq/intentd/pull/2286))


## [0.10.11] - 2026-10-04

### 🚀 Features

- Add Home backend prerequisites ([#2256](https://github.com/intent-hq/intentd/pull/2256))


## [0.10.10] - 2026-10-04

### 🚀 Features

- Expose authoritative submission correlation for optimistic display ([#2271](https://github.com/intent-hq/intentd/pull/2271))


## [0.10.9] - 2026-10-04

### 🚀 Features

- Add guarded GitLab repository workflows ([#2261](https://github.com/intent-hq/intentd/pull/2261))

### 🐛 Bug Fixes

- Ignore Claude state churn in installed CLI catalog fingerprint ([#2275](https://github.com/intent-hq/intentd/pull/2275))
- Bind daemon callers in retained workspace CoW fixtures ([#2273](https://github.com/intent-hq/intentd/pull/2273))

### 🧪 Testing

- Warm host-member query-cost fixture ([#6694](https://github.com/intent-hq/intentd/pull/6694)) ([#2277](https://github.com/intent-hq/intentd/pull/2277))
- Isolate Tailcat discovery in no-tunnel invitation fixture ([#2272](https://github.com/intent-hq/intentd/pull/2272))
- Make tunnel connect deadline coverage deterministic ([#2274](https://github.com/intent-hq/intentd/pull/2274))


## [0.10.8] - 2026-10-03

### 🚀 Features

- Resolve authorized cross-workspace presence focus ([#2266](https://github.com/intent-hq/intentd/pull/2266))
- Search GitHub and GitLab invitation accounts ([#2267](https://github.com/intent-hq/intentd/pull/2267))

### 🐛 Bug Fixes

- Cancel watcher lock waits and keep invitation clients responsive ([#2263](https://github.com/intent-hq/intentd/pull/2263))
- Lease default-port WSS fixture lifecycles ([#2265](https://github.com/intent-hq/intentd/pull/2265))
- Retry pending script completion settlement ([#2269](https://github.com/intent-hq/intentd/pull/2269))
- Increase default chat subscription history to 20 ([#2270](https://github.com/intent-hq/intentd/pull/2270))


## [0.10.7] - 2026-10-03

### 🚀 Features

- Add configurable chat subscription snapshot limit ([#2262](https://github.com/intent-hq/intentd/pull/2262))

### 🐛 Bug Fixes

- Suppress PR monitor wakes for ancestry-only changes ([#2260](https://github.com/intent-hq/intentd/pull/2260))


## [0.10.6] - 2026-10-03

### 🐛 Bug Fixes

- Bound active hook metadata reads ([#2253](https://github.com/intent-hq/intentd/pull/2253))
- Preserve replacement workers during stale turn cleanup ([#2254](https://github.com/intent-hq/intentd/pull/2254))

### 🧪 Testing

- Fix transfer CLI discovery and PID publication fixtures ([#2258](https://github.com/intent-hq/intentd/pull/2258))


## [0.10.5] - 2026-10-03

### 🚀 Features

- Propose assistant project transfers for inline approval ([#2138](https://github.com/intent-hq/intentd/pull/2138))


## [0.10.4] - 2026-10-03

### 🐛 Bug Fixes

- Use installed provider CLIs for sessions and models ([#2241](https://github.com/intent-hq/intentd/pull/2241))


## [0.10.3] - 2026-10-02

### 🧪 Testing

- Make settings rollback synchronization deterministic ([#2246](https://github.com/intent-hq/intentd/pull/2246))


## [0.10.2] - 2026-10-02

### 🚀 Features

- Always batch ready queued messages ([#2249](https://github.com/intent-hq/intentd/pull/2249))


## [0.10.1] - 2026-10-02

### 🐛 Bug Fixes

- Bound chat snapshots to five messages ([#2238](https://github.com/intent-hq/intentd/pull/2238))


## [0.10.0] - 2026-10-02

### 🚀 Features

- Add durable script monitors and agent wakeups ([#2244](https://github.com/intent-hq/intentd/pull/2244))
- [**breaking**] Remove deprecated git.commit RPC ([#2239](https://github.com/intent-hq/intentd/pull/2239))

### 🐛 Bug Fixes

- Clarify the backend connection port and preserve legacy config ([#2243](https://github.com/intent-hq/intentd/pull/2243))

### 🔧 Refactor

- [**breaking**] Remove ten unused client RPC routes ([#2240](https://github.com/intent-hq/intentd/pull/2240))


## [0.9.138] - 2026-10-02

### 🚀 Features

- Remember workspace specialists and name new agents ([#2236](https://github.com/intent-hq/intentd/pull/2236))

### 🐛 Bug Fixes

- Distinguish PR ancestry from forge-required updates ([#2237](https://github.com/intent-hq/intentd/pull/2237))

### 🧪 Testing

- Stabilize subscription query-count measurement ([#2235](https://github.com/intent-hq/intentd/pull/2235))


## [0.9.137] - 2026-10-02

### 🚀 Features

- Merge consecutive human messages in shared queues ([#2227](https://github.com/intent-hq/intentd/pull/2227))
- Publish authoritative script lifecycle events ([#2233](https://github.com/intent-hq/intentd/pull/2233))

### 🐛 Bug Fixes

- Preserve path-specific commit receipts after index refresh failure ([#2231](https://github.com/intent-hq/intentd/pull/2231))


## [0.9.136] - 2026-10-02

### 🚀 Features

- Bundle slim subscription participant agents ([#2230](https://github.com/intent-hq/intentd/pull/2230))

### 🐛 Bug Fixes

- Bump Codex ACP fallback to v2.1.0 ([#2164](https://github.com/intent-hq/intentd/pull/2164))


## [0.9.135] - 2026-10-02

### 🐛 Bug Fixes

- Retry contended note attribution refreshes ([#2218](https://github.com/intent-hq/intentd/pull/2218))
- Restore earlier credentials after a settings batch failure ([#2219](https://github.com/intent-hq/intentd/pull/2219))
- Drain admitted writers before closing the store ([#2225](https://github.com/intent-hq/intentd/pull/2225))

### ⚡ Performance

- Avoid full note reads in task listing ([#2217](https://github.com/intent-hq/intentd/pull/2217))

### ⚙️ Miscellaneous Tasks

- Bump rquickjs from 0.12.2 to 0.14.0 ([#1932](https://github.com/intent-hq/intentd/pull/1932))


## [0.9.134] - 2026-10-01

### 🐛 Bug Fixes

- Deliver permission events to authorized guest owners ([#2215](https://github.com/intent-hq/intentd/pull/2215))


## [0.9.133] - 2026-10-01

### 🚀 Features

- Select and persist an available WSS port on first enable ([#2213](https://github.com/intent-hq/intentd/pull/2213))

### 🐛 Bug Fixes

- Reset live chat transcripts after message edits ([#1973](https://github.com/intent-hq/intentd/pull/1973))


## [0.9.132] - 2026-10-01

### 🚀 Features

- Support registered roots in file readers ([#2207](https://github.com/intent-hq/intentd/pull/2207))

### 🐛 Bug Fixes

- Use anonymous stack sampler spill files ([#2210](https://github.com/intent-hq/intentd/pull/2210))
- Reject retired workspace model setting writes ([#1646](https://github.com/intent-hq/intentd/pull/1646)) ([#2208](https://github.com/intent-hq/intentd/pull/2208))

### 🧪 Testing

- Await durable idle after interrupted queue drain ([#2212](https://github.com/intent-hq/intentd/pull/2212))


## [0.9.131] - 2026-10-01

### 🐛 Bug Fixes

- Publish scoped comment deletion updates ([#2205](https://github.com/intent-hq/intentd/pull/2205))
- Default new command scripts to one-off ([#2204](https://github.com/intent-hq/intentd/pull/2204))


## [0.9.130] - 2026-10-01

### 🚀 Features

- Log daemon shutdown phase timings ([#2201](https://github.com/intent-hq/intentd/pull/2201))


## [0.9.129] - 2026-10-01

### 🚀 Features

- Add indexed global note search with ranked previews ([#2199](https://github.com/intent-hq/intentd/pull/2199))

### 🐛 Bug Fixes

- Notify workspace guests after host membership additions ([#2196](https://github.com/intent-hq/intentd/pull/2196))


## [0.9.128] - 2026-10-01

### 🚀 Features

- Discover Claude agents and follow linked skills ([#2197](https://github.com/intent-hq/intentd/pull/2197))


## [0.9.127] - 2026-09-30

### 🚀 Features

- *(terminal)* Add exact output replay cursors ([#2193](https://github.com/intent-hq/intentd/pull/2193))
- Archive one-off scripts with durable run history ([#2195](https://github.com/intent-hq/intentd/pull/2195))

### 🐛 Bug Fixes

- *(settings)* Release revision gate during secret-store mutations ([#2112](https://github.com/intent-hq/intentd/pull/2112))


## [0.9.126] - 2026-09-30

### 🚀 Features

- Configure bounded PR monitoring capacity ([#5887](https://github.com/intent-hq/intentd/pull/5887)) ([#2192](https://github.com/intent-hq/intentd/pull/2192))
- Retain invocation-bound command exit evidence ([#5938](https://github.com/intent-hq/intentd/pull/5938)) ([#2191](https://github.com/intent-hq/intentd/pull/2191))


## [0.9.125] - 2026-09-30

### 🚀 Features

- Extract reusable agent checkpoint capture and restore ([#2157](https://github.com/intent-hq/intentd/pull/2157))

### 🐛 Bug Fixes

- *(git)* Correct HTTPS IP certificate verification ([#2185](https://github.com/intent-hq/intentd/pull/2185))
- Bound PTY teardown and preserve agent work during shutdown ([#2187](https://github.com/intent-hq/intentd/pull/2187))
- Settle warm-cache fixtures before teardown ([#6356](https://github.com/intent-hq/intentd/pull/6356)) ([#2183](https://github.com/intent-hq/intentd/pull/2183))


## [0.9.124] - 2026-09-30

### 🐛 Bug Fixes

- Retry transient proposal metadata writes ([#5886](https://github.com/intent-hq/intentd/pull/5886)) ([#2179](https://github.com/intent-hq/intentd/pull/2179))
- Honor keep-temp mode in suppression retention tests ([#2181](https://github.com/intent-hq/intentd/pull/2181))
- Isolate wake fixture identity and teardown ([#6014](https://github.com/intent-hq/intentd/pull/6014)) ([#2184](https://github.com/intent-hq/intentd/pull/2184))


## [0.9.123] - 2026-09-30

### 🐛 Bug Fixes

- Preserve agent activity timestamps when muting notifications ([#2180](https://github.com/intent-hq/intentd/pull/2180))
- Stop owned fixture descendants before teardown completes ([#2182](https://github.com/intent-hq/intentd/pull/2182))


## [0.9.122] - 2026-09-30

### 🐛 Bug Fixes

- Defer completion reconciliation until listeners are ready ([#2177](https://github.com/intent-hq/intentd/pull/2177))


## [0.9.121] - 2026-09-30

### 🚀 Features

- Add exact cross-filter token usage ([#1719](https://github.com/intent-hq/intentd/pull/1719))


## [0.9.120] - 2026-09-30

### 🐛 Bug Fixes

- Preserve newer GitLab device authorization ([#5899](https://github.com/intent-hq/intentd/pull/5899)) ([#2140](https://github.com/intent-hq/intentd/pull/2140))
- Preserve buffered WSS presence test frames ([#5827](https://github.com/intent-hq/intentd/pull/5827)) ([#2143](https://github.com/intent-hq/intentd/pull/2143))


## [0.9.119] - 2026-09-29

### 🐛 Bug Fixes

- Discover user skills in repository-free workspaces ([#5862](https://github.com/intent-hq/intentd/pull/5862)) ([#2172](https://github.com/intent-hq/intentd/pull/2172))
- Rename Assistant and persist prompt identity ([#2106](https://github.com/intent-hq/intentd/pull/2106))


## [0.9.118] - 2026-09-29

### 🐛 Bug Fixes

- Serve RPCs during startup agent recovery ([#2170](https://github.com/intent-hq/intentd/pull/2170))


## [0.9.117] - 2026-09-29

### 🐛 Bug Fixes

- *(store)* Prevent deleted workspace metadata from blocking re-import ([#2162](https://github.com/intent-hq/intentd/pull/2162))


## [0.9.116] - 2026-09-29

### 🐛 Bug Fixes

- Isolate configuration fixture secrets ([#6097](https://github.com/intent-hq/intentd/pull/6097)) ([#2163](https://github.com/intent-hq/intentd/pull/2163))
- Bound hook validation and stabilize database and invite fixtures ([#2166](https://github.com/intent-hq/intentd/pull/2166))


## [0.9.115] - 2026-09-29

### 🚀 Features

- Add local runtime and remote agent storage foundations ([#2151](https://github.com/intent-hq/intentd/pull/2151))
- Expose direct agent retirement with runtime cancellation ([#2149](https://github.com/intent-hq/intentd/pull/2149))

### 🐛 Bug Fixes

- Borrow note versions in line attribution ([#2152](https://github.com/intent-hq/intentd/pull/2152))
- Support ancestry-only attributed merges ([#2141](https://github.com/intent-hq/intentd/pull/2141))

### ⚡ Performance

- Share GitHub PR discovery and rule reads across checkouts ([#2153](https://github.com/intent-hq/intentd/pull/2153))


## [0.9.114] - 2026-09-28

### 🚀 Features

- Apply reasoning effort to quick-action completions ([#2146](https://github.com/intent-hq/intentd/pull/2146))
- Persist provider fast mode and apply it before each turn ([#2147](https://github.com/intent-hq/intentd/pull/2147))

### 🐛 Bug Fixes

- Teach workspace app file links in harness v2.10 ([#2145](https://github.com/intent-hq/intentd/pull/2145))
- Preserve RPC behavior with workspace routing context ([#2150](https://github.com/intent-hq/intentd/pull/2150))


## [0.9.113] - 2026-09-27

### 🚀 Features

- Add shared host membership and portable human attribution ([#2128](https://github.com/intent-hq/intentd/pull/2128))


## [0.9.112] - 2026-09-27

### 🚀 Features

- Advertise authoritative legacy provider aliases ([#2132](https://github.com/intent-hq/intentd/pull/2132))

### 🐛 Bug Fixes

- Keep redirected diagnostic warnings plain ([#2130](https://github.com/intent-hq/intentd/pull/2130))
- Isolate device-auth and shutdown WSS fixtures ([#2131](https://github.com/intent-hq/intentd/pull/2131))
- *(test)* Isolate tempdir retention assertions ([#5929](https://github.com/intent-hq/intentd/pull/5929)) ([#2133](https://github.com/intent-hq/intentd/pull/2133))
- Publish specialist WSS fixtures atomically ([#2134](https://github.com/intent-hq/intentd/pull/2134))


## [0.9.111] - 2026-09-26

### 🚀 Features

- Persist confirmed effort changes at turn start ([#2136](https://github.com/intent-hq/intentd/pull/2136))


## [0.9.110] - 2026-09-25

### 🐛 Bug Fixes

- Apply initial-agent reasoning effort before first turn ([#5948](https://github.com/intent-hq/intentd/pull/5948)) ([#2125](https://github.com/intent-hq/intentd/pull/2125))


## [0.9.109] - 2026-09-25

### 🐛 Bug Fixes

- Keep workspace deletion responsive with bounded cleanup ([#2121](https://github.com/intent-hq/intentd/pull/2121))
- Keep PR check observations complete and stable ([#2123](https://github.com/intent-hq/intentd/pull/2123))


## [0.9.108] - 2026-09-25

### 🚀 Features

- Enable peer agents by default ([#2118](https://github.com/intent-hq/intentd/pull/2118))
- Report effective Codex runtime and catalogs in doctor ([#2117](https://github.com/intent-hq/intentd/pull/2117))

### 🐛 Bug Fixes

- Use the enabled GitLab OAuth application by default ([#2120](https://github.com/intent-hq/intentd/pull/2120))
- Honor specialist provider pins in create and previews ([#2116](https://github.com/intent-hq/intentd/pull/2116))
- *(settings)* Validate config before committing writes ([#2119](https://github.com/intent-hq/intentd/pull/2119))

### 🧪 Testing

- Assert sender-attributed peer kickoff over WSS ([#2115](https://github.com/intent-hq/intentd/pull/2115))


## [0.9.107] - 2026-09-25

### 🐛 Bug Fixes

- *(scripts)* Restore previously running auto-start services at boot ([#2102](https://github.com/intent-hq/intentd/pull/2102))
- *(test)* Canonicalize npx isolation launch roots ([#5812](https://github.com/intent-hq/intentd/pull/5812)) ([#2101](https://github.com/intent-hq/intentd/pull/2101))
- Disable Codex built-in subagents ([#2108](https://github.com/intent-hq/intentd/pull/2108))
- Avoid false GitHub quota recovery ([#2110](https://github.com/intent-hq/intentd/pull/2110))
- Preserve Windows Pi session paths with published adapter ([#2103](https://github.com/intent-hq/intentd/pull/2103))

### 🧪 Testing

- Generate transfer selection contract from public imports ([#2109](https://github.com/intent-hq/intentd/pull/2109))


## [0.9.106] - 2026-09-24

### 🐛 Bug Fixes

- *(identity)* Expose invite requirements and harden forge credentials ([#2042](https://github.com/intent-hq/intentd/pull/2042))


## [0.9.105] - 2026-09-24

### 🚀 Features

- GitLab forge connection (device grant + PAT) behind sourceControl.* auth RPCs ([#2024](https://github.com/intent-hq/intentd/pull/2024))
- *(store)* Key principals and invite pins by a provider-neutral identity triple ([#2036](https://github.com/intent-hq/intentd/pull/2036))
- *(sourcecontrol)* Add GitLab snippet identity proofs ([#2037](https://github.com/intent-hq/intentd/pull/2037))

### 🐛 Bug Fixes

- Update Codex ACP and automate reviewed pin bumps ([#2105](https://github.com/intent-hq/intentd/pull/2105))
- Preserve agent selections across workspace transfers ([#2099](https://github.com/intent-hq/intentd/pull/2099))
- Reflect workspace branch renames in the UI ([#2053](https://github.com/intent-hq/intentd/pull/2053))
- Reserve discussion requests for stalled assigned work ([#2107](https://github.com/intent-hq/intentd/pull/2107))


## [0.9.104] - 2026-09-23

### ⚙️ Miscellaneous Tasks

- Bump pinned claude-agent-acp to 0.81.1 ([#2097](https://github.com/intent-hq/intentd/pull/2097))


## [0.9.103] - 2026-09-23

### 🐛 Bug Fixes

- *(providers)* Pair npx with the detected node and reject stale npm-6 npx ([#2090](https://github.com/intent-hq/intentd/pull/2090))


## [0.9.102] - 2026-09-23

### 🐛 Bug Fixes

- Isolate npx provider startup from workspace package configuration ([#2092](https://github.com/intent-hq/intentd/pull/2092))


## [0.9.101] - 2026-09-23

### 🐛 Bug Fixes

- *(agent)* Re-home sessions on a disabled provider at turn start ([#2091](https://github.com/intent-hq/intentd/pull/2091))


## [0.9.100] - 2026-09-22

### 🐛 Bug Fixes

- Default Codex ACP to full access ([#2088](https://github.com/intent-hq/intentd/pull/2088))


## [0.9.99] - 2026-09-22

### 🐛 Bug Fixes

- *(agent)* Reject self-targeted ws.agent.send / sendToTask ([#2084](https://github.com/intent-hq/intentd/pull/2084))

### 🧪 Testing

- *(intentd)* Mid tool-call interrupt settles and drains the queue ([#5669](https://github.com/intent-hq/intentd/pull/5669)) ([#2086](https://github.com/intent-hq/intentd/pull/2086))


## [0.9.98] - 2026-09-22

### 🚀 Features

- *(github)* Expose flowId on connect and scope cancelAuth to it ([#2082](https://github.com/intent-hq/intentd/pull/2082))


## [0.9.97] - 2026-09-22

### 🚀 Features

- *(workspace)* Surface setup-script state to agents ([#2075](https://github.com/intent-hq/intentd/pull/2075))

### 🐛 Bug Fixes

- *(pr)* Derive the pool-path pr_queued from a persisted isInMergeQueue ([#2079](https://github.com/intent-hq/intentd/pull/2079))

### 🔧 Refactor

- Share source-lint scaffolding across *_lint.rs tests ([#2078](https://github.com/intent-hq/intentd/pull/2078))

### 🧪 Testing

- *(agent)* Table-driven queue visibility contract and egress lint ([#2081](https://github.com/intent-hq/intentd/pull/2081))
- *(e2e)* Make uds_integration and the WSS tool-result-ids suite hermetic to host GitHub identity ([#2077](https://github.com/intent-hq/intentd/pull/2077))
- *(e2e)* Decouple spawn-retry WSS suite from host Node startup latency ([#2080](https://github.com/intent-hq/intentd/pull/2080))


## [0.9.96] - 2026-09-22

### 🚀 Features

- *(agent)* Hide other members' queued chats from guests in shared workspaces ([#2068](https://github.com/intent-hq/intentd/pull/2068))
- *(agents)* Serve delegatedCounts.orphaned and orphanedOnly on agent.list ([#2072](https://github.com/intent-hq/intentd/pull/2072))
- Image dimension sidecar (protocol 10.7) ([#2069](https://github.com/intent-hq/intentd/pull/2069))

### 🐛 Bug Fixes

- *(github)* Surface Error::RateLimited with data.code "rate-limited" ([#2071](https://github.com/intent-hq/intentd/pull/2071))
- *(archive)* One consolidated post-unarchive notice for cancelled hooks and PR monitors ([#2074](https://github.com/intent-hq/intentd/pull/2074))
- *(pr-monitor)* Replace PrMonitorFetchCache with a shared PrCache every PR read can use ([#2064](https://github.com/intent-hq/intentd/pull/2064))

### ⚡ Performance

- *(agent)* Batch the agent.listActive session lookup into one statement ([#2070](https://github.com/intent-hq/intentd/pull/2070))

### 🧪 Testing

- *(core)* Source lint for re-implemented running-turn status rule ([#2073](https://github.com/intent-hq/intentd/pull/2073))


## [0.9.95] - 2026-09-22

### 🐛 Bug Fixes

- *(pr-monitor)* Register and defer the baseline under a GitHub rate limit ([#2060](https://github.com/intent-hq/intentd/pull/2060))

### 🧪 Testing

- *(intentd)* Stable conversation fingerprint for WSS E2E no-wake assertions ([#2062](https://github.com/intent-hq/intentd/pull/2062))


## [0.9.94] - 2026-09-22

### 🚀 Features

- Require the tunnel for invite links and emit tc only ([#2057](https://github.com/intent-hq/intentd/pull/2057))

### 🐛 Bug Fixes

- *(scripts)* Document and test the startup-failure completion path; gate the non-UTF-8 ref test to Linux ([#2054](https://github.com/intent-hq/intentd/pull/2054))
- *(notes)* Note.update / note.updateMetadata return the committed revision ([#2056](https://github.com/intent-hq/intentd/pull/2056))

### 🔧 Refactor

- *(core)* Single source for the running-turn status rule ([#2058](https://github.com/intent-hq/intentd/pull/2058))


## [0.9.93] - 2026-09-21

### 🚀 Features

- *(acp)* Spawn agent children at reduced scheduling priority ([#2049](https://github.com/intent-hq/intentd/pull/2049))


## [0.9.92] - 2026-09-21

### 🚀 Features

- *(agent)* Serve delegatedCounts on agent.list ([#2051](https://github.com/intent-hq/intentd/pull/2051))

### 🐛 Bug Fixes

- *(identity)* Keep a concurrent account switch over a stale background refresh ([#2050](https://github.com/intent-hq/intentd/pull/2050))
- *(principal)* Refresh primary GitHub identity from principal.list and at startup ([#2047](https://github.com/intent-hq/intentd/pull/2047))


## [0.9.91] - 2026-09-21

### 🐛 Bug Fixes

- *(identity)* Refresh the primary identity from workspace.members.list ([#2044](https://github.com/intent-hq/intentd/pull/2044))

### 📚 Documentation

- *(core)* Note lastToolUse flag presence in fit_agent_list_frame rustdoc ([#2043](https://github.com/intent-hq/intentd/pull/2043))


## [0.9.90] - 2026-09-21

### 🐛 Bug Fixes

- *(agent)* Fit agent.list rows to a response-level frame budget ([#2039](https://github.com/intent-hq/intentd/pull/2039))


## [0.9.89] - 2026-09-21

### 🚀 Features

- *(invite)* Invite.inspect and invite.accept for a returning guest on /invite ([#1963](https://github.com/intent-hq/intentd/pull/1963))
- *(github)* Gist scope + github.identityProof.create/delete ([#1965](https://github.com/intent-hq/intentd/pull/1965))
- *(invite)* Invite.challenge and invite.prove (nonce + gist identity proof) on /invite ([#1967](https://github.com/intent-hq/intentd/pull/1967))
- *(multiplayer)* Make unpinned invite links reusable until expiry or revocation ([#1988](https://github.com/intent-hq/intentd/pull/1988))
- *(multiplayer)* Refuse agent creation and delegation for collaborators ([#1998](https://github.com/intent-hq/intentd/pull/1998))
- *(multiplayer)* Prepend a sender preamble to collaborator messages ([#1987](https://github.com/intent-hq/intentd/pull/1987))
- *(principal)* Principal.list — owner-only roster of credentialed guests ([#2023](https://github.com/intent-hq/intentd/pull/2023))
- *(workspace)* Workspace.members.add — direct member add with live guest delivery ([#2025](https://github.com/intent-hq/intentd/pull/2025))

### 🐛 Bug Fixes

- *(store)* Treat write-pool acquire timeouts as transient in the retry helpers ([#2030](https://github.com/intent-hq/intentd/pull/2030))
- *(invite)* Refuse the host owner's own account joining as a guest ([#1986](https://github.com/intent-hq/intentd/pull/1986))

### 🧪 Testing

- *(transport)* Bound tunnel backpressure test waits by wall clock, not yield counts ([#2033](https://github.com/intent-hq/intentd/pull/2033))
- *(services)* Presence deferred-flush test waits on the observable flush ([#2031](https://github.com/intent-hq/intentd/pull/2031))

### ⚙️ Miscellaneous Tasks

- *(invite)* Remove the host-side device flow (invite.redeem) ([#1969](https://github.com/intent-hq/intentd/pull/1969))


## [0.9.88] - 2026-09-20

### 🚀 Features

- *(github)* Add github.users.search RPC ([#1912](https://github.com/intent-hq/intentd/pull/1912))
- *(invite)* Persist the invite secret and return url from workspace.invite.list ([#1913](https://github.com/intent-hq/intentd/pull/1913))
- *(sharing)* Enforce guest membership and guest connection caps ([#1917](https://github.com/intent-hq/intentd/pull/1917))
- *(sharing)* Hot-reload guest connection caps ([#1918](https://github.com/intent-hq/intentd/pull/1918))
- *(sharing)* Allowlist system.status for collaborator connections ([#1934](https://github.com/intent-hq/intentd/pull/1934))
- Agent memory fields on system.status and a daemon-wide agent.memoryUsage RPC ([#2026](https://github.com/intent-hq/intentd/pull/2026))
- *(invite)* Return host identity in the invite.redeem phase-1 result ([#1955](https://github.com/intent-hq/intentd/pull/1955))


## [0.9.87] - 2026-09-20

### 🚀 Features

- *(transport)* Tunnel CREDIT frame and per-stream daemon→client credit window ([#2022](https://github.com/intent-hq/intentd/pull/2022))


## [0.9.86] - 2026-09-20

### 🚀 Features

- Principals - caller binding, principal.me and role on workspace payloads ([#1868](https://github.com/intent-hq/intentd/pull/1868))
- Principal attribution on human chat messages ([#1869](https://github.com/intent-hq/intentd/pull/1869))
- Membership and capability matrix enforcement in the service layer ([#1870](https://github.com/intent-hq/intentd/pull/1870))
- Invite links and identity-only device-flow join ([#1872](https://github.com/intent-hq/intentd/pull/1872))
- *(presence)* Workspace presence and per-note caret channel ([#1887](https://github.com/intent-hq/intentd/pull/1887))

### 🐛 Bug Fixes

- *(transport)* Keep tunnel inbound draining while a large reply waits on a lagging client ([#2017](https://github.com/intent-hq/intentd/pull/2017))
- *(services)* Bound one-shot ACP response sends by the running phase timeout ([#2016](https://github.com/intent-hq/intentd/pull/2016))
- *(services)* Fail closed on an unbound caller at every capability gate ([#1877](https://github.com/intent-hq/intentd/pull/1877))

### 🧪 Testing

- *(multiplayer)* Emit-path taxonomy golden and collaborator e2e (w3 follow-up) ([#1871](https://github.com/intent-hq/intentd/pull/1871))

### ⚙️ Miscellaneous Tasks

- Arm INTENTD_ASSERT_BOUND_CALLER in the coverage jobs ([#2020](https://github.com/intent-hq/intentd/pull/2020))


## [0.9.85] - 2026-09-20

### 🐛 Bug Fixes

- *(services)* Bound auto-commit generation and cool down after timeouts ([#2009](https://github.com/intent-hq/intentd/pull/2009))
- *(agent)* Surface and end mid-turn provider stalls (intent#5395) ([#2007](https://github.com/intent-hq/intentd/pull/2007))
- Raise tokio worker stack size to 8 MiB for the daemon runtime ([#2011](https://github.com/intent-hq/intentd/pull/2011))


## [0.9.84] - 2026-09-19

### 🧪 Testing

- *(events)* Drain FSEvents replay before the negative git-metadata assertion on macOS ([#2008](https://github.com/intent-hq/intentd/pull/2008))


## [0.9.83] - 2026-09-19

### 🚀 Features

- *(rpc)* Slim agent.list / workspace.list rows, scope filter, push-side projection ([#2001](https://github.com/intent-hq/intentd/pull/2001))

### 🐛 Bug Fixes

- *(agent_session)* Raise blocker attention on post-output transient fetch failure ([#2004](https://github.com/intent-hq/intentd/pull/2004))


## [0.9.82] - 2026-09-19

### 🐛 Bug Fixes

- *(services)* Serialize same-key first-use in with_idempotency ([#2000](https://github.com/intent-hq/intentd/pull/2000))


## [0.9.81] - 2026-09-19

### 🚀 Features

- Support exact-version remote daemon updates ([#1941](https://github.com/intent-hq/intentd/pull/1941))


## [0.9.80] - 2026-09-19

### 🚀 Features

- *(acp)* Add ws.workspace.applyProposal binding for agent-applied sibling proposals ([#1995](https://github.com/intent-hq/intentd/pull/1995))

### 🐛 Bug Fixes

- *(acp)* Make queued ws.agent.send durable past the eval budget ([#1994](https://github.com/intent-hq/intentd/pull/1994))
- *(rpc_profile)* Budget agent.sendQueuedMessageNow / agent.resolveProposal on the compound tier ([#1993](https://github.com/intent-hq/intentd/pull/1993))

### 🧪 Testing

- *(acp)* Egress registry + contract test for AGENT_HIDDEN_FIELDS ([#1996](https://github.com/intent-hq/intentd/pull/1996))


## [0.9.79] - 2026-09-18

### 🚀 Features

- *(agent)* Per-agent notificationsMuted flag with workspace rollup exclusion ([#1984](https://github.com/intent-hq/intentd/pull/1984))


## [0.9.78] - 2026-09-18

### 🐛 Bug Fixes

- *(transport)* Drop Chief workspace from workspace subscription deltas ([#1989](https://github.com/intent-hq/intentd/pull/1989))
- *(agent)* Skip preemption when no live turn is registered ([#1991](https://github.com/intent-hq/intentd/pull/1991))
- *(pr-monitor)* Dedupe same-name check runs so a cancelled duplicate cannot flap the checklist ([#1985](https://github.com/intent-hq/intentd/pull/1985))


## [0.9.77] - 2026-09-18

### 🐛 Bug Fixes

- *(events)* Give the bus writer a wall-clock retry budget so bulk workspace.delete never drops a batch ([#1980](https://github.com/intent-hq/intentd/pull/1980))

### ⚙️ Miscellaneous Tasks

- Isolate pwsh startup cache in install.ps1 guard tests ([#1982](https://github.com/intent-hq/intentd/pull/1982))


## [0.9.76] - 2026-09-18

### 🐛 Bug Fixes

- *(acp)* Classify missing bare-command launches and harden Antigravity e2es under load ([#1978](https://github.com/intent-hq/intentd/pull/1978))


## [0.9.75] - 2026-09-18

### 🐛 Bug Fixes

- *(git)* Remove origin and overlay-fetch safely under a global remote.origin.prune ([#1975](https://github.com/intent-hq/intentd/pull/1975))


## [0.9.74] - 2026-09-18

### 🐛 Bug Fixes

- Make agent questions and blockers plain and self-contained ([#1798](https://github.com/intent-hq/intentd/pull/1798))


## [0.9.73] - 2026-09-18

### 🐛 Bug Fixes

- *(hooks)* Default hook.list to active hooks and lighten retired rows ([#1971](https://github.com/intent-hq/intentd/pull/1971))


## [0.9.72] - 2026-09-17

### 🐛 Bug Fixes

- *(sourcecontrol)* Propagate RateLimited from the nested branch_rules read ([#1966](https://github.com/intent-hq/intentd/pull/1966))

### 📚 Documentation

- *(tests)* Describe the merged interrupt slot-release ordering in the WSS queued-spawn e2e ([#1961](https://github.com/intent-hq/intentd/pull/1961))


## [0.9.71] - 2026-09-17

### 🚀 Features

- *(pr-monitor)* Stretch the sweep cadence on the remaining forge quota ([#1948](https://github.com/intent-hq/intentd/pull/1948))

### 🐛 Bug Fixes

- *(agent-manager)* Release the busy slot before waking a queued process-slot waiter ([#1952](https://github.com/intent-hq/intentd/pull/1952))
- *(pr-monitor)* Sample pausedUntil after snapshot reads and cover it over WSS ([#1954](https://github.com/intent-hq/intentd/pull/1954))

### ⚡ Performance

- *(pr-monitor)* Fold one PR poll into a single GraphQL observation ([#1949](https://github.com/intent-hq/intentd/pull/1949))


## [0.9.70] - 2026-09-17

### 🐛 Bug Fixes

- *(pr-monitor)* Surface the forge rate-limit pause on every active monitor ([#1945](https://github.com/intent-hq/intentd/pull/1945))


## [0.9.69] - 2026-09-17

### 🐛 Bug Fixes

- *(agent-manager)* Gate memory budget on host headroom and emit resumed on timed admission ([#1947](https://github.com/intent-hq/intentd/pull/1947))


## [0.9.68] - 2026-09-17

### 🧪 Testing

- *(install.ps1)* Pester coverage for the startup wait and Scheduled Task registration ([#1944](https://github.com/intent-hq/intentd/pull/1944))


## [0.9.67] - 2026-09-17

### 🐛 Bug Fixes

- *(scripts)* Make the saved-script terminal state total so lost processes reach exited ([#1942](https://github.com/intent-hq/intentd/pull/1942))


## [0.9.66] - 2026-09-16

### 🧪 Testing

- *(services)* Deflake concurrent retire unread settle test ([#1938](https://github.com/intent-hq/intentd/pull/1938))


## [0.9.65] - 2026-09-16

### 🚀 Features

- *(pr-monitor)* Let a parent adopt a settled child's monitor ([#1935](https://github.com/intent-hq/intentd/pull/1935))

### ⚙️ Miscellaneous Tasks

- Select source lints by the *_lint convention and lint their discovery ([#1937](https://github.com/intent-hq/intentd/pull/1937))


## [0.9.64] - 2026-09-16

### 🧪 Testing

- Share a process-group GuardedChild across e2e suites and lint raw Child ([#1928](https://github.com/intent-hq/intentd/pull/1928))


## [0.9.63] - 2026-09-16

### 🐛 Bug Fixes

- Keep workspace PR status fresh (hover fold + cheap monitor polls) ([#1923](https://github.com/intent-hq/intentd/pull/1923))

### 🧪 Testing

- *(core)* Repo-wide fixed-sleep annotation lint with ratcheting baseline ([#1926](https://github.com/intent-hq/intentd/pull/1926))
- *(e2e)* Centralize intentd serve spawns in common::serve_command and add serve_spawn_guard ([#1927](https://github.com/intent-hq/intentd/pull/1927))


## [0.9.62] - 2026-09-16

### 🧪 Testing

- *(sitter,intentd)* Deterministic release-file barriers for the signal-handshake e2e suites ([#1924](https://github.com/intent-hq/intentd/pull/1924))


## [0.9.61] - 2026-09-16

### 🚀 Features

- Opportunistic idle-triggered intentd update restarts ([#1920](https://github.com/intent-hq/intentd/pull/1920))

### ⚙️ Miscellaneous Tasks

- Bump croner from 3.0.1 to 4.0.0 ([#1782](https://github.com/intent-hq/intentd/pull/1782))


## [0.9.60] - 2026-09-16

### 🐛 Bug Fixes

- *(pr-monitor)* Let a live agent adopt a monitor owned by a dead agent ([#1916](https://github.com/intent-hq/intentd/pull/1916))


## [0.9.59] - 2026-09-15

### 🐛 Bug Fixes

- *(services)* Invalidate the gitignore matcher on common-dir info/exclude edits in linked worktrees ([#1910](https://github.com/intent-hq/intentd/pull/1910))


## [0.9.58] - 2026-09-15

### 🐛 Bug Fixes

- *(agent-manager)* Bind the wake_or_create delivery path to the target's session workspace ([#1907](https://github.com/intent-hq/intentd/pull/1907))
- *(services)* Prune .git to its consumed metadata dirs in the shared watch walk ([#1906](https://github.com/intent-hq/intentd/pull/1906))


## [0.9.57] - 2026-09-15

### 🚀 Features

- Share PR context in harness 2.5 ([#1679](https://github.com/intent-hq/intentd/pull/1679))

### 🐛 Bug Fixes

- Report unreadable review threads as unknown and classify GraphQL rate limits ([#1908](https://github.com/intent-hq/intentd/pull/1908))


## [0.9.56] - 2026-09-15

### 🚀 Features

- *(harness)* V2.4 allows markdown links in suggested prompts ([#1900](https://github.com/intent-hq/intentd/pull/1900))
- Drop inline file data from fileBlocks (protocol 10.0) ([#1878](https://github.com/intent-hq/intentd/pull/1878))
- Submodule-aware multi-repo GitHub issue/PR search ([#1879](https://github.com/intent-hq/intentd/pull/1879))

### 🐛 Bug Fixes

- MarkSeen must not bump agent_session.updated_at ([#1873](https://github.com/intent-hq/intentd/pull/1873))
- *(services)* Persist the was_running marker before status reports running ([#1875](https://github.com/intent-hq/intentd/pull/1875))
- *(services)* Drain a resume continuation parked behind the suspend-interrupted worker ([#1892](https://github.com/intent-hq/intentd/pull/1892))
- *(services)* Send notifications/cancelled when a stdio tools/call times out ([#1860](https://github.com/intent-hq/intentd/pull/1860))
- *(events)* Ride all per-daemon watches on the shared hub so a booted daemon holds one inotify instance ([#1876](https://github.com/intent-hq/intentd/pull/1876))
- *(services)* Fold secondary git-root PRs into the workspace displayStatus derivation ([#1884](https://github.com/intent-hq/intentd/pull/1884))
- *(services)* Redrive a recovery send parked behind a releasing worker ([#1881](https://github.com/intent-hq/intentd/pull/1881))
- Isolate preview tunnel capacity and bound queued bytes ([#1898](https://github.com/intent-hq/intentd/pull/1898))
- *(intentd)* Stop charging pool connect PRAGMAs to the acquiring RPC dispatch ([#1894](https://github.com/intent-hq/intentd/pull/1894))
- *(services)* Exclude retired agents from workspace attention and unread ([#1901](https://github.com/intent-hq/intentd/pull/1901))

### 🔧 Refactor

- *(services)* Split agent create into plan and persist phases ([#1886](https://github.com/intent-hq/intentd/pull/1886))
- *(services)* Take WorkspaceId as a persist_agent_create argument ([#1890](https://github.com/intent-hq/intentd/pull/1890))

### 🧪 Testing

- *(transport)* Freeze hyphenated-namespace router methods in the catalog ([#1883](https://github.com/intent-hq/intentd/pull/1883))
- *(services)* Assert unsloth responsiveness tests by ordering, not wall clock ([#1862](https://github.com/intent-hq/intentd/pull/1862))
- *(services)* Pin conditional-write error precedence with a conformance table ([#1866](https://github.com/intent-hq/intentd/pull/1866))
- *(services)* Assert workspace.create validates before any side effect ([#1882](https://github.com/intent-hq/intentd/pull/1882))
- *(services)* Poll watch registry before late-completion assertion in group_settle_with_failed_child_reestablishes_parent_watch ([#1880](https://github.com/intent-hq/intentd/pull/1880))
- *(events)* Assert per-group stream sharing in the registry consolidation test ([#1888](https://github.com/intent-hq/intentd/pull/1888))
- *(services)* Wait on Scheduled in host_exec_failure_persists_last_error_and_recovery_clears_it ([#1895](https://github.com/intent-hq/intentd/pull/1895))
- Wait for the enrolled child before crashing in group_rehydration_settles_retired_child ([#1897](https://github.com/intent-hq/intentd/pull/1897))
- *(core)* Golden + lint for the emitted event-type catalog ([#1885](https://github.com/intent-hq/intentd/pull/1885))
- *(intentd)* Assert the redrive e2e's single wake folds the report into the completion ([#3619](https://github.com/intent-hq/intentd/pull/3619)) ([#1861](https://github.com/intent-hq/intentd/pull/1861))
- *(intentd)* Deflake WSS harness-wake e2e trigger write under load ([#1867](https://github.com/intent-hq/intentd/pull/1867))
- *(intentd)* Wait for stand-in sitter identity and reap it on drop ([#1865](https://github.com/intent-hq/intentd/pull/1865))
- *(intentd)* Deflake last_activity_debounce_coalesces_burst via turn identity ([#1874](https://github.com/intent-hq/intentd/pull/1874))
- *(intentd)* Poll for the verifier completion wake in run_verifier_flip_flow ([#1891](https://github.com/intent-hq/intentd/pull/1891))
- *(intentd)* Retain a failing e2e's tempdir and echo its daemon.log tail ([#1889](https://github.com/intent-hq/intentd/pull/1889))
- *(intentd)* Reserve both loopback stacks in multi_bind_partial_failure_is_all_or_nothing ([#1893](https://github.com/intent-hq/intentd/pull/1893))
- *(intentd)* Bound lastActivity burst emissions by windows spanned ([#1896](https://github.com/intent-hq/intentd/pull/1896))


## [0.9.55] - 2026-09-13

### 🐛 Bug Fixes

- *(task)* Caller-aware terminal guard in task.updateNoteStatus ([#1857](https://github.com/intent-hq/intentd/pull/1857))

### 🧪 Testing

- *(services)* Deflake unsloth dead-child lifecycle tests ([#1851](https://github.com/intent-hq/intentd/pull/1851))
- *(services)* Deflake millisecond-TTL tests with the paused runtime clock ([#1855](https://github.com/intent-hq/intentd/pull/1855))


## [0.9.54] - 2026-09-13

### 🐛 Bug Fixes

- *(store)* Export transfer rows under one read transaction ([#1850](https://github.com/intent-hq/intentd/pull/1850))

### 🧪 Testing

- *(services)* Deflake last_activity_events::burst_coalescing ([#1852](https://github.com/intent-hq/intentd/pull/1852))


## [0.9.53] - 2026-09-13

### 🚀 Features

- *(transport)* Log chat subscription lifecycle and attribute ACP parse failures ([#1853](https://github.com/intent-hq/intentd/pull/1853))


## [0.9.52] - 2026-09-13

### 🚀 Features

- *(notes)* Three-way merge note.setContent on stale expectedVersion and retire the yrs write path ([#1817](https://github.com/intent-hq/intentd/pull/1817))


## [0.9.51] - 2026-09-13

### 🚀 Features

- *(attachments)* IdempotencyKey on placement/begin with 7-day key bindings ([#1841](https://github.com/intent-hq/intentd/pull/1841))

### 🐛 Bug Fixes

- Prune copied submodule worktrees the sandbox tip does not track ([#1831](https://github.com/intent-hq/intentd/pull/1831))
- *(scripts)* Script.start reports `starting` before it replies ([#1839](https://github.com/intent-hq/intentd/pull/1839))

### 🔧 Refactor

- *(git)* Single repo-cache path helper plus test-side guard ([#1837](https://github.com/intent-hq/intentd/pull/1837))

### 📚 Documentation

- *(acp)* Align ws.browser docs with mount-on-demand capture contract ([#1838](https://github.com/intent-hq/intentd/pull/1838))

### 🧪 Testing

- *(events)* Bound and deflake the notify-watcher tests that hang to the nextest kill ([#1830](https://github.com/intent-hq/intentd/pull/1830))
- *(services)* Seam-level regression for opencode/unsloth last-request usage SUM ([#1827](https://github.com/intent-hq/intentd/pull/1827))


## [0.9.50] - 2026-09-13

### 🔧 Refactor

- *(core)* Single GitRemoteUrl parser for GitHub remote URLs ([#1836](https://github.com/intent-hq/intentd/pull/1836))


## [0.9.49] - 2026-09-12

### 🚀 Features

- *(browser)* Carry displayed on registry rows so listTabs includes it ([#1834](https://github.com/intent-hq/intentd/pull/1834))

### 🧪 Testing

- *(services)* Await the row delete before arming the idle timer ([#1829](https://github.com/intent-hq/intentd/pull/1829))
- *(intentd)* Gate the heartbeat reaper in the heartbeat-abort e2e ([#1828](https://github.com/intent-hq/intentd/pull/1828))


## [0.9.48] - 2026-09-12

### 🐛 Bug Fixes

- *(intent-git)* Make test atexit cleanup compile on Windows ([#1835](https://github.com/intent-hq/intentd/pull/1835))

### 🧪 Testing

- *(script-ops)* Bound harness waits inside nextest's terminate budget and reap PTYs on drop ([#1833](https://github.com/intent-hq/intentd/pull/1833))
- Make test scratch dirs self-cleaning ([#1825](https://github.com/intent-hq/intentd/pull/1825))

### ⚙️ Miscellaneous Tasks

- Lint Windows-gated code with clippy on the windows-msvc build job ([#1820](https://github.com/intent-hq/intentd/pull/1820))


## [0.9.47] - 2026-09-12

### 🐛 Bug Fixes

- *(transfer)* Recurse into nested submodules when normalizing CoW sandboxes ([#1818](https://github.com/intent-hq/intentd/pull/1818))
- *(script)* Export PAGER=cat GIT_PAGER=cat to saved-script PTYs ([#1822](https://github.com/intent-hq/intentd/pull/1822))

### 🧪 Testing

- *(services)* Deflake timing tests under host load ([#1826](https://github.com/intent-hq/intentd/pull/1826))
- *(core)* Lint raw repo-slug case folding outside RepoRef ([#1821](https://github.com/intent-hq/intentd/pull/1821))


## [0.9.46] - 2026-09-12

### 🐛 Bug Fixes

- *(transfer)* Move CoW-copied sandbox submodules to the sandbox gitlinks ([#1810](https://github.com/intent-hq/intentd/pull/1810))
- Route remaining repo-slug comparisons through RepoRef ([#1815](https://github.com/intent-hq/intentd/pull/1815))

### 🧪 Testing

- *(intentd)* PTY background-process-group job-control e2e harness ([#1816](https://github.com/intent-hq/intentd/pull/1816))

### ⚙️ Miscellaneous Tasks

- *(lint)* Enable clippy::allow_attributes and migrate allows to expect ([#1813](https://github.com/intent-hq/intentd/pull/1813))


## [0.9.45] - 2026-09-12

### 🚀 Features

- *(sourcecontrol)* Case-insensitive RepoRef identity ([#1809](https://github.com/intent-hq/intentd/pull/1809))

### 🐛 Bug Fixes

- *(intent-core)* Detach login-shell PATH capture from the controlling tty ([#1808](https://github.com/intent-hq/intentd/pull/1808))
- *(services)* Slim the claude-code one-shot utility session ([#1801](https://github.com/intent-hq/intentd/pull/1801))

### 🧪 Testing

- *(store)* Derive expected migration list instead of hard-coding it ([#1805](https://github.com/intent-hq/intentd/pull/1805))


## [0.9.44] - 2026-09-12

### 🐛 Bug Fixes

- *(core)* Avoid char-boundary panic in slug mention stripping ([#1800](https://github.com/intent-hq/intentd/pull/1800))


## [0.9.43] - 2026-09-11

### 🚀 Features

- *(pr-monitor)* Adaptive polling cadence bounded by a configurable hourly budget and the forge rate-limit gate ([#1796](https://github.com/intent-hq/intentd/pull/1796))

### 🐛 Bug Fixes

- *(hooks)* Bound hook dispatch payloads and stop re-queuing oversized messages after a 413 ([#1792](https://github.com/intent-hq/intentd/pull/1792))

### 🔧 Refactor

- *(services)* Require an explicit MessageOrigin at every queue enqueue ([#1797](https://github.com/intent-hq/intentd/pull/1797))


## [0.9.42] - 2026-09-11

### 🚀 Features

- *(agent)* Accept messageMetadata on agent.queueMessage ([#1783](https://github.com/intent-hq/intentd/pull/1783))

### 🐛 Bug Fixes

- *(acp)* Derive hook-bridge ws.script.run ceiling from the hook eval budget ([#1791](https://github.com/intent-hq/intentd/pull/1791))
- *(git)* Detect renames in git.status so a git mv is one R entry ([#1789](https://github.com/intent-hq/intentd/pull/1789))


## [0.9.41] - 2026-09-11

### 🐛 Bug Fixes

- *(acp)* Reject over-budget timeoutSeconds in ws.script.run ([#1787](https://github.com/intent-hq/intentd/pull/1787))


## [0.9.40] - 2026-09-11

### 🐛 Bug Fixes

- Isolate congested tunnel streams ([#1779](https://github.com/intent-hq/intentd/pull/1779))
- Make MCP lifecycle OAuth-aware ([#1778](https://github.com/intent-hq/intentd/pull/1778))


## [0.9.39] - 2026-09-11

### ⚙️ Miscellaneous Tasks

- Update Cargo.lock dependencies


## [0.9.38] - 2026-09-07

### 🧪 Testing

- *(services)* Observe ACP terminal output before letting the child exit ([#1776](https://github.com/intent-hq/intentd/pull/1776))


## [0.9.37] - 2026-09-07

### 🚀 Features

- Match crossWorkspace siblings by GitHub repo identity ([#1774](https://github.com/intent-hq/intentd/pull/1774))


## [0.9.36] - 2026-09-07

### 🧪 Testing

- *(services)* Wait for cat echo to settle before snapshotting terminal buffer ([#1771](https://github.com/intent-hq/intentd/pull/1771))


## [0.9.35] - 2026-09-07

### 🚀 Features

- *(browser)* Route agent browser.exec via the workspace driving client (REV-2) ([#1770](https://github.com/intent-hq/intentd/pull/1770))


## [0.9.34] - 2026-09-06

### 🚀 Features

- *(browser)* Daemon-owned browser tab registry (store, RPCs, events) ([#1763](https://github.com/intent-hq/intentd/pull/1763))

### 🐛 Bug Fixes

- *(attach)* Input-shape second gate for the workspace_api FIFO claim ([#1765](https://github.com/intent-hq/intentd/pull/1765))


## [0.9.33] - 2026-09-06

### 🚀 Features

- Per-workspace browser-client pin + client.list RPCs (REV-2) ([#1760](https://github.com/intent-hq/intentd/pull/1760))


## [0.9.32] - 2026-09-06

### 🐛 Bug Fixes

- *(acp)* Recognize auggie-shaped workspace_api calls so proposals attach ([#1762](https://github.com/intent-hq/intentd/pull/1762))


## [0.9.31] - 2026-09-06

### 🚀 Features

- *(agents)* Configurable tool-payload replay cap and retention compaction ([#1757](https://github.com/intent-hq/intentd/pull/1757))


## [0.9.30] - 2026-09-06

### 🚀 Features

- *(transport)* Capability-gated, identity-aware reverse registry (REV-2) ([#1756](https://github.com/intent-hq/intentd/pull/1756))

### 📚 Documentation

- *(acp)* Document browser tab display state for agents ([#1758](https://github.com/intent-hq/intentd/pull/1758))


## [0.9.29] - 2026-09-06

### 🧪 Testing

- *(services)* Cover shrink-after-delivery-claim on a settled delegation group ([#1752](https://github.com/intent-hq/intentd/pull/1752))
- *(intentd)* Make WSS statement-count e2e immune to lazy read-pool growth ([#1755](https://github.com/intent-hq/intentd/pull/1755))


## [0.9.28] - 2026-09-06

### ⚡ Performance

- Reduce RPC load-path latency (workspace batching, blocking offload, profiling) ([#1702](https://github.com/intent-hq/intentd/pull/1702))


## [0.9.27] - 2026-09-06

### 🐛 Bug Fixes

- *(services)* Serialize delegation_group persistence through one ordered lane ([#1751](https://github.com/intent-hq/intentd/pull/1751))
- *(transfer)* Preserve root remotes, tracking refs and upstream through workspace transfer ([#1749](https://github.com/intent-hq/intentd/pull/1749))


## [0.9.26] - 2026-09-05

### 🐛 Bug Fixes

- *(providers)* Bump codex-acp npx pin to 1.9.0 ([#1741](https://github.com/intent-hq/intentd/pull/1741))

### ⚙️ Miscellaneous Tasks

- Update Cargo.lock dependencies


## [0.9.25] - 2026-09-05

### 🚀 Features

- Add managed Antigravity setup ([#1742](https://github.com/intent-hq/intentd/pull/1742))

### 🐛 Bug Fixes

- *(transport)* Carry persisted assistant metadata on chat terminal deltas ([#1746](https://github.com/intent-hq/intentd/pull/1746))


## [0.9.24] - 2026-09-04

### 🚀 Features

- Back off accept loops on EMFILE, raise RLIMIT_NOFILE, and report fd usage in system.status ([#1740](https://github.com/intent-hq/intentd/pull/1740))


## [0.9.23] - 2026-09-04

### 🚀 Features

- *(protocol)* Add isBackground to workspace agentSummary agent rows ([#1700](https://github.com/intent-hq/intentd/pull/1700))

### 🐛 Bug Fixes

- *(services)* Register the idle debouncer atomically with the count drop ([#1736](https://github.com/intent-hq/intentd/pull/1736))
- *(settings)* Keep stored secrets when settings.update echoes the redaction placeholder ([#1738](https://github.com/intent-hq/intentd/pull/1738))

### 🧪 Testing

- *(agent-manager)* Spawn the agent_root_pids fixture child as a group leader ([#1734](https://github.com/intent-hq/intentd/pull/1734))
- *(tunnel)* Unset INTENTD_TAILCAT_BIN in the missing-binary test ([#1732](https://github.com/intent-hq/intentd/pull/1732))
- *(e2e)* Detach stdio in the DaemonGuard drop test so nextest sees no leak ([#1733](https://github.com/intent-hq/intentd/pull/1733))


## [0.9.22] - 2026-09-04

### 🐛 Bug Fixes

- *(tests)* Poll for watch retirement after the terminal wake in the WSS watch e2e ([#1729](https://github.com/intent-hq/intentd/pull/1729))
- *(transfer)* Carry unpublished submodule commits in the transfer archive ([#1727](https://github.com/intent-hq/intentd/pull/1727))


## [0.9.21] - 2026-09-04

### 🐛 Bug Fixes

- *(services)* Tell the model when recovery replays truncated its tool output ([#1726](https://github.com/intent-hq/intentd/pull/1726))


## [0.9.20] - 2026-09-04

### 📚 Documentation

- *(providers)* State inherited NODE_OPTIONS first in heap-cap precedence ([#1724](https://github.com/intent-hq/intentd/pull/1724))


## [0.9.19] - 2026-09-04

### 🐛 Bug Fixes

- *(agent)* Claim a completion watch before its terminal wake is sent ([#1718](https://github.com/intent-hq/intentd/pull/1718))


## [0.9.18] - 2026-09-04

### 🚀 Features

- *(github)* Add github.issues.get and issue author/timestamps ([#1716](https://github.com/intent-hq/intentd/pull/1716))
- *(workspace)* Add workspace.localChanges RPC ([#1717](https://github.com/intent-hq/intentd/pull/1717))

### 🐛 Bug Fixes

- *(agent)* Emit normal-completion stream:end when an interrupt races a persisted turn ([#1720](https://github.com/intent-hq/intentd/pull/1720))
- *(antigravity)* Classify authenticate RPC timeout as login timeout ([#1721](https://github.com/intent-hq/intentd/pull/1721))
- Honor providers.paths override for claude-code and bump adapter pin to 0.73.0 ([#1714](https://github.com/intent-hq/intentd/pull/1714))


## [0.9.17] - 2026-09-04

### 🚀 Features

- *(harness)* Mint v2.3 with a levers-focused Suggested Next Steps hint ([#1713](https://github.com/intent-hq/intentd/pull/1713))
- *(agent)* Report workspace task status counts in ws.agent.snapshot() ([#1712](https://github.com/intent-hq/intentd/pull/1712))


## [0.9.16] - 2026-09-04

### 🚀 Features

- Report detected device kind ([#1706](https://github.com/intent-hq/intentd/pull/1706))
- *(agent)* Stop parking automatic deliveries behind pending questions ([#1710](https://github.com/intent-hq/intentd/pull/1710))


## [0.9.15] - 2026-09-03

### 🚀 Features

- *(harness)* Mint v2.2 with a one-sentence workspace status message ([#1705](https://github.com/intent-hq/intentd/pull/1705))
- *(transport)* Expose availableIps bind candidates on server.pairingInfo ([#1708](https://github.com/intent-hq/intentd/pull/1708))


## [0.9.14] - 2026-09-03

### 🚀 Features

- Add isolated Antigravity ACP provider ([#1665](https://github.com/intent-hq/intentd/pull/1665))


## [0.9.13] - 2026-09-03

### 🚀 Features

- *(settings)* Add agents.acpNodeMaxOldSpaceMb and plumb it into ACP spawn env ([#1701](https://github.com/intent-hq/intentd/pull/1701))


## [0.9.12] - 2026-09-03

### 🐛 Bug Fixes

- *(services)* Guard task.createPrerequisite content against numbered note.read paste ([#1698](https://github.com/intent-hq/intentd/pull/1698))


## [0.9.11] - 2026-09-03

### 🚀 Features

- Expose note saveAsset to agents ([#1682](https://github.com/intent-hq/intentd/pull/1682))
- Capture Claude CLI identity in provider auth status ([#1685](https://github.com/intent-hq/intentd/pull/1685))
- Monitoring-idle advisories never consume agent watches ([#1686](https://github.com/intent-hq/intentd/pull/1686))

### 🐛 Bug Fixes

- *(intentd)* Actionable error when the tailcat sidecar is missing ([#1687](https://github.com/intent-hq/intentd/pull/1687))
- Honor legacy Codex model selections and prevent silent fallback ([#1675](https://github.com/intent-hq/intentd/pull/1675))
- Reject numbered note.read presentation on note write paths ([#1688](https://github.com/intent-hq/intentd/pull/1688))


## [0.9.10] - 2026-09-03

### 🐛 Bug Fixes

- Complete pending merges with both parents in commit helper ([#1678](https://github.com/intent-hq/intentd/pull/1678))
- Honor explicit Claude CLI authentication status ([#1666](https://github.com/intent-hq/intentd/pull/1666))

### 🧪 Testing

- Fix full-suite gate timeouts and identity hermeticity ([#1681](https://github.com/intent-hq/intentd/pull/1681))


## [0.9.9] - 2026-09-03

### 🚀 Features

- *(transport)* Never advertise loopback in pairing hosts + tailcat picker note ([#1672](https://github.com/intent-hq/intentd/pull/1672))

### ⚡ Performance

- *(store)* Answer unread derivation from a partial covering index ([#1661](https://github.com/intent-hq/intentd/pull/1661))

### 🧪 Testing

- *(services)* Isolate durable phase of report_delivered watch test from spawned persists ([#1667](https://github.com/intent-hq/intentd/pull/1667))
- *(git)* Make fetch timeout fixture deterministic against host network posture ([#1668](https://github.com/intent-hq/intentd/pull/1668))
- *(acp)* Make git_repo fixture independent of host init.defaultBranch ([#1669](https://github.com/intent-hq/intentd/pull/1669))
- *(intentd)* Portable stand-in sitter process name for the WSS update fixture ([#1670](https://github.com/intent-hq/intentd/pull/1670))

### ⚙️ Miscellaneous Tasks

- *(sitter)* Bump intentd-sitter to 0.1.8 ([#1674](https://github.com/intent-hq/intentd/pull/1674))


## [0.9.8] - 2026-09-02

### 🐛 Bug Fixes

- *(services)* Stop infinite advisory-wake retries to retired watchers ([#1655](https://github.com/intent-hq/intentd/pull/1655))

### 🧪 Testing

- *(services)* Make settings-default-effort tests hermetic (seed providers.paths for auggie) ([#1664](https://github.com/intent-hq/intentd/pull/1664))
- *(git)* Make identity tests hermetic vs inherited GIT_* env ([#1659](https://github.com/intent-hq/intentd/pull/1659))


## [0.9.7] - 2026-09-02

### 🚀 Features

- Live provider test-prompt RPC + supportsTestPrompt catalog flag ([#1657](https://github.com/intent-hq/intentd/pull/1657))
- One-time boot migration removes providers.active from config.toml ([#1658](https://github.com/intent-hq/intentd/pull/1658))


## [0.9.6] - 2026-09-02

### 🚀 Features

- Normalize legacy compound model values on settings read ([#1651](https://github.com/intent-hq/intentd/pull/1651))
- *(store)* Migrate compound provider:model session ids to the split pair ([#1653](https://github.com/intent-hq/intentd/pull/1653))
- Specialist model triple (frontmatter + modelOptions + hints) ([#1654](https://github.com/intent-hq/intentd/pull/1654))

### 🐛 Bug Fixes

- *(services)* Map ACP auth-required session failures to actionable login error and demote cached verdict ([#1650](https://github.com/intent-hq/intentd/pull/1650))


## [0.9.5] - 2026-09-02

### 🚀 Features

- *(services)* Export commit-identity GIT_* env into agent-spawned processes ([#1644](https://github.com/intent-hq/intentd/pull/1644))
- Add monotonic settings revisions ([#1636](https://github.com/intent-hq/intentd/pull/1636))
- Defer attention-request surfacing until agent turn ends ([#1639](https://github.com/intent-hq/intentd/pull/1639))
- Add ws.agent.listSpecialists() workspace binding ([#1641](https://github.com/intent-hq/intentd/pull/1641))
- Surface tracked open PRs grouped by state in agent snapshot ([#1643](https://github.com/intent-hq/intentd/pull/1643))
- Hard-reject compound model ids on the wire ([#1647](https://github.com/intent-hq/intentd/pull/1647))
- Resolve providers without compound model prefixes ([#1648](https://github.com/intent-hq/intentd/pull/1648))

### 🐛 Bug Fixes

- *(store)* Rank search.messages from dense context table, not fat rows ([#1640](https://github.com/intent-hq/intentd/pull/1640))
- Merge configured Codex catalog entries ([#1621](https://github.com/intent-hq/intentd/pull/1621))
- *(services)* Claude-code ACP auth fallback no longer treats model list as proof of auth ([#1642](https://github.com/intent-hq/intentd/pull/1642))
- *(services)* Fail fast on hard-false cached auth verdict at agent create/delegate ([#1645](https://github.com/intent-hq/intentd/pull/1645))


## [0.9.4] - 2026-09-01

### 🐛 Bug Fixes

- Suppress verbatim report repeat in terminal completion wake ([#1635](https://github.com/intent-hq/intentd/pull/1635))


## [0.9.3] - 2026-09-01

### 🚀 Features

- *(git)* Commit in registered secondary git roots via gitRootId ([#1631](https://github.com/intent-hq/intentd/pull/1631))


## [0.9.2] - 2026-09-01

### 🚀 Features

- *(core)* Harden secrets.json with owner-only DACL and hidden attribute on Windows ([#1624](https://github.com/intent-hq/intentd/pull/1624))
- *(core)* Rename default secrets file to ~/intent/.secrets.json with one-time legacy migration ([#1632](https://github.com/intent-hq/intentd/pull/1632))
- *(git)* Expose hasUpstream + unpushedCount on git.status ([#1622](https://github.com/intent-hq/intentd/pull/1622))
- Restore legacy workspace importer (revert #1616) ([#1626](https://github.com/intent-hq/intentd/pull/1626))
- *(server)* Expose tcAddress in pairing/system.status + pair listen-target picker ([#1623](https://github.com/intent-hq/intentd/pull/1623))

### 🐛 Bug Fixes

- *(services)* Decouple auto-commit generation timeouts from prompt enhancement ([#1627](https://github.com/intent-hq/intentd/pull/1627))

### 🔧 Refactor

- *(intentd)* Reuse intent-core write_private for exported pairing images ([#1628](https://github.com/intent-hq/intentd/pull/1628))


## [0.9.1] - 2026-09-01

### 🚀 Features

- *(server)* Tailcat tunnel sidecar (server.tunnel.*) ([#1618](https://github.com/intent-hq/intentd/pull/1618))


## [0.9.0] - 2026-09-01

### 🚀 Features

- *(agents)* Raise reportToParentDebounceSeconds default to 30 s ([#1613](https://github.com/intent-hq/intentd/pull/1613))

### 🐛 Bug Fixes

- Retract flushed-but-undelivered report wakes at settlement ([#1614](https://github.com/intent-hq/intentd/pull/1614))

### 🔧 Refactor

- [**breaking**] Remove legacy workspace importer ([#1616](https://github.com/intent-hq/intentd/pull/1616))


## [0.8.32] - 2026-09-01

### ⚙️ Miscellaneous Tasks

- Update Cargo.lock dependencies


## [0.8.31] - 2026-08-31

### 🐛 Bug Fixes

- *(store)* Project workspace.list pr_monitor read, skip snapshot blobs ([#1611](https://github.com/intent-hq/intentd/pull/1611))

### 🧪 Testing

- *(git)* Deflake concurrent_calls_share_one_flight ([#1608](https://github.com/intent-hq/intentd/pull/1608))


## [0.8.30] - 2026-08-31

### 🚀 Features

- Debounce reportToParent parent wake and combine with completion ([#1605](https://github.com/intent-hq/intentd/pull/1605))
- Daemon-owned agent lock state over the protocol ([#1603](https://github.com/intent-hq/intentd/pull/1603))
- *(mcp)* Per-workspace MCP server disable layered over global setting ([#1604](https://github.com/intent-hq/intentd/pull/1604))
- PR-aware checkout — head branch + base-branch merge target ([#1606](https://github.com/intent-hq/intentd/pull/1606))


## [0.8.29] - 2026-08-31

### 🚀 Features

- ContextLinks param on workspace.create persisted on the Workspace wire shape ([#1601](https://github.com/intent-hq/intentd/pull/1601))

### 🐛 Bug Fixes

- ACP fallback probe + real-CLI login hint for the claude-code auth verdict ([#1599](https://github.com/intent-hq/intentd/pull/1599))


## [0.8.28] - 2026-08-31

### 🐛 Bug Fixes

- *(store)* Chunked cascade pre-delete for agent session delete ([#1597](https://github.com/intent-hq/intentd/pull/1597))


## [0.8.27] - 2026-08-31

### 🚀 Features

- Incremental mid-turn persistence of heavy tool blocks (#3884 part 2) ([#1595](https://github.com/intent-hq/intentd/pull/1595))


## [0.8.26] - 2026-08-30

### ⚙️ Miscellaneous Tasks

- Update Cargo.toml dependencies


## [0.8.25] - 2026-08-30

### 🐛 Bug Fixes

- Label watch wakes for non-child agents as 'Watched agent' ([#1591](https://github.com/intent-hq/intentd/pull/1591))


## [0.8.24] - 2026-08-30

### 🚀 Features

- *(store)* Heavy-payload side table for agent_message ([#1588](https://github.com/intent-hq/intentd/pull/1588))


## [0.8.23] - 2026-08-30

### 🚀 Features

- *(models)* Stale-while-revalidate background refresh for models.list ([#1583](https://github.com/intent-hq/intentd/pull/1583))
- *(services)* Agent.resolveProposal RPC with resolution notices ([#1581](https://github.com/intent-hq/intentd/pull/1581))
- *(hooks)* Cron and runAt schedule kinds for ws.hook.schedule ([#1586](https://github.com/intent-hq/intentd/pull/1586))

### 🐛 Bug Fixes

- Flush parked archive notices in the auto-unarchiving user turn ([#1587](https://github.com/intent-hq/intentd/pull/1587))


## [0.8.22] - 2026-08-30

### 🚀 Features

- *(services)* Advisory wake for monitoring-idle children (hooks/PR monitors) ([#1578](https://github.com/intent-hq/intentd/pull/1578))


## [0.8.21] - 2026-08-30

### 🐛 Bug Fixes

- *(services)* Resolve symlinks before enforcing file.* and host.exec workspace containment ([#1575](https://github.com/intent-hq/intentd/pull/1575))


## [0.8.20] - 2026-08-29

### 🚀 Features

- *(services)* Ingest usage_update used/size as context-occupancy signal ([#1574](https://github.com/intent-hq/intentd/pull/1574))

### 🐛 Bug Fixes

- *(services)* Normalize codex thoughtTokens to disjoint storage at ingestion ([#1572](https://github.com/intent-hq/intentd/pull/1572))


## [0.8.19] - 2026-08-29

### 🐛 Bug Fixes

- *(services)* Fail closed on empty containment root in file.* ops ([#1571](https://github.com/intent-hq/intentd/pull/1571))


## [0.8.18] - 2026-08-29

### 🐛 Bug Fixes

- *(services)* Preserve totals-only usage reports as degraded input-attributed usage ([#1566](https://github.com/intent-hq/intentd/pull/1566))
- *(services)* Ingest grok's _meta.usage whole-prompt bill ([#1567](https://github.com/intent-hq/intentd/pull/1567))


## [0.8.17] - 2026-08-29

### 🐛 Bug Fixes

- Fall back to repositoryPath when resolving workspace on-disk paths ([#1563](https://github.com/intent-hq/intentd/pull/1563))


## [0.8.16] - 2026-08-29

### 🐛 Bug Fixes

- *(pr-monitor)* Stop reporting transient mergeable/merge-state transitions to unknown ([#1561](https://github.com/intent-hq/intentd/pull/1561))
- *(services)* Provider-keyed usage-report accumulation semantics ([#1562](https://github.com/intent-hq/intentd/pull/1562))


## [0.8.15] - 2026-08-29

### 🐛 Bug Fixes

- Accept renamed production sitter in system.requestUpdate ([#1559](https://github.com/intent-hq/intentd/pull/1559))


## [0.8.14] - 2026-08-28

### 🚀 Features

- *(agent)* Prepend A2A sender header on agent-origin sends ([#1553](https://github.com/intent-hq/intentd/pull/1553))
- Add bundled vulnerability scanner ([#1529](https://github.com/intent-hq/intentd/pull/1529))


## [0.8.13] - 2026-08-28

### 🐛 Bug Fixes

- Retry durable wakes and bound reverse requests ([#1514](https://github.com/intent-hq/intentd/pull/1514))


## [0.8.12] - 2026-08-28

### 🚀 Features

- Add Chief cross-workspace agent messaging ([#1543](https://github.com/intent-hq/intentd/pull/1543))

### 🐛 Bug Fixes

- *(services)* Survive watch exhaustion — registrar retry, Linux single inotify group, system.status coverage ([#1550](https://github.com/intent-hq/intentd/pull/1550))


## [0.8.11] - 2026-08-28

### 🚀 Features

- *(transport)* Time subscribe fast-path snapshot emission, WARN above threshold ([#1545](https://github.com/intent-hq/intentd/pull/1545))
- *(transport)* System.requestUpdate RPC to trigger a sitter update check ([#1546](https://github.com/intent-hq/intentd/pull/1546))

### 🐛 Bug Fixes

- *(transport)* Use monotonic clock for WSS heartbeat pong bookkeeping ([#1547](https://github.com/intent-hq/intentd/pull/1547))

### 🧪 Testing

- *(intentd)* Scale repro for concurrent cold-start chat.subscribe seq-0 latency ([#1549](https://github.com/intent-hq/intentd/pull/1549))


## [0.8.10] - 2026-08-27

### 🐛 Bug Fixes

- *(transport)* Release RPC limiter permit before awaiting the outbound send ([#1541](https://github.com/intent-hq/intentd/pull/1541))

### ⚡ Performance

- Strip metadata.initialMessage from the AgentLite projection ([#1542](https://github.com/intent-hq/intentd/pull/1542))


## [0.8.9] - 2026-08-27

### 🚀 Features

- *(settings)* PeerAgents tokenImpact annotation + label rename ([#1539](https://github.com/intent-hq/intentd/pull/1539))


## [0.8.8] - 2026-08-27

### 🚀 Features

- Enforce orchestrator tool restrictions across providers via specialist role ([#1532](https://github.com/intent-hq/intentd/pull/1532))

### 🐛 Bug Fixes

- *(models)* Re-probe provider model catalogs older than 24h on models.list ([#1538](https://github.com/intent-hq/intentd/pull/1538))


## [0.8.7] - 2026-08-27

### 🚀 Features

- *(services)* Agent liveness observability for long tool-heavy turns ([#1535](https://github.com/intent-hq/intentd/pull/1535))


## [0.8.6] - 2026-08-27

### 🚀 Features

- *(intentd)* Log version, build commit, and protocol at serve startup ([#1531](https://github.com/intent-hq/intentd/pull/1531))

### 🐛 Bug Fixes

- *(services)* Sweep pending idle debouncer on workspace delete ([#1528](https://github.com/intent-hq/intentd/pull/1528))
- *(git)* Cap git.status files list at 5000 entries with additive truncation markers ([#1530](https://github.com/intent-hq/intentd/pull/1530))

### ⚙️ Miscellaneous Tasks

- Update monorepo references for the intent-hq/intent rename ([#1534](https://github.com/intent-hq/intentd/pull/1534))


## [0.8.5] - 2026-08-27

### 🚀 Features

- *(acp)* Merge spawnPeer into agent.create with topLevel option ([#1520](https://github.com/intent-hq/intentd/pull/1520))
- *(transport)* Slim projection for note.subscribe snapshot and deltas ([#1526](https://github.com/intent-hq/intentd/pull/1526))
- *(services)* Persist auto-unarchive notice and inject it into the triggering turn prompt ([#1521](https://github.com/intent-hq/intentd/pull/1521))
- *(transport)* Agent.list retiredOnly param and retiredCount field ([#1523](https://github.com/intent-hq/intentd/pull/1523))

### 🐛 Bug Fixes

- *(services)* Cancel pending last-activity schedule on workspace delete ([#1522](https://github.com/intent-hq/intentd/pull/1522))
- *(services)* Deflake harness_wake lifecycle capture under parallel tests ([#1525](https://github.com/intent-hq/intentd/pull/1525))

### ⚡ Performance

- *(store)* Trigger-maintained per-session message stats counters ([#1524](https://github.com/intent-hq/intentd/pull/1524))


## [0.8.4] - 2026-08-27

### 🚀 Features

- *(services)* Retire cancels hooks and PR monitors, resolves watches, and cascades to settled descendants ([#1517](https://github.com/intent-hq/intentd/pull/1517))


## [0.8.3] - 2026-08-26

### 🚀 Features

- *(acp)* Scope filters on ws.agent.list and honor includeCompleted ([#1513](https://github.com/intent-hq/intentd/pull/1513))


## [0.8.2] - 2026-08-26

### 🚀 Features

- *(mcp)* Add ws.hook.get(hookId) binding to recover retired hook scripts ([#1509](https://github.com/intent-hq/intentd/pull/1509))
- *(transport)* Optional slim projection on note.list (protocol 8.1) ([#1508](https://github.com/intent-hq/intentd/pull/1508))

### 🐛 Bug Fixes

- *(acp)* Stderr drain survives connection drop so dying words are captured ([#1506](https://github.com/intent-hq/intentd/pull/1506))
- Remove the assignment-fence quarantine from delegated agents ([#1507](https://github.com/intent-hq/intentd/pull/1507))
- *(services)* Stderr capture hint sweeps the process group before settling ([#1512](https://github.com/intent-hq/intentd/pull/1512))


## [0.8.1] - 2026-08-26

### 🐛 Bug Fixes

- Raise default stream-stall threshold to 5 minutes ([#1505](https://github.com/intent-hq/intentd/pull/1505))


## [0.8.0] - 2026-08-26

### 🚀 Features

- [**breaking**] Make the slim conversation projection the wire default (protocol 8.0) ([#1502](https://github.com/intent-hq/intentd/pull/1502))

### 🐛 Bug Fixes

- Evict pending-question registries on agent delete + self-contained dismiss events ([#1496](https://github.com/intent-hq/intentd/pull/1496))
- Compound/per-method rpc statement budgets for agent.sendMessage + workspace.unarchive ([#1493](https://github.com/intent-hq/intentd/pull/1493))

### 🧪 Testing

- *(intentd)* Deflake tunnel closed-port test by holding the port reservation ([#1492](https://github.com/intent-hq/intentd/pull/1492))


## [0.7.63] - 2026-08-26

### 🚀 Features

- *(services)* Reject unknown specialist ids at spawn and update seams ([#1498](https://github.com/intent-hq/intentd/pull/1498))

### ⚡ Performance

- *(store)* Keep message content out of the search.messages ranking phase ([#1494](https://github.com/intent-hq/intentd/pull/1494))
- *(store)* Batch agent queue write-through into chunked bulk inserts ([#1499](https://github.com/intent-hq/intentd/pull/1499))

### 🧪 Testing

- *(intent-git)* Poison hermetic config reads so CI exercises host-gitconfig isolation ([#1495](https://github.com/intent-hq/intentd/pull/1495))


## [0.7.62] - 2026-08-26

### 🚀 Features

- Add scoped sibling workspace proposals ([#1453](https://github.com/intent-hq/intentd/pull/1453))
- Harden agent coordination and runtime diagnostics ([#1484](https://github.com/intent-hq/intentd/pull/1484))


## [0.7.61] - 2026-08-26

### 🚀 Features

- *(specialists)* Alias support in the specialist schema (coordinator → spec-writer) ([#1488](https://github.com/intent-hq/intentd/pull/1488))

### 🐛 Bug Fixes

- *(services)* Schedule lastActivity only at turn boundaries ([#1489](https://github.com/intent-hq/intentd/pull/1489))


## [0.7.60] - 2026-08-26

### 🚀 Features

- *(providers)* Gate cortex and droid behind enable env vars ([#1482](https://github.com/intent-hq/intentd/pull/1482))

### 🐛 Bug Fixes

- *(services)* Suppress mid-turn stall advisory while a tool call is in flight ([#1481](https://github.com/intent-hq/intentd/pull/1481))

### 🧪 Testing

- *(intentd)* Deflake tunnel oversize 1009 close under parallel suite load ([#1486](https://github.com/intent-hq/intentd/pull/1486))


## [0.7.59] - 2026-08-26

### 🚀 Features

- Allow MCP tool calls from hooks via ws.mcp.* bindings ([#1483](https://github.com/intent-hq/intentd/pull/1483))
- *(providers)* Kills_child_on_interrupt quirk tears down leaking providers after cancel ([#1479](https://github.com/intent-hq/intentd/pull/1479))

### 🐛 Bug Fixes

- Return workspace-not-found from note.list instead of raw FK error on spec reseed ([#1473](https://github.com/intent-hq/intentd/pull/1473))


## [0.7.58] - 2026-08-25

### 🚀 Features

- *(specialists)* Role/teamAgents/icon picker-metadata frontmatter keys ([#1477](https://github.com/intent-hq/intentd/pull/1477))
- *(acp)* Add ws.agent.spawnPeer with top-level gating and target-side sender watch ([#1468](https://github.com/intent-hq/intentd/pull/1468))

### 🐛 Bug Fixes

- *(agents)* Fan attention wakes out to all active completion watches ([#1478](https://github.com/intent-hq/intentd/pull/1478))
- *(services)* Set parent_agent_id on wakeOrCreate-created agents ([#1476](https://github.com/intent-hq/intentd/pull/1476))


## [0.7.57] - 2026-08-25

### 🚀 Features

- *(acp)* Ws.chat.unread() unread digest behind opt-in unreadSummaries toggle ([#1469](https://github.com/intent-hq/intentd/pull/1469))
- Peer agent collaboration - agentFeatures settings, soft agent retire ([#1451](https://github.com/intent-hq/intentd/pull/1451))

### 🧪 Testing

- *(intentd)* Deflake sub-threshold dequeue-annotation WSS e2e via measured wait ([#1472](https://github.com/intent-hq/intentd/pull/1472))

### ⚙️ Miscellaneous Tasks

- Revert ws.chat.unread() unread digest ([#1469](https://github.com/intent-hq/intentd/pull/1469)) ([#1475](https://github.com/intent-hq/intentd/pull/1475))


## [0.7.56] - 2026-08-25

### 🚀 Features

- *(agents)* Reject explicit watches on an agent already waiting on the caller ([#1456](https://github.com/intent-hq/intentd/pull/1456))
- *(harness)* Mint harness v1.1 with rewritten feature sections ([#1464](https://github.com/intent-hq/intentd/pull/1464))
- *(acp)* Condensed ws.* docs rendering for the system prompt ([#1465](https://github.com/intent-hq/intentd/pull/1465))
- Emit stalled/resumed agent:stream:status events mid-turn ([#1462](https://github.com/intent-hq/intentd/pull/1462))
- Remove Ralph specialist and ralph-loop agent type ([#1458](https://github.com/intent-hq/intentd/pull/1458))
- Refresh expired MCP OAuth tokens at header build time ([#1463](https://github.com/intent-hq/intentd/pull/1463))
- *(settings)* TokenImpact annotations on agentFeatures definitions ([#1467](https://github.com/intent-hq/intentd/pull/1467))
- *(transport)* Expose prettyHostname on host.status, server.pairingInfo, and system.status ([#1466](https://github.com/intent-hq/intentd/pull/1466))

### 🐛 Bug Fixes

- Restore first-turn self-naming for user-created agents ([#1454](https://github.com/intent-hq/intentd/pull/1454))
- *(services)* Exclude idle children from runningSubAgents snapshot count ([#1457](https://github.com/intent-hq/intentd/pull/1457))
- *(events)* Cap event.query response size below the 1 MiB frame warn threshold

### 🧪 Testing

- *(intentd)* Deflake e2e_wss_auto_unarchive by keeping the autoUnarchive frame ([#1460](https://github.com/intent-hq/intentd/pull/1460))


## [0.7.55] - 2026-08-24

### 🚀 Features

- *(services)* Derive workspace unread from per-agent seen markers ([#1450](https://github.com/intent-hq/intentd/pull/1450))


## [0.7.54] - 2026-08-24

### 🚀 Features

- Add privacy-safe stream lifecycle telemetry ([#1352](https://github.com/intent-hq/intentd/pull/1352))


## [0.7.53] - 2026-08-24

### 📚 Documentation

- Teach agents inline workspace image embedding in chat ([#1448](https://github.com/intent-hq/intentd/pull/1448))


## [0.7.52] - 2026-08-24

### 🚀 Features

- *(acp)* Self-describing send outcomes for naive senders ([#1439](https://github.com/intent-hq/intentd/pull/1439))
- *(acp)* Atomic replacePending option on ws.agent.send / sendToTask
- *(agents)* Accept image-reference blocks ({type:'image', attachmentId}) in sendMessage/create ([#1446](https://github.com/intent-hq/intentd/pull/1446))

### 🐛 Bug Fixes

- *(services)* Surface zero-started batch delegate with summary, warning, and after_all advisory wake ([#1442](https://github.com/intent-hq/intentd/pull/1442))

### 📚 Documentation

- *(acp)* Clarify A2A send outcome shapes and single-pending-message rule ([#1440](https://github.com/intent-hq/intentd/pull/1440))

### ⚡ Performance

- *(git)* O(diff) hard reset in CoW checkout provisioning ([#1447](https://github.com/intent-hq/intentd/pull/1447))

### 🧪 Testing

- *(intent-git)* Isolate auth config-read tests from host gitconfig ([#1443](https://github.com/intent-hq/intentd/pull/1443))


## [0.7.51] - 2026-08-24

### 🐛 Bug Fixes

- *(sourcecontrol)* Robust gh discovery + enriched no-token error ([#1438](https://github.com/intent-hq/intentd/pull/1438))


## [0.7.50] - 2026-08-24

### 🚀 Features

- Specialist replacement directory at startup ([#1435](https://github.com/intent-hq/intentd/pull/1435))


## [0.7.49] - 2026-08-24

### 🚀 Features

- Multi-select endpoint picker for intentd pair + --select-endpoints ([#1433](https://github.com/intent-hq/intentd/pull/1433))

### 🐛 Bug Fixes

- *(voice)* Sanitize keyterms sent to ElevenLabs ([#1434](https://github.com/intent-hq/intentd/pull/1434))


## [0.7.48] - 2026-08-24

### 🚀 Features

- Support a list of IPs for server.bindAddress ([#1431](https://github.com/intent-hq/intentd/pull/1431))


## [0.7.47] - 2026-08-23

### 🚀 Features

- *(providers)* Flag grok and droid as truncating tool descriptions ([#1429](https://github.com/intent-hq/intentd/pull/1429))
- Always run startup resume sweep on update-triggered restarts ([#1428](https://github.com/intent-hq/intentd/pull/1428))


## [0.7.46] - 2026-08-23

### 🐛 Bug Fixes

- Lint macOS-gated code in CI and fix pedantic clippy warnings ([#1425](https://github.com/intent-hq/intentd/pull/1425))


## [0.7.45] - 2026-08-23

### 🐛 Bug Fixes

- *(services)* Always drop the ACP default pseudo-row when real rows exist ([#1419](https://github.com/intent-hq/intentd/pull/1419))


## [0.7.44] - 2026-08-23

### 🚀 Features

- *(acp)* Replace claude-code preset system prompt with assembled prompt ([#1421](https://github.com/intent-hq/intentd/pull/1421))

### ⚡ Performance

- *(services)* Cap agent.list row previews to a render-sized budget ([#1422](https://github.com/intent-hq/intentd/pull/1422))


## [0.7.43] - 2026-08-23

### 🐛 Bug Fixes

- Treat empty harness-wake responses as failed recovery, not completion ([#1418](https://github.com/intent-hq/intentd/pull/1418))


## [0.7.42] - 2026-08-23

### 🚀 Features

- *(acp)* Serve compact workspace_api description to truncating providers ([#1415](https://github.com/intent-hq/intentd/pull/1415))
- *(acp)* Send excludeDynamicSections in claude-code systemPrompt meta ([#1413](https://github.com/intent-hq/intentd/pull/1413))

### 🐛 Bug Fixes

- Close the LRU/cap eviction TOCTOU with claim-before-kill ([#1416](https://github.com/intent-hq/intentd/pull/1416))


## [0.7.41] - 2026-08-23

### 🐛 Bug Fixes

- Rate-limit backoff for pr refresh + git root sweeps ([#1412](https://github.com/intent-hq/intentd/pull/1412))


## [0.7.40] - 2026-08-22

### 🐛 Bug Fixes

- Default host.exec cwd to the workspace root and surface in-hook exec failures


## [0.7.39] - 2026-08-22

### 🚀 Features

- Add mcp.testConnection connection/auth probe RPC (protocol 7.3) ([#1408](https://github.com/intent-hq/intentd/pull/1408))
- *(rpc)* Add agent.listUserMessages returning a bounded user-message index ([#1407](https://github.com/intent-hq/intentd/pull/1407))


## [0.7.38] - 2026-08-22

### 🚀 Features

- *(settings)* Flip agentFeatures.taskGraph default to on ([#1405](https://github.com/intent-hq/intentd/pull/1405))


## [0.7.37] - 2026-08-22

### 🚀 Features

- *(agents)* Fail fast on disabled or unavailable providers at create/delegate ([#1403](https://github.com/intent-hq/intentd/pull/1403))

### 🐛 Bug Fixes

- *(services)* Re-resolve model.default when providers.active switches ([#1401](https://github.com/intent-hq/intentd/pull/1401))


## [0.7.36] - 2026-08-22

### 🐛 Bug Fixes

- *(providers)* Apply codex model via session/set_config_option ([#1395](https://github.com/intent-hq/intentd/pull/1395))
- Make pending question markers authoritative ([#1350](https://github.com/intent-hq/intentd/pull/1350))
- *(services)* Derive pr_ready only when the PR is truly mergeable ([#1402](https://github.com/intent-hq/intentd/pull/1402))


## [0.7.35] - 2026-08-22

### 🚀 Features

- Send task-derived agent name as session/new _meta.sessionTitle for codex ([#1392](https://github.com/intent-hq/intentd/pull/1392))
- Preserve Auggie legacy model metadata ([#1333](https://github.com/intent-hq/intentd/pull/1333))

### 🐛 Bug Fixes

- *(providers)* Bump codex-acp npx pin to 1.6.2 ([#1394](https://github.com/intent-hq/intentd/pull/1394))
- Harden stale-path staging and status refresh ([#1334](https://github.com/intent-hq/intentd/pull/1334))
- Make delegate tests hermetic — no real auggie dependency ([#1393](https://github.com/intent-hq/intentd/pull/1393))


## [0.7.34] - 2026-08-21

### 🐛 Bug Fixes

- *(services)* Re-fetch stale non-Merged PR pool entries during the git-root sweep ([#1390](https://github.com/intent-hq/intentd/pull/1390))


## [0.7.33] - 2026-08-21

### 🐛 Bug Fixes

- *(services)* Terminal PR verdicts override stale entries in the list PR pool ([#1387](https://github.com/intent-hq/intentd/pull/1387))


## [0.7.32] - 2026-08-21

### 📚 Documentation

- ShowTab reveals by activating in a visible panel without stealing focus ([#1384](https://github.com/intent-hq/intentd/pull/1384))


## [0.7.31] - 2026-08-21

### 🔧 Refactor

- Complete the pedantic clippy burndown, empty the temporary allowlist ([#1382](https://github.com/intent-hq/intentd/pull/1382))


## [0.7.30] - 2026-08-21

### 🔧 Refactor

- Burn down pedantic must_use, cast, and signature-adjacent lints ([#1379](https://github.com/intent-hq/intentd/pull/1379))

### ⚡ Performance

- Keep workspace.list/get enrichment off note bodies and duplicate session reads ([#1378](https://github.com/intent-hq/intentd/pull/1378))


## [0.7.29] - 2026-08-21

### 🚀 Features

- First-class provider param on agent.delegate ([#1375](https://github.com/intent-hq/intentd/pull/1375))

### 🐛 Bug Fixes

- *(git)* Order intentd's credential helper ahead of OS-default ones ([#1364](https://github.com/intent-hq/intentd/pull/1364))
- Add workspace.delete to the compound-op statement tier ([#3074](https://github.com/intent-hq/intentd/pull/3074))
- Self-heal default provider settings and remove positional auggie fallback ([#1373](https://github.com/intent-hq/intentd/pull/1373))
- Surface a client-visible terminal state for wedged turns ([#1374](https://github.com/intent-hq/intentd/pull/1374))

### 📚 Documentation

- Burn down pedantic missing_errors_doc and missing_panics_doc ([#1371](https://github.com/intent-hq/intentd/pull/1371))
- Burn down pedantic doc_markdown ([#1367](https://github.com/intent-hq/intentd/pull/1367))


## [0.7.28] - 2026-08-21

### 🔧 Refactor

- Burn down pedantic style and Option/format lints ([#1360](https://github.com/intent-hq/intentd/pull/1360))

### 🧪 Testing

- De-flake hook rehydration countdown tests racing the run loop


## [0.7.27] - 2026-08-21

### 🐛 Bug Fixes

- Make dev-env intent-services tests hermetic and macOS-safe ([#1355](https://github.com/intent-hq/intentd/pull/1355))
- *(acp)* Truncate oversized workspace_api output inline when file redirect fails ([#1354](https://github.com/intent-hq/intentd/pull/1354))
- Preserve structured browser.exec action-result errors on the agent surface ([#1363](https://github.com/intent-hq/intentd/pull/1363))
- Batch agent.getSubscriptions status reads into one IN-list query ([#1357](https://github.com/intent-hq/intentd/pull/1357))
- Emit agent:process:evicted with reason idle-ttl from the TTL idle sweep ([#1356](https://github.com/intent-hq/intentd/pull/1356))
- Stop serving tokenUsage on workspace.list rows and agentSummary on archived rows ([#1359](https://github.com/intent-hq/intentd/pull/1359))

### 📚 Documentation

- Document hidden-by-default tabs, showTab action, and listTabs visibility ([#1358](https://github.com/intent-hq/intentd/pull/1358))
- Workspace-inactive semantics for showTab/focusTab/openTab ([#1362](https://github.com/intent-hq/intentd/pull/1362))


## [0.7.26] - 2026-08-20

### ⚙️ Miscellaneous Tasks

- Add clippy pedantic ratchet scaffold ([#1351](https://github.com/intent-hq/intentd/pull/1351))


## [0.7.25] - 2026-08-20

### 🐛 Bug Fixes

- Retry transient provider fetch failures instead of failing the turn terminally ([#1347](https://github.com/intent-hq/intentd/pull/1347))


## [0.7.24] - 2026-08-20

### 🚀 Features

- Stamp agent-flipped completions as wake triggers ([#1340](https://github.com/intent-hq/intentd/pull/1340))

### 🐛 Bug Fixes

- *(providers)* Version-gate auggie spawn and honor auggie-path marker ([#1299](https://github.com/intent-hq/intentd/pull/1299))
- Reject agent.watch on idle target with no waiting reasons ([#1341](https://github.com/intent-hq/intentd/pull/1341))
- Resolve rpc_profile budget warnings for transfer.plan, create, and list ([#1344](https://github.com/intent-hq/intentd/pull/1344))


## [0.7.23] - 2026-08-20

### 🚀 Features

- *(services)* Merge git-root and monitor PRs into pullRequests on list emit paths ([#1330](https://github.com/intent-hq/intentd/pull/1330))
- Fold agent-monitored PRs into the displayStatus derivation ([#1329](https://github.com/intent-hq/intentd/pull/1329))
- *(services)* Stamp shared queueInfo.batchId on batch-flushed rows ([#1335](https://github.com/intent-hq/intentd/pull/1335))

### 🐛 Bug Fixes

- Preserve hook nextRunAt across daemon restarts ([#1327](https://github.com/intent-hq/intentd/pull/1327))
- Suppress same-settlement duplicate report delivery after reportToParent wake ([#1326](https://github.com/intent-hq/intentd/pull/1326))
- Default WSS bind to 127.0.0.1; bind-address picker in pair flow ([#1325](https://github.com/intent-hq/intentd/pull/1325))
- Omit metadata.initialMessage from agent.list rows (monorepo#2932) ([#1337](https://github.com/intent-hq/intentd/pull/1337))

### 📚 Documentation

- Teach ws.browser docs + help text the tab ownership ops ([#1319](https://github.com/intent-hq/intentd/pull/1319))

### ⚙️ Miscellaneous Tasks

- Tighten unused-externally pub items to pub(crate); delete dead code ([#1331](https://github.com/intent-hq/intentd/pull/1331))
- Remove unused crate dependencies and add cargo-shear CI gate ([#1323](https://github.com/intent-hq/intentd/pull/1323))
- Audit dead_code allows; delete dead code, justify keepers ([#1324](https://github.com/intent-hq/intentd/pull/1324))


## [0.7.22] - 2026-08-19

### 🐛 Bug Fixes

- Persist agent:failed wake dedup so restarts and re-arms never re-deliver historical failures ([#1316](https://github.com/intent-hq/intentd/pull/1316))
- Enrich agent:failed and agent:deleted wake events with agentName ([#1318](https://github.com/intent-hq/intentd/pull/1318))
- Auto-redrive suspected-truncated turns on delegated in-task agents ([#1317](https://github.com/intent-hq/intentd/pull/1317))

### ⚙️ Miscellaneous Tasks

- Bump sha2 to 0.11 ([#1321](https://github.com/intent-hq/intentd/pull/1321))


## [0.7.21] - 2026-08-19

### 🚀 Features

- Byte-budget slim conversation pages at ~512KB ([#1314](https://github.com/intent-hq/intentd/pull/1314))

### 🐛 Bug Fixes

- Dedup completion wakes per (watcher, completion) so restarts and re-arms never re-deliver ([#1313](https://github.com/intent-hq/intentd/pull/1313))


## [0.7.20] - 2026-08-18

### 📚 Documentation

- Teach agents to reuse existing browser tabs ([#1310](https://github.com/intent-hq/intentd/pull/1310))


## [0.7.19] - 2026-08-18

### 🚀 Features

- Agent.getMessageBlock — one full content block on demand (protocol v7.2) ([#1306](https://github.com/intent-hq/intentd/pull/1306))
- LastToolUse preview column + agent:last-message event ([#1307](https://github.com/intent-hq/intentd/pull/1307))


## [0.7.18] - 2026-08-18

### 🚀 Features

- Slim tool/image projection for conversation reads ([#1304](https://github.com/intent-hq/intentd/pull/1304))


## [0.7.17] - 2026-08-18

### 🐛 Bug Fixes

- Repo-cache create progress visibility, re-clone signal, freshness TTL, env-overridable timeouts ([#1301](https://github.com/intent-hq/intentd/pull/1301))


## [0.7.16] - 2026-08-17

### 🚀 Features

- Add aroundIndex ordinal seek to agent.getConversation ([#1297](https://github.com/intent-hq/intentd/pull/1297))

### 🐛 Bug Fixes

- *(services)* Fail closed on appends to a vanished agent session (intent-hq/monorepo#2762)


## [0.7.15] - 2026-08-17

### 🐛 Bug Fixes

- *(services)* Exclude soft-deleted sessions from agentSummary ([#1295](https://github.com/intent-hq/intentd/pull/1295))


## [0.7.14] - 2026-08-17

### 🚀 Features

- *(acp)* Instrument workspace_api dispatch stages with tracing ([#1287](https://github.com/intent-hq/intentd/pull/1287))
- *(services)* Silent-tail turn annotation + diagnostics exposure ([#1286](https://github.com/intent-hq/intentd/pull/1286))
- *(transport)* Opt-in incremental chat delta encoding (deltaEncoding param) ([#1289](https://github.com/intent-hq/intentd/pull/1289))
- *(services)* Raise hook TTL cap from 60 minutes to 24 hours ([#1290](https://github.com/intent-hq/intentd/pull/1290))
- *(agent)* Include outage duration in restart-resume continuation ([#1291](https://github.com/intent-hq/intentd/pull/1291))
- *(acp)* Default ws.agent.send / ws.agent.sendToTask to interrupt priority ([#1292](https://github.com/intent-hq/intentd/pull/1292))
- *(services)* Park automatic wakes in archived workspaces ([#1293](https://github.com/intent-hq/intentd/pull/1293))

### 🐛 Bug Fixes

- Bounded retry for transient event-batch insert failures in the event bus ([#1284](https://github.com/intent-hq/intentd/pull/1284))
- *(services)* Re-check drain after deliver_wake_message archived park ([#1294](https://github.com/intent-hq/intentd/pull/1294))
- *(acp)* Bridge dispatch watchdog guarantees a timeout response ([#1285](https://github.com/intent-hq/intentd/pull/1285))


## [0.7.13] - 2026-08-17

### 🚀 Features

- *(services)* Resolve and hide the "default" pseudo-row in ACP model catalogs ([#1278](https://github.com/intent-hq/intentd/pull/1278))
- *(services)* Pin the cached catalog default model at agent create time ([#1279](https://github.com/intent-hq/intentd/pull/1279))
- Freeze resolved specialist injection at agent creation ([#1280](https://github.com/intent-hq/intentd/pull/1280))
- *(transport)* Chat forwarder self-heals after upstream event loss ([#1281](https://github.com/intent-hq/intentd/pull/1281))

### 📚 Documentation

- Point protocol references at docs/protocol/ directory ([#1283](https://github.com/intent-hq/intentd/pull/1283))


## [0.7.12] - 2026-08-17

### 🚀 Features

- *(services)* Expose conversationBytes and large-conversation stuck-risk in agent.diagnostics ([#1276](https://github.com/intent-hq/intentd/pull/1276))

### 🐛 Bug Fixes

- *(transport)* Never silently skip the chat terminal frame on reconcile failure ([#1277](https://github.com/intent-hq/intentd/pull/1277))
- *(services)* Gate stateSnapshot injection on the session's captured feature snapshot ([#1273](https://github.com/intent-hq/intentd/pull/1273))
- Add compound-op statement-budget tier for workspace.create (39-40 stmts vs flat 25) ([#1275](https://github.com/intent-hq/intentd/pull/1275))


## [0.7.11] - 2026-08-16

### 🚀 Features

- *(host)* Report validated standard-directory favorites on host.listDirectory ([#1268](https://github.com/intent-hq/intentd/pull/1268))

### 🐛 Bug Fixes

- *(acp)* Register proposal turn attachments at binding call time ([#1270](https://github.com/intent-hq/intentd/pull/1270))

### 📚 Documentation

- *(acp)* Update browser_docs tunnel lifecycle for persistent forwards ([#1269](https://github.com/intent-hq/intentd/pull/1269))

### ⚙️ Miscellaneous Tasks

- *(core)* Stop seeding taskGraph into the first-boot config template ([#1271](https://github.com/intent-hq/intentd/pull/1271))


## [0.7.10] - 2026-08-16

### 🐛 Bug Fixes

- *(workspace)* Persist worktreePath for isNewRepo direct-mode creates and fall back to repositoryPath in spawn cwd ([#1265](https://github.com/intent-hq/intentd/pull/1265))


## [0.7.9] - 2026-08-16

### 🚀 Features

- *(mcp)* Probe http/sse MCP servers and report real status ([#1263](https://github.com/intent-hq/intentd/pull/1263))


## [0.7.8] - 2026-08-16

### 🚀 Features

- *(status)* Report workspaces-root disk space in system.status ([#1261](https://github.com/intent-hq/intentd/pull/1261))


## [0.7.7] - 2026-08-16

### 🚀 Features

- *(services)* Versioned doctrine bundles + per-session harness resolution (H2) ([#1259](https://github.com/intent-hq/intentd/pull/1259))


## [0.7.6] - 2026-08-16

### 🧪 Testing

- *(services)* Deflake lastActivity debounce persist waits with bounded polls ([#1256](https://github.com/intent-hq/intentd/pull/1256))


## [0.7.5] - 2026-08-16

### 🚀 Features

- *(agent)* Stamp harness version + captured agentFeatures on sessions ([#1255](https://github.com/intent-hq/intentd/pull/1255))

### 🔧 Refactor

- *(services)* Introduce versioned prompt harness module (H5) ([#1254](https://github.com/intent-hq/intentd/pull/1254))
- Migrate wakes, queue notes, and notices behind the harness trait ([#1258](https://github.com/intent-hq/intentd/pull/1258))

### 🧪 Testing

- Tolerate memory-sampler first-sample race in system.status e2e ([#1253](https://github.com/intent-hq/intentd/pull/1253))


## [0.7.4] - 2026-08-16

### 🐛 Bug Fixes

- *(agent)* Disclose reportToParent watch disarm and repair watch re-arm on interim-idle children ([#1250](https://github.com/intent-hq/intentd/pull/1250))
- *(agent)* Replay interrupted-turn tail on session/load resume ([#1249](https://github.com/intent-hq/intentd/pull/1249))

### 🧪 Testing

- Pin v1 golden fixtures for system-message surfaces ([#1251](https://github.com/intent-hq/intentd/pull/1251))


## [0.7.3] - 2026-08-15

### 🐛 Bug Fixes

- Gate worker end-of-turn drain on archived workspace ([#1244](https://github.com/intent-hq/intentd/pull/1244))

### 📚 Documentation

- *(browser)* Document tunnel actions and lifecycle in browser_docs ([#1247](https://github.com/intent-hq/intentd/pull/1247))


## [0.7.2] - 2026-08-15

### 🚀 Features

- Warn on JSON-RPC frames over 1 MiB ([#1241](https://github.com/intent-hq/intentd/pull/1241))
- *(cli)* Read sensitive settings from stdin or hidden prompt instead of argv ([#1243](https://github.com/intent-hq/intentd/pull/1243))

### 🐛 Bug Fixes

- Emit script definition change events ([#1170](https://github.com/intent-hq/intentd/pull/1170))
- Run startup resume sweep to completion before serving traffic ([#1246](https://github.com/intent-hq/intentd/pull/1246))


## [0.7.1] - 2026-08-15

### 🚀 Features

- Make startup auto-resume a setting with installer prompts ([#1238](https://github.com/intent-hq/intentd/pull/1238))
- *(delegate)* Annotate relation-less tasks in batch classification ([#1237](https://github.com/intent-hq/intentd/pull/1237))


## [0.7.0] - 2026-08-15

### 🚀 Features

- Add chunked binary file read method (file.readChunk) ([#1231](https://github.com/intent-hq/intentd/pull/1231))
- *(prompts)* Rework flag-ON task-graph teaching from doctrine to advisory ([#1229](https://github.com/intent-hq/intentd/pull/1229))
- *(git)* Add optional gitRootId param to git.commitDetails ([#1235](https://github.com/intent-hq/intentd/pull/1235))
- *(delegate)* [**breaking**] Per-task options in batch delegate; remove greedy param ([#1236](https://github.com/intent-hq/intentd/pull/1236))

### 🐛 Bug Fixes

- Keep session-level base64 imageBlocks out of the AgentLite projection ([#1230](https://github.com/intent-hq/intentd/pull/1230))


## [0.6.21] - 2026-08-14

### 🚀 Features

- Opt-in agentFeatures.taskGraph flag gating task-graph teaching ([#1226](https://github.com/intent-hq/intentd/pull/1226))

### 🐛 Bug Fixes

- Capture taskGraph for unblocked wakes per session


## [0.6.20] - 2026-08-14

### 🐛 Bug Fixes

- Refresh flipped specLinked flags on spec-body edits in task.subscribe ([#1224](https://github.com/intent-hq/intentd/pull/1224))


## [0.6.19] - 2026-08-14

### 🚀 Features

- Carry specLinked on task.subscribe snapshot and delta payloads ([#1218](https://github.com/intent-hq/intentd/pull/1218))
- Persist registered-commit SHA on workspace git roots ([#1220](https://github.com/intent-hq/intentd/pull/1220))

### 🐛 Bug Fixes

- Two-phase commit claim + just-in-time sweep recheck in workspace import ([#1219](https://github.com/intent-hq/intentd/pull/1219))
- Bound attachment upload sessions with a per-workspace cap and idle TTL ([#1217](https://github.com/intent-hq/intentd/pull/1217))

### 🧪 Testing

- Deflake one_shot prompt-timeout test with a private adapter bound ([#1222](https://github.com/intent-hq/intentd/pull/1222))


## [0.6.18] - 2026-08-14

### 🚀 Features

- *(agents)* Persist abnormal finishReason on the turn's assistant row ([#1211](https://github.com/intent-hq/intentd/pull/1211))
- Widen task.list to all workspace task notes, add specLinked to WorkspaceTask ([#1214](https://github.com/intent-hq/intentd/pull/1214))
- Auto-unarchive workspace on agent turn start ([#1216](https://github.com/intent-hq/intentd/pull/1216))

### 🐛 Bug Fixes

- Threshold-gate dequeue-wait annotation at 5s ([#1212](https://github.com/intent-hq/intentd/pull/1212))

### 🧪 Testing

- Regression coverage for nested repos/worktrees under untracked parent dirs in transfer WIP snapshot ([#1210](https://github.com/intent-hq/intentd/pull/1210))


## [0.6.17] - 2026-08-14

### 🚀 Features

- *(agents)* Turn-start memory budget re-check for idle-to-active transitions ([#1203](https://github.com/intent-hq/intentd/pull/1203))
- *(agents)* Stamp reason (slots | memory-budget) on agent:process:* events ([#1196](https://github.com/intent-hq/intentd/pull/1196))
- *(settings)* Auto/off semantics for agents.memoryBudgetMb ([#1195](https://github.com/intent-hq/intentd/pull/1195))
- Expose aggregate memory budget visibility on system.status ([#1198](https://github.com/intent-hq/intentd/pull/1198))
- Bucket descendant-tree RSS by nearest registered agent root ([#1197](https://github.com/intent-hq/intentd/pull/1197))
- *(agents)* Wire boot to resolve auto memory budget to recommended value
- *(services)* Expose subtreeMemoryBytes on agent.diagnostics rows ([#1201](https://github.com/intent-hq/intentd/pull/1201))
- *(agents)* Budget-triggered idle reap drains without a spawn ([#1202](https://github.com/intent-hq/intentd/pull/1202))
- *(transport)* /tunnel WS endpoint with stream mux + loopback relay ([#1205](https://github.com/intent-hq/intentd/pull/1205))
- Derive orthogonal workspace waiting flag and emit workspace:waiting-changed ([#1207](https://github.com/intent-hq/intentd/pull/1207))

### 🐛 Bug Fixes

- *(intentd)* Exclude Linux thread rows from the child-tree memory sampler ([#1209](https://github.com/intent-hq/intentd/pull/1209))

### 📚 Documentation

- *(acp)* Document daemon.localhost/client.localhost convention in browser docs ([#1206](https://github.com/intent-hq/intentd/pull/1206))
- *(acp)* Note automatic tunnel fallback for unreachable remote loopback URLs ([#1208](https://github.com/intent-hq/intentd/pull/1208))


## [0.6.16] - 2026-08-13

### 🐛 Bug Fixes

- Persist error status before terminal events on the streaming path ([#1191](https://github.com/intent-hq/intentd/pull/1191))
- Collapse Codex effort variants ([#1173](https://github.com/intent-hq/intentd/pull/1173))


## [0.6.15] - 2026-08-13

### 🚀 Features

- Multi git root tracking — persisted roots, gitRoot.list, scoped git reads (protocol v6.15) ([#1180](https://github.com/intent-hq/intentd/pull/1180))
- Defer workspace watcher start until setup script completes ([#1183](https://github.com/intent-hq/intentd/pull/1183))
- Remove unread from the displayStatus derivation ([#1186](https://github.com/intent-hq/intentd/pull/1186))
- Chunked attachment upload session (file.attachmentUpload.*) ([#1187](https://github.com/intent-hq/intentd/pull/1187))

### 🐛 Bug Fixes

- Close the idle reaper TOCTOU with claim-before-kill ([#1184](https://github.com/intent-hq/intentd/pull/1184))


## [0.6.14] - 2026-08-13

### 🚀 Features

- Add machine-readable watchStillArmed flag to agent-watch wake metadata ([#1179](https://github.com/intent-hq/intentd/pull/1179))

### 🐛 Bug Fixes

- Exclude workspace-owned checkouts from the known-repo registry ([#1181](https://github.com/intent-hq/intentd/pull/1181))


## [0.6.13] - 2026-08-13

### 🔧 Refactor

- *(core)* Unify Windows runnable-extension policy in path_utils ([#1176](https://github.com/intent-hq/intentd/pull/1176))


## [0.6.12] - 2026-08-13

### 🚀 Features

- Surface conversion createdTasks + warnings on note.create ([#1162](https://github.com/intent-hq/intentd/pull/1162))
- *(settings)* Bound memoryBudgetMb by real RAM and reap idle agents at 10min ([#1166](https://github.com/intent-hq/intentd/pull/1166))

### 🐛 Bug Fixes

- *(chat)* Flush the live-turn slot as of flush time, not the pre-abort clone ([#1157](https://github.com/intent-hq/intentd/pull/1157))
- Skip nested git repos in sandbox staging (add_all) ([#1168](https://github.com/intent-hq/intentd/pull/1168))
- Prefer newest nvm Node during discovery ([#1169](https://github.com/intent-hq/intentd/pull/1169))
- *(intent-context)* Require runnable extension in auggie discovery on Windows ([#1171](https://github.com/intent-hq/intentd/pull/1171))
- Skip nested git repos/worktrees when snapshotting WIP for transfer ([#1159](https://github.com/intent-hq/intentd/pull/1159))
- *(system.status)* Catch sub-5s bursts in childMemoryPeakBytes ([#1167](https://github.com/intent-hq/intentd/pull/1167))
- *(chat)* Serve orphaned live-turn content instead of hiding it ([#1161](https://github.com/intent-hq/intentd/pull/1161))
- Classify placeAttachment copy failures and log them at WARN ([#1165](https://github.com/intent-hq/intentd/pull/1165))


## [0.6.11] - 2026-08-12

### 🐛 Bug Fixes

- Patch crates-io tokio-tungstenite to the fork for cargo package verification ([#1158](https://github.com/intent-hq/intentd/pull/1158))
- Report criticalPathMinutes for mixed-estimate graphs ([#1160](https://github.com/intent-hq/intentd/pull/1160))

## [0.6.10] - 2026-08-12

### 🐛 Bug Fixes

- Drop fork-only deflate feature request so cargo package resolves against crates.io ([#1155](https://github.com/intent-hq/intentd/pull/1155))
- *(chat)* Heal a snapshot-missed turn at stream:end ([#1154](https://github.com/intent-hq/intentd/pull/1154))

### 📚 Documentation

- *(config)* Describe the agent memory knobs in the config template ([#1152](https://github.com/intent-hq/intentd/pull/1152))

## [0.6.9] - 2026-08-12

### 🐛 Bug Fixes

- *(chat)* Keep the live-turn slot published across the interrupt abort→flush gap ([#1150](https://github.com/intent-hq/intentd/pull/1150))
- Add version requirement to tokio-tungstenite git dep for release-plz packaging ([#1151](https://github.com/intent-hq/intentd/pull/1151))

## [0.6.8] - 2026-08-12

### 🚀 Features

- Git snapshot + transfer bundle builder ([#1097](https://github.com/intent-hq/intentd/pull/1097))
- Target git materialization from transfer bundle ([#1102](https://github.com/intent-hq/intentd/pull/1102))
- Parse optional header attributes on @@@task fence lines ([#1128](https://github.com/intent-hq/intentd/pull/1128))
- *(services)* Pure ready-set delta helper for delivery-time unblocked computation ([#1138](https://github.com/intent-hq/intentd/pull/1138))
- Optional prefix filter on github.branches.list via matching-refs ([#1081](https://github.com/intent-hq/intentd/pull/1081))
- *(core)* Surface isInitialAgent on the AgentLite metadata projection ([#1085](https://github.com/intent-hq/intentd/pull/1085))
- File.placeAttachment — daemon-mediated attachment placement (.intent/attachments/) ([#1090](https://github.com/intent-hq/intentd/pull/1090))
- Flag stale undelivered queue entries as stuck risks in agent.diagnostics ([#1084](https://github.com/intent-hq/intentd/pull/1084))
- Transfer manifest + workspace.transfer.plan RPC ([#1092](https://github.com/intent-hq/intentd/pull/1092))
- Gitlink-aware git.status/git.diffs payload + typed git.showFile not-a-file error ([#1095](https://github.com/intent-hq/intentd/pull/1095))
- Daemon-owned delete-undo grace window for workspaces and agents ([#1096](https://github.com/intent-hq/intentd/pull/1096))
- Negotiate permessage-deflate on the WSS listener ([#1099](https://github.com/intent-hq/intentd/pull/1099))
- *(task)* First-class dependsOn/conflictsWith relations + task.setRelations RPC ([#1100](https://github.com/intent-hq/intentd/pull/1100))
- Priority lanes for RPC responses on the outbound queue ([#1094](https://github.com/intent-hq/intentd/pull/1094))
- *(tasks)* Generalize task readiness over dependsOn edges ([#1104](https://github.com/intent-hq/intentd/pull/1104))
- Staged workspace import surface (workspace.import.*) ([#1101](https://github.com/intent-hq/intentd/pull/1101))
- *(repo)* Repo.warmCache RPC — opportunistic background repo cache refresh ([#1105](https://github.com/intent-hq/intentd/pull/1105))
- *(transport)* Chat.subscribe resume via sinceMessageId ([#1091](https://github.com/intent-hq/intentd/pull/1091))
- Materialize imported git payload in workspace.import.commit ([#1107](https://github.com/intent-hq/intentd/pull/1107))
- *(transport)* Lossless egress conflation of high-volume stream events under backpressure ([#1093](https://github.com/intent-hq/intentd/pull/1093))
- *(agents)* Widen agent.delegate with tasks[] + greedy (idempotent batch start) ([#1108](https://github.com/intent-hq/intentd/pull/1108))
- Add check param to prMonitor.flush for on-demand re-poll ([#1111](https://github.com/intent-hq/intentd/pull/1111))
- *(agents)* Effort parsing + critical-path greedy-off ordering in batch delegate ([#1112](https://github.com/intent-hq/intentd/pull/1112))
- *(notes)* Project computed unmetDependsOn onto note-shaped payloads ([#1109](https://github.com/intent-hq/intentd/pull/1109))
- Expose localIps and hostname on system.status (additive) ([#1115](https://github.com/intent-hq/intentd/pull/1115))
- Recompute ready set on dependsOn writes and dep-note deletion ([#1114](https://github.com/intent-hq/intentd/pull/1114))
- Workspace export pipeline (workspace.export.*) + transfer round-trip test ([#1118](https://github.com/intent-hq/intentd/pull/1118))
- Emit ready-set recompute when deleting a task note moves the ready set ([#1121](https://github.com/intent-hq/intentd/pull/1121))
- Name the pidfile holder in the contended data-dir lock error ([#1124](https://github.com/intent-hq/intentd/pull/1124))
- Include resolved provider in agent.delegate result ([#1126](https://github.com/intent-hq/intentd/pull/1126))
- *(tasks)* Resolve keys and seed relations at @@@task conversion time ([#1130](https://github.com/intent-hq/intentd/pull/1130))
- UUID attachment registry, attachment-reference file blocks, and ws.file.getAttachment MCP tool ([#1131](https://github.com/intent-hq/intentd/pull/1131))
- Return created tasks and warnings from conversion ([#1133](https://github.com/intent-hq/intentd/pull/1133))
- Carry .intent/attachments/ files and registry rows through workspace transfer ([#1140](https://github.com/intent-hq/intentd/pull/1140))
- *(services)* Delivery-time 'tasks now unblocked' hints in completion wakes ([#1144](https://github.com/intent-hq/intentd/pull/1144))
- *(system.status)* Report the daemon's whole child-process memory footprint ([#1139](https://github.com/intent-hq/intentd/pull/1139))
- *(agents)* Prototype an aggregate child-tree memory budget ([#1145](https://github.com/intent-hq/intentd/pull/1145))
- Bound concurrently live ephemeral ACP adapters ([#1146](https://github.com/intent-hq/intentd/pull/1146))
- *(pr-monitor)* Refresh workspace PR linkage on terminal wake ([#1148](https://github.com/intent-hq/intentd/pull/1148))

### 🐛 Bug Fixes

- *(intentd)* Prefer runnable Windows extensions in host.findBinary ([#1122](https://github.com/intent-hq/intentd/pull/1122))
- Persist spawn system prompt via narrow write to avoid clobbering concurrent agent.setModel ([#1086](https://github.com/intent-hq/intentd/pull/1086))
- Never append contradictory stall tail to after_all settlement wakes ([#1087](https://github.com/intent-hq/intentd/pull/1087))
- Bound PR-monitor sweep fetches with network + per-fetch timeouts ([#1110](https://github.com/intent-hq/intentd/pull/1110))
- *(hooks)* Persist hook expiry atomically and harden sleep-expiry test ([#1119](https://github.com/intent-hq/intentd/pull/1119))
- Make synthetic-idle suppression test wait for settlement idle deterministically ([#1120](https://github.com/intent-hq/intentd/pull/1120))
- Size common-dir watch delivery-confirmation budgets to LIVENESS ([#1123](https://github.com/intent-hq/intentd/pull/1123))
- Bound workspace PR-refresh sweep fetches with a per-fetch timeout ([#1149](https://github.com/intent-hq/intentd/pull/1149))
- Single-flight the ls-remote fallback in github.branches.listCached ([#1083](https://github.com/intent-hq/intentd/pull/1083))
- Persist zero-output stop-redelivery payload across daemon restart ([#1089](https://github.com/intent-hq/intentd/pull/1089))
- Reject dependsOn edges onto tree ancestors/descendants ([#1106](https://github.com/intent-hq/intentd/pull/1106))
- Switch commit-message generation to a JSON output contract ([#1137](https://github.com/intent-hq/intentd/pull/1137))
- Persist error status before terminal failure events ([#1136](https://github.com/intent-hq/intentd/pull/1136))
- State watch retirement and re-arm instruction in agent-watch wake ([#1141](https://github.com/intent-hq/intentd/pull/1141))
- Run first-boot legacy import in background with per-workspace isolation and resume ([#1143](https://github.com/intent-hq/intentd/pull/1143))
- *(chat)* Stamp real tool_result block ids on the live delta stream ([#1142](https://github.com/intent-hq/intentd/pull/1142))

### 🔧 Refactor

- Remove pr-shepherd bundled specialist ([#1117](https://github.com/intent-hq/intentd/pull/1117))

### 📚 Documentation

- Contract-first task splitting + batch delegation guidance in agent instructions ([#1116](https://github.com/intent-hq/intentd/pull/1116))
- Document inline @@@task relations in MCP help and task-breakdown instructions ([#1135](https://github.com/intent-hq/intentd/pull/1135))
- Document delivery-time 'tasks now unblocked' completion-wake hints ([#1147](https://github.com/intent-hq/intentd/pull/1147))

### 🧪 Testing

- Schema-parity tripwire for transfer tables ([#1132](https://github.com/intent-hq/intentd/pull/1132))
- *(services)* Deterministic refresher flush in archived-worktree common-dir watch test ([#1125](https://github.com/intent-hq/intentd/pull/1125))
- *(services)* Deracify delete grace window deadline tests ([#1127](https://github.com/intent-hq/intentd/pull/1127))
- Export build failure-injection coverage ([#1129](https://github.com/intent-hq/intentd/pull/1129))
- *(core)* Serialize fake-shell capture tests to fix ETXTBSY flake ([#1113](https://github.com/intent-hq/intentd/pull/1113))


## [0.6.7] - 2026-08-11

### 🚀 Features

- Suppress unread + notification signals for archived workspaces ([#1075](https://github.com/intent-hq/intentd/pull/1075))
- *(cli)* Merge token into pair with labeled pairing output ([#1074](https://github.com/intent-hq/intentd/pull/1074))

### 🐛 Bug Fixes

- CompletionReport idle settles after_all group without retiring PR monitors/hooks ([#1079](https://github.com/intent-hq/intentd/pull/1079))

### 📚 Documentation

- Add closeTab to the browser.exec action-catalog help text ([#1077](https://github.com/intent-hq/intentd/pull/1077))

### ⚙️ Miscellaneous Tasks

- Bump whoami from 1.6.1 to 2.1.2 ([#964](https://github.com/intent-hq/intentd/pull/964))
- Bump getrandom from 0.2.17 to 0.4.2 ([#962](https://github.com/intent-hq/intentd/pull/962))
- Update Cargo.toml dependencies


## [0.6.6] - 2026-08-10

### 🚀 Features

- Real streaming progress for cache ensure + submodules ([#1069](https://github.com/intent-hq/intentd/pull/1069))
- Remove the cortex feature-code gate ([#1068](https://github.com/intent-hq/intentd/pull/1068))
- Cancel active PR monitors in the workspace.archive sweep ([#1067](https://github.com/intent-hq/intentd/pull/1067))
- Machine-readable listener-down discriminator on pairing.getInfo ([#1065](https://github.com/intent-hq/intentd/pull/1065))
- Ls-remote fallback for github.branches.listCached ([#1072](https://github.com/intent-hq/intentd/pull/1072))

### 🐛 Bug Fixes

- Non-blocking cached-branch read during in-flight clone ([#1071](https://github.com/intent-hq/intentd/pull/1071))

### 🧪 Testing

- *(intentd)* WSS e2e for create-scoped progress frames ([#1073](https://github.com/intent-hq/intentd/pull/1073))


## [0.6.5] - 2026-08-10

### 🚀 Features

- Add uncached host.checkNode and host.checkGh fast-path methods ([#1064](https://github.com/intent-hq/intentd/pull/1064))
- ProgressId plumbing + unified provisioning progress for workspace.create ([#1062](https://github.com/intent-hq/intentd/pull/1062))
- Gate ws.app.question.ask to top-level agents ([#1063](https://github.com/intent-hq/intentd/pull/1063))
- Make workspace.create setupScript param execute-only (no config write) ([#1066](https://github.com/intent-hq/intentd/pull/1066))

### 🐛 Bug Fixes

- Redeliver a zero-output stopped turn's user message on the next turn ([#1058](https://github.com/intent-hq/intentd/pull/1058))
- Drain parked automatic queue entries FIFO with user deliveries under a question hold ([#1059](https://github.com/intent-hq/intentd/pull/1059))


## [0.6.4] - 2026-08-10

### 🚀 Features

- Add debug.sampleStacks RPC for in-process daemon stack sampling ([#1057](https://github.com/intent-hq/intentd/pull/1057))

### 🐛 Bug Fixes

- Spawn CLI auth probes with the enhanced PATH; treat exit 127 as probe failure ([#1056](https://github.com/intent-hq/intentd/pull/1056))
- Exit quietly on EPIPE when a one-shot CLI's stdout pipe closes early ([#1055](https://github.com/intent-hq/intentd/pull/1055))
- Batch script.list bootstrap persists to stay within SQL statement budget ([#1054](https://github.com/intent-hq/intentd/pull/1054))

### 🧪 Testing

- *(services)* Deterministic pause barrier for skills_watcher resume catch-up test ([#1053](https://github.com/intent-hq/intentd/pull/1053))
- *(intentd)* Pure-liveness deadlines for settings live-reload e2e ([#1052](https://github.com/intent-hq/intentd/pull/1052))


## [0.6.3] - 2026-08-09

### 🚀 Features

- *(services)* Batch agent teardown in workspace.delete for fast ack ([#1038](https://github.com/intent-hq/intentd/pull/1038))
- *(git)* Submodule-aware repo cache and hydration ([#1024](https://github.com/intent-hq/intentd/pull/1024))
- *(git)* Parallelize background workspace file removal ([#1046](https://github.com/intent-hq/intentd/pull/1046))
- *(hooks)* Shorten dispatch wake state notes, add hookStillActive metadata ([#1027](https://github.com/intent-hq/intentd/pull/1027))
- *(intentd)* Make 'intentd pair' enable the WSS listener on demand ([#1034](https://github.com/intent-hq/intentd/pull/1034))
- *(services)* Include url in pr_monitor_wake metadata ([#1033](https://github.com/intent-hq/intentd/pull/1033))
- Persist and serve thoughtTokens on stats.getUsage ([#1041](https://github.com/intent-hq/intentd/pull/1041))
- Project lastMessageId onto AgentLite ([#1039](https://github.com/intent-hq/intentd/pull/1039))
- *(github)* Add github.branches.listCached read-only RPC
- Gate the pi provider on the pi CLI version (>= 0.80.4) ([#1044](https://github.com/intent-hq/intentd/pull/1044))
- Gap-fill provider and host.exec spawn env with captured login-shell credential vars ([#1047](https://github.com/intent-hq/intentd/pull/1047))
- Coalesce PR monitor wakes into net baseline diffs ([#1049](https://github.com/intent-hq/intentd/pull/1049))

### 🐛 Bug Fixes

- *(services)* Apply report_delivered filter to waiting projections ([#1017](https://github.com/intent-hq/intentd/pull/1017))
- *(store,services)* Guard last_activity against full-row clobber and persist derived value ([#1018](https://github.com/intent-hq/intentd/pull/1018))
- Recognize any recent self-write in the config-watcher guard ([#999](https://github.com/intent-hq/intentd/pull/999))
- *(services)* Watch git metadata for gitfile linked-worktree workspaces ([#1048](https://github.com/intent-hq/intentd/pull/1048))
- *(git)* Prune stale submodule modules and clean CoW orphan work trees ([#1028](https://github.com/intent-hq/intentd/pull/1028))
- Discover CLIs across nvm node versions ([#1045](https://github.com/intent-hq/intentd/pull/1045))
- *(providers)* Apply Node heap cap on npx-fallback spawns ([#1042](https://github.com/intent-hq/intentd/pull/1042))
- *(services)* Derive delegation-group subscription linkage from grouped watches in diagnostics ([#1016](https://github.com/intent-hq/intentd/pull/1016))
- *(services)* Gate turn-end unread raise on top-level foreground agents ([#1021](https://github.com/intent-hq/intentd/pull/1021))
- Drain timed-out turn's late session/update tail before the idle-timeout warning turn ([#1032](https://github.com/intent-hq/intentd/pull/1032))
- *(services)* Fold active PR monitors into workspace displayStatus ([#1036](https://github.com/intent-hq/intentd/pull/1036))
- *(services)* Suppress per-check success lines in the PR monitor diff ([#1000](https://github.com/intent-hq/intentd/pull/1000))

### ⚡ Performance

- *(services)* Dedup pr.monitor forge fetches per (repo, pr) within a sweep ([#1020](https://github.com/intent-hq/intentd/pull/1020))

### 🧪 Testing

- *(events)* Use pure-liveness deadline for positive watcher-test waits ([#1030](https://github.com/intent-hq/intentd/pull/1030))
- *(script_ops)* Use pure-liveness run timeouts for output-capture tests ([#1043](https://github.com/intent-hq/intentd/pull/1043))
- *(intentd)* Deflake workspace lifecycle watcher e2e via retry-until-observed ([#997](https://github.com/intent-hq/intentd/pull/997))


## [0.6.2] - 2026-08-09

### 🚀 Features

- *(store)* Drop preview self-heal fallback, refuse newer-schema databases ([#1001](https://github.com/intent-hq/intentd/pull/1001))
- *(agents)* Unify PR-monitor waiting into external-wait classification ([#1002](https://github.com/intent-hq/intentd/pull/1002))
- *(intent-services)* Single-flight the full accept-changes.getStatus build ([#1008](https://github.com/intent-hq/intentd/pull/1008))
- Surface waitingOnPrMonitors on the wire (mirrors waitingOnHooks) ([#1007](https://github.com/intent-hq/intentd/pull/1007))
- Resolve quickActions.* daemon-side for agent.completeOnce ([#1012](https://github.com/intent-hq/intentd/pull/1012))
- Cap outstanding slow-path RPCs with -32011 overload rejection ([#1013](https://github.com/intent-hq/intentd/pull/1013))

### 🐛 Bug Fixes

- Tier rpc_profile duration budget for network-bound methods ([#1004](https://github.com/intent-hq/intentd/pull/1004))
- Never stage submodule-internal paths in the superproject (commit/stage guards) ([#1009](https://github.com/intent-hq/intentd/pull/1009))
- Rename backgroundAgents.* to quickActions.* and scope to quick actions ([#1010](https://github.com/intent-hq/intentd/pull/1010))
- Refuse submodule-internal paths in git.discard ([#1011](https://github.com/intent-hq/intentd/pull/1011))
- Remove RpcLimiter Default impl and warn when the overload cap is disabled ([#1014](https://github.com/intent-hq/intentd/pull/1014))

### 🔧 Refactor

- *(transport)* Share envelope-validity rules between router and dispatch pre-check ([#1015](https://github.com/intent-hq/intentd/pull/1015))


## [0.6.1] - 2026-08-08

### 🚀 Features

- Ws.pr.monitor — centralized PR monitoring with merge-requirements checklist
- Provider-neutral agent.completeOnce via ephemeral ACP sessions ([#991](https://github.com/intent-hq/intentd/pull/991))
- Persist and serve session-discovered reasoning-effort levels ([#992](https://github.com/intent-hq/intentd/pull/992))
- Cache provider discovery results and prewarm login-shell PATH ([#994](https://github.com/intent-hq/intentd/pull/994))

### 🐛 Bug Fixes

- *(git)* Resolve inherited origin in CoW checkout provisioning ([#996](https://github.com/intent-hq/intentd/pull/996))
- *(test)* Retry writes in gitignore-suppression e2e under load ([#998](https://github.com/intent-hq/intentd/pull/998))

### 🧪 Testing

- *(services)* Hermetic unit coverage for the unresolvable-adapter unavailable envelope ([#993](https://github.com/intent-hq/intentd/pull/993))


## [0.6.0] - 2026-08-07

### 🚀 Features

- Spread a turn's tokens across the minutes it ran ([#969](https://github.com/intent-hq/intentd/pull/969))
- *(context)* Honor ~/.augment/auggie-path marker in auggie discovery ([#939](https://github.com/intent-hq/intentd/pull/939))
- *(acp)* Derive tool names from Claude Code mcp__<server>__<tool> titles ([#935](https://github.com/intent-hq/intentd/pull/935))
- [**breaking**] Remove inert workspace.autoFetch setting ([#924](https://github.com/intent-hq/intentd/pull/924))
- Raise hook name cap to 50 chars for human-readable names ([#929](https://github.com/intent-hq/intentd/pull/929))
- *(script)* Persist was-running marker and expose previouslyRunning ([#932](https://github.com/intent-hq/intentd/pull/932))
- Status-neutral commit policy and clearer auto-commit-disabled rejection ([#926](https://github.com/intent-hq/intentd/pull/926))
- Kill all daemon-owned PTY sessions on graceful shutdown ([#940](https://github.com/intent-hq/intentd/pull/940))
- *(usage)* Capture ACP usage_update cost in TokenUsage
- Repo cache + cache-hydrated workspace creation ([#944](https://github.com/intent-hq/intentd/pull/944))
- First-class reasoningEffort session field with generic ACP application (protocol 5.2) ([#946](https://github.com/intent-hq/intentd/pull/946))
- Name specialist default model in delegate model-option hints ([#958](https://github.com/intent-hq/intentd/pull/958))
- Emit throttled activity pings for tool-call updates ([#957](https://github.com/intent-hq/intentd/pull/957))
- *(events)* Hybrid file:* persistence; remove event.recentFiles/directoryChanges
- Extend displayStatus into the BE-owned canonical rollup ([#945](https://github.com/intent-hq/intentd/pull/945))
- *(transport)* [**breaking**] Bump protocol version to 6.0 for event method removals
- *(agents)* Persistent question hold across plain user messages ([#965](https://github.com/intent-hq/intentd/pull/965))
- *(settings)* Add model.defaultReasoningEffort setting ([#970](https://github.com/intent-hq/intentd/pull/970))
- Surface ACP agent_thought_chunk as thinking blocks and thoughtTokens usage ([#973](https://github.com/intent-hq/intentd/pull/973))
- Auto-resume agent turns after host sleep ([#972](https://github.com/intent-hq/intentd/pull/972))
- *(services)* Apply model.defaultReasoningEffort at agent creation ([#974](https://github.com/intent-hq/intentd/pull/974))
- Carry thoughtTokens in per-minute usage rate history ([#976](https://github.com/intent-hq/intentd/pull/976))
- Per-turn agent state snapshot — ws.agent.snapshot op, MCP tool, turn-prompt injection, stateSnapshot setting ([#971](https://github.com/intent-hq/intentd/pull/971))
- *(providers)* Probe auggie auth via token print, drop checkAuggie version ([#977](https://github.com/intent-hq/intentd/pull/977))
- Perpetual background hooks that re-arm after dispatch until TTL ([#979](https://github.com/intent-hq/intentd/pull/979))
- *(events)* Emit task:created on every task creation path ([#978](https://github.com/intent-hq/intentd/pull/978))
- Serve model-catalog cache indefinitely; probe only on miss or forceRefresh ([#987](https://github.com/intent-hq/intentd/pull/987))
- Optional providerId param on agent.setModel ([#986](https://github.com/intent-hq/intentd/pull/986))

### 🐛 Bug Fixes

- *(store)* Bound the token-usage fallback message read ([#954](https://github.com/intent-hq/intentd/pull/954))
- *(services)* Reword questions-dismissed notice to informative-only ([#930](https://github.com/intent-hq/intentd/pull/930))
- *(services)* Persist D13 effective model to resolved_model instead of rewriting session.model ([#941](https://github.com/intent-hq/intentd/pull/941))
- *(events)* Defer OS watch registration off the caller's thread ([#952](https://github.com/intent-hq/intentd/pull/952))
- *(events)* Stop workspace watchers on archive, restart on unarchive
- Settle agent-waiting groups when a report_delivered watch retires ([#980](https://github.com/intent-hq/intentd/pull/980))
- *(acp)* Shell-wrap terminal/create for Grok-style packed commands
- Derive pr.snapshot review decision from reviewDecision, not mergeable_state
- *(sourcecontrol)* Stop double-unwrapping the GraphQL data envelope ([#949](https://github.com/intent-hq/intentd/pull/949))
- Close workspace displayStatus audit gaps (G1-G9) ([#928](https://github.com/intent-hq/intentd/pull/928))
- *(acp)* Answer delivered MCP bridge calls with non-retryable outcome-unknown error on TCP drop ([#937](https://github.com/intent-hq/intentd/pull/937))
- State terminal retirement in hook dispatch/eviction wake messages ([#933](https://github.com/intent-hq/intentd/pull/933))
- Support subscribe-style eventType globs in event.query ([#938](https://github.com/intent-hq/intentd/pull/938))
- Persist derived lastActivity in the debounce task ([#959](https://github.com/intent-hq/intentd/pull/959))
- Duplicate standalone-checkout workspaces as standalone checkouts ([#956](https://github.com/intent-hq/intentd/pull/956))
- Scope ws.hook.cancel to the owning agent ([#953](https://github.com/intent-hq/intentd/pull/953))
- *(intentd)* Bind listeners before slow startup initializations
- Exclude the calling agent from the archive interrupt sweep ([#950](https://github.com/intent-hq/intentd/pull/950))
- Run the archive post-persist tail detached so a hook-initiated archive still emits ([#968](https://github.com/intent-hq/intentd/pull/968))

### 🔧 Refactor

- *(services)* Extract central workspace_status module ([#925](https://github.com/intent-hq/intentd/pull/925))

### ⚡ Performance

- *(events)* Consolidate FSEvents streams into shared watchers with in-process demux
- Coalesce concurrent git status scans per worktree ([#982](https://github.com/intent-hq/intentd/pull/982))
- Event-invalidated per-worktree git.status cache

### 🧪 Testing

- *(services)* Make models.list legacy-path tests hermetic via fetch seam ([#934](https://github.com/intent-hq/intentd/pull/934))
- Split agent.watch lifecycle e2e and clamp budgets under nextest kill ([#947](https://github.com/intent-hq/intentd/pull/947))

### ⚙️ Miscellaneous Tasks

- Bump pinned ACP adapters (claude-agent-acp 0.66.0, codex-acp 1.1.14, pi-acp 0.0.33) ([#983](https://github.com/intent-hq/intentd/pull/983))


## [0.5.0] - 2026-08-06

### 🚀 Features

- Sync device-flow token into gh CLI on authorize ([#914](https://github.com/intent-hq/intentd/pull/914))
- *(acp)* Workspace_api discoverability — capability index, ws.help(), hook guidance, pr.snapshot repo override ([#911](https://github.com/intent-hq/intentd/pull/911))
- Clarify ws.app.question.ask hints and stabilize timing tests ([#917](https://github.com/intent-hq/intentd/pull/917))
- *(agents)* Add flushQueuedMessages mode setting (all/systemOnly/off)
- Interrupt agents and cancel hooks on workspace archive; eager hook-task abort on delete ([#896](https://github.com/intent-hq/intentd/pull/896))
- *(voice)* Structured voice-no-api-key error data on voice.transcribe ([#902](https://github.com/intent-hq/intentd/pull/902))
- ModelOptions frontmatter list on specialist definitions ([#900](https://github.com/intent-hq/intentd/pull/900))
- *(voice)* Add voice.language setting as transcription language fallback ([#901](https://github.com/intent-hq/intentd/pull/901))
- Surface specialist modelOptions in the workspace_api delegate docs ([#908](https://github.com/intent-hq/intentd/pull/908))
- *(agent)* Agent.markSeen per-conversation seen marker (protocol 4.5)
- *(events)* Suppress gitignored paths in the file watcher ([#903](https://github.com/intent-hq/intentd/pull/903))
- *(search)* Rank archived-workspace matches below active in search.messages ([#906](https://github.com/intent-hq/intentd/pull/906))
- Log gh CLI out of github.com on github.revoke when its token matches ([#915](https://github.com/intent-hq/intentd/pull/915))
- Shrink ws.pr.* to snapshot and ws.git.* to commit; point agents at gh/git CLIs ([#918](https://github.com/intent-hq/intentd/pull/918))
- Persist interruption reason on interrupted rows and stream:end ([#919](https://github.com/intent-hq/intentd/pull/919))
- [**breaking**] Remove 11 caller-less pr.* router methods; bump protocol to 5.0
- [**breaking**] Remove model tiers and default-provider designation ([#922](https://github.com/intent-hq/intentd/pull/922))
- Workspace-derived vocabulary for voice dictation ([#920](https://github.com/intent-hq/intentd/pull/920))

### 🐛 Bug Fixes

- *(services)* Publish subscriptions-changed on resume watch re-registration ([#904](https://github.com/intent-hq/intentd/pull/904))
- Stop bumping updated_at in markSeen/dismissAttention ([#905](https://github.com/intent-hq/intentd/pull/905))
- Seal after_all groups on queue-idle regardless of hooks ([#909](https://github.com/intent-hq/intentd/pull/909))
- Scope attention writes to the attention column ([#912](https://github.com/intent-hq/intentd/pull/912))
- Load nvm in interactive terminals ([#898](https://github.com/intent-hq/intentd/pull/898))
- Defer completion-watch settlement for idle children waiting on other agents ([#913](https://github.com/intent-hq/intentd/pull/913))
- Resolve agent.delegate provider from configured default, not Auggie ([#910](https://github.com/intent-hq/intentd/pull/910))

### 🧪 Testing

- Make opencode bridge-server test host-independent ([#899](https://github.com/intent-hq/intentd/pull/899))

### ⚙️ Miscellaneous Tasks

- Bump rand from 0.9.5 to 0.10.2 ([#771](https://github.com/intent-hq/intentd/pull/771))
- Bump rquickjs from 0.9.0 to 0.12.2 ([#770](https://github.com/intent-hq/intentd/pull/770))
- Bump tokio-tungstenite from 0.23.1 to 0.30.0 ([#769](https://github.com/intent-hq/intentd/pull/769))


## [0.4.2] - 2026-08-04

### 🚀 Features

- Promote displayStatus to in_progress for top-level agents with child completion watches ([#891](https://github.com/intent-hq/intentd/pull/891))
- Add ws.pr.snapshot for hook-based PR monitoring ([#887](https://github.com/intent-hq/intentd/pull/887))
- *(services)* Bridge file:* events to debounced changes:git-status ([#882](https://github.com/intent-hq/intentd/pull/882))
- *(intentd)* Warn on RPC dispatches exceeding statement or duration budgets ([#884](https://github.com/intent-hq/intentd/pull/884))
- On-demand workspace.diskUsage method; drop diskUsage from list/get ([#886](https://github.com/intent-hq/intentd/pull/886))
- Retire modelTier from specialist frontmatter and resolution ([#889](https://github.com/intent-hq/intentd/pull/889))
- Agent feature toggles in config.toml ([agentFeatures]) ([#890](https://github.com/intent-hq/intentd/pull/890))
- Voice.transcribe RPC with pluggable speech-to-text providers ([#893](https://github.com/intent-hq/intentd/pull/893))
- Notify model on agent.dismissQuestions ([#892](https://github.com/intent-hq/intentd/pull/892))

### ⚡ Performance

- Thin agent.list, add listActive, cap diskUsage walks ([#881](https://github.com/intent-hq/intentd/pull/881))


## [0.4.1] - 2026-08-03

### 🚀 Features

- Hint renderable chat blocks in agent instructions ([#874](https://github.com/intent-hq/intentd/pull/874))
- Hint nav-link blocks in agent instructions ([#877](https://github.com/intent-hq/intentd/pull/877))
- Flush queued messages into one combined turn on idle ([#876](https://github.com/intent-hq/intentd/pull/876))

### 🐛 Bug Fixes

- Derive tool name from dot-separated codex MCP titles ([#869](https://github.com/intent-hq/intentd/pull/869))
- Write per-agent config files under <data_dir>/agent-configs instead of the OS temp dir ([#871](https://github.com/intent-hq/intentd/pull/871))

### 🧪 Testing

- Eliminate remaining test temp residuals (RAII guards, sqlite sidecars, sockets, node caches) ([#872](https://github.com/intent-hq/intentd/pull/872))


## [0.4.0] - 2026-08-03

### 🚀 Features

- Windows named-pipe local transport (listener + CLI client) ([#855](https://github.com/intent-hq/intentd/pull/855))
- Add restarting script status for auto-restart backoff window ([#861](https://github.com/intent-hq/intentd/pull/861))
- [**breaking**] Terminal.list returns { terminals, daemonBootId } envelope ([#862](https://github.com/intent-hq/intentd/pull/862))
- Add structured error.data.code discriminator to -32602 errors ([#863](https://github.com/intent-hq/intentd/pull/863))
- Add host.createDirectory RPC for remote folder creation ([#864](https://github.com/intent-hq/intentd/pull/864))
- Add error.data.code discriminator to fast-path -32602 errors ([#865](https://github.com/intent-hq/intentd/pull/865))

### 🐛 Bug Fixes

- Keep displayStatus in_progress while workspace owns active hooks ([#856](https://github.com/intent-hq/intentd/pull/856))

### 📚 Documentation

- *(agents)* Explain turn idle timeout in hook guidance and timeout warning ([#858](https://github.com/intent-hq/intentd/pull/858))
- *(agents)* Advise estimating hook ttlMs instead of defaulting to the cap ([#860](https://github.com/intent-hq/intentd/pull/860))

### 🧪 Testing

- *(services)* Make in-flight hook TTL expiry test deterministic ([#866](https://github.com/intent-hq/intentd/pull/866))


## [0.3.0] - 2026-08-02

### 🚀 Features

- Queue-aware retire-on-completion delivery for ungrouped watches ([#836](https://github.com/intent-hq/intentd/pull/836))
- Register hardwareConsole.state settings bag key ([#853](https://github.com/intent-hq/intentd/pull/853))
- Stamp queueInfo metadata on drained queue entries ([#834](https://github.com/intent-hq/intentd/pull/834))
- Full-text search over agent chat transcripts ([#845](https://github.com/intent-hq/intentd/pull/845))
- Expose physical workspace disk usage on workspace.list/get ([#849](https://github.com/intent-hq/intentd/pull/849))
- Background hook scheduler with console capture ([#850](https://github.com/intent-hq/intentd/pull/850))
- Daemon-owned specialist default-model resolution with provider guards ([#852](https://github.com/intent-hq/intentd/pull/852))
- [**breaking**] Hook state, 60-min TTL, and hook-aware parent settlement ([#854](https://github.com/intent-hq/intentd/pull/854))

### 🐛 Bug Fixes

- *(services)* Redeliver stranded completion watch after queue retraction/edit ([#841](https://github.com/intent-hq/intentd/pull/841))
- Interim coordinator idle no longer seals the after_all group ([#842](https://github.com/intent-hq/intentd/pull/842))
- Busy-aware interim classification for completion delivery and sealing ([#846](https://github.com/intent-hq/intentd/pull/846))
- *(pty)* Escalate to SIGKILL when the process group is non-empty after grace ([#847](https://github.com/intent-hq/intentd/pull/847))
- *(services)* Reap group stragglers before recording a script exit ([#851](https://github.com/intent-hq/intentd/pull/851))

### 🔧 Refactor

- Remove one_shot from completion-watch registry, registration paths, and store ([#832](https://github.com/intent-hq/intentd/pull/832))
- Drop oneShot from subscription wire payloads and stale watch docs ([#837](https://github.com/intent-hq/intentd/pull/837))

### 🧪 Testing

- Deflake specialists/skills watcher drain helpers ([#839](https://github.com/intent-hq/intentd/pull/839))
- Stop leaking test temp dirs (/tmp) across the suite ([#843](https://github.com/intent-hq/intentd/pull/843))
- Fix residual temp-file leaks (intent-ctx/intent-host, sqlite sidecars, teardown races) ([#848](https://github.com/intent-hq/intentd/pull/848))


## [0.2.16] - 2026-08-01

### 🚀 Features

- Persist and serve lastMessageRole on AgentLite ([#807](https://github.com/intent-hq/intentd/pull/807))
- Sticky attention-state for child/background agents + failure timestamps ([#810](https://github.com/intent-hq/intentd/pull/810))
- Agent-facing queue visibility, single-pending-message guard, dequeue annotation ([#816](https://github.com/intent-hq/intentd/pull/816))
- Restrict agent event subscriptions and add ws.agent.watch/unwatch (intent-hq/monorepo#1229)
- Adjustable workspace_api output limit + TOON encoding ([#819](https://github.com/intent-hq/intentd/pull/819))
- Needs_attention workspace displayStatus ([#825](https://github.com/intent-hq/intentd/pull/825))

### 🐛 Bug Fixes

- Omit exited and script-owned PTYs from terminal.list ([#745](https://github.com/intent-hq/intentd/pull/745))

### 🧪 Testing

- Wss e2e for foreground automatic-delivery attention negative case (monorepo#1237)
- Make pool-contention stress budgets co-tenancy-safe (monorepo#1239) ([#818](https://github.com/intent-hq/intentd/pull/818))


## [0.2.15] - 2026-07-31

### 🚀 Features

- Honor workspace setup settings (worktrees location, per-workspace auto-commit, commit-policy prompts) ([#744](https://github.com/intent-hq/intentd/pull/744))
- *(transport)* Emit user-row deltas on chat.subscribe ([#747](https://github.com/intent-hq/intentd/pull/747))
- Warn-and-continue on prompt idle timeout instead of terminal failure
- Agent attention requests (requestDiscussion/reportBlocker, blocked task status) ([#754](https://github.com/intent-hq/intentd/pull/754))
- Hold automatic deliveries while an agent's question is pending ([#751](https://github.com/intent-hq/intentd/pull/751))
- Scoped cancel for agent.cancelSubscriptions ([#759](https://github.com/intent-hq/intentd/pull/759))
- Rename agent:stream:chunk broadcast to content-free agent:stream:activity with leading-edge 1s throttle ([#775](https://github.com/intent-hq/intentd/pull/775))
- Serve-time synthetic block ids + appMessageId on user-row chat deltas (monorepo#1114, monorepo#1157)
- Overlay live-turn text into AgentLite lastAgentResponse/digest ([#786](https://github.com/intent-hq/intentd/pull/786))
- Per-minute token-rate history and agentSummary parentAgentId (protocol 2.8/2.9) ([#789](https://github.com/intent-hq/intentd/pull/789))
- Carry optional parentAgentId on agent:attention-requested and agent:failed ([#788](https://github.com/intent-hq/intentd/pull/788))
- Carry live preview fields on agent:stream:activity ([#792](https://github.com/intent-hq/intentd/pull/792))
- Derive idle/running agent activity into displayStatus ([#793](https://github.com/intent-hq/intentd/pull/793))

### 🐛 Bug Fixes

- Renumber workspace auto-commit migration to 0067 (intent-hq/monorepo#1126) ([#752](https://github.com/intent-hq/intentd/pull/752))
- *(store)* Retry SQLITE_BUSY on note read path (monorepo#1139) ([#783](https://github.com/intent-hq/intentd/pull/783))
- Await supervisor teardown in script remove/upsert/start to prevent PTY orphans (monorepo#1180)
- Do not clip final text block closed by a tool-call boundary ([#796](https://github.com/intent-hq/intentd/pull/796))
- *(services)* Generation-stamp script registry entries to close the start remove+recreate identity-confusion race (monorepo#1194) ([#801](https://github.com/intent-hq/intentd/pull/801))
- Select Windows-native shells and provider shims (intent-hq/monorepo#1054)
- *(intent-git)* Use COPYFILE_CLONE_FORCE for per-file CoW clone (intent-hq/monorepo#1124) ([#782](https://github.com/intent-hq/intentd/pull/782))
- Normalize spaced workspace-mcp bridge path ([#736](https://github.com/intent-hq/intentd/pull/736))
- Deliver attention-request parent wake immediately in after_all groups ([#758](https://github.com/intent-hq/intentd/pull/758))
- Emit FILE_CHANGED before fs/write_text_file response to close attribution TOCTOU (intent-hq/monorepo#1144)
- Honor INTENTD_TCP_PORT=0 as ephemeral port for the secure WSS boot bind ([#737](https://github.com/intent-hq/intentd/pull/737))
- Stop workspace list CPU thrash and oversized git.diffs wire frames ([#743](https://github.com/intent-hq/intentd/pull/743))
- Enforce one active completion watch per (parent, child) ([#761](https://github.com/intent-hq/intentd/pull/761))
- Suppress SUB-1 child→parent auto-watch and carry row metadata on message deltas ([#773](https://github.com/intent-hq/intentd/pull/773))
- Make script.run cancellation-safe and guard concurrent runs (monorepo#1155) ([#777](https://github.com/intent-hq/intentd/pull/777))
- Agent.diagnostics taskNoteId filter matches assigned agents (monorepo#1150) ([#765](https://github.com/intent-hq/intentd/pull/765))
- Treat workspace prStatus as a PR-stage signal in displayStatus ([#760](https://github.com/intent-hq/intentd/pull/760))
- Guard agent.delegate and task.assignAgent against double-delegating an occupied task ([#774](https://github.com/intent-hq/intentd/pull/774))
- Retain pending attention request across automatic deliveries ([#785](https://github.com/intent-hq/intentd/pull/785))
- Single-flight git.diffs walks, rate-limit slow-walk warn, normalize absolute paths ([#790](https://github.com/intent-hq/intentd/pull/790))
- Clip mid-turn live previews at the last completed newline ([#795](https://github.com/intent-hq/intentd/pull/795))
- Poll session idle status in idle-timeout e2e test (monorepo#1164) ([#799](https://github.com/intent-hq/intentd/pull/799))
- Persist row-level messageMetadata on wake deliveries ([#802](https://github.com/intent-hq/intentd/pull/802))

### 📚 Documentation

- *(acp)* Document why prompt idle timeout must not be raised ([#740](https://github.com/intent-hq/intentd/pull/740))

### ⚡ Performance

- *(store)* Persist last-message previews at write time ([#742](https://github.com/intent-hq/intentd/pull/742))
- *(services)* Cache agent.list message projections until append ([#776](https://github.com/intent-hq/intentd/pull/776))
- *(git)* Use clonefile(2) for whole-tree CoW fast path (monorepo#1125)

### 🧪 Testing

- Add services-level literal paths tests for git.diffs (monorepo#1078) ([#734](https://github.com/intent-hq/intentd/pull/734))
- Adopt _logged WSS readiness pollers in e2e_wss_runtime_control ([#748](https://github.com/intent-hq/intentd/pull/748))
- Assert appMessageId on fresh chat.subscribe snapshot user rows (monorepo#1157) ([#791](https://github.com/intent-hq/intentd/pull/791))

### ⚙️ Miscellaneous Tasks

- Update Cargo.toml dependencies
- Remove dead agent stream event constants ([#756](https://github.com/intent-hq/intentd/pull/756))


## [0.2.14] - 2026-07-29

### 🔧 Refactor

- Rename sandbox.* wire surface to sandbox.cow.* ([#730](https://github.com/intent-hq/intentd/pull/730))


## [0.2.13] - 2026-07-29

### 🚀 Features

- Add ask-tool hint to top-level agent system prompts ([#721](https://github.com/intent-hq/intentd/pull/721))
- *(intent-git)* Single-pass index-to-workdir diff with hunks and pathspec pruning ([#705](https://github.com/intent-hq/intentd/pull/705))
- Derive omitted agent name from specialist display name ([#710](https://github.com/intent-hq/intentd/pull/710))
- *(transport)* Accept paths[] narrowing on git.diffs and prune the diff walk ([#715](https://github.com/intent-hq/intentd/pull/715))

### 🐛 Bug Fixes

- *(services)* ProviderAuthStatus install gate honors providers.paths overrides ([#725](https://github.com/intent-hq/intentd/pull/725))
- Retarget providers.paths[\unsloth\] to the unsloth CLI ([#707](https://github.com/intent-hq/intentd/pull/707))
- ProviderDiscovery installed status honors providers.paths overrides ([#717](https://github.com/intent-hq/intentd/pull/717))
- *(intent-services)* Flush event-bus writer immediately when idle ([#718](https://github.com/intent-hq/intentd/pull/718))

### 🔧 Refactor

- Remove unused file-tracking.sync/.init/.load wire methods ([#704](https://github.com/intent-hq/intentd/pull/704))

### 📚 Documentation

- *(intent-services)* Clarify exit/state vs chunk ordering doc comments ([#720](https://github.com/intent-hq/intentd/pull/720))

### ⚡ Performance

- *(services)* Adopt single-pass index-to-workdir diff in build_diffs and compute_and_store ([#709](https://github.com/intent-hq/intentd/pull/709))


## [0.2.12] - 2026-07-29

### 🚀 Features

- Add providers.catalog RPC serving the intent-providers registry (monorepo#928) ([#694](https://github.com/intent-hq/intentd/pull/694))
- Add atomic agent.sendQueuedMessageNow RPC; remove agent.forceMessage ([#696](https://github.com/intent-hq/intentd/pull/696))
- Turn correlation id (turnId) on agent lifecycle events, queue entries, and RPC responses ([#699](https://github.com/intent-hq/intentd/pull/699))
- Surface secondaryResolvedPath in host.providerDiscovery ([#701](https://github.com/intent-hq/intentd/pull/701))

### 🐛 Bug Fixes

- Thread combined-delivery prepend_* fields through enqueue_message (intent-hq/monorepo#1034) ([#693](https://github.com/intent-hq/intentd/pull/693))

### 🧪 Testing

- Add append-failure auto-queue prepend regression test ([#703](https://github.com/intent-hq/intentd/pull/703))


## [0.2.11] - 2026-07-28

### 🚀 Features

- *(services)* Warn live unsloth agents before a model-switch restart ([#647](https://github.com/intent-hq/intentd/pull/647))
- *(services)* Port-conflict detection for the managed unsloth server ([#660](https://github.com/intent-hq/intentd/pull/660))
- *(unsloth)* Add unsloth.status and unsloth.stop daemon RPCs ([#623](https://github.com/intent-hq/intentd/pull/623))
- *(services)* Real event.subscribe delivery with batching and restart persistence (monorepo#937) ([#632](https://github.com/intent-hq/intentd/pull/632))
- Event-subscription introspection + workspace-delete cleanup (monorepo#947) ([#644](https://github.com/intent-hq/intentd/pull/644))
- Add isWaitingForOtherAgents to the agent:idle payload ([#651](https://github.com/intent-hq/intentd/pull/651))
- *(services)* Expose secondary-binary status in host.providerDiscovery ([#668](https://github.com/intent-hq/intentd/pull/668))
- Remove model.workspaceOverrides setting layer ([#669](https://github.com/intent-hq/intentd/pull/669))
- Workspace status screenshot — statusImageAssetId + ws.workspace.setStatusImage ([#671](https://github.com/intent-hq/intentd/pull/671))
- *(store)* Sweep high-churn state-notification event families (72h retention) ([#677](https://github.com/intent-hq/intentd/pull/677))

### 🐛 Bug Fixes

- Report the platform file manager as always installed on macOS/Windows ([#655](https://github.com/intent-hq/intentd/pull/655))
- Renumber duplicate migration version 0062 to 0063 ([#674](https://github.com/intent-hq/intentd/pull/674))
- Default interactive terminal TERM for Backspace erase ([#952](https://github.com/intent-hq/intentd/pull/952)) ([#638](https://github.com/intent-hq/intentd/pull/638))
- Demote agentCommit unattributed-dirty skip log to debug ([#645](https://github.com/intent-hq/intentd/pull/645))
- Pre-gate wakeOrCreate watch scope before side effects (monorepo#932)
- *(services)* Skip wakeOrCreate SUB-1 watch and pre-gate for a deleted caller ([#667](https://github.com/intent-hq/intentd/pull/667))
- *(metrics)* Stop double counting shared paths across agent attribution rows (monorepo#1009) ([#683](https://github.com/intent-hq/intentd/pull/683))
- *(usage-stats)* Stop re-recording shared-path growth on row updates (monorepo#1023) ([#689](https://github.com/intent-hq/intentd/pull/689))
- *(acp)* Unwrap codex nested MCP tool-call arguments in session mapping
- Stamp sender attribution on wakeOrCreate context message (monorepo#1015) ([#681](https://github.com/intent-hq/intentd/pull/681))
- Recreate ACP session on retry of poisoned session (monorepo#940)
- Decouple CoW sandbox provisioning from the delegate critical path ([#636](https://github.com/intent-hq/intentd/pull/636))
- Filter agent-initiated agentCommit to the agent's attributed paths (intent-hq/monorepo#939)
- Honor isNewRepo in workspace.create — initialize repository before provisioning
- Doctor names the actually-missing binary for dual-binary providers ([#653](https://github.com/intent-hq/intentd/pull/653))
- Multi-agent attribution rows + directory-rename attribution (monorepo#957) ([#670](https://github.com/intent-hq/intentd/pull/670))
- Deliver preempted message combined with interrupt on zero-output interrupt ([#685](https://github.com/intent-hq/intentd/pull/685))
- Annotate suspected-stall completions in parent wakes (monorepo#1016) ([#688](https://github.com/intent-hq/intentd/pull/688))

### 🔧 Refactor

- *(services)* Use UNKNOWN_PROVIDER alias for the stats provider fallback ([#654](https://github.com/intent-hq/intentd/pull/654))

### ⚡ Performance

- *(store)* Index + keys-only window for agent message projections (monorepo#1010) ([#673](https://github.com/intent-hq/intentd/pull/673))
- *(store)* Per-session message projection for agent.get (monorepo#981) ([#659](https://github.com/intent-hq/intentd/pull/659))
- *(services)* Run CoW sandbox clone on the blocking pool ([#656](https://github.com/intent-hq/intentd/pull/656))
- *(store)* Bound agent.list projection payload via SQL text-block extraction ([#679](https://github.com/intent-hq/intentd/pull/679))
- Eliminate multi-core CPU burn on large repos (diff rollup, adaptive TTL, pushed-check) ([#648](https://github.com/intent-hq/intentd/pull/648))
- Bound agent read paths — stop hydrating full transcripts (monorepo#958)
- Cap persisted agent:tool:call payloads at 16KiB and drop TTL to 6h ([#680](https://github.com/intent-hq/intentd/pull/680))

### 🧪 Testing

- Make flaky card-aggregates ordering and token-usage scan tests deterministic ([#658](https://github.com/intent-hq/intentd/pull/658))
- Make flaky provider-models CLI and agent-ops/unsloth timing tests deterministic under load ([#663](https://github.com/intent-hq/intentd/pull/663))
- *(intentd)* Quiesce activity before paired lastActivity reads (monorepo#1004) ([#682](https://github.com/intent-hq/intentd/pull/682))


## [0.2.10] - 2026-07-27

### 🚀 Features

- Daemon-managed Unsloth server lifecycle ([#597](https://github.com/intent-hq/intentd/pull/597))
- *(unsloth)* Select best-fitting GGUF quant variant at spawn time ([#610](https://github.com/intent-hq/intentd/pull/610))
- CoW provisioning phase timings + configurable clone exclusions ([#614](https://github.com/intent-hq/intentd/pull/614))
- Model-change transcript notice + cross-provider replay e2e coverage (monorepo#882) ([#598](https://github.com/intent-hq/intentd/pull/598))
- Inject scoped GitHub credential helper into terminal and agent spawn environments ([#601](https://github.com/intent-hq/intentd/pull/601))
- BE-owned Workspace.displayStatus with change event ([#600](https://github.com/intent-hq/intentd/pull/600))
- Background retry sweep for merge_pending sandboxes ([#608](https://github.com/intent-hq/intentd/pull/608))
- Daemon-backed git credential helper for terminal and agent spawns ([#618](https://github.com/intent-hq/intentd/pull/618))

### 🐛 Bug Fixes

- *(unsloth)* Preserve in-flight startup across mint timeouts and spawn retries (monorepo#878) ([#621](https://github.com/intent-hq/intentd/pull/621))
- *(providers)* Require unsloth CLI alongside opencode for unsloth provider discovery ([#622](https://github.com/intent-hq/intentd/pull/622))
- *(acp)* Hold stdin lines racing a pending mcp-bridge reconnect ([#620](https://github.com/intent-hq/intentd/pull/620))
- *(acp)* Make mcp-bridge resilient to daemon restarts and TCP drops ([#871](https://github.com/intent-hq/intentd/pull/871)) ([#595](https://github.com/intent-hq/intentd/pull/595))
- Allow cross-provider agent.setModel after first turn (monorepo#882) ([#604](https://github.com/intent-hq/intentd/pull/604))
- *(acp)* Buffer stdin during mcp-bridge initial connect window (monorepo#908) ([#611](https://github.com/intent-hq/intentd/pull/611))
- *(services)* Subscribe caller to completion on wakeOrCreate created_new branch ([#627](https://github.com/intent-hq/intentd/pull/627))
- Skip foreign session/load after a committed cross-provider setModel ([#625](https://github.com/intent-hq/intentd/pull/625))

### 🧪 Testing

- *(services)* Fix flaky dismiss_attention_idempotent event-order race (monorepo#905)
- *(unsloth)* Cover retry-attach across a model switch (monorepo#878) ([#628](https://github.com/intent-hq/intentd/pull/628))


## [0.2.9] - 2026-07-27

### 🚀 Features

- Unsloth provider registry entry + HF GGUF catalog with memory-fit filtering ([#593](https://github.com/intent-hq/intentd/pull/593))

### 🐛 Bug Fixes

- Robust sandbox merge-back and faster best-effort CoW clone ([#592](https://github.com/intent-hq/intentd/pull/592))

### ⚙️ Miscellaneous Tasks

- Fail PRs containing committed git conflict markers (#588 incident) ([#591](https://github.com/intent-hq/intentd/pull/591))


## [0.2.8] - 2026-07-27

### 🚀 Features

- Structured error.data for unresolvable base ref (monorepo#761) ([#525](https://github.com/intent-hq/intentd/pull/525))
- Local wall-clock bucketing for usage stats (D12) ([#544](https://github.com/intent-hq/intentd/pull/544))
- System.capabilities RPC exposing machine-level cowSupported (protocol 2.3) ([#549](https://github.com/intent-hq/intentd/pull/549))
- Github.repoConfig.get RPC — fetch .intent/config.json remotely (protocol 2.4) ([#557](https://github.com/intent-hq/intentd/pull/557))
- Ws.app.question.ask binding with AtTurnEnd question attachments (intent-hq/monorepo#732)
- Inject stored GitHub token into clones and classify auth failures (monorepo#825)
- Circuit breaker for provider-blocked (poisoned) agent sessions (monorepo#840)
- Skip daemon-managed manifests in legacy import ([#579](https://github.com/intent-hq/intentd/pull/579))
- Migrate parked queues and GC poisoned sessions in agent.wakeOrCreate (monorepo#847) ([#585](https://github.com/intent-hq/intentd/pull/585))
- Stream harness-wake session/updates as implicit agent-initiated turns ([#587](https://github.com/intent-hq/intentd/pull/587))

### 🐛 Bug Fixes

- Include archived workspaces in the workspace.subscribe snapshot
- Detect dead ACP child processes and recover transparently ([#764](https://github.com/intent-hq/intentd/pull/764)) ([#523](https://github.com/intent-hq/intentd/pull/523))
- Rename skipWorktree -> skipIsolation in workspace.update params ([#533](https://github.com/intent-hq/intentd/pull/533))
- CowSupported probe default-root fallback + CoW-to-worktree creation fallback ([#540](https://github.com/intent-hq/intentd/pull/540))
- Scrub phantom anchor markers and support overlapping comment ranges ([#541](https://github.com/intent-hq/intentd/pull/541))
- Emit completionReport alongside report on wake/idle payloads ([#548](https://github.com/intent-hq/intentd/pull/548))
- Keep tool title/name/input across sparse tool_call_update events ([#551](https://github.com/intent-hq/intentd/pull/551))
- Expand leading ~ in workspace.create and git.clone paths ([#554](https://github.com/intent-hq/intentd/pull/554))
- Classify workspace.create clone failures into typed errors with sanitized detail (monorepo#826)
- Emit trailing AtTurnEnd attachment blocks on agent:stream:end (intent-hq/monorepo#732)
- Make CoW cloning best-effort and handle git-worktree edge cases ([#574](https://github.com/intent-hq/intentd/pull/574))


## [0.2.7] - 2026-07-25

### 🚀 Features

- BaseRef-aware PR-workspace matching (intent-hq/monorepo#459)
- Add hidden flag to specialist definitions ([#471](https://github.com/intent-hq/intentd/pull/471))
- Turn-attachment registry for deterministic resource-block attach ([#482](https://github.com/intent-hq/intentd/pull/482))
- Carry stopReason and messageId on interrupt agent:stream:end ([#492](https://github.com/intent-hq/intentd/pull/492))
- Capture live token usage from ACP turn end ([#485](https://github.com/intent-hq/intentd/pull/485))
- Expose workspace archive/unarchive on the agent MCP bridge ([#733](https://github.com/intent-hq/intentd/pull/733)) ([#499](https://github.com/intent-hq/intentd/pull/499))
- Make comment.respond reply-anchoring contract explicit (monorepo#729) ([#496](https://github.com/intent-hq/intentd/pull/496))
- Carry isBackground on agent:idle payload ([#501](https://github.com/intent-hq/intentd/pull/501))
- Opt-in CoW workspace provisioning (cowIsolation checkouts, checkoutMode, sandboxes) ([#507](https://github.com/intent-hq/intentd/pull/507))
- Comment.add accepts optional client-supplied commentId ([#514](https://github.com/intent-hq/intentd/pull/514))

### 🐛 Bug Fixes

- Comment.getThread/resolveThread/list caller-input errors return -32602 (intent-hq/monorepo#649)
- *(test)* Scale fixed 5s daemon-read timeouts by the shared test budget (intent-hq/monorepo#615) ([#457](https://github.com/intent-hq/intentd/pull/457))
- Reject review-requested filter on github.issues.search (intent-hq/monorepo#551) ([#462](https://github.com/intent-hq/intentd/pull/462))
- Include script:output in ephemeral event retention sweep (monorepo#620) ([#432](https://github.com/intent-hq/intentd/pull/432))
- Inherit hidden flag across specialist tiers ([#480](https://github.com/intent-hq/intentd/pull/480))
- Use UTF-16 offset kind and recover poisoned CRDT sessions mutex (monorepo#721) ([#487](https://github.com/intent-hq/intentd/pull/487))
- Route line-attribution:updated through the transient publish path (monorepo#720) ([#488](https://github.com/intent-hq/intentd/pull/488))
- Auto-activate incremental auto_vacuum at daemon startup (monorepo#720) ([#500](https://github.com/intent-hq/intentd/pull/500))
- Emit full applied delta on workspace archive/unarchive ([#508](https://github.com/intent-hq/intentd/pull/508))
- Statically link vendored OpenSSL on macOS so packaged intentd runs without Homebrew (intent-hq/monorepo#776)

### ⚡ Performance

- Relax sweep cadences and pause between workspaces (monorepo#703) ([#465](https://github.com/intent-hq/intentd/pull/465))

### 🧪 Testing

- Deflake queue-drain event-order race in e2e_wss_agent_lifecycle (monorepo#456) ([#459](https://github.com/intent-hq/intentd/pull/459))


## [0.2.6] - 2026-07-24

### 🚀 Features

- Add recoverable legacy import RPC ([#423](https://github.com/intent-hq/intentd/pull/423))
- Extend bare-model ownership validation to cached dynamic catalogs ([#607](https://github.com/intent-hq/intentd/pull/607)) ([#433](https://github.com/intent-hq/intentd/pull/433))
- Accept optional authorType on comment.respond ([#434](https://github.com/intent-hq/intentd/pull/434))
- Comment.add echoes post-rewrite noteRev, commits atomically, and emits note:updated (intent-hq/monorepo#638) ([#447](https://github.com/intent-hq/intentd/pull/447))
- *(providers)* Deliver workspace MCP tools to pi via bundled extension ([#452](https://github.com/intent-hq/intentd/pull/452))

### 🐛 Bug Fixes

- Enrich host PATH from login shell ([#422](https://github.com/intent-hq/intentd/pull/422))
- Enforce UDS-only guard on system.shutdown (monorepo#630) ([#436](https://github.com/intent-hq/intentd/pull/436))
- Harden skills/specialists watchers and follow workspace lifecycle ([#439](https://github.com/intent-hq/intentd/pull/439))
- Comment.respond returns -32602 for all caller-input validation errors (intent-hq/monorepo#632) ([#445](https://github.com/intent-hq/intentd/pull/445))
- Survive load spikes on agent spawn — 30s initialize timeout + jittered retry backoff (monorepo#616)

### ⚡ Performance

- *(store)* Index-friendly event retention sweep, 24h agent:tool:call TTL, incremental vacuum

### 🧪 Testing

- Deflake script-runtime and WSS runtime-control tests under load (monorepo#515) ([#448](https://github.com/intent-hq/intentd/pull/448))

### ⚙️ Miscellaneous Tasks

- Add cargo-deny license policy (monorepo#420) ([#451](https://github.com/intent-hq/intentd/pull/451))


## [0.2.5] - 2026-07-24

### 🐛 Bug Fixes

- Reject bare-model/provider mismatch at agent creation and setModel ([#425](https://github.com/intent-hq/intentd/pull/425))
- Lift proposals when the provider collapses raw_output ([#427](https://github.com/intent-hq/intentd/pull/427))

### 🧪 Testing

- Deflake graceful_shutdown_allows_immediate_restart port contention (monorepo#466) ([#429](https://github.com/intent-hq/intentd/pull/429))


## [0.2.4] - 2026-07-24

### 🚀 Features

- Emit specialists:changed on specialist file changes ([#426](https://github.com/intent-hq/intentd/pull/426))

### 🐛 Bug Fixes

- Fail closed on nonexistent agent in agent.queueMessage and agent.watchCompletion (monorepo#568) ([#408](https://github.com/intent-hq/intentd/pull/408))
- Deliver workspace MCP servers to grok sessions ([#412](https://github.com/intent-hq/intentd/pull/412))
- Annotate stale queued-message redrives and keep delivered completion report ([#576](https://github.com/intent-hq/intentd/pull/576)) ([#413](https://github.com/intent-hq/intentd/pull/413))
- Drop the draft workspace FK so opaque draft keys work (PROTOCOL 5.16) ([#420](https://github.com/intent-hq/intentd/pull/420))
- Spawn chief agents in dedicated empty chief-cwd dir instead of /tmp ([#419](https://github.com/intent-hq/intentd/pull/419))

### 🧪 Testing

- Poll system.status for WSS port with bounded backoff ([#409](https://github.com/intent-hq/intentd/pull/409))
- Deflake uds_note_subscription frame/state awaits (monorepo#601)


## [0.2.3] - 2026-07-23

### 🐛 Bug Fixes

- Fail closed on nonexistent agent in agent.send and sender-watch paths ([#407](https://github.com/intent-hq/intentd/pull/407))


## [0.2.2] - 2026-07-23

### 🚀 Features

- Free-text query on github.issues.search / github.pulls.search ([#391](https://github.com/intent-hq/intentd/pull/391))
- NextToken pagination on linear.listIssues / linear.searchIssues ([#398](https://github.com/intent-hq/intentd/pull/398))
- NextToken pagination on sentry.listIssues / sentry.searchIssues ([#403](https://github.com/intent-hq/intentd/pull/403))

### 🐛 Bug Fixes

- Switch codex provider to @agentclientprotocol/codex-acp and FirstTurnPrepend injection ([#387](https://github.com/intent-hq/intentd/pull/387))

### 🧪 Testing

- Bounded retry for WSS e2e connection establishment (intent-hq/monorepo#553)
- Route e2e_wss_sentry_pagination connect through shared retry helper (intent-hq/monorepo#553) ([#405](https://github.com/intent-hq/intentd/pull/405))

### ⚙️ Miscellaneous Tasks

- Bump sysinfo from 0.36.1 to 0.39.6 ([#395](https://github.com/intent-hq/intentd/pull/395))

