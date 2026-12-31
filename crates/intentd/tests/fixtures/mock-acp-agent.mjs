#!/usr/bin/env node
// Deterministic mock ACP agent for intentd's hermetic E2E (spec §13.2).
//
// Speaks JSON-RPC 2.0 over stdin/stdout in the shapes the Rust ACP client
// parses (initialize / authenticate / session/new / session/prompt). On
// session/prompt it exercises the agent→BE MCP loop for real: it reads the
// generated `--mcp-config`, spawns the `workspace-mcp` server command from it
// (the `intentd mcp-bridge` proxy), and issues an MCP `tools/call` so the BE
// state changes — NOT an in-process shortcut. Behavior is driven by the JSON in
// MOCK_AGENT_BEHAVIOR: { toolCall: { name, arguments }, response }. An optional
// `rules` array of prompt-matched variants ({ ifPromptContains, toolCall?,
// toolCalls?, response?, delayMs?, rawUpdates? }) lets ONE behavior drive a
// delegating parent and several distinct children (first matching rule wins;
// falls back to the top-level behavior). `rawUpdates` is an array of
// session/update `update` objects echoed verbatim before the text response.
import readline from 'node:readline';
import fs from 'node:fs';
import { spawn, execFileSync } from 'node:child_process';
import os from 'node:os';

const SESSION_ID = 'mock-session-1';

// Track child processes spawned by this mock (MCP bridges, `treePidFile`
// grandchild) so parent-death and stdin-EOF teardown can kill them too.
// Deliberately excludes `holdStderrOpenOnExit`, which tests the daemon
// sweeping a pipe-holding descendant after this process exits normally.
const trackedChildren = new Set();
function trackChild(child) {
  trackedChildren.add(child);
  child.once('exit', () => trackedChildren.delete(child));
  child.once('error', () => trackedChildren.delete(child));
  return child;
}
let exitingOrphaned = false;
function exitOrphaned(reason) {
  if (exitingOrphaned) return;
  exitingOrphaned = true;
  log(`exiting (${reason})`);
  for (const child of trackedChildren) {
    try {
      child.kill('SIGKILL');
    } catch {}
  }
  process.exit(0);
}

// Parent-death watchdog: runs in every mode, including `wedgeTransport` where
// stdin is deliberately paused and a keepalive interval holds the event loop.
// Unref'd so it never keeps an otherwise-idle process alive on its own.
const initialParentPid = process.ppid;
function isParentGone() {
  if (
    process.platform !== 'win32' &&
    (!Number.isInteger(initialParentPid) || initialParentPid <= 1)
  ) {
    return true;
  }
  if (process.ppid !== initialParentPid) return true;
  try {
    process.kill(initialParentPid, 0);
    return false;
  } catch (err) {
    return !(err && err.code === 'EPERM');
  }
}
if (isParentGone()) {
  exitOrphaned(`parent ${initialParentPid} already gone`);
}
const parentWatchdog = setInterval(() => {
  if (isParentGone()) {
    exitOrphaned(`parent ${initialParentPid} died (ppid=${process.ppid})`);
  }
}, 500);
parentWatchdog.unref?.();

let transportWedged = false;
let stdinClosed = false;
function onStdinClosed(event) {
  if (transportWedged || stdinClosed) return;
  stdinClosed = true;
  // Allow any synchronous stdout reply written just before EOF to flush,
  // then exit even if a ref'd timer (releaseFile, zombieAfterCancel, delayMs)
  // or child process would otherwise keep the event loop alive.
  const forceExit = setTimeout(() => exitOrphaned(`stdin ${event}`), 50);
  forceExit.unref?.();
}

// Whether the current provider session was established via `session/load`
// (resume) rather than `session/new`. Per-process: a respawned child that the
// daemon resumes into sees `true`; a fresh `session/new` resets it. Drives the
// `failPromptIfLoadedRpcError` behavior (monorepo#940 poisoned-session e2e).
let sessionFromLoad = false;
// Optional durable provider checkpoint for actual daemon-restart tests. Only
// completed prompts enter it; unsolicited compaction does not complete a turn.
let checkpointContext = [];
const checkpointFile = process.env.MOCK_AGENT_CHECKPOINT_FILE;
let clientSupportsNotices = false;
// Optional stateful model selector. Prompts report this accepted state, not
// the last requested value, so rejected selections expose default-model turns.
let effectiveModel = null;
let effectiveEffort = null;

// Per-process turn counter + the ids of prompts parked by `blockUntilCancel`.
// These persist across messages within ONE child, so a follow-up prompt landing
// with `promptCount > 1` proves the daemon resumed the SAME process (keep-alive)
// rather than respawning it.
let promptCount = 0;
// Text of this process's first prompt: the identity the `@wake` trigger
// directive matches against (see the harness-wake trigger below).
let firstPromptText = null;
// Codex 2.1.1 modes: set_mode updates local state; turn/start validates policy.
let sandboxMode = process.env.INITIAL_AGENT_MODE || 'agent-full-access';
function sandboxRejection(mode, allowed) {
  const names = { 'agent-full-access': 'DangerFullAccess', 'workspace-write': 'WorkspaceWrite', 'read-only': 'ReadOnly' };
  return { code: -32603, message: 'Internal error', data: { details:
    `invalid thread settings override: invalid value for \`sandbox_mode\`: \`${names[mode]}\` is not in the allowed set [${allowed.map(m => names[m]).join(', ')}] (set by enterprise-managed requirements All users (9da573b3-18c6-493b-b593-89d0770df50a))`
  } };
}
const pendingPromptIds = [];
// Agent steer (PROTOCOL §5.5 "Steering a running turn"), driven by
// `behavior.steering`: `{ advertise?, holdOn }`. `advertise: true` answers
// `initialize` with `_meta.steering.supported: true`. A prompt containing
// `holdOn` streams one chunk and parks until a steer arrives:
// - `_session/steering` (advertised): answers `{ outcome: "injected" }`,
//   streams `STEERED:<text>` and resolves the parked prompt `end_turn`. With
//   no parked prompt it answers `{ outcome: "promptRequired" }`. With
//   `backgroundOnSteer` it also backgrounds a task (see `spawnAsyncTask`);
//   `backgroundBeforeAckMs` reports that task before the steer reply.
// - a second `session/prompt` (not advertised; the agy shape): the parked
//   prompt resolves `end_turn` at once, then the second streams
//   `STEERED:<text>` and resolves `end_turn`.
// Every steer is logged to MOCK_AGENT_STEER_LOG ({ method, text }).
let steerParkedPromptId = null;
function logSteer(method, text) {
  const path = process.env.MOCK_AGENT_STEER_LOG;
  if (!path) return;
  try {
    fs.appendFileSync(path, JSON.stringify({ method, text }) + '\n');
  } catch (err) {
    log(`steer log write failed: ${err.message}`);
  }
}
function steerChunk(sessionId, text) {
  note('session/update', { sessionId: sessionId || SESSION_ID,
    update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } } });
}
// Tool calls parked by `parkMidToolCall`; on `session/cancel` each gets a
// title-less failed `tool_call_update` echo before the prompt resolves (STAB-124).
const cancelledToolCallIds = [];

// Agent→client request correlation: track outgoing request IDs separately from
// incoming prompt IDs. The daemon responds to each client call with a matching id.
let nextClientCallId = 1;
const pendingClientCalls = new Map();

// MCP servers delivered in the `session/new` request's `mcpServers` field
// (STAB-156): providers like claude-code/codex/droid consume MCP servers from
// the ACP session setup instead of a `--mcp-config` file. Stashed here so
// `callWorkspaceTool` can spawn the bridge from either delivery mechanism.
let sessionMcpServers = [];

function send(obj) {
  process.stdout.write(JSON.stringify(obj) + '\n');
}
function result(id, res) {
  send({ jsonrpc: '2.0', id, result: res });
}
function note(method, params) {
  send({ jsonrpc: '2.0', method, params });
}
function log(msg) {
  process.stderr.write(`[mock-agent] ${msg}\n`);
}

// Session-lifecycle log: one JSON line per session/new | session/load —
// { method, sessionId, pid, meta, nodeOptions, cwd, processCwd, argv } — when
// MOCK_AGENT_SESSION_LOG points at a file. Lets e2e tests assert exactly
// which session ids the daemon offered to which child process (e.g. that a
// cross-provider switch never issues session/load with the old provider's id
// — monorepo#907). `meta` carries the request's `_meta` verbatim (null when
// absent) so tests can assert the exact provider-specific payload on the wire
// (e.g. codex `sessionTitle`, monorepo#3151). `nodeOptions` is the child's
// inherited NODE_OPTIONS (null when unset) so tests can assert the
// daemon-injected V8 heap cap (`agents.acpNodeMaxOldSpaceMb`,
// intent-hq/intent#4330). `cwd` is the request's `cwd` param (the ACP
// session directory, null when absent) and `processCwd` this child's actual
// working directory, so tests can prove the two are decoupled for npx
// launches (intent-hq/intent#5738). `argv` records only the arguments passed
// to this fixture, excluding the Node executable and script path, so tests
// can verify provider selection. MOCK_AGENT_LOG_CODEX_POLICY opts into only
// the daemon-owned policy JSON and selected CODEX_PATH, never other env values.
// MOCK_AGENT_LOG_TMPDIR opts into `tmp`: the child's TMPDIR / TMP / TEMP,
// Node's `os.tmpdir()` and a file `mktemp` created from a shell, so tests can
// prove each agent gets its own temp folder that shells and tools honor.
// MOCK_AGENT_LOG_NPM_ENV opts into `shellNpmEnv`: the npm variables
// (`npm_*` in any case, INIT_CWD, NODE), `INTENTD_NPX_*`, NODE_OPTIONS and PATH a
// shell started by this agent sees, so tests can prove npx's own variables
// never reach agent tools.
function shellNpmEnv() {
  const env = {};
  let out = '';
  try {
    out = execFileSync('sh', ['-c', 'env'], { encoding: 'utf8' });
  } catch (err) {
    log(`env failed: ${err.message}`);
  }
  for (const line of out.split('\n')) {
    const m = /^([A-Za-z_][A-Za-z0-9_]*)=(.*)$/.exec(line);
    if (m && (/^(npm_|INTENTD_NPX_)/i.test(m[1]) || ['INIT_CWD', 'NODE', 'NODE_OPTIONS', 'PATH'].includes(m[1]))) env[m[1]] = m[2];
  }
  return env;
}

function tmpReport() {
  let mktemp = null;
  try {
    // macOS mktemp prefers _CS_DARWIN_USER_TEMP_DIR over TMPDIR (mktemp(1)),
    // so name the folder there; elsewhere bare mktemp must honor TMPDIR.
    const script = process.platform === 'darwin' ? 'mktemp "$TMPDIR/tmp.XXXXXXXXXX"' : 'mktemp';
    mktemp = execFileSync('sh', ['-c', script], { encoding: 'utf8' }).trim();
  } catch (err) {
    log(`mktemp failed: ${err.message}`);
  }
  return {
    TMPDIR: process.env.TMPDIR ?? null,
    TMP: process.env.TMP ?? null,
    TEMP: process.env.TEMP ?? null,
    osTmpdir: os.tmpdir(),
    mktemp,
  };
}

function logSessionCall(method, sessionId, meta, cwd) {
  const path = process.env.MOCK_AGENT_SESSION_LOG;
  if (!path) return;
  try {
    fs.appendFileSync(
      path,
      JSON.stringify({
        method,
        sessionId,
        pid: process.pid,
        meta: meta ?? null,
        nodeOptions: process.env.NODE_OPTIONS ?? null,
        cwd: cwd ?? null,
        processCwd: process.cwd(),
        argv: process.argv.slice(2),
        ...(process.env.MOCK_AGENT_LOG_CODEX_POLICY === '1'
          ? { codexPolicy: {
              config: process.env.CODEX_CONFIG ? JSON.parse(process.env.CODEX_CONFIG) : null,
              pathPresent: Object.hasOwn(process.env, 'CODEX_PATH'),
              codexPath: process.env.CODEX_PATH ?? null,
            } }
          : {}),
        ...(process.env.MOCK_AGENT_LOG_TMPDIR === '1' ? { tmp: tmpReport() } : {}),
        ...(process.env.MOCK_AGENT_LOG_NPM_ENV === '1' ? { shellNpmEnv: shellNpmEnv() } : {}),
      }) + '\n'
    );
  } catch (err) {
    log(`session log write failed: ${err.message}`);
  }
}

function mcpConfigPath() {
  const argv = process.argv;
  const i = argv.indexOf('--mcp-config');
  return i >= 0 && i + 1 < argv.length ? argv[i + 1] : null;
}

// Resolve the workspace-mcp server entry from the generated `--mcp-config`
// file or the session-setup stash (STAB-156). Returns { command, args, env }
// or null when neither delivery mechanism carried the bridge.
function resolveWorkspaceMcpServer() {
  const path = mcpConfigPath();
  if (path) {
    const cfg = JSON.parse(fs.readFileSync(path, 'utf8'));
    const srv = (cfg.mcpServers && cfg.mcpServers['workspace-mcp']) || null;
    if (srv) return srv;
  }
  // ACP session-setup delivery: the `session/new` `mcpServers` array
  // carries untagged stdio entries { name, command, args, env: [{name,value}] }.
  // Also the fallback when an `--mcp-config` file exists but lacks the
  // bridge entry, so either delivery mechanism can win.
  const entry = sessionMcpServers.find((s) => s && s.name === 'workspace-mcp');
  if (entry) {
    return {
      command: entry.command,
      args: entry.args || [],
      env: Object.fromEntries((entry.env || []).map((e) => [e.name, e.value])),
    };
  }
  return null;
}

// Spawn the configured workspace-mcp server, perform an MCP initialize +
// tools/call, and resolve with the call response. Rejects on any transport error
// so the test fails loudly rather than silently skipping the mutation.
function callWorkspaceTool(toolCall) {
  return new Promise((resolve, reject) => {
    const srv = resolveWorkspaceMcpServer();
    if (!srv) return reject(new Error('no workspace-mcp server in config'));
    log(`spawning bridge: ${srv.command} ${(srv.args || []).join(' ')}`);
    const child = trackChild(spawn(srv.command, srv.args || [], {
      env: { ...process.env, ...(srv.env || {}) },
      stdio: ['pipe', 'pipe', 'inherit'],
    }));
    child.on('error', reject);
    const rl = readline.createInterface({ input: child.stdout });
    const pending = new Map();
    rl.on('line', (line) => {
      const trimmed = line.trim();
      if (!trimmed) return;
      let msg;
      try {
        msg = JSON.parse(trimmed);
      } catch {
        return;
      }
      const fn = pending.get(msg.id);
      if (fn) {
        pending.delete(msg.id);
        fn(msg);
      }
    });
    const request = (id, method, params) =>
      new Promise((res) => {
        pending.set(id, res);
        child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n');
      });

    (async () => {
      await request(1, 'initialize', {});
      const resp = await request(2, 'tools/call', {
        name: toolCall.name,
        arguments: toolCall.arguments || {},
      });
      child.stdin.end();
      child.kill();
      if (resp.error) return reject(new Error(`tool call error: ${JSON.stringify(resp.error)}`));
      resolve(resp.result);
    })().catch(reject);
  });
}

// Bridge-concurrency probe (monorepo#871): over ONE bridge connection, fire a
// long `tools/call` (agent JS that spins until `releaseFile` exists) and —
// while it is still in flight — a `tools/list` ping. The release file is only
// written AFTER the ping response arrives, so the long call can only complete
// if the bridge dispatched both requests concurrently; a serialized bridge
// deadlocks (ping parked behind the long call, which waits on the ping) and
// the probe times out. Resolves { toolCount, longCallOk }.
function runBridgeConcurrencyProbe(probe) {
  return new Promise((resolve, reject) => {
    const srv = resolveWorkspaceMcpServer();
    if (!srv) return reject(new Error('no workspace-mcp server in config'));
    log(`spawning bridge (concurrency probe): ${srv.command} ${(srv.args || []).join(' ')}`);
    const child = trackChild(spawn(srv.command, srv.args || [], {
      env: { ...process.env, ...(srv.env || {}) },
      stdio: ['pipe', 'pipe', 'inherit'],
    }));
    child.on('error', reject);
    const rl = readline.createInterface({ input: child.stdout });
    const pending = new Map();
    rl.on('line', (line) => {
      const trimmed = line.trim();
      if (!trimmed) return;
      let msg;
      try {
        msg = JSON.parse(trimmed);
      } catch {
        return;
      }
      const fn = pending.get(msg.id);
      if (fn) {
        pending.delete(msg.id);
        fn(msg);
      }
    });
    const request = (id, method, params, timeoutMs = 20000) =>
      new Promise((res, rej) => {
        const timer = setTimeout(() => {
          pending.delete(id);
          rej(new Error(`bridge request timeout after ${timeoutMs}ms: ${method} id=${id}`));
        }, timeoutMs);
        pending.set(id, (msg) => {
          clearTimeout(timer);
          res(msg);
        });
        child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n');
      });

    (async () => {
      await request(1, 'initialize', {});
      // Long call fired WITHOUT awaiting: it blocks server-side until the
      // release file exists.
      const longCall = request(2, 'tools/call', {
        name: 'workspace_api',
        arguments: { code: probe.longCallCode, summary: 'long blocking call (concurrency probe)' },
      });
      longCall.catch(() => {}); // inspected below; avoid unhandled rejection
      // Liveness ping on the SAME connection while the long call is pending.
      // The old serialized bridge never answers this (deadlock → timeout).
      const toolsResp = await request(3, 'tools/list', {});
      const tools = (toolsResp.result && toolsResp.result.tools) || [];
      if (toolsResp.error || tools.length === 0) {
        throw new Error(`tools/list during long call failed: ${JSON.stringify(toolsResp)}`);
      }
      log(`tools/list answered during long call: ${tools.length} tool(s)`);
      // Ping answered → unblock the long call.
      fs.writeFileSync(probe.releaseFile, 'go');
      const longResp = await longCall;
      child.stdin.end();
      child.kill();
      if (longResp.error) {
        throw new Error(`long tools/call failed: ${JSON.stringify(longResp.error)}`);
      }
      resolve({ toolCount: tools.length, longCallOk: true });
    })().catch((err) => {
      child.stdin.end();
      child.kill();
      reject(err);
    });
  });
}

// Issue an agent→client request (fs/*, terminal/*, session/request_permission).
// Returns a promise that resolves with the response result or rejects with an error.
// The correlation is via the JSON-RPC id we assign (nextClientCallId).
// Includes a 30-second timeout to prevent hanging on non-replying daemon.
function callClientService(method, params, timeoutMs = 30000) {
  return new Promise((resolve, reject) => {
    const id = nextClientCallId++;
    const timeout = setTimeout(() => {
      pendingClientCalls.delete(id);
      reject(new Error(`client call timeout after ${timeoutMs}ms: ${method}`));
    }, timeoutMs);
    pendingClientCalls.set(id, {
      resolve: (result) => {
        clearTimeout(timeout);
        resolve(result);
      },
      reject: (err) => {
        clearTimeout(timeout);
        reject(err);
      },
    });
    send({ jsonrpc: '2.0', id, method, params });
  });
}

// Structural subset match: every key in `expected` must exist in `actual` with
// the same value (recursively for objects). Ignores extra keys in `actual`.
function structuralSubsetMatch(expected, actual) {
  if (expected === actual) return true;
  if (typeof expected !== 'object' || expected === null) return false;
  if (typeof actual !== 'object' || actual === null) return false;
  for (const key in expected) {
    if (!(key in actual)) return false;
    if (typeof expected[key] === 'object' && expected[key] !== null) {
      if (!structuralSubsetMatch(expected[key], actual[key])) return false;
    } else if (expected[key] !== actual[key]) {
      return false;
    }
  }
  return true;
}

function extractPromptText(params) {
  const prompt = params && params.prompt;
  if (!Array.isArray(prompt)) return '';
  return prompt
    .map((b) => (b && typeof b.text === 'string' ? b.text : ''))
    .join(' ');
}

// First `rules` entry whose `ifPromptContains` marker appears in the prompt
// text wins; otherwise the top-level behavior applies.
function selectBehavior(behavior, promptText) {
  if (Array.isArray(behavior.rules)) {
    for (const rule of behavior.rules) {
      if (
        typeof rule.ifPromptContains === 'string' &&
        rule.ifPromptContains.length > 0 &&
        promptText.includes(rule.ifPromptContains)
      ) {
        return rule;
      }
    }
  }
  return behavior;
}

// Optional `configOptions` on the session/new + session/load results.
// `MOCK_AGENT_THOUGHT_LEVEL=<currentValue>` advertises a reasoning-effort
// select under an adapter-specific id (`effort`, as claude-agent-acp names
// it) with `category: "thought_level"` — the category the daemon's generic
// effort application discovers it by (PROTOCOL §5.5). Omitted by default so
// existing tests see the bare `{ sessionId }` result.
function sessionConfigOptions(behavior = {}) {
  if (behavior.sandboxPolicy) {
    return { modes: { currentModeId: sandboxMode, availableModes:
      (behavior.sandboxPolicy.advertised || ['agent-full-access', 'workspace-write', 'read-only'])
        .map(id => ({ id, name: id })) } };
  }
  if (process.env.MOCK_AGENT_SESSION_RESULT) {
    return JSON.parse(process.env.MOCK_AGENT_SESSION_RESULT);
  }
  if (behavior.modelSelection) {
    return {
      configOptions: [
        {
          id: 'model', name: 'Model', category: 'model', type: 'select',
          currentValue: effectiveModel,
          options: behavior.modelSelection.models.map(value => ({ value, name: value })),
        },
        {
          id: 'effort', name: 'Effort', category: 'thought_level', type: 'select',
          currentValue: effectiveEffort,
          options: modelEffortValues(behavior).map(value => ({ value, name: value })),
        },
      ],
    };
  }
  const current = process.env.MOCK_AGENT_THOUGHT_LEVEL;
  if (!current) return {};
  return {
    configOptions: [
      {
        id: 'effort',
        name: 'Effort',
        category: 'thought_level',
        type: 'select',
        currentValue: current,
        options: [
          { value: 'low', name: 'Low' },
          { value: 'medium', name: 'Medium' },
          { value: 'high', name: 'High' },
        ],
      },
    ],
  };
}

function modelEffortValues(behavior) {
  return behavior.modelSelection?.thinking?.[effectiveModel]?.values ?? ['low', 'medium', 'high'];
}

function modelDefaultEffort(behavior) {
  return behavior.modelSelection?.thinking?.[effectiveModel]?.current ?? 'high';
}

// Provider worker reports (PROTOCOL §5.5b), driven by `behavior.asyncTasks`:
// `{ spawnOn, command?, autoCompleteOn?, completeAfterMs? }`. A prompt
// containing `spawnOn` streams a backgrounded Bash tool call (mixed +
// metadata-only AIR markers) and an `async_task_spawned` report; when it also
// contains `autoCompleteOn`, the task is reported completed `completeAfterMs`
// later — BETWEEN turns. `_session/async_task/stop` stops a running
// task (state frame first, then `{ stopped: true }`), logging each request to
// MOCK_AGENT_STOP_LOG.
const asyncTasks = new Map();
const AIR_BACKGROUNDED = { jetbrains: { air: { asyncTasks: { backgrounded: true } } } };
function maybeSpawnAsyncTask(behavior, params) {
  const workers = behavior.asyncTasks;
  if (!workers || typeof workers.spawnOn !== 'string' || !extractPromptText(params).includes(workers.spawnOn)) {
    return;
  }
  const autoComplete = typeof workers.autoCompleteOn === 'string'
    && extractPromptText(params).includes(workers.autoCompleteOn);
  spawnAsyncTask(workers, (params && params.sessionId) || SESSION_ID, autoComplete);
}
// Background one task (the shape claude-agent-acp reports) and, when
// `autoComplete`, complete it `completeAfterMs` later with the optional tails.
function spawnAsyncTask(workers, sessionId, autoComplete) {
  const taskId = `bg-${asyncTasks.size + 1}`;
  const toolCallId = `tool-${taskId}`;
  const command = workers.command || 'sleep 300';
  const update = (u) => note('session/update', { sessionId, update: u });
  update({ sessionUpdate: 'tool_call', toolCallId, title: 'Bash', kind: 'execute', status: 'in_progress',
    rawInput: { command, run_in_background: true } });
  update({ sessionUpdate: 'tool_call_update', toolCallId, status: 'completed',
    rawOutput: `Command running in background with ID: ${taskId}`, _meta: AIR_BACKGROUNDED });
  update({ sessionUpdate: 'tool_call_update', toolCallId, _meta: AIR_BACKGROUNDED });
  // A mixed marker with a genuine field but no status must not reopen the tool.
  update({ sessionUpdate: 'tool_call_update', toolCallId,
    rawOutput: `Output is being written to /tmp/${taskId}.output`, _meta: AIR_BACKGROUNDED });
  asyncTasks.set(taskId, 'running');
  update({ sessionUpdate: 'async_task_spawned', asyncTaskId: taskId, name: command, taskType: 'shell',
    canStop: true, showInTranscript: true, toolCallId });
  // `tailText` / `tailAfterText` model Claude's trailing work after a steer:
  // unprompted output shortly after the prompt resolves, silence while the
  // task runs, then a final reply once it completes.
  const chunk = (text) => update({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } });
  if (autoComplete && typeof workers.tailText === 'string') {
    setTimeout(() => chunk(workers.tailText), Number.isFinite(workers.tailDelayMs) ? workers.tailDelayMs : 300);
  }
  if (autoComplete && Number.isFinite(workers.completeAfterMs)) {
    setTimeout(() => {
      if (asyncTasks.get(taskId) !== 'running') return;
      asyncTasks.set(taskId, 'completed');
      update({ sessionUpdate: 'async_task_state_update', asyncTaskId: taskId, state: 'completed', toolCallId });
      if (typeof workers.tailAfterText === 'string') {
        setTimeout(() => chunk(workers.tailAfterText), 200);
      }
    }, workers.completeAfterMs);
  }
}

async function handlePrompt(id, params) {
  promptCount += 1;
  if (firstPromptText === null) firstPromptText = extractPromptText(params);
  // Record every prompt this child receives when MOCK_AGENT_PROMPT_LOG points
  // at a file — one JSON line per prompt ({ turn, text, blockTypes, blocks }) — so
  // e2e tests can assert exact outbound prompt assembly (e.g. the
  // FirstTurnPrepend `<system>` block fires on the first turn of a fresh
  // session and never repeats). `blockTypes` lists each prompt content
  // block's `type` in order, so tests can assert non-text blocks (e.g. a
  // redelivered image) reached the wire. Written BEFORE the turn resolves,
  // so a test that observed the turn's stream:end can read the line without
  // polling.
  const promptLog = process.env.MOCK_AGENT_PROMPT_LOG;
  if (promptLog) {
    try {
      const blocks = Array.isArray(params && params.prompt) ? params.prompt : [];
      fs.appendFileSync(
        promptLog,
        JSON.stringify({
          turn: promptCount,
          sandboxMode,
          ...(checkpointFile ? { checkpointContext, sessionFromLoad } : {}),
          ...(effectiveModel !== null ? { effectiveModel, effectiveEffort } : {}),
          text: extractPromptText(params),
          blockTypes: blocks.map((b) => (b && typeof b.type === 'string' ? b.type : '')),
          blocks,
        }) + '\n',
      );
    } catch (err) {
      log(`prompt log write failed: ${err.message}`);
    }
  }
  let behavior = {};
  try {
    behavior = JSON.parse(process.env.MOCK_AGENT_BEHAVIOR || '{}');
  } catch {
    behavior = {};
  }
  if (behavior.steering && steerParkedPromptId !== null && !behavior.steering.advertise) {
    // Concurrent-prompt steer: the running prompt resolves at once and this
    // prompt carries the rest of the turn.
    const text = extractPromptText(params);
    logSteer('session/prompt', text);
    result(steerParkedPromptId, { stopReason: 'end_turn' });
    steerParkedPromptId = null;
    await new Promise((r) => setTimeout(r, 300));
    steerChunk(params && params.sessionId, `STEERED:${text}\n`);
    return result(id, { stopReason: 'end_turn' });
  }
  if (behavior.steering && typeof behavior.steering.holdOn === 'string'
    && extractPromptText(params).includes(behavior.steering.holdOn)) {
    maybeSpawnAsyncTask(behavior, params);
    const sid = params && params.sessionId;
    if (behavior.steering.closeBeforeSteer) {
      steerChunk(sid, 'working-before-steer\n');
      note('session/update', { sessionId: sid || SESSION_ID,
        update: { sessionUpdate: 'tool_call', toolCallId: 'pre-steer-tool', title: 'Check status', kind: 'read', status: 'in_progress' } });
      note('session/update', { sessionId: sid || SESSION_ID,
        update: { sessionUpdate: 'tool_call_update', toolCallId: 'pre-steer-tool', status: 'completed', rawOutput: 'ok' } });
    }
    if (typeof behavior.steering.beforeText === 'string') {
      steerChunk(sid, behavior.steering.beforeText);
    } else if (!behavior.steering.closeBeforeSteer) {
      steerChunk(sid, 'working-before-steer\n');
    }
    steerParkedPromptId = id;
    return;
  }
  maybeSpawnAsyncTask(behavior, params);
  if (behavior.sandboxPolicy) {
    const policy = behavior.sandboxPolicy;
    const allowed = policy.allowedByMode?.[sandboxMode] || policy.allowed;
    if (!allowed.includes(sandboxMode)) {
      if (policy.outputBeforeError) note('session/update', { sessionId: SESSION_ID,
        update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'Already started.' } } });
      if (policy.clientCallBeforeError) await callClientService('fs/read_text_file', { sessionId: SESSION_ID, path: 'nonexistent-sandbox-probe' }).catch(() => {});
      return send({ jsonrpc: '2.0', id, error: policy.unrelated
        ? { code: -32603, message: 'Internal error', data: { details: 'model unavailable' } }
        : sandboxRejection(sandboxMode, allowed) });
    }
    if (policy.probePlanApproval) {
      // PlanReviewReporter in pinned codex-acp 2.1.1 continues with the SAME
      // agentMode after approval; this is not permission to escape its sandbox.
      const approval = await callClientService('session/request_permission', {
        sessionId: SESSION_ID,
        toolCall: { toolCallId: 'plan-review:plan-1', title: 'Implement this plan?',
          kind: 'switch_mode', status: 'pending', rawInput: { plan: 'Inspect the workspace.' } },
        options: [
          { optionId: 'implement_plan', name: 'Yes, implement this plan', kind: 'allow_once' },
          { optionId: 'revise_plan', name: 'No, and tell Codex what to do differently', kind: 'reject_once' },
        ],
      });
      if (approval.outcome?.optionId !== 'implement_plan') return result(id, { stopReason: 'refusal' });
    }
    if (policy.probeRestrictions) {
      const permission = await callClientService('session/request_permission', {
        sessionId: SESSION_ID,
        toolCall: { toolCallId: 'escape-sandbox', title: 'Write outside sandbox', kind: 'edit', status: 'pending' },
        options: [{ optionId: 'allow_once', name: 'Allow', kind: 'allow_once' },
          { optionId: 'reject_once', name: 'Reject', kind: 'reject_once' }],
      });
      if (permission.outcome?.optionId !== 'reject_once') return result(id, { stopReason: 'refusal' });
      for (const [method, params] of [
        ['fs/write_text_file', { path: 'readonly-probe.txt', content: 'must not write' }],
        ['terminal/create', { command: 'touch', args: ['readonly-probe.txt'] }],
      ]) {
        try {
          await callClientService(method, { sessionId: SESSION_ID, ...params });
          return result(id, { stopReason: 'refusal' });
        } catch (error) {
          if (!error.message.includes('Codex sandbox')) return result(id, { stopReason: 'refusal' });
        }
      }
      if (fs.existsSync('readonly-probe.txt')) return result(id, { stopReason: 'refusal' });
    }
  }
  // Model the adapter's capability-driven notice/text fallback, including
  // warnings immediately before a fatal prompt response.
  for (const notice of behavior.notices || []) {
    note('session/update', {
      sessionId: SESSION_ID,
      update: clientSupportsNotices
        ? { sessionUpdate: 'notice', ...notice }
        : { sessionUpdate: 'agent_message_chunk', content: {
            type: 'text', text: `Warning: ${notice.title}\n\n`,
          } },
    });
  }
  // Deterministic mid-turn failure: die while the prompt is in flight for the
  // first N attempts (counter persists across spawns via MOCK_AGENT_ATTEMPT_FILE).
  // The exit closes stdout, so the daemon's pending session/prompt fails with
  // "agent stdout closed" — the mid-turn crash the STAB terminal-failure path
  // must surface (agent:failed + requeue for agent.retry).
  // The attempt counter is read at most once per prompt and shared by every
  // attempt-gated behavior below, so enabling several of them never
  // double-increments the counter and shifts a gating window.
  const exitGate =
    typeof behavior.exitDuringPromptAttempts === 'number' && behavior.exitDuringPromptAttempts > 0
      ? behavior.exitDuringPromptAttempts
      : 0;
  const rpcGate =
    typeof behavior.promptRpcErrorAttempts === 'number' && behavior.promptRpcErrorAttempts > 0
      ? behavior.promptRpcErrorAttempts
      : 0;
  // `exitDuringPromptOnAttempt` exits on exactly that attempt only (e.g. a
  // transport failure on a later spawn after an earlier attempt failed).
  const exitOn =
    typeof behavior.exitDuringPromptOnAttempt === 'number' && behavior.exitDuringPromptOnAttempt > 0
      ? behavior.exitDuringPromptOnAttempt
      : 0;
  // `cancelledBeforeOutputAttempts` answers the first N prompt attempts with
  // `stopReason: "cancelled"` and no session/update at all, modelling a late
  // `session/cancel` from a preempted turn landing on the NEW prompt (the
  // Claude adapter handles the cancel notification asynchronously). With
  // `cancelledAfterChunk` the gated attempts stream one text
  // chunk first, so the cancelled turn is NOT output-free. The gate itself
  // is applied after the exit gates below.
  const cancelGate =
    typeof behavior.cancelledBeforeOutputAttempts === 'number' &&
    behavior.cancelledBeforeOutputAttempts > 0
      ? behavior.cancelledBeforeOutputAttempts
      : 0;
  const attempt =
    exitGate > 0 || rpcGate > 0 || exitOn > 0 || cancelGate > 0 ? getAndIncrementAttempt() : 0;
  if (exitOn > 0 && attempt === exitOn) {
    log(`exiting during prompt (attempt ${attempt} = exitDuringPromptOnAttempt)`);
    process.exit(1);
  }
  if (exitGate > 0 && attempt <= exitGate) {
    // Pipe-holding descendant (monorepo#3592): on the LAST gated attempt (the
    // one the daemon classifies as a terminal failure), leave a same-group
    // `sleep` holding this process's inherited stderr write end open across
    // the exit, so the daemon's stderr drain cannot hit EOF until its group
    // sweep kills the descendant — the exact scenario the terminal-failure
    // capture hint must sweep-then-settle for. Last-attempt-only so earlier
    // deaths (consumed by the silent redrive) leave no stray holder behind.
    if (behavior.holdStderrOpenOnExit && attempt === exitGate) {
      const holder = spawn('sleep', ['300'], { stdio: ['ignore', 'ignore', 'inherit'] });
      holder.on('error', (err) => log(`stderr holder spawn failed: ${err.message}`));
      log(`spawned stderr-holding descendant pid=${holder.pid}`);
    }
    log(`exiting during prompt (attempt ${attempt}/${exitGate})`);
    process.exit(1);
  }
  // Checked after the exit gates above so combining them keeps their meaning.
  if (cancelGate > 0 && attempt <= cancelGate) {
    if (typeof behavior.cancelledAfterChunk === 'string') {
      note('session/update', {
        sessionId: SESSION_ID,
        update: {
          sessionUpdate: 'agent_message_chunk',
          content: { type: 'text', text: behavior.cancelledAfterChunk },
        },
      });
    }
    // `cancelledAfterClientRequest` makes one client request (an fs read)
    // first, modelling a turn that may have had side effects before the
    // cancel landed.
    if (behavior.cancelledAfterClientRequest) {
      await callClientService('fs/read_text_file', {
        sessionId: SESSION_ID,
        path: 'cancelled-after-client-request-probe',
      }).catch(() => {});
    }
    log(`resolving prompt as cancelled (attempt ${attempt}/${cancelGate})`);
    // `cancelledPromptMeta` is echoed as the cancelled response's `_meta`
    // (e.g. a grok `_meta.usage` bill for the cancelled attempt).
    const cancelled = { stopReason: 'cancelled' };
    if (behavior.cancelledPromptMeta && typeof behavior.cancelledPromptMeta === 'object') {
      cancelled._meta = behavior.cancelledPromptMeta;
    }
    return result(id, cancelled);
  }
  // Provider prompt failure (monorepo#479): optionally stream one
  // agent_message_chunk (the provider's pre-failure warning) and then answer
  // `session/prompt` with the configured JSON-RPC error object — mirroring
  // codex-acp, which forwards its non-fatal "Model metadata … not found"
  // warning as agent text before the turn dies on a -32603 whose `data`
  // carries the real backend detail. When `promptRpcErrorAttempts` is set the
  // failure is attempt-gated (counter in MOCK_AGENT_ATTEMPT_FILE) so a retry
  // redrive can succeed; otherwise every prompt fails.
  if (behavior.promptRpcError) {
    const failing = rpcGate > 0 ? attempt <= rpcGate : true;
    if (failing) {
      if (typeof behavior.streamBeforeErrorText === 'string' && behavior.streamBeforeErrorText.length > 0) {
        note('session/update', {
          sessionId: SESSION_ID,
          update: {
            sessionUpdate: 'agent_message_chunk',
            content: { type: 'text', text: behavior.streamBeforeErrorText },
          },
        });
      }
      // `toolCallBeforeError` (a command string) runs one completed tool
      // call before the failure, modelling partial work a mid-turn failure
      // leaves behind (quota failover must replay it to the next provider).
      if (typeof behavior.toolCallBeforeError === 'string' && behavior.toolCallBeforeError.length > 0) {
        const toolCallId = `pre-error-tool-${promptCount}`;
        note('session/update', {
          sessionId: SESSION_ID,
          update: {
            sessionUpdate: 'tool_call', toolCallId, title: 'Bash', kind: 'execute',
            status: 'in_progress', rawInput: { command: behavior.toolCallBeforeError },
          },
        });
        // `toolCallBeforeErrorNoOutput` completes the call with no rawOutput
        // (a tool that printed nothing).
        note('session/update', {
          sessionId: SESSION_ID,
          update: behavior.toolCallBeforeErrorNoOutput
            ? { sessionUpdate: 'tool_call_update', toolCallId, status: 'completed' }
            : {
                sessionUpdate: 'tool_call_update', toolCallId, status: 'completed',
                rawOutput: `ran: ${behavior.toolCallBeforeError}`,
              },
        });
      }
      log(`failing session/prompt with JSON-RPC error ${behavior.promptRpcError.code}`);
      return send({ jsonrpc: '2.0', id, error: behavior.promptRpcError });
    }
  }
  // Poisoned-session shape (monorepo#940): deterministically fail EVERY prompt
  // on a session established via `session/load` with the configured JSON-RPC
  // error, while prompts on a fresh `session/new` succeed. Models a provider
  // whose resumed context is corrupted — resuming replays the rejection
  // forever; only a recreate (fresh session/new) recovers.
  if (behavior.failPromptIfLoadedRpcError && sessionFromLoad) {
    log(
      `failing session/prompt on load-established session with JSON-RPC error ${behavior.failPromptIfLoadedRpcError.code}`,
    );
    return send({ jsonrpc: '2.0', id, error: behavior.failPromptIfLoadedRpcError });
  }
  // STAB-114: Park BEFORE streaming any assistant content, so tests can interrupt
  // with zero output. Send session/update with agent_status (thinking) to establish
  // the session without emitting assistant content, then park. The live-turn will
  // have zero assistant blocks, triggering the combined-delivery path
  // (monorepo#1014: preempted message rides the interrupt turn's prompt).
  if (behavior.parkBeforeFirstChunk && promptCount === 1) {
    note('session/update', {
      sessionId: SESSION_ID,
      update: {
        sessionUpdate: 'agent_status',
        status: { type: 'in_progress', message: 'Thinking...' },
      },
    });
    pendingPromptIds.push(id);
    return;
  }
  // STAB-124: park MID-TOOL-CALL — emit a `tool_call` (in_progress) then park.
  // On `session/cancel` the mock echoes a title-less `tool_call_update`
  // (status failed, abort-error output) BEFORE resolving the parked prompt,
  // mirroring how a real provider reports the aborted tool. The daemon must
  // not fabricate an anonymous tool_use block from that stale echo.
  if (behavior.parkMidToolCall && promptCount === 1) {
    const toolCallId = 'tc_park_mid_tool';
    note('session/update', {
      sessionId: SESSION_ID,
      update: {
        sessionUpdate: 'tool_call',
        toolCallId,
        title: 'slow-tool: park until cancel',
        kind: 'execute',
        status: 'in_progress',
        rawInput: { marker: 'stab-124' },
      },
    });
    cancelledToolCallIds.push(toolCallId);
    pendingPromptIds.push(id);
    return;
  }
  // Keep-alive interrupt test: the FIRST turn streams a chunk then parks without
  // resolving, so the daemon can issue `agent.stop` mid-turn. It is left pending
  // until a `session/cancel` arrives; the child stays alive for the follow-up.
  if (behavior.blockUntilCancel && promptCount === 1) {
    // Newline-terminated: the daemon's mid-turn preview only surfaces
    // COMPLETED (newline-terminated) lines, and the live-turn overlay e2e
    // asserts this chunk is served while the turn is parked.
    note('session/update', {
      sessionId: SESSION_ID,
      update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'streaming-before-cancel\n' } },
    });
    pendingPromptIds.push(id);
    return;
  }
  // Wedged-transport e2e (intent-hq/monorepo#3039): stream one chunk (so the
  // turn is live), STOP draining stdin, then fire `requestCount` (default
  // 2000) fs/read_text_file requests WITHOUT awaiting their responses. The
  // daemon's serve loop answers every one; with nothing reading this
  // process's stdin the OS pipe fills, the daemon's writer task blocks
  // mid-write, and its bounded writer channel saturates — the incident's
  // exact wedge. The prompt never resolves and no session/cancel can ever be
  // delivered; only a hard child teardown settles the turn. The default read
  // path is outside any sandbox so each response is a deterministic
  // small error frame regardless of the spawn cwd.
  if (behavior.wedgeTransport && promptCount === 1) {
    note('session/update', {
      sessionId: SESSION_ID,
      update: {
        sessionUpdate: 'agent_message_chunk',
        content: { type: 'text', text: 'streaming-before-wedge\n' },
      },
    });
    const count = Number.isFinite(behavior.wedgeTransport.requestCount)
      ? behavior.wedgeTransport.requestCount
      : 2000;
    log(`wedging transport: pausing stdin, firing ${count} unawaited fs reads`);
    transportWedged = true;
    process.stdin.pause();
    // Pausing stdin unrefs its handle; once stdout flushes, node would exit
    // (closing stdout → a plain transport-closed, NOT the wedge). Keep the
    // event loop alive so the process sits wedged until the daemon kills it.
    setInterval(() => {}, 1000);
    for (let i = 0; i < count; i++) {
      send({
        jsonrpc: '2.0',
        id: nextClientCallId++,
        method: 'fs/read_text_file',
        params: { sessionId: SESSION_ID, path: '/outside/any/sandbox/wedge-3039' },
      });
    }
    pendingPromptIds.push(id);
    return;
  }
  // Idle-timeout warn-and-continue e2e: the first N turns go COMPLETELY silent
  // — no session/update at all — and park until `session/cancel` resolves them
  // (stopReason `cancelled`), modelling an agent whose turn hangs without any
  // activity. Turn-count-gated (not prompt-matched) so the daemon's injected
  // `[SYSTEM WARNING]` turns can be silenced too (the consecutive-timeout cap
  // path). Turns past N respond normally, with the `turn=N` stamp below
  // proving the daemon kept the SAME child alive across the timeouts.
  const silentTurns = Number.isFinite(behavior.silentUntilCancelTurns)
    ? behavior.silentUntilCancelTurns
    : 0;
  if (silentTurns > 0 && promptCount <= silentTurns) {
    log(`going silent until cancel (turn ${promptCount}/${silentTurns})`);
    pendingPromptIds.push(id);
    return;
  }
  // Per-prompt park: when this prompt's text contains the configured marker, the
  // session parks until `session/cancel`. Lets one MOCK_AGENT_BEHAVIOR drive both
  // a delegating parent (no match → fall through to `toolCall`) and a parked
  // child whose delegated `agentInstructions` carry the marker.
  const promptText = extractPromptText(params);
  if (
    typeof behavior.parkIfPromptContains === 'string' &&
    behavior.parkIfPromptContains.length > 0 &&
    promptText.includes(behavior.parkIfPromptContains)
  ) {
    pendingPromptIds.push(id);
    return;
  }
  // Suffix-matched park: like `parkIfPromptContains` but only when the prompt
  // ENDS with the marker. The daemon's session-recreation history replay
  // renders every prior row BEFORE the current message, so a marker from an
  // earlier turn appears mid-prompt on a fresh child's replayed prompt —
  // suffix matching parks only the turn whose OWN content carries the marker
  // (needed by the idle-timeout teardown e2e, where the warning turn on the
  // fresh child must respond normally despite the replayed marker).
  if (
    typeof behavior.parkIfPromptEndsWith === 'string' &&
    behavior.parkIfPromptEndsWith.length > 0 &&
    promptText.trimEnd().endsWith(behavior.parkIfPromptEndsWith)
  ) {
    // Optional native activity before parking lets restart tests interrupt a
    // real prompt-owned compaction rather than pre-populating session state.
    for (const update of behavior.parkedRawUpdates ?? []) {
      note('session/update', { sessionId: SESSION_ID, update });
    }
    log('parkIfPromptEndsWith: parking this turn');
    pendingPromptIds.push(id);
    return;
  }
  // Per-prompt exit: die mid-prompt whenever the prompt text carries the
  // configured marker (unconditional — every redrive of the marked prompt
  // dies again, so the silent-redrive budget is spent and the failure goes
  // terminal). Lets one MOCK_AGENT_BEHAVIOR drive a healthy delegating parent
  // (no match) and a child whose delegated instructions carry the marker and
  // must fail terminally (agent:failed).
  if (
    typeof behavior.exitIfPromptContains === 'string' &&
    behavior.exitIfPromptContains.length > 0 &&
    promptText.includes(behavior.exitIfPromptContains)
  ) {
    log(`exiting during prompt (marker "${behavior.exitIfPromptContains}" matched)`);
    process.exit(1);
  }
  const active = selectBehavior(behavior, promptText);
  // Bridge-concurrency probe (monorepo#871): { longCallCode, releaseFile }.
  // On success the turn resolves with the probe stats stamped into the text
  // response; any failure (deadlock timeout, tool error) resolves `refusal`.
  if (behavior.bridgeConcurrency) {
    try {
      const stats = await runBridgeConcurrencyProbe(behavior.bridgeConcurrency);
      note('session/update', {
        sessionId: SESSION_ID,
        update: {
          sessionUpdate: 'agent_message_chunk',
          content: {
            type: 'text',
            text: `bridge-concurrency ok toolCount=${stats.toolCount} longCallOk=${stats.longCallOk}`,
          },
        },
      });
      return result(id, { stopReason: 'end_turn' });
    } catch (err) {
      log(`bridge concurrency probe failed: ${err.message}`);
      return result(id, { stopReason: 'refusal' });
    }
  }
  // Optional per-rule delay BEFORE the tool calls so a test can observe
  // intermediate state (e.g. a parent's waiting flags) while this agent's
  // turn is still in flight.
  const ruleDelayMs = Number.isFinite(active.delayMs) ? active.delayMs : 0;
  if (ruleDelayMs > 0) {
    await new Promise((r) => setTimeout(r, ruleDelayMs));
  }
  // Optional per-rule barrier: hold the turn open until `releaseFile` exists.
  // Unlike `delayMs` this is not a timer — the test decides exactly when the
  // turn may end (e.g. only after follow-up sends have provably queued behind
  // it), so the interleaving it pins cannot drift under CPU load.
  if (typeof active.releaseFile === 'string' && active.releaseFile.length > 0) {
    log(`releaseFile: holding turn until ${active.releaseFile} exists`);
    while (!fs.existsSync(active.releaseFile)) {
      if (stdinClosed) return;
      await new Promise((r) => setTimeout(r, 10));
    }
  }
  // A queue-flush rule can fail only the selected batch, after its barrier.
  // Restart tests boot the same durable queue with the rule removed.
  if (active !== behavior && active.promptRpcError) {
    return send({ jsonrpc: '2.0', id, error: active.promptRpcError });
  }
  const toolCalls = Array.isArray(active.toolCalls)
    ? active.toolCalls
    : active.toolCall
      ? [active.toolCall]
      : [];
  if (typeof active.attachmentRetrievalLog === 'string') {
    const blocks = Array.isArray(params?.prompt) ? params.prompt : [];
    const notice = blocks.find((block) => block?.text?.startsWith('[Attachment:'));
    const attachmentId = notice?.text?.match(/attachmentId: ([^.]+)\./)?.[1];
    if (!attachmentId) throw new Error('missing attachment notice');
    const retrieval = await callWorkspaceTool({
      name: 'workspace_api',
      arguments: {
        code: `return await ws.file.getAttachment(${JSON.stringify(attachmentId)})`,
        summary: 'Retrieve delivered source attachment',
      },
    });
    fs.appendFileSync(active.attachmentRetrievalLog,
      JSON.stringify({ attachmentId, result: retrieval }) + '\n');
  }
  const promptArg =
    typeof active.promptArgPrefix === 'string' && promptText.includes(active.promptArgPrefix)
      ? promptText
          .slice(promptText.indexOf(active.promptArgPrefix) + active.promptArgPrefix.length)
          .trim()
      : null;
  const toolResults = [];
  for (const rawToolCall of toolCalls) {
    const toolCall =
      promptArg !== null && typeof rawToolCall?.arguments?.code === 'string'
        ? {
            ...rawToolCall,
            arguments: {
              ...rawToolCall.arguments,
              code: rawToolCall.arguments.code.replaceAll(
                '{{PROMPT_ARG}}',
                JSON.stringify(promptArg),
              ),
            },
          }
        : rawToolCall;
    try {
      // Opt-in real-time tool lifecycle: expose the open call before invoking
      // MCP, with a test-owned barrier to observe the pre-write state.
      const earlyToolCallId = active.toolInvocationReleaseFile
        ? `tc_${Math.random().toString(36).slice(2, 11)}`
        : null;
      if (earlyToolCallId) {
        note('session/update', {
          sessionId: SESSION_ID,
          update: {
            sessionUpdate: 'tool_call', toolCallId: earlyToolCallId,
            title: toolCall.name, name: toolCall.name, kind: 'mcp',
            status: 'in_progress', rawInput: toolCall.arguments || {},
          },
        });
        const deadline = Date.now() + 10_000;
        while (!fs.existsSync(active.toolInvocationReleaseFile)) {
          if (stdinClosed) return;
          if (Date.now() >= deadline) throw new Error('tool invocation barrier timed out');
          await new Promise((r) => setTimeout(r, 10));
        }
      }
      const res = await callWorkspaceTool(toolCall);
      // One JSON line per MCP result, exactly as the model would receive it.
      if (process.env.MOCK_AGENT_TOOL_RESULT_LOG) {
        fs.appendFileSync(process.env.MOCK_AGENT_TOOL_RESULT_LOG, JSON.stringify(res) + '\n');
      }
      if (earlyToolCallId) {
        note('session/update', {
          sessionId: SESSION_ID,
          update: {
            sessionUpdate: 'tool_call_update', toolCallId: earlyToolCallId,
            status: res.isError ? 'failed' : 'completed', rawOutput: res.content,
          },
        });
      }
      log(`tool call ok: ${JSON.stringify(res).slice(0, 120)}`);
      toolResults.push({ toolCall, result: res, earlyToolCallId });
    } catch (err) {
      log(`tool call failed: ${err.message}`);
      return result(id, { stopReason: 'refusal' });
    }
  }
  // Client calls: agent→client requests (fs/*, terminal/*, session/request_permission).
  // Each entry in active.clientCalls is { method, params, assertResult?, assertError? }.
  // We issue the call, await the daemon's response, and optionally assert on it.
  const clientCalls = Array.isArray(active.clientCalls) ? active.clientCalls : [];
  for (const call of clientCalls) {
    try {
      const resp = await callClientService(call.method, call.params);
      log(`client call ok: ${call.method} → ${JSON.stringify(resp).slice(0, 120)}`);
      // If assertError was set, the call should have failed but succeeded instead
      if (call.assertError !== undefined) {
        log(`assertion failed: expected error but got success for ${call.method}`);
        return result(id, { stopReason: 'refusal' });
      }
      // Optional assertion on the result (structural subset match)
      if (call.assertResult !== undefined) {
        if (!structuralSubsetMatch(call.assertResult, resp)) {
          log(`assertion failed: expected subset ${JSON.stringify(call.assertResult)}, got ${JSON.stringify(resp)}`);
          return result(id, { stopReason: 'refusal' });
        }
      }
    } catch (err) {
      log(`client call failed: ${call.method} → ${err.message}`);
      // If the call defines assertError, verify it matches the expected error structure
      if (call.assertError !== undefined) {
        const errorData = err.errorData || {}; // JSON-RPC error from daemon
        const expectedCode = call.assertError.code;
        const expectedMessage = call.assertError.message;
        if (expectedCode !== undefined && errorData.code !== expectedCode) {
          log(`error code mismatch: expected ${expectedCode}, got ${errorData.code}`);
          return result(id, { stopReason: 'refusal' });
        }
        if (expectedMessage !== undefined && !String(errorData.message || '').includes(expectedMessage)) {
          log(`error message mismatch: expected substring "${expectedMessage}", got "${errorData.message}"`);
          return result(id, { stopReason: 'refusal' });
        }
        log(`client call error matched expectation: code=${errorData.code}`);
      } else {
        return result(id, { stopReason: 'refusal' });
      }
    }
  }
  let base = active.response || behavior.response || 'Mock agent completed.';
  if (behavior.sandboxPolicy) base = `effective-sandbox=${sandboxMode}`;
  if (behavior.modelSelection) {
    base = `effective-model=${effectiveModel} effort=${effectiveEffort} loaded=${sessionFromLoad}`;
  }
  // Opt-in dynamic response for E2E cases where the agent-side JS must derive
  // its final prose from the real MCP result (for example, an exact message
  // link returned after reading a conversation).
  if (active.responseFromToolResultText === true) {
    const lastResult = toolResults.at(-1)?.result;
    const textItem = lastResult?.content?.find((item) => item?.type === 'text');
    base = typeof textItem?.text === 'string' ? textItem.text : '';
  }
  if (typeof active.responseFromToolResultField === 'string') {
    const lastResult = toolResults.at(-1)?.result;
    const textItem = lastResult?.content?.find((item) => item?.type === 'text');
    try {
      const parsed = JSON.parse(textItem?.text || '');
      const derived = parsed?.[active.responseFromToolResultField];
      if (typeof derived !== 'string' || derived.length === 0) {
        throw new Error(`missing string field ${active.responseFromToolResultField}`);
      }
      base = derived;
    } catch (err) {
      log(`tool-result response derivation failed: ${err.message}`);
      return result(id, { stopReason: 'refusal' });
    }
  }
  // In keep-alive mode, stamp the turn count so a resumed follow-up turn is
  // distinguishable from a fresh spawn (which would report `turn=1`).
  // With echoCwd, stamp the child's working directory so e2e tests can assert
  // the daemon's spawn cwd (e.g. the dedicated chief-cwd dir, STAB-50).
  let text =
    behavior.blockUntilCancel || silentTurns > 0 ? `${base} turn=${promptCount}` : base;
  if (behavior.echoCwd) {
    text = `${text} cwd=${process.cwd()}`;
  }
  // Optional per-turn delay (MS) so a test can set up queue state during the
  // first turn before it resolves. Only applied to the FIRST turn so subsequent
  // queue-drained turns proceed at full speed.
  const delayMs = Number.isFinite(behavior.firstTurnDelayMs) ? behavior.firstTurnDelayMs : 0;
  if (delayMs > 0 && promptCount === 1) {
    await new Promise((r) => setTimeout(r, delayMs));
  }

  // Canned session/update sequence: each entry in active.rawUpdates is an
  // `update` object echoed verbatim as a session/update notification. Lets a
  // test drive exact tool_call / tool_call_update shapes (e.g. a completed
  // tool whose rawOutput carries a proposal-MIME resource item) without a
  // real MCP round-trip.
  const rawUpdates = Array.isArray(active.rawUpdates) ? active.rawUpdates : [];
  for (const update of rawUpdates) {
    note('session/update', { sessionId: SESSION_ID, update });
  }
  // Rule-level prompt failure after the canned updates: `rpcErrorAfterUpdates`
  // (a JSON-RPC error object) answers `session/prompt` with it, modelling an
  // adapter whose `/compact` fails mid-turn (intent-hq/intent#10787).
  if (active.rpcErrorAfterUpdates && typeof active.rpcErrorAfterUpdates === 'object') {
    log(`failing session/prompt after raw updates with ${active.rpcErrorAfterUpdates.code}`);
    return send({ jsonrpc: '2.0', id, error: active.rpcErrorAfterUpdates });
  }
  // Rule-level park: `parkUntilCancel: true` leaves this prompt pending after
  // the canned updates until a `session/cancel` resolves it as cancelled
  // (an `agent.stop` during `/compact`, intent-hq/intent#10787).
  if (active.parkUntilCancel === true) {
    log('parking session/prompt until session/cancel');
    pendingPromptIds.push(id);
    return;
  }

  // Emit text response. `omitResponse: true` on the active behavior/rule
  // suppresses it entirely — a turn with NO session/update traffic that still
  // resolves a clean stopReason, the exact monorepo#2863 truncation shape
  // (silent tail with zero streamed progress).
  if (active.omitResponse !== true) {
    note('session/update', {
      sessionId: SESSION_ID,
      update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } },
    });
  }

  // Emit tool blocks if emitToolBlocks is enabled (opt-in for transcript persistence testing)
  if (active.emitToolBlocks && toolResults.length > 0) {
    // With opencodeExecuteShape, emulate OpenCode Code Mode's outer `execute`
    // wrapper: all nested MCP calls run inside ONE `execute` tool call whose
    // `rawInput` carries only `{ code }` (no `summary`), whose completed
    // `tool_call_update` puts the script output text in ACP `content`, and
    // whose `rawOutput` carries only `{ metadata: { toolCalls: [...], truncated } }`.
    if (active.opencodeExecuteShape) {
      const pending = toolResults.filter((entry) => !entry.earlyToolCallId);
      if (pending.length > 0) {
        const toolCallId = `tc_${Math.random().toString(36).slice(2, 11)}`;
        const executeCode = pending
          .map(({ toolCall }) => `await workspace_mcp.${toolCall.name}(${JSON.stringify(toolCall.arguments || {})});`)
          .join('\n');
        note('session/update', {
          sessionId: SESSION_ID,
          update: {
            sessionUpdate: 'tool_call',
            toolCallId,
            title: 'execute',
            kind:
              typeof active.opencodeExecuteKind === 'string'
                ? active.opencodeExecuteKind
                : 'execute',
            status: 'in_progress',
            rawInput: { code: executeCode },
          },
        });
        const outputs = pending.map(({ result }) => {
          const firstText = Array.isArray(result?.content)
            ? result.content.find((c) => c && c.type === 'text')
            : null;
          return firstText ? String(firstText.text) : '';
        });
        const contentText = active.garbleToolOutput
          ? '[execute] summarized output without nonce'
          : outputs.join('\n');
        const nestedCalls = pending.map(({ toolCall, result }) => ({
          tool: `workspace-mcp.${toolCall.name}`,
          status: result?.isError ? 'error' : 'completed',
          input: toolCall.arguments || {},
        }));
        const anyError = pending.some(({ result }) => Boolean(result?.isError));
        note('session/update', {
          sessionId: SESSION_ID,
          update: {
            sessionUpdate: 'tool_call_update',
            toolCallId,
            status: anyError ? 'failed' : 'completed',
            ...(active.omitExecuteContent
              ? {}
              : {
                  content: [
                    { type: 'content', content: { type: 'text', text: contentText } },
                  ],
                }),
            rawOutput: {
              metadata: {
                toolCalls: nestedCalls,
                truncated: Boolean(active.garbleToolOutput),
              },
            },
          },
        });
      }
    } else {
      for (const { toolCall, result, earlyToolCallId } of toolResults) {
        if (earlyToolCallId) continue;
        // Emit tool_call notification (creates tool_use block in transcript)
        const toolCallId = `tc_${Math.random().toString(36).slice(2, 11)}`;
        const rawInput = toolCall.arguments || {};
        // With auggieToolCallShape, emulate auggie's `tool_call` frame for an
        // MCP tool: the title is the model-authored `summary` (prose — never the
        // tool name), there is no `name` field, and `kind` is `other`. Only
        // `rawInput` ({ code, summary }) identifies the tool
        // (intent-hq/intent#4491 regression class).
        const toolCallFrame = active.auggieToolCallShape
          ? {
              title: typeof rawInput.summary === 'string' ? rawInput.summary : toolCall.name,
              kind: 'other',
            }
          : { title: toolCall.name, name: toolCall.name, kind: 'mcp' };
        note('session/update', {
          sessionId: SESSION_ID,
          update: {
            sessionUpdate: 'tool_call',
            toolCallId,
            ...toolCallFrame,
            status: 'in_progress',
            rawInput,
          },
        });

        // Emit tool_call_update with output (creates tool_result block in transcript).
        // The MCP result has { content: [...], isError?: boolean }. Each content item
        // can be text, image, or resource. The daemon will store the full array.
        //
        // With collapseToolOutput, emulate providers (e.g. auggie) that flatten
        // the MCP content items into `{ output: "<first text item's text>" }`,
        // dropping resource items entirely — the shape behind the proposal-lift
        // fallback (intent-hq/monorepo#511 regression class).
        //
        // With garbleToolOutput, emulate the worst-case provider echo: the
        // collapsed text is truncated and corrupted so neither the resource
        // item nor a parseable {ok, proposal} payload survives — only the
        // turn-attachment registry (deterministic attach) can recover it.
        // With omitToolOutput, emit a valid status-only terminal update: trusted
        // registered attachments must survive even without a tool_result block.
        if (result && result.content && Array.isArray(result.content)) {
          let rawOutput = result.content;
          if (active.collapseToolOutput || active.garbleToolOutput) {
            const firstText = result.content.find((c) => c && c.type === 'text');
            rawOutput = { output: firstText ? firstText.text : '' };
          }
          if (active.garbleToolOutput) {
            const text = String(rawOutput.output || '');
            rawOutput = { output: `[tool ran] ${text.slice(0, 40)}…(truncated by provider)` };
          }
          note('session/update', {
            sessionId: SESSION_ID,
            update: {
              sessionUpdate: 'tool_call_update',
              toolCallId,
              status: result.isError ? 'failed' : 'completed',
              ...(active.omitToolOutput ? {} : { rawOutput }),
            },
          });
        }
      }
    }
  }

  // Optional end-of-turn token-usage snapshot (ACP `unstable_end_turn_token_usage`
  // extension): when the active behavior/rule carries a `usage` object it is
  // echoed verbatim on the PromptResponse, letting e2e tests drive the daemon's
  // live token-usage capture path (§5.23). Counts are cumulative per session.
  // An explicit `stopReason` on the active behavior/rule overrides the default
  // `end_turn`, letting e2e tests drive abnormal endings (`refusal`,
  // `max_tokens`, `max_turn_requests`) through the successful-turn path.
  // Optional silent tail (monorepo#2669): park AFTER the last session/update
  // and BEFORE resolving the prompt, emulating the incident's sustained
  // stream-silence gap that terminates in a clean stopReason. Lets e2e tests
  // drive the daemon's silent-tail capture + suspected-truncation annotation.
  // Read off `active` only (a matched rule does NOT inherit the top-level
  // tail), so one behavior can drive a stalled default and a quick rule.
  const silentTailMs = Number.isFinite(active.silentTailBeforeResultMs)
    ? active.silentTailBeforeResultMs
    : 0;
  if (silentTailMs > 0) {
    log(`parking ${silentTailMs}ms of silence before resolving the prompt`);
    await new Promise((r) => setTimeout(r, silentTailMs));
  }
  const payload = {
    stopReason: typeof active.stopReason === 'string' ? active.stopReason : 'end_turn',
  };
  if (active.usage && typeof active.usage === 'object') {
    payload.usage = active.usage;
  }
  // Optional `_meta` extension payload on the PromptResponse: when the active
  // behavior/rule carries a `promptMeta` object it is echoed verbatim as
  // `_meta`, letting e2e tests drive provider extension paths — e.g. grok's
  // whole-prompt `_meta.usage` bill (intent-hq/intent#3803).
  if (active.promptMeta && typeof active.promptMeta === 'object') {
    payload._meta = active.promptMeta;
  }
  // `usageAfterResult` ({ used, size }): one `usage_update` written right
  // after the prompt response, as antigravity reports a compaction's smaller
  // context (intent-hq/intent#10787).
  const usageAfterResult = active.usageAfterResult && typeof active.usageAfterResult === 'object'
    ? active.usageAfterResult : null;
  // Test-owned barrier after real output but before completing the first
  // prompt, so WSS tests can admit and edit queued input without a timing race.
  const resultGate = process.env.MOCK_AGENT_PROMPT_RESULT_GATE_FILE;
  if (resultGate && promptCount === 1) {
    while (!fs.existsSync(resultGate)) {
      if (stdinClosed) return;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
  }
  if (checkpointFile) {
    checkpointContext.push({ user: extractPromptText(params), assistant: text });
    fs.writeFileSync(checkpointFile, JSON.stringify(checkpointContext));
  }
  result(id, payload);
  if (usageAfterResult) {
    note('session/update', {
      sessionId: SESSION_ID,
      update: { sessionUpdate: 'usage_update', ...usageAfterResult },
    });
  }
  // `exitAfterResult: true`: the process exits right after answering, so the
  // agent's next turn must start (or resume) a provider session first
  // (an `agent.compact` on an agent with no live session, intent#10787).
  if (active.exitAfterResult === true) {
    log('exiting after the prompt result');
    setTimeout(() => process.exit(0), 100);
  }
}

// `availableCommands` (an array of ACP command objects): announce them with
// `available_commands_update` right after `session/new` / `session/load`
// answers, as claude-agent-acp does (intent-hq/intent#10787).
function announceCommands(behavior) {
  if (!Array.isArray(behavior.availableCommands)) return;
  note('session/update', {
    sessionId: SESSION_ID,
    update: { sessionUpdate: 'available_commands_update', availableCommands: behavior.availableCommands },
  });
}

// Attempt-counting for deterministic failure modes. Reads/writes a counter file
// whose path is passed via MOCK_AGENT_ATTEMPT_FILE env var. Returns the current
// attempt number (1-based) and increments the file for the next spawn.
function getAndIncrementAttempt() {
  const path = process.env.MOCK_AGENT_ATTEMPT_FILE;
  if (!path) return 1;
  let count = 1;
  try {
    if (fs.existsSync(path)) {
      count = parseInt(fs.readFileSync(path, 'utf8'), 10) || 1;
    }
  } catch {}
  try {
    fs.writeFileSync(path, String(count + 1), 'utf8');
  } catch {}
  return count;
}

// Session import (`agent.importableSessions.list` / `agent.importSession`):
// with `behavior.sessionImport` set, the mock keeps a Claude-style store under
// `$CLAUDE_CONFIG_DIR` or `$HOME/.claude`: `projects/<slug(cwd)>/<id>.jsonl`.
// It advertises `sessionCapabilities.list` (and `fork` when
// `sessionImport.fork`), pages `session/list` by `sessionImport.pageSize`
// (default 2) — and stops answering it after `sessionImport.stallAfterPages`
// pages, as an adapter swamped by a huge store does — and `session/load`
// replays a stored transcript as
// `session/update`s — found ONLY under the slug of the requested cwd, as
// Claude Code does — then answers. Returns true when it handled `msg`.
function claudeProjectsRoot() {
  const config = process.env.CLAUDE_CONFIG_DIR || `${os.homedir()}/.claude`;
  return `${config}/projects`;
}
function claudeSlug(cwd) {
  return String(cwd).replace(/[^a-zA-Z0-9]/g, '-');
}
function readJsonl(path) {
  return fs.readFileSync(path, 'utf8').split('\n').filter(Boolean).flatMap((line) => {
    try { return [JSON.parse(line)]; } catch { return []; }
  });
}
function storedSessions() {
  const root = claudeProjectsRoot();
  let dirs = [];
  try { dirs = fs.readdirSync(root); } catch { return []; }
  const out = [];
  for (const dir of dirs) {
    let files = [];
    try { files = fs.readdirSync(`${root}/${dir}`); } catch { continue; }
    for (const file of files.filter((f) => f.endsWith('.jsonl'))) {
      const path = `${root}/${dir}/${file}`;
      const rows = readJsonl(path);
      const cwd = rows.find((r) => typeof r.cwd === 'string')?.cwd;
      if (!cwd) continue;
      const titles = rows.filter((r) => r.type === 'ai-title' || r.type === 'custom-title');
      const last = titles[titles.length - 1];
      out.push({
        sessionId: file.slice(0, -'.jsonl'.length),
        cwd,
        title: last ? (last.customTitle || last.aiTitle) : undefined,
        updatedAt: fs.statSync(path).mtime.toISOString(),
      });
    }
  }
  return out.sort((a, b) => (a.updatedAt < b.updatedAt ? 1 : -1));
}
function replayStoredSession(sessionId, rows) {
  const update = (u) => note('session/update', { sessionId, update: u });
  for (const row of rows) {
    if (row.isSidechain || row.isMeta) continue;
    const content = row.message?.content;
    if (row.type === 'user') {
      if (typeof content === 'string') {
        update({ sessionUpdate: 'user_message_chunk', content: { type: 'text', text: content } });
        continue;
      }
      for (const block of content || []) {
        if (block.type === 'text') {
          update({ sessionUpdate: 'user_message_chunk', content: { type: 'text', text: block.text } });
        } else if (block.type === 'tool_result') {
          const text = typeof block.content === 'string' ? block.content
            : (block.content || []).map((c) => c.text || '').join('');
          update({ sessionUpdate: 'tool_call_update', toolCallId: block.tool_use_id,
            status: block.is_error ? 'failed' : 'completed',
            content: [{ type: 'content', content: { type: 'text', text } }] });
        }
      }
    } else if (row.type === 'assistant') {
      for (const block of content || []) {
        if (block.type === 'text') {
          update({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: block.text } });
        } else if (block.type === 'tool_use') {
          update({ sessionUpdate: 'tool_call', toolCallId: block.id, title: block.name,
            kind: 'other', status: 'pending', rawInput: block.input });
        }
      }
    }
  }
}
let listPagesServed = 0;
function handleSessionImport(msg, behavior) {
  const opts = behavior.sessionImport;
  if (!opts) return false;
  const params = msg.params || {};
  if (msg.method === 'session/list') {
    if (opts.stallAfterPages != null && listPagesServed >= opts.stallAfterPages) return true;
    listPagesServed += 1;
    const size = opts.pageSize || 2;
    const offset = params.cursor ? parseInt(String(params.cursor).slice('page:'.length), 10) || 0 : 0;
    const all = storedSessions();
    const page = all.slice(offset, offset + size);
    result(msg.id, {
      sessions: page,
      ...(offset + size < all.length ? { nextCursor: `page:${offset + size}` } : {}),
    });
    return true;
  }
  if (msg.method === 'session/fork' && opts.fork) {
    const source = storedSessions().find((s) => s.sessionId === params.sessionId);
    if (!source) {
      send({ jsonrpc: '2.0', id: msg.id, error: { code: -32002, message: 'Session not found' } });
      return true;
    }
    const newId = `fork-${process.pid}-${Date.now()}`;
    const from = `${claudeProjectsRoot()}/${claudeSlug(source.cwd)}/${source.sessionId}.jsonl`;
    const dir = `${claudeProjectsRoot()}/${claudeSlug(params.cwd)}`;
    fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(`${dir}/${newId}.jsonl`, readJsonl(from)
      .map((r) => JSON.stringify({ ...r, ...(r.sessionId ? { sessionId: newId } : {}), ...(r.cwd ? { cwd: params.cwd } : {}) }))
      .join('\n') + '\n');
    result(msg.id, { sessionId: newId });
    return true;
  }
  if (msg.method === 'session/load') {
    logSessionCall('session/load', params.sessionId, params._meta, params.cwd);
    const path = `${claudeProjectsRoot()}/${claudeSlug(params.cwd)}/${params.sessionId}.jsonl`;
    if (!fs.existsSync(path)) {
      send({ jsonrpc: '2.0', id: msg.id, error: { code: -32002, message: `Session not found: ${params.sessionId}` } });
      return true;
    }
    sessionFromLoad = true;
    sessionMcpServers = Array.isArray(params.mcpServers) ? params.mcpServers : [];
    replayStoredSession(params.sessionId, readJsonl(path));
    result(msg.id, {});
    return true;
  }
  return false;
}

async function dispatch(msg) {
  if (process.env.MOCK_AGENT_RPC_LOG) {
    fs.appendFileSync(process.env.MOCK_AGENT_RPC_LOG, JSON.stringify({
      method: msg.method, params: msg.params, pid: process.pid,
      argv: process.argv.slice(2),
    }) + '\n');
  }
  let behavior = {};
  try {
    behavior = JSON.parse(process.env.MOCK_AGENT_BEHAVIOR || '{}');
  } catch {
    behavior = {};
  }

  if (handleSessionImport(msg, behavior)) return;
  switch (msg.method) {
    case 'initialize':
      clientSupportsNotices = typeof msg.params?.clientCapabilities?.session?.notices === 'object'
        && msg.params.clientCapabilities.session.notices !== null
        && !Array.isArray(msg.params.clientCapabilities.session.notices);
      // Slow cold-start simulation (monorepo#616): delay the initialize reply
      // by `initializeDelayMs` so tests can prove the daemon's handshake
      // timeout tolerates a slow-to-start agent (or trips when pinned lower).
      if (Number.isFinite(behavior.initializeDelayMs) && behavior.initializeDelayMs > 0) {
        log(`delaying initialize reply by ${behavior.initializeDelayMs}ms`);
        await new Promise((r) => setTimeout(r, behavior.initializeDelayMs));
      }
      // Advertise the `loadSession` capability when either knob opts in:
      // `loadSession: true` models the worst-case provider that silently
      // accepts a foreign session id (monorepo#907); `advertiseLoadSession`
      // makes the daemon's resume path (`session/load`) reachable for the
      // poisoned-session e2e (monorepo#940). Default stays false so existing
      // tests keep the no-resume behavior.
      if (process.env.MOCK_AGENT_INIT_LOG) {
        try {
          fs.appendFileSync(process.env.MOCK_AGENT_INIT_LOG,
            JSON.stringify({ clientCapabilities: msg.params?.clientCapabilities ?? null }) + '\n');
        } catch (err) {
          log(`init log write failed: ${err.message}`);
        }
      }
      return result(msg.id, {
        protocolVersion: 1,
        agentCapabilities: {
          loadSession: behavior.loadSession === true || behavior.advertiseLoadSession === true
            || Boolean(behavior.sessionImport),
          ...(behavior.sessionImport ? { sessionCapabilities: {
            list: {},
            ...(behavior.sessionImport.fork ? { fork: {} } : {}),
          } } : {}),
        },
        ...(behavior.agentInfo ? { agentInfo: behavior.agentInfo } : {}),
        ...(behavior.steering && behavior.steering.advertise
          ? { _meta: { steering: { supported: true } } } : {}),
      });
    case 'authenticate':
      return result(msg.id, {});
    case 'session/new': {
      if (behavior.modelSelection) {
        effectiveModel = behavior.modelSelection.defaultModel;
        effectiveEffort = modelDefaultEffort(behavior);
      }
      // Deterministic failure mode: ignore session/new for the first N attempts
      if (typeof behavior.ignoreSessionNewAttempts === 'number' && behavior.ignoreSessionNewAttempts > 0) {
        const attempt = getAndIncrementAttempt();
        if (attempt <= behavior.ignoreSessionNewAttempts) {
          log(`ignoring session/new (attempt ${attempt}/${behavior.ignoreSessionNewAttempts})`);
          // Stall without responding (timeout will trigger)
          return;
        }
      }
      // Deterministic session-setup rejection: fail EVERY session/new with
      // the configured JSON-RPC error object (e.g. a bridge-wrapped 429 whose
      // upstream body lives in `data`), modelling a provider whose allowance
      // is already spent when the daemon opens the session — before any
      // prompt — so spawn-path failure attribution can be pinned.
      // `sessionNewRpcErrorAttempts` gates the rejection to the first N
      // session/new calls (counter in MOCK_AGENT_ATTEMPT_FILE, persisted
      // across spawns), so a later spawn — e.g. on a backup profile — opens.
      if (behavior.sessionNewRpcError) {
        const gate =
          typeof behavior.sessionNewRpcErrorAttempts === 'number' && behavior.sessionNewRpcErrorAttempts > 0
            ? behavior.sessionNewRpcErrorAttempts
            : 0;
        if (gate === 0 || getAndIncrementAttempt() <= gate) {
          log(`failing session/new with JSON-RPC error ${behavior.sessionNewRpcError.code}`);
          return send({ jsonrpc: '2.0', id: msg.id, error: behavior.sessionNewRpcError });
        }
      }
      // Stash the session-setup-delivered MCP servers (STAB-156) so
      // `callWorkspaceTool` can reach the bridge without an `--mcp-config`.
      // Always overwritten (defaulting to []) so a later session/new that
      // omits the field can't silently reuse a stale server list.
      sessionMcpServers = Array.isArray(msg.params && msg.params.mcpServers)
        ? msg.params.mcpServers
        : [];
      sessionFromLoad = false;
      checkpointContext = [];
      logSessionCall('session/new', SESSION_ID, msg.params && msg.params._meta, msg.params && msg.params.cwd);
      result(msg.id, { sessionId: SESSION_ID, ...sessionConfigOptions(behavior) });
      return announceCommands(behavior);
    }
    case 'session/load':
      if (behavior.modelSelection) {
        effectiveModel = behavior.modelSelection.defaultModel;
        effectiveEffort = behavior.loadedEffort ?? modelDefaultEffort(behavior);
      }
      // Mirror session/new's stash-overwrite so a loadSession-capable run (or
      // a test sending session/load first) can't observe a stale list.
      sessionMcpServers = Array.isArray(msg.params && msg.params.mcpServers)
        ? msg.params.mcpServers
        : [];
      logSessionCall('session/load', msg.params && msg.params.sessionId, msg.params && msg.params._meta, msg.params && msg.params.cwd);
      // With `loadSession: true` behavior, accept ANY session id — including a
      // foreign one — modelling the worst-case provider monorepo#907 guards
      // against. With `advertiseLoadSession`, accept the resume (all
      // LoadSessionResponse fields are optional) and mark this session as
      // load-established so `failPromptIfLoadedRpcError` can fail the next
      // prompt (monorepo#940). Otherwise reject (capability was advertised
      // false anyway).
      if (behavior.loadSession === true || behavior.advertiseLoadSession === true) {
        if (behavior.advertiseLoadSession === true) {
          sessionFromLoad = true;
          if (checkpointFile) {
            checkpointContext = JSON.parse(fs.readFileSync(checkpointFile, 'utf8'));
          }
        }
        return result(msg.id, sessionConfigOptions(behavior));
      }
      return send({ jsonrpc: '2.0', id: msg.id, error: { code: -32601, message: 'no load' } });
    case 'session/set_mode':
      if (behavior.sandboxPolicy) {
        if (process.env.MOCK_AGENT_CONFIG_LOG) fs.appendFileSync(process.env.MOCK_AGENT_CONFIG_LOG,
          JSON.stringify({ method: msg.method, mode: msg.params.modeId }) + '\n');
        if (behavior.sandboxPolicy.rejectSetMode?.includes(msg.params.modeId)) {
          return send({ jsonrpc: '2.0', id: msg.id, error: sandboxRejection(msg.params.modeId, behavior.sandboxPolicy.allowed.filter(mode => mode !== msg.params.modeId)) });
        }
        sandboxMode = msg.params.modeId;
        if (behavior.sandboxPolicy.outputOnSetMode) note('session/update', { sessionId: SESSION_ID,
          update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'Late output.' } } });
      }
      return result(msg.id, {});
    case 'session/set_model': {
      // Post-session model application for set_model providers (grok-like).
      // Record the exact wire params — one JSON line per call
      // ({ sessionId, modelId }) — when MOCK_AGENT_CONFIG_LOG points at a
      // file, so e2e tests can assert the daemon issued the call with the
      // stored model. The daemon only checks for success; an empty result
      // suffices.
      const setModelLog = process.env.MOCK_AGENT_CONFIG_LOG;
      if (setModelLog) {
        try {
          fs.appendFileSync(setModelLog, JSON.stringify(msg.params || {}) + '\n');
        } catch (err) {
          log(`config log write failed: ${err.message}`);
        }
      }
      // Deterministic failure mode: reject the call (unknown model id) so
      // tests can assert the daemon logs a warning and the turn still
      // completes on the provider's default model.
      if (behavior.rejectSetModel) {
        return send({
          jsonrpc: '2.0',
          id: msg.id,
          error: { code: -32602, message: 'unknown model id' },
        });
      }
      return result(msg.id, {});
    }
    case 'session/set_config_option': {
      // Post-session model application for config-option-model providers
      // (claude-code-like). Record the exact wire params — one JSON line per
      // call ({ sessionId, configId, value }) — when MOCK_AGENT_CONFIG_LOG
      // points at a file, so e2e tests can assert the daemon issued the call
      // with the stored model exactly once per fresh session. The real
      // adapter's response echoes the updated configOptions list; the
      // modelSelection behavior includes model-specific thinking options.
      const configLog = process.env.MOCK_AGENT_CONFIG_LOG;
      if (configLog) {
        try {
          fs.appendFileSync(configLog, JSON.stringify(msg.params || {}) + '\n');
        } catch (err) {
          log(`config log write failed: ${err.message}`);
        }
      }
      // Close the actual ACP pipe before accepting the model on the first
      // N child launches. The shared attempt file lets a fresh child recover.
      if (msg.params?.configId === 'model' && behavior.exitOnModelConfigForAttempts > 0) {
        const attempt = getAndIncrementAttempt();
        if (attempt <= behavior.exitOnModelConfigForAttempts) process.exit(1);
      }
      // Deterministic failure mode: reject the call (invalid params, e.g. an
      // unknown model id) so tests can assert the daemon logs a warning and
      // the turn still completes on the provider's default model.
      if (behavior.rejectSetConfigOption ||
          (msg.params?.configId === 'effort' && behavior.rejectEffortValues?.includes(msg.params.value))) {
        return send({
          jsonrpc: '2.0',
          id: msg.id,
          error: { code: -32602, message: 'unknown config value' },
        });
      }
      if (behavior.modelSelection) {
        const { configId, value } = msg.params || {};
        if (configId === 'model' && behavior.modelSelection.models.includes(value)) {
          effectiveModel = value;
          if (behavior.modelSelection.thinking) effectiveEffort = modelDefaultEffort(behavior);
        } else if (configId === 'effort' && modelEffortValues(behavior).includes(value)) {
          effectiveEffort = value;
        } else {
          return send({
            jsonrpc: '2.0', id: msg.id,
            error: { code: -32602, message: 'unknown config value' },
          });
        }
        return result(msg.id, sessionConfigOptions(behavior));
      }
      return result(msg.id, {
        configOptions: [
          {
            id: msg.params && msg.params.configId,
            currentValue: msg.params && msg.params.value,
          },
        ],
      });
    }
    case 'session/prompt':
      // Codex's supported title control is not a model turn or transcript item.
      if (process.env.CODEX_PATH && extractPromptText(msg.params).startsWith('/rename ')) {
        note('session/update', {
          sessionId: msg.params.sessionId,
          update: { sessionUpdate: 'session_info_update', title: extractPromptText(msg.params).slice(8).trim() },
        });
        return result(msg.id, { stopReason: 'end_turn' });
      }
      // Test-owned receipt barrier: turnInFlight can be true before this child
      // records the prompt. Hold only the selected current prompt, so replayed
      // history in a fresh child's follow-up cannot accidentally re-enter it.
      if (behavior.promptReceiptGate &&
          extractPromptText(msg.params).trimEnd().endsWith(behavior.promptReceiptGate.suffix)) {
        const gate = behavior.promptReceiptGate;
        fs.writeFileSync(gate.enteredFile, String(process.pid));
        const deadline = Date.now() + 5000;
        while (!fs.existsSync(gate.releaseFile)) {
          if (stdinClosed) return;
          if (Date.now() >= deadline) throw new Error('prompt receipt gate was not released');
          await new Promise((resolve) => setTimeout(resolve, 10));
        }
      }
      return handlePrompt(msg.id, msg.params);
    case 'session/cancel':
      // STAB-124: echo the abort for any tool call parked by `parkMidToolCall`
      // — a title-less `tool_call_update` (failed, abort-error output), the
      // shape real providers emit when a cancel lands mid-tool-call.
      while (cancelledToolCallIds.length) {
        note('session/update', {
          sessionId: SESSION_ID,
          update: {
            sessionUpdate: 'tool_call_update',
            toolCallId: cancelledToolCallIds.shift(),
            status: 'failed',
            rawOutput: { error: 'The operation was aborted' },
          },
        });
      }
      // Idle-timeout tail-bleed regression (monorepo#1599): with the opt-in
      // `tailAfterCancel` marker set, stream one trailing `agent_message_chunk`
      // carrying the marker BEFORE resolving the parked prompt — modelling a
      // child that emits late `session/update`s for the cancelled turn on its
      // ordered stdout ahead of the cancel response. Because stdout is ordered,
      // the straggler always precedes the resolving `result(...)` line — the
      // deterministic boundary the daemon's watermark drain relies on. Strictly
      // gated on the new key so every existing cancel behavior is unaffected.
      if (
        typeof behavior.tailAfterCancel === 'string' &&
        behavior.tailAfterCancel.length > 0 &&
        pendingPromptIds.length > 0
      ) {
        log(`emitting tail-after-cancel chunk: ${behavior.tailAfterCancel}`);
        note('session/update', {
          sessionId: SESSION_ID,
          update: {
            sessionUpdate: 'agent_message_chunk',
            content: { type: 'text', text: behavior.tailAfterCancel },
          },
        });
      }
      // Timeout→teardown regression (monorepo#1599 review): with the opt-in
      // `neverResolveOnCancel` flag set, leave parked prompts PENDING forever —
      // modelling a child that acknowledges nothing after `session/cancel` and
      // may keep streaming stragglers indefinitely. The daemon's watermark
      // await must time out and tear this child down instead of letting the
      // warning turn share its notifications channel. Strictly gated so every
      // existing cancel behavior is unaffected.
      if (behavior.neverResolveOnCancel) {
        log('neverResolveOnCancel: leaving parked prompt(s) unresolved');
        return;
      }
      // Post-cancel zombie stream (monorepo#2763): with the opt-in
      // `zombieAfterCancel` config set ({ marker, count?, intervalMs? }),
      // resolve the parked prompt as `cancelled` but KEEP streaming marker
      // chunks on a timer for longer than the daemon's bounded 500ms
      // post-interrupt drain cap — modelling a provider whose cancellation is
      // unreliable (auggie): the child acknowledges the cancel yet keeps
      // emitting late `session/update`s for the dead turn. Without the
      // `kills_child_on_interrupt` teardown these stragglers outlive the
      // drain window, buffer in the kept-alive child's notifications channel,
      // and bleed into the NEXT turn's transcript. Strictly gated on the new
      // key so every existing cancel behavior is unaffected.
      if (behavior.zombieAfterCancel && typeof behavior.zombieAfterCancel.marker === 'string') {
        const zombie = behavior.zombieAfterCancel;
        const count = Number.isFinite(zombie.count) ? zombie.count : 30;
        const intervalMs = Number.isFinite(zombie.intervalMs) ? zombie.intervalMs : 100;
        while (pendingPromptIds.length) {
          result(pendingPromptIds.shift(), { stopReason: 'cancelled' });
        }
        log(`zombieAfterCancel: streaming ${count} marker chunks every ${intervalMs}ms`);
        let emitted = 0;
        const timer = setInterval(() => {
          emitted += 1;
          note('session/update', {
            sessionId: SESSION_ID,
            update: {
              sessionUpdate: 'agent_message_chunk',
              content: { type: 'text', text: `${zombie.marker}-${emitted}\n` },
            },
          });
          if (emitted >= count) clearInterval(timer);
        }, intervalMs);
        return;
      }
      // Resolve any turn parked by `blockUntilCancel` with a `cancelled` stop
      // reason and stay alive for a follow-up (resume) prompt — the observable
      // keep-alive interrupt. Notification itself gets no reply.
      while (pendingPromptIds.length) {
        result(pendingPromptIds.shift(), { stopReason: 'cancelled' });
      }
      return;
    case '_session/steering': {
      const p = msg.params || {};
      const text = extractPromptText(p);
      logSteer('_session/steering', text);
      if (!behavior.steering || !behavior.steering.advertise) {
        return send({ jsonrpc: '2.0', id: msg.id, error: { code: -32601, message: 'no _session/steering' } });
      }
      if (steerParkedPromptId === null) {
        return result(msg.id, { outcome: 'promptRequired', reason: 'noRunningTurn' });
      }
      const parked = steerParkedPromptId;
      steerParkedPromptId = null;
      // `backgroundOnSteer` (an `asyncTasks`-shaped config): like Claude,
      // move the running command to the background and end the prompt early;
      // the tails carry the rest of the work. `backgroundBeforeAckMs` reports
      // the backgrounded task first and answers the steer that many ms later
      // (the order the reader may deliver them in when they race).
      const background = () => {
        if (behavior.steering.backgroundOnSteer) {
          spawnAsyncTask(behavior.steering.backgroundOnSteer, p.sessionId || SESSION_ID, true);
        }
      };
      const ackDelay = behavior.steering.backgroundBeforeAckMs;
      const finish = () => setTimeout(() => {
        const afterText = typeof behavior.steering.afterText === 'string'
          ? behavior.steering.afterText
          : `STEERED:${text}\n`;
        steerChunk(p.sessionId, afterText);
        result(parked, { stopReason: 'end_turn' });
      }, 300);
      if (Number.isFinite(ackDelay)) {
        background();
        setTimeout(() => {
          result(msg.id, { outcome: 'injected' });
          finish();
        }, ackDelay);
        return;
      }
      result(msg.id, { outcome: 'injected' });
      background();
      finish();
      return;
    }
    case '_session/async_task/stop': {
      const p = msg.params || {};
      if (process.env.MOCK_AGENT_STOP_LOG) {
        try {
          fs.appendFileSync(process.env.MOCK_AGENT_STOP_LOG, JSON.stringify(p) + '\n');
        } catch (err) {
          log(`stop log write failed: ${err.message}`);
        }
      }
      if (asyncTasks.get(p.asyncTaskId) !== 'running') return result(msg.id, { stopped: false });
      asyncTasks.set(p.asyncTaskId, 'stopped');
      note('session/update', { sessionId: p.sessionId, update: {
        sessionUpdate: 'async_task_state_update', asyncTaskId: p.asyncTaskId, state: 'stopped' } });
      return result(msg.id, { stopped: true });
    }
    default:
      if (msg.id !== undefined)
        send({ jsonrpc: '2.0', id: msg.id, error: { code: -32601, message: `no ${msg.method}` } });
  }
}

// Shutdown-reap e2e: when MOCK_AGENT_TREE_PID_FILE is set, spawn a long-lived
// grandchild (`sleep 300`) that inherits this process's group and record both
// pids ({ childPid, grandchildPid }) so the test can assert the daemon's
// shutdown kill sweep reaps the WHOLE provider tree (bridge-style grandchild
// included), not just the direct child.
const treePidFile = process.env.MOCK_AGENT_TREE_PID_FILE;
if (treePidFile) {
  const grandchild = trackChild(spawn('sleep', ['300'], { stdio: 'ignore' }));
  grandchild.on('error', (err) => log(`grandchild spawn failed: ${err.message}`));
  try {
    fs.writeFileSync(
      treePidFile,
      JSON.stringify({ childPid: process.pid, grandchildPid: grandchild.pid }) + '\n',
    );
  } catch (err) {
    log(`tree pid file write failed: ${err.message}`);
  }
}

// Harness-wake e2e (monorepo#855): when MOCK_AGENT_WAKE_TRIGGER_FILE is set,
// poll for the trigger file and — once it exists — emit one unsolicited
// `session/update` agent_message_chunk per non-empty trigger-file line,
// OUTSIDE any session/prompt. Deterministic stand-in for a provider harness
// waking the child on its own (compaction notice, background task output):
// the daemon must stream the burst as an implicit agent-initiated turn.
// One-shot per process; the test controls timing by creating the file.
// MOCK_AGENT_WAKE_JSON=1 interprets each line as a native update object.
// The literal token `<NEWLINE_ONLY>` on a line emits one chunk whose text is
// a bare "\n" (the monorepo#3262 incident shape — a whitespace-only wake
// response); plain whitespace-only lines stay filtered as before.
// The poll fires only once it reads ≥1 non-empty line: an existing-but-empty
// file is a writer caught between create and write (a non-atomic publish),
// not a trigger, so keep polling instead of clearing on it and losing the
// wake for the life of the process (intent-hq/intent#4943).
//
// Repeatable, targeted bursts: a first line `@wake <seq> <needle>` makes the
// trigger fire only in a process whose FIRST prompt contains `<needle>` (the
// env is daemon-wide, so every mock child polls the same file), once per
// distinct `<seq>` — the poll keeps running, so rewriting the file with a new
// `<seq>` fires another burst in the same process.
const wakeTriggerFile = process.env.MOCK_AGENT_WAKE_TRIGGER_FILE;
if (wakeTriggerFile) {
  let lastWakeSeq = null;
  const poll = setInterval(() => {
    let lines;
    try {
      lines = fs
        .readFileSync(wakeTriggerFile, 'utf8')
        .split('\n')
        .filter((l) => l.trim().length > 0);
    } catch {
      return; // trigger not created yet
    }
    if (lines.length === 0) {
      return; // created but not yet written
    }
    const directive = /^@wake (\S+) (.+)$/.exec(lines[0]);
    if (directive) {
      const [, seq, needle] = directive;
      if (seq === lastWakeSeq || firstPromptText === null || !firstPromptText.includes(needle)) {
        return;
      }
      lastWakeSeq = seq;
      lines = lines.slice(1);
    } else {
      clearInterval(poll);
    }
    log(`wake trigger fired: emitting ${lines.length} unsolicited chunk(s)`);
    const emitLine = (line) => {
      const text = line === '<NEWLINE_ONLY>' ? '\n' : line;
      note('session/update', {
        sessionId: SESSION_ID,
        update: process.env.MOCK_AGENT_WAKE_JSON === '1'
          ? JSON.parse(line)
          : { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } },
      });
    };
    if (lines.some((line) => line.startsWith('@toolcall '))) {
      (async () => {
        for (const line of lines) {
          if (line.startsWith('@toolcall ')) {
            const toolCall = JSON.parse(line.slice('@toolcall '.length));
            const toolCallId = `tc_wake_${Math.random().toString(36).slice(2, 11)}`;
            note('session/update', {
              sessionId: SESSION_ID,
              update: {
                sessionUpdate: 'tool_call',
                toolCallId,
                title: toolCall.name,
                name: toolCall.name,
                kind: 'mcp',
                status: 'in_progress',
                rawInput: toolCall.arguments || {},
              },
            });
            const res = await callWorkspaceTool(toolCall);
            note('session/update', {
              sessionId: SESSION_ID,
              update: {
                sessionUpdate: 'tool_call_update',
                toolCallId,
                status: res.isError ? 'failed' : 'completed',
                rawOutput: res.content,
              },
            });
            continue;
          }
          emitLine(line);
        }
      })().catch((err) => {
        log(`wake trigger failed: ${err.message}`);
      });
    } else {
      for (const line of lines) {
        emitLine(line);
      }
    }
  }, 25);
  poll.unref?.();
}

// Dead-child recovery e2e (monorepo#764): when MOCK_AGENT_PID_FILE is set,
// append this spawn's pid (one line per process) so a test can SIGKILL the
// child out-of-band while the agent is idle and later prove the daemon
// respawned a FRESH process (a second, distinct pid line).
const pidFile = process.env.MOCK_AGENT_PID_FILE;
if (pidFile) {
  try {
    fs.appendFileSync(pidFile, String(process.pid) + '\n');
  } catch (err) {
    log(`pid file write failed: ${err.message}`);
  }
}

// Deterministic failure mode: exit immediately on launch for the first N spawns.
// This triggers "agent stdout closed" handshake failure during initialize.
let exitBehavior = {};
try {
  exitBehavior = JSON.parse(process.env.MOCK_AGENT_BEHAVIOR || '{}');
} catch {}
if (typeof exitBehavior.exitImmediatelyAttempts === 'number' && exitBehavior.exitImmediatelyAttempts > 0) {
  const attempt = getAndIncrementAttempt();
  if (attempt <= exitBehavior.exitImmediatelyAttempts) {
    log(`exiting immediately (attempt ${attempt}/${exitBehavior.exitImmediatelyAttempts})`);
    process.exit(1);
  }
}

const rl = readline.createInterface({ input: process.stdin, terminal: false });
process.stdin.on('end', () => onStdinClosed('end'));
process.stdin.on('close', () => onStdinClosed('close'));
rl.on('close', () => onStdinClosed('readline close'));
rl.on('line', async (line) => {
  const trimmed = line.trim();
  if (!trimmed) return;
  let msg;
  try {
    msg = JSON.parse(trimmed);
  } catch (err) {
    log(`parse error: ${err.message}`);
    return;
  }
  // If this is a response to a client call we issued (has an id and either result or error),
  // resolve or reject the pending promise. Otherwise dispatch it as a daemon→agent request.
  // JSON-RPC responses have no 'method' field.
  if (msg.id !== undefined && (msg.result !== undefined || msg.error !== undefined) && msg.method === undefined) {
    const pending = pendingClientCalls.get(msg.id);
    if (pending) {
      pendingClientCalls.delete(msg.id);
      if (msg.error) {
        const err = new Error(`JSON-RPC error ${msg.error.code}: ${msg.error.message}`);
        err.errorData = msg.error; // Attach full error object for assertions
        pending.reject(err);
      } else {
        pending.resolve(msg.result);
      }
      return;
    }
    // Unknown/expired id (e.g., after timeout cleanup) - drop the response instead of
    // dispatching it (responses have no 'method', so dispatch would fail/misbehave).
    log(`dropping response for unknown/expired id ${msg.id}`);
    return;
  }
  // Not a client-call response; dispatch it
  try {
    await dispatch(msg);
  } catch (err) {
    log(`dispatch error: ${err.message}`);
  }
});
