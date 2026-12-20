#!/usr/bin/env node
// Minimal ACP agent for the `intentd node` runner tests, driven by argv so a
// node configuration's provider `args` can select the behavior.
//
//   --exit-on-start <code>  exit immediately with <code>
//   --exit-on-first-start <file>  exit with 3 when <file> is missing, after
//                           creating it (a start that fails only once)
//   --slow-initialize <ms>  answer initialize after <ms>
//   --log-start <file>      append a line to <file> each time it starts
//   --hang-setup            never answer session/new
//   --detached-helper       start the `sleep` child in its own process group
//   --dump-env              write its environment to `agent.env.json` in its
//                           working directory (profile-overlay tests)
//   --fail-setup-echo <VAR> fail session/new with an error quoting $VAR
//   --auth-required-setup   fail session/new with ACP's auth-required error
//   --sessions <dir>        keep each session's prompts in <dir>/<id>.json
//                           (or $NODE_TEST_AGENT_SESSIONS) and offer
//                           session/load: a new session gets a fresh id, a
//                           load replays the stored prompts as
//                           "replayed: <text>" updates (one of them after
//                           its answer), and an unknown id is refused
//   --crash-on-load         exit with 4 when asked to session/load, while a
//                           helper keeps its stdout open (the load never
//                           answers, so its exit is seen first)
//   --reject-model          refuse session/set_config_option and
//                           session/set_model with ACP's invalid-params error
//   --thought-level <value> advertise a reasoning-effort select (`effort`,
//                           category thought_level, low/medium/high) at
//                           <value> on session/new
//   --bare-model-ack        acknowledge session/set_config_option with `{}`,
//                           as older adapters do
//
// session/set_config_option and session/set_model append their params as a
// JSON line to `session-model.jsonl` in its working directory.
//
// With sessions, a prompt "recall <word>" streams "recall <word>: yes" when
// an earlier prompt of the session contained <word>, else ": no".
//
// A prompt "echo-env <VAR>" streams $VAR as a chunk and then fails the turn
// with an error quoting it (credential echo tests); "auth-required" fails
// the turn with ACP's auth-required error (sign-in status tests).
//
// On start it writes `agent.pid` (its pid and a same-group `sleep` child's
// pid) into its working directory, so tests can check that stop kills the
// whole process tree. Directives are a whole one-line user message (the last
// prompt block) "@<name> [label]", never words inside a prompt (a stopped
// "@block" redelivered with the next message is two lines and runs as an
// ordinary turn):
// "@usage" ends the turn with an end-of-turn `usage` report and a `_meta`
// (inputTokens 100, outputTokens 20, cachedReadTokens 5, thoughtTokens 3).
// "@block" parks until session/cancel, "@block-slow-cancel" likewise but
// answers the cancel 1.5 s later, "@slow" waits 300 ms, "@many" streams 200
// extra chunks, and "@spawn-exit" starts another `sleep` in its own process
// group, writes its pid to `late-helper.pid`, answers and exits at once. An
// unknown "@<name>" fails the turn. The prompt "exit" (exactly) answers and
// then exits with code 0, leaving its `sleep` child running; every turn
// first streams one agent_message_chunk "echo: <text>". A prompt
// "wsapi <code>" instead runs <code> through the session's workspace MCP
// server (the `--connect` address of its `workspace-mcp` entry in
// session/new) and streams "wsapi: <result text>" (or "wsapi-error: ...").
// "wsapi-tool <code>" does the same and also reports the call as a
// `workspace_api` tool_call / tool_call_update carrying the MCP content
// items, as a real provider does. "mcp <server> <tool> <json args>" runs the
// stdio command of the session/new entry named <server> (as a real provider
// starts a user MCP server), lists its tools and calls <tool>, and streams
// "mcp: {tools, result}" (or "mcp-error: ..."). session/new writes the
// servers it got to `session-mcp.json`, and session/new and session/load
// write the `_meta` they got (or null) to `session-meta.json`. A `<system>` block in the prompt is
// ignored. "echo-skills" streams "skills: <names>" from every `<name>` of an
// `<available_skills>` catalog anywhere in the raw prompt (or "skills: none").
// A prompt with a block "echo-raw" streams "raw: {cwd, raw}" with its working
// directory and the whole raw prompt (instructions included).
// "sh <tag> <command>" runs <command> in the working directory with the
// agent's environment and streams "sh-out <tag> {code, out}". "bash <tag>
// <command>" does the same and also reports the run as a `Bash` tool_call /
// tool_call_update, shaped as Claude Code reports its shell tool.
// With NODE_TEST_AGENT_STEERING=1, initialize advertises
// `_meta.steering.supported`, and `_session/steering` answers
// `{ outcome: "injected" }`, streams "STEERED:<text>" and ends the oldest
// "@block" turn (`promptRequired` when none is parked).
// With --concurrent-prompt-steering (or NODE_TEST_AGENT_CONCURRENT_STEERING=1),
// initialize does not advertise `_meta.steering.supported`, and a concurrent
// `session/prompt` arriving while a "@block" prompt is parked resolves the
// parked prompt immediately with `end_turn` (like `agy acp`) and carries the
// rest of the turn on the second prompt (streaming "CONCURRENT_STEERED:<text>"
// for plain prompts after a short delay, or running directives like "@block").
// With --antigravity-models, session/new advertises a sample model catalog.
import readline from 'node:readline';
import crypto from 'node:crypto';
import fs from 'node:fs';
import net from 'node:net';
import { spawn, spawnSync } from 'node:child_process';

const argv = process.argv.slice(2);
const logStartAt = argv.indexOf('--log-start');
if (logStartAt >= 0) fs.appendFileSync(argv[logStartAt + 1], 'start\n');
const exitAt = argv.indexOf('--exit-on-start');
if (exitAt >= 0) process.exit(Number(argv[exitAt + 1] ?? 1));
const firstStartAt = argv.indexOf('--exit-on-first-start');
if (firstStartAt >= 0) {
  const marker = argv[firstStartAt + 1];
  if (!fs.existsSync(marker)) {
    fs.writeFileSync(marker, '');
    process.exit(3);
  }
}
const slowInitAt = argv.indexOf('--slow-initialize');
const slowInitMs = slowInitAt >= 0 ? Number(argv[slowInitAt + 1]) : 0;
const hangSetup = argv.includes('--hang-setup');
const failSetupAt = argv.indexOf('--fail-setup-echo');
const failSetupVar = failSetupAt >= 0 ? argv[failSetupAt + 1] : undefined;
const detachedHelper = argv.includes('--detached-helper');
const authRequiredSetup = argv.includes('--auth-required-setup');
const thoughtLevelAt = argv.indexOf('--thought-level');
// With sessions, the level a session was set to survives a restart, and
// session/load reports it as the current value.
const effortFile = (id) => `${sessionsDir}/${id}.effort`;
const currentEffort = () =>
  (currentSession && fs.existsSync(effortFile(currentSession))
    ? fs.readFileSync(effortFile(currentSession), 'utf8')
    : undefined) ?? argv[thoughtLevelAt + 1];
const thoughtLevel = () =>
  thoughtLevelAt < 0
    ? {}
    : {
        configOptions: [
          {
            id: 'effort',
            name: 'Effort',
            category: 'thought_level',
            type: 'select',
            currentValue: currentEffort(),
            options: ['low', 'medium', 'high'].map((value) => ({ value, name: value })),
          },
        ],
      };
const sessionsAt = argv.indexOf('--sessions');
const sessionsDir = sessionsAt >= 0 ? argv[sessionsAt + 1] : process.env.NODE_TEST_AGENT_SESSIONS;
const sessionFile = (id) => `${sessionsDir}/${id}.json`;
const readHistory = (id) => {
  try {
    return JSON.parse(fs.readFileSync(sessionFile(id), 'utf8'));
  } catch {
    return undefined;
  }
};
let currentSession;
// The working directory session/new named.
let sessionCwd;
const AUTH_REQUIRED = { code: -32000, message: 'Authentication required' };
if (argv.includes('--dump-env')) fs.writeFileSync('agent.env.json', JSON.stringify(process.env));

const sleeper = spawn('sleep', ['300'], { stdio: 'ignore', detached: detachedHelper });
fs.writeFileSync('agent.pid', JSON.stringify({ agent: process.pid, child: sleeper.pid }));

const SESSION = 'node-test-session';
const parked = [];
const steering = process.env.NODE_TEST_AGENT_STEERING === '1';
const concurrentSteering =
  argv.includes('--concurrent-prompt-steering') ||
  process.env.NODE_TEST_AGENT_CONCURRENT_STEERING === '1';
const antigravityModels = argv.includes('--antigravity-models');
const modelCatalog = () =>
  antigravityModels
    ? {
        models: {
          currentModelId: 'gemini-4-neon',
          availableModels: [{ modelId: 'gemini-4-neon', name: 'Gemini 4 Neon' }],
        },
      }
    : {};
let mcpServers = [];

// One workspace_api call over the bridge's newline-delimited JSON-RPC: by
// running the entry's stdio command (`intentd mcp-bridge --connect ...`, as a
// real provider does) when it is intentd, else (unit tests, whose command is
// the test binary) by connecting to its `--connect` address directly. The
// stdio path records the command it ran in `mcp-bridge.json`.
function workspaceApi(code) {
  const server = mcpServers.find((s) => s.name === 'workspace-mcp');
  if (!server) return Promise.resolve({ isError: true, content: [{ text: 'no workspace-mcp server' }] });
  return new Promise((resolve, reject) => {
    let input;
    let output;
    let done;
    if (/(^|\/)intentd$/.test(server.command)) {
      const env = { ...process.env };
      for (const { name, value } of server.env ?? []) env[name] = value;
      fs.writeFileSync('mcp-bridge.json', JSON.stringify({ command: server.command, args: server.args }));
      const child = spawn(server.command, server.args, { env, stdio: ['pipe', 'pipe', 'ignore'] });
      child.on('error', reject);
      input = child.stdin;
      output = child.stdout;
      done = () => child.kill();
    } else {
      const [host, port] = server.args[server.args.indexOf('--connect') + 1].split(':');
      const socket = net.connect(Number(port), host);
      socket.on('error', reject);
      // The listener refuses connections that do not first present the
      // per-agent secret the daemon put in the entry's env.
      const token = (server.env ?? []).find(({ name }) => name === 'INTENTD_MCP_BRIDGE_TOKEN')?.value;
      if (token) socket.write(`intentd-mcp-bridge-auth ${token}\n`);
      input = socket;
      output = socket;
      done = () => socket.end();
    }
    let buffered = '';
    output.on('data', (data) => {
      buffered += data;
      let newline;
      while ((newline = buffered.indexOf('\n')) >= 0) {
        const reply = JSON.parse(buffered.slice(0, newline));
        buffered = buffered.slice(newline + 1);
        if (reply.id === 2) {
          done();
          resolve(reply.result ?? { isError: true, content: [{ text: JSON.stringify(reply.error) }] });
        }
      }
    });
    const frame = (message) => input.write(JSON.stringify({ jsonrpc: '2.0', ...message }) + '\n');
    frame({ id: 1, method: 'initialize', params: { protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'node-test-agent', version: '0' } } });
    frame({ id: 2, method: 'tools/call', params: { name: 'workspace_api', arguments: { code, summary: 'node test' } } });
  });
}

// initialize, tools/list and tools/call <tool> on the stdio MCP server named
// `name` in session/new, through its own command and env.
function mcpCall(name, tool, args) {
  const server = mcpServers.find((s) => s.name === name);
  if (!server) return Promise.reject(new Error(`no MCP server ${name}`));
  return new Promise((resolve, reject) => {
    const env = { ...process.env };
    for (const { name: key, value } of server.env ?? []) env[key] = value;
    const child = spawn(server.command, server.args, { env, stdio: ['pipe', 'pipe', 'ignore'] });
    child.on('error', reject);
    const replies = {};
    let buffered = '';
    child.stdout.on('data', (data) => {
      buffered += data;
      let newline;
      while ((newline = buffered.indexOf('\n')) >= 0) {
        const reply = JSON.parse(buffered.slice(0, newline));
        buffered = buffered.slice(newline + 1);
        replies[reply.id] = reply;
        // List, then call, as a provider does: the bridge answers requests
        // concurrently, so a call sent with the list can finish first.
        if (reply.id === 2) {
          frame({ id: 3, method: 'tools/call', params: { name: tool, arguments: args } });
        }
        if (reply.id === 3) {
          child.kill();
          resolve({ init: replies[1], tools: replies[2], call: replies[3] });
        }
      }
    });
    const frame = (message) => child.stdin.write(JSON.stringify({ jsonrpc: '2.0', ...message }) + '\n');
    frame({ id: 1, method: 'initialize', params: { protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'node-test-agent', version: '0' } } });
    frame({ method: 'notifications/initialized' });
    frame({ id: 2, method: 'tools/list', params: {} });
  });
}

function send(message) {
  process.stdout.write(JSON.stringify({ jsonrpc: '2.0', ...message }) + '\n');
}

// The user's text: head's `<system>` instructions block (sent with a remote
// agent's first prompt) is dropped so its words never trigger a behavior.
function promptText(params) {
  return (params?.prompt ?? [])
    .map((block) => block?.text ?? '')
    .join('')
    .replace(/<system>[\s\S]*?<\/system>/g, '')
    // A local agent's first turn ends with the repository guidance block.
    .replace(/\[Repository guidance — harness [^\]]*\][\s\S]*$/, '')
    .trim()
    // A message from another agent (a sub-agent's first prompt) carries a
    // header naming the sender; the behavior is the text after it.
    .replace(/^\[MESSAGE FROM AGENT [^\]]*\]\s*/, '')
    // Turn-envelope sender-machine hint (remote/orchestrator/mobile turns):
    // strip from command parsing while `echo-raw` still returns the full `raw` prompt.
    .replace(/^\[System: The user [^\n]*\]\s*/, '');
}

readline.createInterface({ input: process.stdin }).on('line', async (line) => {
  let msg;
  try {
    msg = JSON.parse(line);
  } catch {
    return;
  }
  if (msg.id === undefined || msg.method === undefined) {
    if (msg.method === 'session/cancel') {
      while (parked.length) {
        const { id, delayMs } = parked.shift();
        setTimeout(() => send({ id, result: { stopReason: 'cancelled' } }), delayMs);
      }
    }
    return;
  }
  switch (msg.method) {
    case 'initialize':
      if (slowInitMs) await new Promise((resolve) => setTimeout(resolve, slowInitMs));
      return send({
        id: msg.id,
        result: {
          protocolVersion: 1,
          agentCapabilities: sessionsDir ? { loadSession: true } : {},
          ...(steering ? { _meta: { steering: { supported: true } } } : {}),
        },
      });
    case '_session/steering': {
      if (!steering) return send({ id: msg.id, error: { code: -32601, message: 'method not found' } });
      const turn = parked.shift();
      if (!turn) return send({ id: msg.id, result: { outcome: 'promptRequired', reason: 'noRunningTurn' } });
      const steered = promptText(msg.params);
      send({ id: msg.id, result: { outcome: 'injected' } });
      send({
        method: 'session/update',
        params: {
          sessionId: msg.params?.sessionId ?? SESSION,
          update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: `STEERED:${steered}` } },
        },
      });
      return send({ id: turn.id, result: { stopReason: 'end_turn' } });
    }
    case 'authenticate':
      return send({ id: msg.id, result: {} });
    case 'session/new':
      if (hangSetup) return;
      sessionCwd = msg.params?.cwd;
      mcpServers = msg.params?.mcpServers ?? [];
      fs.writeFileSync('session-mcp.json', JSON.stringify(mcpServers));
      fs.writeFileSync('session-meta.json', JSON.stringify(msg.params?._meta ?? null));
      if (authRequiredSetup) return send({ id: msg.id, error: AUTH_REQUIRED });
      if (failSetupVar) {
        const value = process.env[failSetupVar];
        return send({
          id: msg.id,
          error: { code: -32000, message: `rejected credential ${value}`, data: { credential: value } },
        });
      }
      if (!sessionsDir)
        return send({ id: msg.id, result: { sessionId: SESSION, ...thoughtLevel(), ...modelCatalog() } });
      currentSession = `s-${crypto.randomUUID()}`;
      fs.mkdirSync(sessionsDir, { recursive: true });
      fs.writeFileSync(sessionFile(currentSession), '[]');
      return send({ id: msg.id, result: { sessionId: currentSession, ...thoughtLevel(), ...modelCatalog() } });
    case 'session/load': {
      if (argv.includes('--crash-on-load')) {
        spawn('sleep', ['3'], { stdio: ['ignore', 'inherit', 'ignore'] });
        process.exit(4);
      }
      const id = msg.params?.sessionId;
      const stored = sessionsDir ? readHistory(id) : undefined;
      if (!stored) return send({ id: msg.id, error: { code: -32002, message: `Resource not found: ${id}` } });
      currentSession = id;
      mcpServers = msg.params?.mcpServers ?? [];
      fs.writeFileSync('session-meta.json', JSON.stringify(msg.params?._meta ?? null));
      const replay = (text) =>
        send({
          method: 'session/update',
          params: {
            sessionId: id,
            update: { sessionUpdate: 'user_message_chunk', content: { type: 'text', text: `replayed: ${text}` } },
          },
        });
      stored.forEach(replay);
      send({ id: msg.id, result: { ...thoughtLevel() } });
      // A provider may flush the last of its replay just after the answer.
      if (stored.length) setTimeout(() => replay(stored[stored.length - 1]), 10);
      return;
    }
    case 'session/set_config_option':
    case 'session/set_model':
      fs.appendFileSync('session-model.jsonl', `${JSON.stringify({ method: msg.method, ...msg.params })}\n`);
      if (msg.params?.configId === 'effort' && currentSession && sessionsDir) {
        fs.writeFileSync(effortFile(currentSession), msg.params.value);
      }
      if (argv.includes('--reject-model')) {
        return send({ id: msg.id, error: { code: -32602, message: 'unknown model' } });
      }
      return send({
        id: msg.id,
        result:
          msg.method === 'session/set_model' || argv.includes('--bare-model-ack')
            ? {}
            : { configOptions: thoughtLevel().configOptions ?? [] },
      });
    case 'session/prompt': {
      // Emulate `agy acp`: a second concurrent session/prompt resolves the
      // parked prompt immediately with `end_turn` and carries the rest of the
      // turn on the new prompt.
      const concurrentTurn = concurrentSteering ? parked.shift() : undefined;
      if (concurrentTurn) {
        send({ id: concurrentTurn.id, result: { stopReason: 'end_turn' } });
      }
      const text = promptText(msg.params);
      // A specialist's role reminder leads its prompts: echo-raw,
      // wsapi/wsapi-tool and the @ directives read the command after it.
      const command = text.replace(/^\[Role Reminder: [\s\S]*?\]\n\n/, '');
      const earlier = currentSession ? readHistory(currentSession) ?? [] : [];
      if (currentSession) fs.writeFileSync(sessionFile(currentSession), JSON.stringify([...earlier, text]));
      const recall = currentSession && text.match(/recall (\S[^\n]*)$/);
      if (recall) {
        const seen = earlier.some((prompt) => prompt.includes(recall[1]));
        send({
          method: 'session/update',
          params: {
            sessionId: currentSession,
            update: {
              sessionUpdate: 'agent_message_chunk',
              content: { type: 'text', text: `recall ${recall[1]}: ${seen ? 'yes' : 'no'}` },
            },
          },
        });
        return send({ id: msg.id, result: { stopReason: 'end_turn' } });
      }
      if (
        (msg.params?.prompt ?? []).some((block) => promptText({ prompt: [block] }) === 'echo-raw') ||
        command === 'echo-raw'
      ) {
        const raw = (msg.params?.prompt ?? []).map((block) => block?.text ?? '').join('\n');
        send({
          method: 'session/update',
          params: {
            sessionId: SESSION,
            update: {
              sessionUpdate: 'agent_message_chunk',
              content: { type: 'text', text: `raw: ${JSON.stringify({ cwd: process.cwd(), sessionCwd, raw })}` },
            },
          },
        });
        return send({ id: msg.id, result: { stopReason: 'end_turn' } });
      }
      if (text === 'echo-skills') {
        const raw = (msg.params?.prompt ?? []).map((block) => block?.text ?? '').join('\n');
        const catalog = raw.match(/<available_skills>([\s\S]*?)<\/available_skills>/);
        const names = catalog ? [...catalog[1].matchAll(/<name>([^<]*)<\/name>/g)].map((m) => m[1]) : [];
        send({
          method: 'session/update',
          params: {
            sessionId: SESSION,
            update: {
              sessionUpdate: 'agent_message_chunk',
              content: { type: 'text', text: `skills: ${names.length ? names.join(',') : 'none'}` },
            },
          },
        });
        return send({ id: msg.id, result: { stopReason: 'end_turn' } });
      }
      const mcp = text.match(/^mcp (\S+) (\S+) (.*)$/);
      if (mcp) {
        let line;
        try {
          const { init, tools, call } = await mcpCall(mcp[1], mcp[2], JSON.parse(mcp[3]));
          line = `mcp: ${JSON.stringify({ capabilities: init?.result?.capabilities, tools: (tools?.result?.tools ?? []).map((t) => t.name), result: call.result, error: call.error })}`;
        } catch (error) {
          line = `mcp-error: ${error}`;
        }
        send({
          method: 'session/update',
          params: {
            sessionId: SESSION,
            update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: line } },
          },
        });
        return send({ id: msg.id, result: { stopReason: 'end_turn' } });
      }
      const asTool = command.startsWith('wsapi-tool ');
      if (asTool || command.startsWith('wsapi ')) {
        const code = command.slice(asTool ? 'wsapi-tool '.length : 'wsapi '.length);
        const toolCallId = `tc_${process.hrtime.bigint()}`;
        if (asTool) {
          send({
            method: 'session/update',
            params: {
              sessionId: SESSION,
              update: {
                sessionUpdate: 'tool_call',
                toolCallId,
                title: 'workspace_api',
                name: 'workspace_api',
                kind: 'mcp',
                status: 'in_progress',
                rawInput: { code, summary: 'node test agent call' },
              },
            },
          });
        }
        let line;
        try {
          const result = await workspaceApi(code);
          if (asTool) {
            send({
              method: 'session/update',
              params: {
                sessionId: SESSION,
                update: {
                  sessionUpdate: 'tool_call_update',
                  toolCallId,
                  status: result.isError ? 'failed' : 'completed',
                  rawOutput: result.content ?? [],
                },
              },
            });
          }
          const body = (result.content?.[0]?.text ?? '').replace(/\s+/g, ' ');
          line = `${result.isError ? 'wsapi-error' : 'wsapi'}: ${body}`;
        } catch (error) {
          line = `wsapi-error: ${error}`;
        }
        send({
          method: 'session/update',
          params: {
            sessionId: SESSION,
            update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: line } },
          },
        });
        return send({ id: msg.id, result: { stopReason: 'end_turn' } });
      }
      send({
        method: 'session/update',
        params: {
          sessionId: SESSION,
          update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: `echo: ${text}` } },
        },
      });
      if (text === 'auth-required') return send({ id: msg.id, error: AUTH_REQUIRED });
      // The SHA-256 of a variable, never its value: `unset` without one.
      // An optional tag marks this turn's reply.
      const digest = text.match(/(?:^|\n)sha-env (\S+)(?: (\S+))?$/);
      if (digest) {
        const value = process.env[digest[1]];
        const shown = value === undefined ? 'unset' : crypto.createHash('sha256').update(value).digest('hex');
        send({
          method: 'session/update',
          params: {
            sessionId: SESSION,
            update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: `sha ${digest[2] ?? '-'} ${shown}` } },
          },
        });
        return send({ id: msg.id, result: { stopReason: 'end_turn' } });
      }
      // "sh <tag> <command>" (the prompt's last line: a wake may prefix
      // context) runs <command> with sh in the working directory
      // and the agent's own environment (no terminal prompts), and streams
      // "sh-out <tag> {code, out}" with its exit code and combined output.
      const shell = text.match(/(?:^|\n)(sh|bash) (\S+) ([^\n]+)$/);
      if (shell) {
        const [, how, tag, command] = shell;
        const toolCallId = `tc_${process.hrtime.bigint()}`;
        if (how === 'bash') {
          send({
            method: 'session/update',
            params: {
              sessionId: SESSION,
              update: {
                sessionUpdate: 'tool_call',
                toolCallId,
                title: command,
                kind: 'execute',
                status: 'pending',
                rawInput: { command, description: 'node test agent shell' },
                _meta: { claudeCode: { toolName: 'Bash' } },
              },
            },
          });
        }
        const run = spawnSync('sh', ['-c', command], {
          encoding: 'utf8',
          env: { ...process.env, GIT_TERMINAL_PROMPT: '0' },
        });
        const out = `${run.stdout ?? ''}${run.stderr ?? ''}`.trim();
        if (how === 'bash') {
          send({
            method: 'session/update',
            params: {
              sessionId: SESSION,
              update: {
                sessionUpdate: 'tool_call_update',
                toolCallId,
                status: run.status === 0 ? 'completed' : 'failed',
                rawOutput: out,
                content: [{ type: 'content', content: { type: 'text', text: out } }],
              },
            },
          });
        }
        send({
          method: 'session/update',
          params: {
            sessionId: SESSION,
            update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: `sh-out ${tag} ${JSON.stringify({ code: run.status, out })}` } },
          },
        });
        return send({ id: msg.id, result: { stopReason: 'end_turn' } });
      }
      const echo = text.match(/^echo-env (\S+)$/);
      if (echo) {
        const value = process.env[echo[1]];
        send({
          method: 'session/update',
          params: {
            sessionId: SESSION,
            update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: `token ${value}` } },
          },
        });
        return send({ id: msg.id, error: { code: -32000, message: `rejected credential ${value}`, data: { credential: value } } });
      }
      // The user's message is the last block: a first turn's notices and
      // skills catalog are blocks before it.
      const message = promptText({ prompt: (msg.params?.prompt ?? []).slice(-1) })
        .replace(/^\[Role Reminder: [\s\S]*?\]\n\n/, '');
      const directive = message.match(/^@([a-z-]+)(?: [^\n]*)?$/)?.[1];
      if (directive && !['block', 'block-slow-cancel', 'slow', 'many', 'spawn-exit', 'usage'].includes(directive)) {
        return send({ id: msg.id, error: { code: -32602, message: `unknown directive @${directive}` } });
      }
      if (directive === 'many') {
        for (let i = 0; i < 200; i++) {
          send({
            method: 'session/update',
            params: {
              sessionId: SESSION,
              update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: `chunk ${i}` } },
            },
          });
        }
      }
      if (directive === 'spawn-exit') {
        const late = spawn('sleep', ['300'], { stdio: 'ignore', detached: true });
        fs.writeFileSync('late-helper.pid', String(late.pid));
        send({ id: msg.id, result: { stopReason: 'end_turn' } });
        process.exit(0);
      }
      // Only the exact prompt: a wake message such as a script monitor's
      // "… exited with code 0" must not end the provider.
      if (text === 'exit') {
        send({ id: msg.id, result: { stopReason: 'end_turn' } });
        setTimeout(() => process.exit(0), 50);
        return;
      }
      if (directive === 'block' || directive === 'block-slow-cancel') {
        parked.push({ id: msg.id, delayMs: directive === 'block-slow-cancel' ? 1500 : 0 });
        return;
      }
      if (concurrentTurn) {
        await new Promise((resolve) => setTimeout(resolve, 40));
        send({
          method: 'session/update',
          params: {
            sessionId: currentSession ?? SESSION,
            update: {
              sessionUpdate: 'agent_message_chunk',
              content: { type: 'text', text: `CONCURRENT_STEERED:${text}` },
            },
          },
        });
        return send({ id: msg.id, result: { stopReason: 'end_turn' } });
      }
      if (directive === 'usage') {
        return send({
          id: msg.id,
          result: {
            stopReason: 'end_turn',
            usage: { totalTokens: 128, inputTokens: 100, outputTokens: 20, cachedReadTokens: 5, thoughtTokens: 3 },
            _meta: { probe: 'usage-meta' },
          },
        });
      }
      if (directive === 'slow') await new Promise((resolve) => setTimeout(resolve, 300));
      return send({ id: msg.id, result: { stopReason: 'end_turn' } });
    }
    default:
      return send({ id: msg.id, error: { code: -32601, message: 'method not found' } });
  }
});
