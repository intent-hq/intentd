#!/usr/bin/env node
// Minimal mock MCP server for the `mcp.servers.*` UDS integration tests
// (PROTOCOL §5.22 / §18.3). Two modes:
//
// Default (stdio): newline-delimited JSON-RPC over stdio:
//   - `initialize`               → capability/serverInfo result
//   - `notifications/initialized`→ ignored (notification, no id)
//   - `tools/list`               → two tools (so toolCount == 2)
//   - `tools/call`               → text content `<name>:<args.input>` (echoes
//                                  the requested tool + input deterministically);
//                                  the unlisted `whoami` answers its pid, its
//                                  $MOCK_MCP_SECRET and `args.input` as JSON
//   - `ping`                     → empty result (health check)
// Any other request id gets an empty result. Notifications are never answered.
//
// `--http`: MCP streamable-HTTP transport on 127.0.0.1 (ephemeral port). Every
// POSTed JSON-RPC request is answered with a plain JSON body via the same
// dispatch; notifications get 202. The bound port is announced on stdout as
// `PORT=<n>` so the harness can read it. With `--log-auth`, each POST also
// logs its Authorization header as `AUTH=<value|none>` so tests can assert
// the exact bearer token that crossed the wire.
//
// `--modern`: MCP 2026-07-28 stateless mode (works with both stdio and `--http`).
//   - `server/discover`          → `supportedVersions: ['2026-07-28']`, `tools.listChanged: true`
//   - `tools/list`               → paginated across empty-string cursor `""` (2 tools: `echo`, `reverse`
//                                  with `x-mcp-header` `tenant` and JSON Schema 2020-12); grows to 3
//                                  after `tools/call` on `add_tool`
//   - `tools/call`               → checks `Mcp-Method`/`Mcp-Name` on HTTP, checks `Mcp-Param-Tenant`
//                                  for `reverse` (returning `-32020` on mismatch), returns non-object
//                                  `structuredContent`; `add_tool` adds `extra` and pushes
//                                  `notifications/tools/list_changed` on open `subscriptions/listen`
//   - `subscriptions/listen`     → holds SSE (HTTP) or pending request (stdio) and emits `list_changed`
//   - `ping`                     → returns `-32601` (removed in 2026-07-28)
//
// `--token`: mock OAuth token endpoint (RFC 6749 §6 refresh grant) on
// 127.0.0.1 (ephemeral port, announced as `PORT=<n>`). Every POST logs
// `HIT=<n> BODY=<form body>` and answers 200 with a fresh
// `refreshed-token-<n>` bag (lowercase `bearer`, `expires_in` 3600, rotated
// refresh token), so a test can count refreshes and assert the grant fields.

import { createInterface } from 'node:readline';
import { createServer } from 'node:http';

const MODERN_MODE = process.argv.includes('--modern');
const MODERN_VERSION = '2026-07-28';
const META_PROTOCOL_VERSION = 'io.modelcontextprotocol/protocolVersion';
const META_SERVER_INFO = 'io.modelcontextprotocol/serverInfo';

const TOOLS = [
  { name: 'echo', description: 'Echo back input', inputSchema: { type: 'object' } },
  { name: 'reverse', description: 'Reverse a string', inputSchema: { type: 'object' } },
];

const MODERN_TOOLS_PAGE1 = [
  {
    name: 'echo',
    description: 'Echo back input',
    inputSchema: {
      $schema: 'https://json-schema.org/draft/2020-12/schema',
      type: 'object',
      properties: { input: { type: 'string' } },
    },
  },
];

const MODERN_TOOLS_PAGE2 = [
  {
    name: 'reverse',
    description: 'Reverse a string',
    inputSchema: {
      $schema: 'https://json-schema.org/draft/2020-12/schema',
      type: 'object',
      properties: {
        input: { type: 'string' },
        tenant: { type: 'string', 'x-mcp-header': 'Tenant' },
      },
    },
  },
];

let extraToolAdded = false;
const sseSubscribers = new Set();
let stdioNotify = null;

function broadcastToolsChanged() {
  const note = {
    jsonrpc: '2.0',
    method: 'notifications/tools/list_changed',
    params: {},
  };
  if (stdioNotify) {
    stdioNotify(note);
  }
  const frame = `data: ${JSON.stringify(note)}\n\n`;
  for (const res of sseSubscribers) {
    try {
      res.write(frame);
    } catch {
      sseSubscribers.delete(res);
    }
  }
}

function modernMeta() {
  return { [META_SERVER_INFO]: { name: 'mock-modern-mcp', version: '1.0.0' } };
}

function respondModern(msg, headers = null) {
  if (msg.id === undefined || msg.id === null) {
    return null;
  }
  const reqVer = msg.params?._meta?.[META_PROTOCOL_VERSION];
  if (msg.method !== 'server/discover' && reqVer && reqVer !== MODERN_VERSION) {
    return {
      jsonrpc: '2.0',
      id: msg.id,
      error: {
        code: -32022,
        message: 'Unsupported protocol version',
        data: { supported: [MODERN_VERSION], requested: reqVer },
      },
    };
  }
  switch (msg.method) {
    case 'server/discover':
      return {
        jsonrpc: '2.0',
        id: msg.id,
        result: {
          resultType: 'complete',
          supportedVersions: [MODERN_VERSION],
          capabilities: { tools: { listChanged: true } },
          _meta: modernMeta(),
          ttlMs: 60000,
          cacheScope: 'public',
        },
      };
    case 'tools/list': {
      if (headers && headers['mcp-method'] !== 'tools/list') {
        return {
          jsonrpc: '2.0',
          id: msg.id,
          error: { code: -32020, message: 'Missing or invalid Mcp-Method header' },
        };
      }
      const hasCursor = msg.params && Object.prototype.hasOwnProperty.call(msg.params, 'cursor');
      if (!hasCursor) {
        return {
          jsonrpc: '2.0',
          id: msg.id,
          result: {
            resultType: 'complete',
            tools: MODERN_TOOLS_PAGE1,
            nextCursor: '',
            _meta: modernMeta(),
            ttlMs: 60000,
            cacheScope: 'public',
          },
        };
      }
      const page2 = [...MODERN_TOOLS_PAGE2];
      if (extraToolAdded) {
        page2.push({
          name: 'extra',
          description: 'Added dynamically',
          inputSchema: { type: 'object' },
        });
      }
      return {
        jsonrpc: '2.0',
        id: msg.id,
        result: {
          resultType: 'complete',
          tools: page2,
          _meta: modernMeta(),
          ttlMs: 60000,
          cacheScope: 'public',
        },
      };
    }
    case 'tools/call': {
      const name = msg.params?.name ?? 'unknown';
      if (headers) {
        if (headers['mcp-method'] !== 'tools/call' || headers['mcp-name'] !== name) {
          return {
            jsonrpc: '2.0',
            id: msg.id,
            error: { code: -32020, message: 'Header mismatch for tools/call' },
          };
        }
      }
      if (name === 'add_tool') {
        extraToolAdded = true;
        broadcastToolsChanged();
        return {
          jsonrpc: '2.0',
          id: msg.id,
          result: {
            resultType: 'complete',
            content: [{ type: 'text', text: 'added' }],
            structuredContent: true,
            _meta: modernMeta(),
          },
        };
      }
      if (name === 'reverse') {
        const tenant = msg.params?.arguments?.tenant;
        if (headers && tenant !== undefined && !headers['mcp-param-tenant']) {
          return {
            jsonrpc: '2.0',
            id: msg.id,
            error: { code: -32020, message: 'Missing Mcp-Param-Tenant header' },
          };
        }
        const input = msg.params?.arguments?.input ?? '';
        const headerVal = headers?.['mcp-param-tenant'] ?? tenant ?? '';
        return {
          jsonrpc: '2.0',
          id: msg.id,
          result: {
            resultType: 'complete',
            content: [{ type: 'text', text: `reverse:${input}:${headerVal}` }],
            structuredContent: ['rev', input],
            _meta: modernMeta(),
          },
        };
      }
      const input = msg.params?.arguments?.input ?? '';
      return {
        jsonrpc: '2.0',
        id: msg.id,
        result: {
          resultType: 'complete',
          content: [{ type: 'text', text: `${name}:${input}` }],
          structuredContent: 42,
          _meta: modernMeta(),
        },
      };
    }
    case 'ping':
      return {
        jsonrpc: '2.0',
        id: msg.id,
        error: { code: -32601, message: 'ping removed in 2026-07-28' },
      };
    default:
      return {
        jsonrpc: '2.0',
        id: msg.id,
        error: { code: -32601, message: `Method not found: ${msg.method}` },
      };
  }
}

// The JSON-RPC response for a request `msg`, or null for notifications.
function respond(msg, headers = null) {
  if (MODERN_MODE) {
    return respondModern(msg, headers);
  }
  if (msg.id === undefined || msg.id === null) {
    return null;
  }
  switch (msg.method) {
    case 'initialize':
      return {
        jsonrpc: '2.0',
        id: msg.id,
        result: {
          protocolVersion: '2024-11-05',
          capabilities: { tools: {} },
          serverInfo: { name: 'mock-mcp-server', version: '0.0.0' },
        },
      };
    case 'tools/list':
      return { jsonrpc: '2.0', id: msg.id, result: { tools: TOOLS } };
    case 'tools/call': {
      const name = msg.params?.name ?? 'unknown';
      // Unlisted: who runs this server, for the remote-agent proxy tests.
      if (name === 'whoami') {
        return {
          jsonrpc: '2.0',
          id: msg.id,
          result: {
            content: [
              {
                type: 'text',
                text: JSON.stringify({ pid: process.pid, secret: process.env.MOCK_MCP_SECRET ?? null, input: msg.params?.arguments?.input ?? null }),
              },
            ],
          },
        };
      }
      const input = msg.params?.arguments?.input ?? '';
      return {
        jsonrpc: '2.0',
        id: msg.id,
        result: { content: [{ type: 'text', text: `${name}:${input}` }] },
      };
    }
    case 'ping':
      return { jsonrpc: '2.0', id: msg.id, result: {} };
    default:
      return { jsonrpc: '2.0', id: msg.id, result: {} };
  }
}

function runStdio() {
  let activeSubId = null;
  stdioNotify = (note) => {
    const out =
      activeSubId !== null
        ? {
            ...note,
            params: {
              ...(note.params ?? {}),
              _meta: { 'io.modelcontextprotocol/subscriptionId': activeSubId },
            },
          }
        : note;
    process.stdout.write(JSON.stringify(out) + '\n');
  };
  const rl = createInterface({ input: process.stdin });
  rl.on('line', (line) => {
    const trimmed = line.trim();
    if (!trimmed) {
      return;
    }
    let msg;
    try {
      msg = JSON.parse(trimmed);
    } catch {
      return;
    }
    if (MODERN_MODE && msg.method === 'subscriptions/listen' && msg.id !== undefined) {
      activeSubId = msg.id;
      process.stdout.write(
        JSON.stringify({
          jsonrpc: '2.0',
          method: 'notifications/subscriptions/acknowledged',
          params: {
            _meta: { 'io.modelcontextprotocol/subscriptionId': activeSubId },
          },
        }) + '\n',
      );
      return;
    }
    if (
      MODERN_MODE &&
      msg.method === 'notifications/cancelled' &&
      activeSubId !== null &&
      msg.params?.requestId === activeSubId
    ) {
      activeSubId = null;
      return;
    }
    const reply = respond(msg);
    if (reply) {
      process.stdout.write(JSON.stringify(reply) + '\n');
    }
  });
}

function runHttp() {
  const logAuth = process.argv.includes('--log-auth');
  const requiredAuth = process.env.MOCK_MCP_REQUIRED_AUTH;
  const server = createServer((req, res) => {
    if (req.method === 'DELETE') {
      res.writeHead(204).end();
      return;
    }
    if (logAuth && req.method === 'POST') {
      process.stdout.write(`AUTH=${req.headers.authorization ?? 'none'}\n`);
    }
    if (requiredAuth && req.headers.authorization !== requiredAuth) {
      res.writeHead(401).end();
      return;
    }
    let body = '';
    req.on('data', (chunk) => (body += chunk));
    req.on('end', () => {
      let msg;
      try {
        msg = JSON.parse(body);
      } catch {
        res.writeHead(400).end();
        return;
      }
      if (MODERN_MODE && msg.method === 'subscriptions/listen') {
        res.writeHead(200, {
          'content-type': 'text/event-stream',
          'cache-control': 'no-cache',
          connection: 'keep-alive',
        });
        res.write(': keepalive\n\n');
        res.write(
          `data: ${JSON.stringify({
            jsonrpc: '2.0',
            method: 'notifications/subscriptions/acknowledged',
            params: {
              _meta: { 'io.modelcontextprotocol/subscriptionId': msg.id ?? 1 },
            },
          })}\n\n`,
        );
        sseSubscribers.add(res);
        req.on('close', () => {
          sseSubscribers.delete(res);
        });
        return;
      }
      const reply = respond(msg, req.headers);
      if (!reply) {
        res.writeHead(202).end();
        return;
      }
      const payload = JSON.stringify(reply);
      const resHeaders = { 'content-type': 'application/json' };
      if (!MODERN_MODE) {
        resHeaders['mcp-session-id'] = 'mock-session';
      }
      res.writeHead(200, resHeaders).end(payload);
    });
  });
  server.listen(0, '127.0.0.1', () => {
    process.stdout.write(`PORT=${server.address().port}\n`);
  });
}

function runToken() {
  let hits = 0;
  const server = createServer((req, res) => {
    let body = '';
    req.on('data', (chunk) => (body += chunk));
    req.on('end', () => {
      hits += 1;
      process.stdout.write(`HIT=${hits} BODY=${body}\n`);
      const payload = JSON.stringify({
        access_token: `refreshed-token-${hits}`,
        token_type: 'bearer',
        expires_in: 3600,
        refresh_token: `rotated-refresh-${hits}`,
      });
      res.writeHead(200, { 'content-type': 'application/json' }).end(payload);
    });
  });
  server.listen(0, '127.0.0.1', () => {
    process.stdout.write(`PORT=${server.address().port}\n`);
  });
}

if (process.argv.includes('--token')) {
  runToken();
} else if (process.argv.includes('--http')) {
  runHttp();
} else {
  runStdio();
}
