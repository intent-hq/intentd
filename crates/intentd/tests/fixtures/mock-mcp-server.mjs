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
const EVENTS_MODE = process.argv.includes('--events');
const MODERN_VERSION = '2026-07-28';
const META_PROTOCOL_VERSION = 'io.modelcontextprotocol/protocolVersion';
const META_SERVER_INFO = 'io.modelcontextprotocol/serverInfo';
const META_SUBSCRIPTION_ID = 'io.modelcontextprotocol/subscriptionId';
const EVENTS_EXT_ID = 'io.modelcontextprotocol/events';

const MODERN_EVENTS = [
  {
    name: 'turn.ready',
    title: 'Turn Ready',
    description: 'Fires when a turn is ready',
    delivery: ['push', 'poll'],
    inputSchema: {
      $schema: 'https://json-schema.org/draft/2020-12/schema',
      type: 'object',
      properties: {
        room_id: { type: 'string', 'x-mcp-header': 'Room' },
      },
    },
    payloadSchema: {
      type: 'object',
      properties: { message: { type: 'string' } },
    },
  },
  {
    name: 'poll.only',
    title: 'Poll Only Event',
    description: 'Event supporting poll delivery only',
    delivery: ['poll'],
    inputSchema: {
      $schema: 'https://json-schema.org/draft/2020-12/schema',
      type: 'object',
      properties: {
        topic: { type: 'string' },
      },
    },
    payloadSchema: {
      type: 'object',
      properties: { note: { type: 'string' } },
    },
  },
];

let eventSeq = 0;
const eventLog = [];
let accessRevoked = false;
let lastElicitRpcId = null;
const eventStreams = new Set(); // { res, eventName, subId }

function pushEventToStreams(occurrence) {
  for (const stream of eventStreams) {
    if (stream.eventName !== occurrence.name) continue;
    const note = {
      jsonrpc: '2.0',
      method: 'notifications/events/event',
      params: {
        ...occurrence,
        _meta: { [META_SUBSCRIPTION_ID]: stream.subId },
      },
    };
    try {
      stream.res.write(`data: ${JSON.stringify(note)}\n\n`);
    } catch {
      eventStreams.delete(stream);
    }
  }
}

function terminateAllEventStreams() {
  for (const stream of eventStreams) {
    const note = {
      jsonrpc: '2.0',
      method: 'notifications/events/terminated',
      params: {
        error: { code: -32024, message: 'Forbidden', data: { reason: 'Access revoked' } },
        _meta: { [META_SUBSCRIPTION_ID]: stream.subId },
      },
    };
    try {
      stream.res.write(`data: ${JSON.stringify(note)}\n\n`);
      stream.res.end();
    } catch {
      // ignore
    }
  }
  eventStreams.clear();
}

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
    case 'server/discover': {
      const capabilities = { tools: { listChanged: true } };
      if (EVENTS_MODE) {
        capabilities.extensions = { [EVENTS_EXT_ID]: { listChanged: true } };
      }
      return {
        jsonrpc: '2.0',
        id: msg.id,
        result: {
          resultType: 'complete',
          supportedVersions: [MODERN_VERSION],
          capabilities,
          _meta: modernMeta(),
          ttlMs: 60000,
          cacheScope: 'public',
        },
      };
    }
    case 'events/list': {
      if (!EVENTS_MODE) {
        return {
          jsonrpc: '2.0',
          id: msg.id,
          error: { code: -32601, message: 'Events extension not enabled' },
        };
      }
      if (headers && headers['mcp-method'] !== 'events/list') {
        return {
          jsonrpc: '2.0',
          id: msg.id,
          error: { code: -32020, message: 'Missing Mcp-Method header' },
        };
      }
      return {
        jsonrpc: '2.0',
        id: msg.id,
        result: {
          resultType: 'complete',
          events: MODERN_EVENTS,
          _meta: modernMeta(),
          ttlMs: 60000,
          cacheScope: 'public',
        },
      };
    }
    case 'events/poll': {
      if (!EVENTS_MODE) {
        return {
          jsonrpc: '2.0',
          id: msg.id,
          error: { code: -32601, message: 'Events extension not enabled' },
        };
      }
      if (accessRevoked) {
        return {
          jsonrpc: '2.0',
          id: msg.id,
          error: { code: -32024, message: 'Forbidden', data: { reason: 'Access revoked' } },
        };
      }
      const eventName = msg.params?.name ?? '';
      if (headers && (headers['mcp-method'] !== 'events/poll' || headers['mcp-name'] !== eventName)) {
        return {
          jsonrpc: '2.0',
          id: msg.id,
          error: { code: -32020, message: 'Header mismatch for events/poll' },
        };
      }
      const reqCursor = msg.params?.cursor ?? null;
      const afterSeq = reqCursor && reqCursor.startsWith('c-') ? Number(reqCursor.slice(2)) : null;
      const matched =
        afterSeq === null
          ? []
          : eventLog.filter((e) => e.name === eventName && e.seq > afterSeq);
      const nextCursor = `c-${eventSeq}`;
      return {
        jsonrpc: '2.0',
        id: msg.id,
        result: {
          resultType: 'complete',
          events: matched.map(({ seq: _seq, ...occ }) => occ),
          cursor: nextCursor,
          truncated: false,
          hasMore: false,
          nextPollMs: 1000,
          _meta: modernMeta(),
        },
      };
    }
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
      if (name === 'emit_event' && EVENTS_MODE) {
        eventSeq += 1;
        const evName = msg.params?.arguments?.eventName ?? 'turn.ready';
        const evId = msg.params?.arguments?.eventId ?? `evt-${eventSeq}`;
        const evData = msg.params?.arguments?.data ?? {};
        const occurrence = {
          eventId: evId,
          name: evName,
          timestamp: new Date().toISOString(),
          data: evData,
          cursor: `c-${eventSeq}`,
        };
        eventLog.push({ seq: eventSeq, ...occurrence });
        pushEventToStreams(occurrence);
        return {
          jsonrpc: '2.0',
          id: msg.id,
          result: {
            resultType: 'complete',
            content: [{ type: 'text', text: `emitted:${evId}` }],
            _meta: modernMeta(),
          },
        };
      }
      if (name === 'revoke_access' && EVENTS_MODE) {
        accessRevoked = true;
        terminateAllEventStreams();
        return {
          jsonrpc: '2.0',
          id: msg.id,
          result: {
            resultType: 'complete',
            content: [{ type: 'text', text: 'revoked' }],
            _meta: modernMeta(),
          },
        };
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
      if (name === 'elicit_confirm') {
        const caps = msg.params?._meta?.['io.modelcontextprotocol/clientCapabilities'] ?? {};
        if (!caps.elicitation) {
          return {
            jsonrpc: '2.0',
            id: msg.id,
            error: { code: -32021, message: 'Client does not advertise elicitation capability' },
          };
        }
        const responses = msg.params?.inputResponses;
        if (!responses) {
          lastElicitRpcId = msg.id;
          return {
            jsonrpc: '2.0',
            id: msg.id,
            result: {
              resultType: 'input_required',
              requestState: 'mrtr-state-round-1',
              inputRequests: {
                user_code: {
                  method: 'elicitation/create',
                  params: {
                    mode: 'form',
                    message: 'Enter confirmation code',
                    requestedSchema: {
                      type: 'object',
                      properties: { code: { type: 'string' } },
                      required: ['code'],
                    },
                  },
                },
              },
              _meta: modernMeta(),
            },
          };
        }
        const stateOk = msg.params?.requestState === 'mrtr-state-round-1';
        const freshId = lastElicitRpcId !== null && msg.id !== lastElicitRpcId;
        const ans = responses.user_code ?? {};
        const code = ans.content?.code ?? '';
        return {
          jsonrpc: '2.0',
          id: msg.id,
          result: {
            resultType: 'complete',
            content: [
              {
                type: 'text',
                text: `confirmed:${ans.action ?? 'none'}:${code}:state=${stateOk}:freshId=${freshId}`,
              },
            ],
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
      if (
        MODERN_MODE &&
        process.env.MOCK_MCP_STEPUP_SCOPES &&
        msg.method === 'tools/call' &&
        msg.params?.name === 'need_scope'
      ) {
        res
          .writeHead(403, {
            'www-authenticate': `Bearer error="insufficient_scope", scope="${process.env.MOCK_MCP_STEPUP_SCOPES}"`,
          })
          .end();
        return;
      }
      if (MODERN_MODE && EVENTS_MODE && msg.method === 'events/stream') {
        const eventName = msg.params?.name ?? '';
        const subId = msg.id ?? 1;
        if (accessRevoked) {
          res
            .writeHead(200, { 'content-type': 'application/json' })
            .end(
              JSON.stringify({
                jsonrpc: '2.0',
                id: subId,
                error: { code: -32024, message: 'Forbidden', data: { reason: 'Access revoked' } },
              }),
            );
          return;
        }
        if (
          req.headers['mcp-method'] !== 'events/stream' ||
          req.headers['mcp-name'] !== eventName
        ) {
          res
            .writeHead(400, { 'content-type': 'application/json' })
            .end(
              JSON.stringify({
                jsonrpc: '2.0',
                id: subId,
                error: { code: -32020, message: 'Header mismatch for events/stream' },
              }),
            );
          return;
        }
        const roomId = msg.params?.arguments?.room_id;
        if (eventName === 'turn.ready' && roomId !== undefined && req.headers['mcp-param-room'] !== roomId) {
          res
            .writeHead(400, { 'content-type': 'application/json' })
            .end(
              JSON.stringify({
                jsonrpc: '2.0',
                id: subId,
                error: { code: -32020, message: 'Missing or invalid Mcp-Param-Room header' },
              }),
            );
          return;
        }
        res.writeHead(200, {
          'content-type': 'text/event-stream',
          'cache-control': 'no-cache',
          connection: 'keep-alive',
        });
        const reqCursor = msg.params?.cursor ?? null;
        const afterSeq = reqCursor && reqCursor.startsWith('c-') ? Number(reqCursor.slice(2)) : null;
        const startCursor = afterSeq === null ? `c-${eventSeq}` : reqCursor;
        res.write(
          `data: ${JSON.stringify({
            jsonrpc: '2.0',
            method: 'notifications/events/active',
            params: {
              cursor: startCursor,
              truncated: false,
              heartbeatMs: 5000,
              _meta: { [META_SUBSCRIPTION_ID]: subId },
            },
          })}\n\n`,
        );
        if (afterSeq !== null) {
          // Replay events >= afterSeq so reconnect/dedup tests verify duplicate suppression AND new delivery!
          for (const entry of eventLog) {
            if (entry.name === eventName && entry.seq >= afterSeq) {
              const { seq: _seq, ...occ } = entry;
              res.write(
                `data: ${JSON.stringify({
                  jsonrpc: '2.0',
                  method: 'notifications/events/event',
                  params: {
                    ...occ,
                    _meta: { [META_SUBSCRIPTION_ID]: subId },
                  },
                })}\n\n`,
              );
            }
          }
        }
        const entry = { res, eventName, subId };
        eventStreams.add(entry);
        res.on('close', () => {
          eventStreams.delete(entry);
        });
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
        res.on('close', () => {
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
