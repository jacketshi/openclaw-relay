const express = require('express');
const { WebSocketServer } = require('ws');
const cors = require('cors');
const http = require('http');

const app = express();
app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 8080;
const GATEWAY_URL = process.env.GATEWAY_URL || 'ws://101.33.33.190:30946/';
const GATEWAY_TOKEN = process.env.GATEWAY_TOKEN || '923e2977994c51439eaa351a401f0739b97236fe78a9b538';
const SESSION_ID = process.env.SESSION_ID || 'f0f3d76e-9714-434c-88a4-4cca85792d81';

// ── WebSocket to gateway ───────────────────────────────────────────────────
let gatewayWs = null;
let gatewayReady = false;
let pendingRequests = new Map();
let reqIdCounter = 1;
let reconnectTimer = null;

function connectGateway() {
  if (gatewayWs && gatewayWs.readyState === 1) return;

  console.log('[gateway] connecting to', GATEWAY_URL);
  gatewayWs = new WebSocket(GATEWAY_URL);

  gatewayWs.on('open', () => {
    console.log('[gateway] connected, sending connect req...');
    const connectReq = {
      type: 'req',
      id: 'connect-' + (reqIdCounter++),
      method: 'connect',
      params: {
        minProtocol: 3,
        maxProtocol: 3,
        client: { id: 'cli', version: '1.0', platform: 'linux', mode: 'cli' },
        role: 'operator',
        scopes: ['operator.read', 'operator.write', 'operator.talk.secrets'],
        auth: { token: GATEWAY_TOKEN },
        locale: 'zh-CN',
        userAgent: 'openclaw-relay/1.0'
      }
    };
    gatewayWs.send(JSON.stringify(connectReq));
  });

  gatewayWs.on('message', (data) => {
    try {
      const msg = JSON.parse(data.toString());
      handleGatewayMessage(msg);
    } catch (e) {
      console.error('[gateway] parse error:', e.message);
    }
  });

  gatewayWs.on('close', (code, reason) => {
    console.log('[gateway] closed:', code, reason.toString());
    gatewayReady = false;
    gatewayWs = null;
    // Auto reconnect after 3s
    clearTimeout(reconnectTimer);
    reconnectTimer = setTimeout(connectGateway, 3000);
  });

  gatewayWs.on('error', (err) => {
    console.error('[gateway] error:', err.message);
  });
}

function handleGatewayMessage(msg) {
  // Resolve pending request
  if (msg.type === 'res' && msg.id) {
    const resolve = pendingRequests.get(msg.id);
    if (resolve) {
      pendingRequests.delete(msg.id);
      resolve(msg);
    }
    // Also emit on the broadcast channel
    emitToClient(msg);
    return;
  }

  // Forward all events to all connected HTTP clients via broadcast
  if (msg.type === 'event') {
    emitToClient(msg);
  }
}

function sendGatewayRequest(method, params, timeoutMs = 10000) {
  return new Promise((resolve, reject) => {
    if (!gatewayWs || gatewayWs.readyState !== 1 || !gatewayReady) {
      reject(new Error('gateway not ready'));
      return;
    }
    const id = 'relay-' + (reqIdCounter++);
    const req = { type: 'req', id, method, params };
    pendingRequests.set(id, resolve);
    gatewayWs.send(JSON.stringify(req));
    setTimeout(() => {
      if (pendingRequests.has(id)) {
        pendingRequests.delete(id);
        reject(new Error('gateway request timeout: ' + method));
      }
    }, timeoutMs);
  });
}

// ── In-memory event queue for SSE ──────────────────────────────────────────
let clientResolvers = [];
let eventBuffer = [];
const MAX_BUFFER = 50;

function emitToClient(msg) {
  eventBuffer.push({ t: Date.now(), msg });
  if (eventBuffer.length > MAX_BUFFER) eventBuffer.shift();
  const resolvers = clientResolvers.splice(0);
  resolvers.forEach(r => r(msg));
}

// ── SSE endpoint for AI chat frontend ──────────────────────────────────────
app.get('/events', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  // Send recent buffer
  eventBuffer.forEach(e => {
    res.write('data: ' + JSON.stringify(e.msg) + '\n\n');
  });

  const resolver = (msg) => {
    res.write('data: ' + JSON.stringify(msg) + '\n\n');
  };
  clientResolvers.push(resolver);

  req.on('close', () => {
    clientResolvers = clientResolvers.filter(r => r !== resolver);
  });
});

// ── HTTP → Gateway relay ────────────────────────────────────────────────────
// POST /chat  { message: "..." }  →  send to WeChat AI session
app.post('/chat', async (req, res) => {
  const { message } = req.body;
  if (!message) return res.status(400).json({ error: 'message required' });

  if (!gatewayWs || gatewayWs.readyState !== 1 || !gatewayReady) {
    return res.status(503).json({ error: 'gateway not connected, please retry' });
  }

  try {
    // 1. Join session
    await sendGatewayRequest('session.join', { sessionId: SESSION_ID });

    // 2. Send message
    const sendRes = await sendGatewayRequest('message.send', {
      sessionId: SESSION_ID,
      content: message,
      type: 'text'
    });

    res.json({ ok: true, payload: sendRes.payload || {} });
  } catch (err) {
    console.error('[/chat] error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// GET /status
app.get('/status', (req, res) => {
  res.json({
    gateway: gatewayWs ? gatewayWs.readyState === 1 : false,
    authenticated: gatewayReady,
    buffer: eventBuffer.length
  });
});

// ── Start ────────────────────────────────────────────────────────────────────
connectGateway();

const server = app.listen(PORT, '0.0.0.0', () => {
  console.log(`[relay] listening on port ${PORT}`);
});
