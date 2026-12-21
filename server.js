'use strict';

const http = require('node:http');
const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');
const admin = require('firebase-admin');
const { getFirestore } = require('firebase-admin/firestore');

if (!process.env.FIREBASE_SERVICE_ACCOUNT_JSON) {
  throw new Error('FIREBASE_SERVICE_ACCOUNT_JSON is required. Keep it on the server only.');
}
const serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT_JSON);
admin.initializeApp({ credential: admin.credential.cert(serviceAccount) });
const FIRESTORE_DATABASE_ID = process.env.FIRESTORE_DATABASE_ID || 'ai-studio-android-readtoge-de315829-5c9c-4f92-8dc0-6d71d0228c93';
const db = getFirestore(admin.app(), FIRESTORE_DATABASE_ID);

const PORT = Number(process.env.PORT || 8080);
const APP_ID = 'huddle';
const MAX_PAYLOAD = 32 * 1024;
const MAX_CLIENTS_PER_ROOM = 30;
const MAX_MESSAGES_PER_10_SECONDS = 80;
const ALLOWED_EVENTS = new Set([
  'chat_message', 'browser_nav', 'browser_scroll', 'browser_mode',
  'control_change', 'reaction', 'webrtc_signal'
]);
const rooms = new Map();

const app = express();
app.disable('x-powered-by');
app.get('/health', (_req, res) => res.status(200).json({ ok: true, service: 'huddle-relay', version: 1 }));
const server = http.createServer(app);
const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_PAYLOAD, perMessageDeflate: false });

function reject(socket, status, message) {
  if (socket.destroyed) return;
  socket.write(`HTTP/1.1 ${status} ${message}\r\nConnection: close\r\n\r\n`);
  socket.destroy();
}

server.on('upgrade', async (req, socket, head) => {
  try {
    const url = new URL(req.url, 'http://localhost');
    if (url.searchParams.get('app') !== APP_ID) return reject(socket, 400, 'Bad Request');
    const channel = decodeURIComponent(url.pathname.slice(1));
    const match = /^huddle:v1:room:([A-Z0-9]{6})$/.exec(channel);
    if (!match) return reject(socket, 404, 'Not Found');
    const authHeader = req.headers.authorization || '';
    const token = authHeader.startsWith('Bearer ') ? authHeader.slice(7) : '';
    if (!token) return reject(socket, 401, 'Unauthorized');
    const decoded = await admin.auth().verifyIdToken(token, true);
    const roomCode = match[1];
    const roomSnap = await db.collection('rooms').doc(roomCode).get();
    if (!roomSnap.exists) return reject(socket, 403, 'Forbidden');
    const room = roomSnap.data() || {};
    const members = Array.isArray(room.memberUids) ? room.memberUids : [];
    if (room.status !== 'active' || !members.includes(decoded.uid)) return reject(socket, 403, 'Forbidden');
    const current = rooms.get(channel);
    if (current && current.size >= MAX_CLIENTS_PER_ROOM) return reject(socket, 429, 'Too Many Connections');
    wss.handleUpgrade(req, socket, head, (ws) => {
      ws.huddleUid = decoded.uid;
      ws.huddleChannel = channel;
      ws.huddleRoomCode = roomCode;
      ws.messageWindowStart = Date.now();
      ws.messageCount = 0;
      if (!rooms.has(channel)) rooms.set(channel, new Set());
      rooms.get(channel).add(ws);
      ws.on('message', (raw) => onMessage(ws, raw));
      ws.on('close', () => removeClient(ws));
      ws.on('error', () => removeClient(ws));
      ws.send(JSON.stringify({ app: APP_ID, type: 'ready' }));
    });
  } catch (err) {
    const isAuthError = typeof err.code === 'string' && err.code.startsWith('auth/');
    reject(socket, isAuthError ? 401 : 403, isAuthError ? 'Unauthorized' : 'Forbidden');
  }
});

function removeClient(ws) {
  const set = rooms.get(ws.huddleChannel);
  if (!set) return;
  set.delete(ws);
  if (set.size === 0) rooms.delete(ws.huddleChannel);
}

function onMessage(ws, raw) {
  const now = Date.now();
  if (now - ws.messageWindowStart >= 10_000) {
    ws.messageWindowStart = now;
    ws.messageCount = 0;
  }
  ws.messageCount += 1;
  if (ws.messageCount > MAX_MESSAGES_PER_10_SECONDS) {
    ws.close(1008, 'Rate limit exceeded');
    return;
  }
  let msg;
  try { msg = JSON.parse(raw.toString()); } catch { return; }
  if (!msg || msg.app !== APP_ID) return;
  if (msg.type === 'ping') {
    if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify({ app: APP_ID, type: 'pong' }));
    return;
  }
  if (msg.channel !== ws.huddleChannel || !ALLOWED_EVENTS.has(msg.event)) return;
  if (!msg.payload || typeof msg.payload !== 'object' || Array.isArray(msg.payload)) return;
  const payload = { ...msg.payload, senderId: ws.huddleUid };
  if (msg.event === 'chat_message') {
    if (payload.roomCode !== ws.huddleRoomCode || typeof payload.text !== 'string' || !payload.text.trim()) return;
    payload.text = payload.text.slice(0, 500);
    payload.senderName = String(payload.senderName || 'Member').slice(0, 40);
    payload.senderAvatar = String(payload.senderAvatar || '').slice(0, 1000);
  }
  if (msg.event === 'browser_nav') {
    if (typeof payload.url !== 'string' || !/^https?:\/\//i.test(payload.url)) return;
    payload.url = payload.url.slice(0, 1000);
    payload.title = String(payload.title || '').slice(0, 160);
  }
  if (msg.event === 'browser_scroll') {
    payload.scrollRatio = Math.max(0, Math.min(1, Number(payload.scrollRatio) || 0));
    payload.scrollY = Math.max(0, Math.min(10_000_000, Number(payload.scrollY) || 0));
  }
  if (msg.event === 'webrtc_signal') {
    if (typeof payload.targetUid !== 'string' || payload.targetUid.length > 128) return;
    if (typeof payload.payload !== 'string' || payload.payload.length > 16_000) return;
    if (!['offer', 'answer', 'ice', 'leave'].includes(payload.signalType)) return;
  }
  const outgoing = JSON.stringify({ app: APP_ID, channel: ws.huddleChannel, senderId: ws.huddleUid, event: msg.event, payload });
  for (const peer of rooms.get(ws.huddleChannel) || []) {
    if (peer !== ws && peer.readyState === WebSocket.OPEN) peer.send(outgoing);
  }
}

server.listen(PORT, '0.0.0.0', () => console.log(`Huddle authenticated relay listening on :${PORT}`));
function shutdown() {
  for (const peers of rooms.values()) for (const peer of peers) peer.close(1012, 'Server restart');
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(1), 8000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);