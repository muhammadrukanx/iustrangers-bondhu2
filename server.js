'use strict';
/**
 * server.js — Express + Socket.IO backend for IUStrangers Bondhu.
 * Sessions, matching, chat relay, reports, blocks and statistics all live here.
 */
const path = require('path');
const http = require('http');
const crypto = require('crypto');
const express = require('express');
const helmet = require('helmet');
const rateLimit = require('express-rate-limit');
const { Server } = require('socket.io');
const {
  DEPARTMENTS, HALLS, REPORT_CATEGORIES, TIER_NAMES, MAX_MESSAGE_LENGTH, MAX_NOTE_LENGTH,
  sanitizePrefs, cleanText, Matcher,
} = require('./matching');
const { createStore } = require('./store');

const PORT = Number(process.env.PORT) || 3000;
const IS_PROD = process.env.NODE_ENV === 'production';
const SECRET = process.env.SESSION_SECRET || (IS_PROD ? '' : 'dev-only-secret-change-me');
if (!SECRET) { console.error('SESSION_SECRET is required in production.'); process.exit(1); }
const MAX_CONN_PER_IP = Number(process.env.MAX_CONN_PER_IP) || 25;
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').map((s) => s.trim()).filter(Boolean);
const CONTACT_EMAIL = process.env.CONTACT_EMAIL || '';

const hashToken = (t) => crypto.createHmac('sha256', SECRET).update(t).digest('hex').slice(0, 32);
const log = (...a) => console.log(new Date().toISOString(), ...a);
const safe = (p, label) => Promise.resolve(p).catch((e) => console.error(`[store] ${label} failed:`, e.message));

/* ------------------------------ In-memory state ------------------------------ */
const store = createStore();
const users = new Map();   // socket.id -> user (internal ids never leave the server)
const chats = new Map();   // chatId -> { id, a, b }
const blocks = new Map();  // hash -> Set(hash)
const ipCounts = new Map();
const reportCounts = new Map(); // hash -> { n, resetAt }

const isBlocked = (a, b) => !!(blocks.get(a)?.has(b) || blocks.get(b)?.has(a));
const matcher = new Matcher({ isBlocked, onMatch: (a, b, info) => startChat(a, b, info) });

/* --------------------------------- HTTP app --------------------------------- */
const app = express();
app.set('trust proxy', 1);
app.disable('x-powered-by');
const csp = {
  useDefaults: false,
  directives: {
    defaultSrc: ["'self'"],
    scriptSrc: ["'self'", "'unsafe-inline'"],
    scriptSrcAttr: ["'none'"],
    styleSrc: ["'self'", "'unsafe-inline'"],
    imgSrc: ["'self'", 'data:'],
    connectSrc: ["'self'", 'ws:', 'wss:'],
    objectSrc: ["'none'"],
    baseUri: ["'self'"],
    frameAncestors: ["'none'"],
    formAction: ["'self'"],
  },
};
if (IS_PROD) csp.directives.upgradeInsecureRequests = [];
app.use(helmet({ contentSecurityPolicy: csp }));
app.use('/api/', rateLimit({
  windowMs: 60 * 1000, limit: 60, standardHeaders: true, legacyHeaders: false,
  validate: { trustProxy: false, xForwardedForHeader: false },
}));

app.get('/healthz', async (_req, res) => {
  try { await store.ping(); res.json({ ok: true }); } catch (_) { res.status(503).json({ ok: false }); }
});
app.get('/api/config', (_req, res) => {
  res.json({
    departments: DEPARTMENTS, halls: HALLS, reportCategories: REPORT_CATEGORIES,
    maxMessageLength: MAX_MESSAGE_LENGTH, maxNoteLength: MAX_NOTE_LENGTH, contactEmail: CONTACT_EMAIL || null,
  });
});
app.get('/api/stats', async (_req, res) => res.json(await getStats()));
app.use(express.static(path.join(__dirname, 'public'), { maxAge: IS_PROD ? '1h' : 0 }));
app.use((_req, res) => res.status(404).type('text').send('Not found'));
app.use((err, _req, res, _next) => { console.error(err); res.status(500).type('text').send('Server error'); });

const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: 8 * 1024,
  pingInterval: 25000,
  pingTimeout: 20000,
  allowRequest: (req, cb) => {
    const origin = req.headers.origin;
    if (!origin) return cb(null, true);
    if (ALLOWED_ORIGINS.length) return cb(null, ALLOWED_ORIGINS.includes(origin));
    try { cb(null, new URL(origin).host === req.headers.host); } catch (_) { cb(null, false); }
  },
});

/* ------------------------------- Statistics ------------------------------- */
let dbCache = null;
async function getStats() {
  const now = Date.now();
  if (!dbCache || now - dbCache.at > 10000) {
    try { dbCache = { at: now, ...(await store.dbStats()) }; } catch (e) {
      console.error('[stats]', e.message);
      dbCache = dbCache ? { ...dbCache, at: now } : { at: now, active24: 0, chats: 0, conns: 0 };
    }
  }
  const hashes = new Set();
  let chatting = 0;
  for (const u of users.values()) { hashes.add(u.hash); if (u.state === 'chatting') chatting++; }
  return {
    totalActiveUsers: Math.max(dbCache.active24, hashes.size), // unique anonymous visitors, last 24h
    activeNow: hashes.size,                                    // unique anonymous visitors connected now
    currentlyChatting: chatting,                               // users inside a chat
    findingStranger: matcher.size,                             // users waiting in the queue
    connectionsToday: dbCache.conns,                           // unique visitors connected to a Stranger today
    chatsToday: dbCache.chats,                                 // chat sessions started today
    updatedAt: now,
  };
}
let lastStatsJson = '';
async function broadcastStats(force) {
  if (!io.engine.clientsCount) return;
  const s = await getStats();
  const json = JSON.stringify({ ...s, updatedAt: 0 });
  if (!force && json === lastStatsJson) return;
  lastStatsJson = json;
  io.emit('stats', s);
}

/* ------------------------------ Chat lifecycle ------------------------------ */
function notice(u, code, text) { u.sock.emit('notice', { code, text }); }

function enqueue(u) {
  u.state = 'searching';
  u.sock.emit('searching');
  const r = matcher.join({ id: u.id, hash: u.hash, ...u.prefs }); // may call startChat synchronously
  if (r.status === 'duplicate') log('duplicate join ignored');
}

function startChat(aEntry, bEntry, info) {
  const a = users.get(aEntry.id);
  const b = users.get(bEntry.id);
  if (!a || !b || a.state !== 'searching' || b.state !== 'searching') {
    // Should not happen (disconnects cancel synchronously). Safely re-queue whoever is still valid.
    for (const x of [a, b]) if (x && x.state === 'searching') process.nextTick(() => users.has(x.id) && enqueue(x));
    return;
  }
  const id = crypto.randomUUID();
  chats.set(id, { id, a: a.id, b: b.id });
  a.state = b.state = 'chatting';
  a.chatId = b.chatId = id;
  a.partnerId = b.id; b.partnerId = a.id;
  a.lastPartner = { hash: b.hash, chatId: id };
  b.lastPartner = { hash: a.hash, chatId: id };
  a.sock.emit('matched', { tier: info.tierA });
  b.sock.emit('matched', { tier: info.tierB });
  const stage = TIER_NAMES[Math.min(TIER_NAMES.indexOf(info.tierA), TIER_NAMES.indexOf(info.tierB))];
  const mode = a.prefs.mode === 'iu' || b.prefs.mode === 'iu' ? 'iu' : 'random';
  safe(store.createSession({ id, mode, stage, hashes: [a.hash, b.hash] }), 'createSession');
  broadcastStats();
}

/** Ends the user's active chat, resets both sides, notifies the partner. Returns the partner (or null). */
function endChat(u, reason) {
  const chat = chats.get(u.chatId);
  if (!chat) return null;
  chats.delete(chat.id);
  const partner = users.get(chat.a === u.id ? chat.b : chat.a) || null;
  for (const x of [u, partner]) if (x) { x.state = 'idle'; x.chatId = null; x.partnerId = null; }
  if (partner) partner.sock.emit('partner_left', { reason: reason === 'blocked' ? 'left' : reason });
  safe(store.endSession(chat.id), 'endSession');
  broadcastStats();
  return partner;
}

/* ------------------------------ Socket handling ------------------------------ */
const clientIp = (s) => String(s.handshake.headers['x-forwarded-for'] || s.handshake.address || '').split(',')[0].trim();

function allow(u, cost = 1) {
  const now = Date.now();
  u.tokens = Math.min(30, u.tokens + ((now - u.refillAt) / 1000) * 10);
  u.refillAt = now;
  if (u.tokens < cost) {
    if (++u.strikes > 80) u.sock.disconnect(true);
    return false;
  }
  u.tokens -= cost;
  return true;
}

function messageAllowed(u, text) {
  const now = Date.now();
  u.msgTimes = u.msgTimes.filter((t) => now - t < 5000);
  if (u.msgTimes.length >= 6) return 'You are sending messages too fast. Please slow down.';
  u.recent = u.recent.filter((r) => now - r.t < 15000);
  if (u.recent.filter((r) => r.text === text).length >= 2) return 'Please do not repeat the same message (spam protection).';
  u.msgTimes.push(now);
  u.recent.push({ t: now, text });
  return null;
}

io.on('connection', (sock) => {
  const ip = clientIp(sock);
  const n = (ipCounts.get(ip) || 0) + 1;
  if (n > MAX_CONN_PER_IP) { sock.emit('notice', { code: 'too_many', text: 'Too many connections from your network.' }); return sock.disconnect(true); }
  ipCounts.set(ip, n);

  let token = sock.handshake.auth && sock.handshake.auth.token;
  if (typeof token !== 'string' || !/^[a-f0-9]{32}$/.test(token)) token = crypto.randomBytes(16).toString('hex');
  const u = {
    id: sock.id, sock, hash: hashToken(token), state: 'idle', prefs: sanitizePrefs({}),
    chatId: null, partnerId: null, lastPartner: null,
    tokens: 30, refillAt: Date.now(), strikes: 0, msgTimes: [], recent: [],
  };
  users.set(u.id, u);
  safe(store.touchVisitor(u.hash), 'touchVisitor');
  sock.emit('hello', { token });
  getStats().then((s) => sock.emit('stats', s));
  broadcastStats();

  sock.on('find', (payload) => {
    if (!allow(u, 3)) return notice(u, 'rate', 'Slow down a little.');
    if (u.state === 'chatting') return notice(u, 'busy', 'Finish your current chat first.');
    matcher.cancel(u.id);
    u.prefs = sanitizePrefs(payload);
    safe(store.touchVisitor(u.hash), 'touchVisitor');
    enqueue(u);
    broadcastStats();
  });

  sock.on('cancel', () => {
    if (!allow(u)) return;
    matcher.cancel(u.id);
    if (u.state === 'searching') u.state = 'idle';
    sock.emit('cancelled');
    broadcastStats();
  });

  sock.on('message', (payload) => {
    const cid = payload && typeof payload.cid === 'string' ? payload.cid.slice(0, 40) : '';
    const fail = (text) => { sock.emit('msg_failed', { cid }); notice(u, 'msg', text); };
    if (!allow(u)) return fail('Slow down a little.');
    const text = cleanText(payload && payload.text);
    if (!text) return fail(`Messages must be 1–${MAX_MESSAGE_LENGTH} characters.`);
    const partner = u.state === 'chatting' ? users.get(u.partnerId) : null;
    if (!partner) return fail('You are not connected to a Stranger.');
    const err = messageAllowed(u, text);
    if (err) return fail(err);
    partner.sock.emit('message', { text, ts: Date.now() }); // relayed only; never stored
    sock.emit('delivered', { cid });
  });

  sock.on('typing', (on) => {
    if (!allow(u, 0.5) || u.state !== 'chatting') return;
    const p = users.get(u.partnerId);
    if (p) p.sock.emit('typing', !!on);
  });

  // "Next Stranger": end the old session, then search again with the same preferences.
  sock.on('next', () => {
    if (!allow(u, 3)) return notice(u, 'rate', 'Slow down a little.');
    if (u.state === 'searching') return;
    if (u.state === 'chatting') endChat(u, 'next');
    enqueue(u);
    broadcastStats();
  });

  // "Disconnect": end the chat, leave all queues, do not search again.
  sock.on('leave', () => {
    if (!allow(u)) return;
    if (u.state === 'chatting') endChat(u, 'left');
    matcher.cancel(u.id);
    u.state = 'idle';
    sock.emit('left');
    broadcastStats();
  });

  sock.on('report', (payload) => {
    if (!allow(u, 2)) return notice(u, 'rate', 'Slow down a little.');
    const lp = u.lastPartner;
    const category = payload && payload.category;
    if (!lp) return notice(u, 'report', 'There is nobody to report.');
    if (!REPORT_CATEGORIES.includes(category)) return notice(u, 'report', 'Please choose a valid category.');
    const now = Date.now();
    const rc = reportCounts.get(u.hash);
    if (!rc || rc.resetAt < now) reportCounts.set(u.hash, { n: 1, resetAt: now + 3600e3 });
    else if (++rc.n > 5) return notice(u, 'report', 'Report limit reached. Please try again later.');
    const note = cleanText(payload.note, MAX_NOTE_LENGTH) || null;
    safe(store.addReport({ sessionId: lp.chatId, reporter: u.hash, reported: lp.hash, category, note }), 'addReport');
    sock.emit('report_ok');
  });

  sock.on('block', () => {
    if (!allow(u, 2)) return notice(u, 'rate', 'Slow down a little.');
    const lp = u.lastPartner;
    if (!lp || lp.hash === u.hash) return notice(u, 'block', 'There is nobody to block.');
    if (!blocks.has(u.hash)) blocks.set(u.hash, new Set());
    blocks.get(u.hash).add(lp.hash);
    safe(store.addBlock(u.hash, lp.hash), 'addBlock');
    if (u.state === 'chatting') endChat(u, 'blocked');
    u.lastPartner = null;
    sock.emit('blocked');
    matcher.reevaluate();
    broadcastStats();
  });

  sock.on('disconnect', () => {
    matcher.cancel(u.id);
    if (u.state === 'chatting') endChat(u, 'disconnected');
    users.delete(u.id);
    const left = (ipCounts.get(ip) || 1) - 1;
    if (left <= 0) ipCounts.delete(ip); else ipCounts.set(ip, left);
    broadcastStats();
  });
});

/* ------------------------------ Boot & shutdown ------------------------------ */
const timers = [];
async function main() {
  await store.init();
  for (const { blocker, blocked } of await store.loadBlocks()) {
    if (!blocks.has(blocker)) blocks.set(blocker, new Set());
    blocks.get(blocker).add(blocked);
  }
  timers.push(setInterval(() => broadcastStats(false).catch(() => {}), 5000));
  timers.push(setInterval(() => {
    safe(store.cleanup(), 'cleanup');
    const now = Date.now();
    for (const [h, r] of reportCounts) if (r.resetAt < now) reportCounts.delete(h);
  }, 10 * 60 * 1000));
  timers.forEach((t) => t.unref());
  safe(store.cleanup(), 'cleanup');
  server.listen(PORT, () => log(`IUStrangers Bondhu listening on :${PORT} (store: ${store.kind})`));
}

async function shutdown(sig) {
  log(`${sig} received, shutting down`);
  timers.forEach(clearInterval);
  io.close();
  server.close();
  await safe(store.close(), 'close');
  process.exit(0);
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('unhandledRejection', (e) => console.error('unhandledRejection', e));

main().catch((e) => { console.error('Startup failed:', e); process.exit(1); });
