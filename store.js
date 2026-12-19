'use strict';
/**
 * store.js — persistence layer.
 *  - PgStore:     PostgreSQL (production). Runs SQL files from /migrations automatically.
 *  - MemoryStore: used only for local demo/tests, or if ALLOW_MEMORY_STORE=true.
 * Only hashed anonymous identifiers are stored. Chat messages are NEVER stored.
 */
const fs = require('fs');
const path = require('path');

const DHAKA_OFFSET_MS = 6 * 3600 * 1000; // "today" is counted in Bangladesh time (UTC+6)
const DAY_MS = 86400 * 1000;
function dayStartMs(now = Date.now()) {
  return Math.floor((now + DHAKA_OFFSET_MS) / DAY_MS) * DAY_MS - DHAKA_OFFSET_MS;
}

const RETENTION = { sessionsDays: 7, reportsDays: 30, blocksDays: 90, visitorsDays: 7 };

/* ------------------------------ Memory store ------------------------------ */
class MemoryStore {
  constructor() {
    this.kind = 'memory';
    this.visitors = new Map();
    this.sessions = new Map();
    this.blocks = [];
    this.reports = [];
  }
  async init() {}
  async touchVisitor(hash) { this.visitors.set(hash, Date.now()); }
  async createSession({ id, mode, stage, hashes }) {
    this.sessions.set(id, { id, mode, stage, startedAt: Date.now(), endedAt: null, members: new Set(hashes) });
  }
  async endSession(id) { const s = this.sessions.get(id); if (s) s.endedAt = Date.now(); }
  async addBlock(blocker, blocked) {
    if (!this.blocks.some((b) => b.blocker === blocker && b.blocked === blocked)) {
      this.blocks.push({ blocker, blocked, at: Date.now() });
    }
  }
  async loadBlocks() { return this.blocks.map(({ blocker, blocked }) => ({ blocker, blocked })); }
  async addReport(r) { this.reports.push({ ...r, at: Date.now() }); }
  async dbStats() {
    const start = dayStartMs();
    const conns = new Set();
    let chats = 0;
    for (const s of this.sessions.values()) {
      if (s.startedAt >= start) { chats++; s.members.forEach((m) => conns.add(m)); }
    }
    let active24 = 0;
    for (const t of this.visitors.values()) if (t > Date.now() - DAY_MS) active24++;
    return { active24, chats, conns: conns.size };
  }
  async cleanup() {
    const now = Date.now();
    for (const [h, t] of this.visitors) if (t < now - RETENTION.visitorsDays * DAY_MS) this.visitors.delete(h);
    for (const [id, s] of this.sessions) if (s.startedAt < now - RETENTION.sessionsDays * DAY_MS) this.sessions.delete(id);
    this.reports = this.reports.filter((r) => r.at >= now - RETENTION.reportsDays * DAY_MS);
    this.blocks = this.blocks.filter((b) => b.at >= now - RETENTION.blocksDays * DAY_MS);
  }
  async ping() { return true; }
  async close() {}
}

/* ------------------------------- Postgres -------------------------------- */
class PgStore {
  constructor(url) {
    const { Pool } = require('pg');
    this.kind = 'postgres';
    const local = /@(localhost|127\.0\.0\.1)(:|\/|$)/.test(url);
    const sslOff = process.env.DATABASE_SSL === 'false' || local;
    this.pool = new Pool({
      connectionString: url,
      max: Number(process.env.PG_POOL_MAX) || 8,
      idleTimeoutMillis: 30000,
      connectionTimeoutMillis: 10000,
      ssl: sslOff ? false : { rejectUnauthorized: false },
    });
    this.pool.on('error', (e) => console.error('[pg] idle client error:', e.message));
  }

  /** Applies every .sql file in /migrations exactly once (guarded by an advisory lock). */
  async init() {
    const dir = path.join(__dirname, 'migrations');
    const files = fs.readdirSync(dir).filter((f) => f.endsWith('.sql')).sort();
    const client = await this.pool.connect();
    try {
      await client.query('SELECT pg_advisory_lock(727272)');
      await client.query('CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())');
      for (const f of files) {
        const done = await client.query('SELECT 1 FROM schema_migrations WHERE name = $1', [f]);
        if (done.rowCount) continue;
        const sql = fs.readFileSync(path.join(dir, f), 'utf8');
        try {
          await client.query('BEGIN');
          await client.query(sql);
          await client.query('INSERT INTO schema_migrations(name) VALUES ($1)', [f]);
          await client.query('COMMIT');
          console.log(`[db] applied migration ${f}`);
        } catch (e) {
          await client.query('ROLLBACK');
          throw e;
        }
      }
    } finally {
      try { await client.query('SELECT pg_advisory_unlock(727272)'); } catch (_) { /* ignore */ }
      client.release();
    }
  }

  async touchVisitor(hash) {
    await this.pool.query(
      'INSERT INTO visitors(token_hash) VALUES ($1) ON CONFLICT (token_hash) DO UPDATE SET last_seen = now()', [hash]);
  }
  async createSession({ id, mode, stage, hashes }) {
    const c = await this.pool.connect();
    try {
      await c.query('BEGIN');
      await c.query('INSERT INTO chat_sessions(id, mode, stage) VALUES ($1,$2,$3)', [id, mode, stage]);
      for (const h of hashes) {
        await c.query('INSERT INTO session_members(session_id, token_hash) VALUES ($1,$2) ON CONFLICT DO NOTHING', [id, h]);
      }
      await c.query('COMMIT');
    } catch (e) { await c.query('ROLLBACK'); throw e; } finally { c.release(); }
  }
  async endSession(id) { await this.pool.query('UPDATE chat_sessions SET ended_at = now() WHERE id = $1', [id]); }
  async addBlock(blocker, blocked) {
    await this.pool.query('INSERT INTO blocks(blocker_hash, blocked_hash) VALUES ($1,$2) ON CONFLICT DO NOTHING', [blocker, blocked]);
  }
  async loadBlocks() {
    const r = await this.pool.query(
      "SELECT blocker_hash AS blocker, blocked_hash AS blocked FROM blocks WHERE created_at > now() - interval '90 days'");
    return r.rows;
  }
  async addReport({ sessionId, reporter, reported, category, note }) {
    await this.pool.query(
      'INSERT INTO reports(session_id, reporter_hash, reported_hash, category, note) VALUES ($1,$2,$3,$4,$5)',
      [sessionId, reporter, reported, category, note || null]);
  }
  async dbStats() {
    const start = new Date(dayStartMs());
    const r = await this.pool.query(
      `SELECT
         (SELECT count(*) FROM visitors WHERE last_seen > now() - interval '24 hours')::int AS active24,
         (SELECT count(*) FROM chat_sessions WHERE started_at >= $1)::int AS chats,
         (SELECT count(DISTINCT m.token_hash) FROM session_members m
            JOIN chat_sessions s ON s.id = m.session_id WHERE s.started_at >= $1)::int AS conns`,
      [start]);
    return r.rows[0];
  }
  async cleanup() {
    await this.pool.query(`DELETE FROM chat_sessions WHERE started_at < now() - interval '${RETENTION.sessionsDays} days'`);
    await this.pool.query(`DELETE FROM reports WHERE created_at < now() - interval '${RETENTION.reportsDays} days'`);
    await this.pool.query(`DELETE FROM blocks WHERE created_at < now() - interval '${RETENTION.blocksDays} days'`);
    await this.pool.query(`DELETE FROM visitors WHERE last_seen < now() - interval '${RETENTION.visitorsDays} days'`);
  }
  async ping() { await this.pool.query('SELECT 1'); return true; }
  async close() { await this.pool.end(); }
}

function createStore() {
  const url = process.env.DATABASE_URL;
  if (url) return new PgStore(url);
  if (process.env.NODE_ENV === 'production' && process.env.ALLOW_MEMORY_STORE !== 'true') {
    throw new Error('DATABASE_URL is required in production (set ALLOW_MEMORY_STORE=true only for a throw-away demo).');
  }
  console.warn('[db] DATABASE_URL not set -> using IN-MEMORY store (reports, blocks and stats vanish on restart).');
  return new MemoryStore();
}

module.exports = { createStore, MemoryStore, PgStore, dayStartMs, RETENTION };
