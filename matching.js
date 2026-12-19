'use strict';
/**
 * matching.js — dependency-free core logic: constants, validators, matching engine.
 * Matching is purely EVENT-BASED: no timers, no stage timeouts.
 * Node.js runs this code on a single thread, so every join/cancel/match step is atomic.
 */

const DEPARTMENTS = Object.freeze([
  'ACCE', 'CSE', 'ICT', 'EEE', 'BME', 'BGE', 'ANFT', 'PHA', 'STAT', 'MATH',
  'ESHG', 'LAW', 'ALF', 'LLM', 'AIS', 'MGT', 'FIN', 'MKT', 'HRM', 'THM',
  'ALT', 'AHS', 'DWS', 'ARB', 'BAN', 'ENG', 'IHC', 'ECON', 'PAD', 'POL',
  'DEV', 'FLK', 'SWK', 'CMJ', 'PEES', 'FA',
]);

const HALLS = Object.freeze([
  'Lalon Shah Hall',
  'Shah Azizur Rahman Hall',
  'Saddam Hossain Hall',
  'Shaheed Ziaur Rahman Hall',
  'Sheikh Russel Hall',
  'Shaheed Abrar Fahad Hall',
  'Khaleda Zia Hall',
  "Ummul Mu'minin Ayesha Siddika Hall",
  'July 36 Hall',
]);

const REPORT_CATEGORIES = Object.freeze([
  'Harassment', 'Spam', 'Inappropriate Content', 'Abusive Behaviour', 'Other',
]);

const TIER_NAMES = Object.freeze(['department', 'hall', 'random']);
const MAX_MESSAGE_LENGTH = 1000;
const MAX_NOTE_LENGTH = 300;

// Control chars, zero-width chars and bidi-override chars are removed from all user text.
const UNSAFE_CHARS = /[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F\u200B-\u200F\u202A-\u202E\u2066-\u2069\uFEFF]/g;

function pickValid(list, allowed) {
  const out = [];
  if (!Array.isArray(list)) return out;
  for (const v of list) {
    if (typeof v === 'string' && allowed.includes(v) && !out.includes(v)) out.push(v); // keeps selection order
  }
  return out;
}

/** Turns untrusted client input into a safe preference object. */
function sanitizePrefs(input) {
  const i = input && typeof input === 'object' ? input : {};
  const iu = i.mode === 'iu';
  return {
    mode: iu ? 'iu' : 'random',
    wantDepts: iu ? pickValid(i.wantDepts, DEPARTMENTS) : [],
    wantHalls: iu ? pickValid(i.wantHalls, HALLS) : [],
    // Optional SELF-DECLARED attributes (never verified, never shown to the partner).
    myDept: iu && DEPARTMENTS.includes(i.myDept) ? i.myDept : null,
    myHall: iu && HALLS.includes(i.myHall) ? i.myHall : null,
  };
}

/** Returns a cleaned message string, or null if invalid/empty/too long. */
function cleanText(text, max = MAX_MESSAGE_LENGTH) {
  if (typeof text !== 'string') return null;
  let t = text.replace(/\r\n?/g, '\n').replace(UNSAFE_CHARS, '').replace(/\n{3,}/g, '\n\n').trim();
  if (!t || t.length > max) return null;
  return t;
}

/** How well does `cand` fit what `seeker` asked for? Lower tier is better. */
function fit(seeker, cand) {
  if (cand.myDept) {
    const i = seeker.wantDepts.indexOf(cand.myDept);
    if (i >= 0) return { tier: 0, rank: i };
  }
  if (cand.myHall) {
    const i = seeker.wantHalls.indexOf(cand.myHall);
    if (i >= 0) return { tier: 1, rank: i };
  }
  return { tier: 2, rank: 0 };
}

function cmpKey(a, b) {
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return a[i] - b[i];
  return 0;
}

class Matcher {
  /**
   * @param {object} o
   * @param {(hashA:string, hashB:string)=>boolean} o.isBlocked  checked on EVERY candidate evaluation
   * @param {(a:object,b:object,info:{tierA:string,tierB:string})=>void} o.onMatch
   * @param {(size:number)=>void} o.onQueueChange
   */
  constructor({ isBlocked = () => false, onMatch = () => {}, onQueueChange = () => {} } = {}) {
    this.isBlocked = isBlocked;
    this.onMatch = onMatch;
    this.onQueueChange = onQueueChange;
    this.queue = new Map(); // id -> entry. Map keeps insertion order (FIFO).
    this.seq = 0;
  }

  get size() { return this.queue.size; }
  has(id) { return this.queue.has(id); }

  /** Event: a user starts searching. Returns {status:'queued'|'matched'|'duplicate', partnerId?}. */
  join(entry) {
    if (!entry || !entry.id || !entry.hash) throw new Error('join: id and hash are required');
    if (this.queue.has(entry.id)) return { status: 'duplicate' };
    const e = {
      id: entry.id,
      hash: entry.hash,
      wantDepts: pickValid(entry.wantDepts, DEPARTMENTS),
      wantHalls: pickValid(entry.wantHalls, HALLS),
      myDept: DEPARTMENTS.includes(entry.myDept) ? entry.myDept : null,
      myHall: HALLS.includes(entry.myHall) ? entry.myHall : null,
      seq: ++this.seq,
    };
    this.queue.set(e.id, e);
    const partner = this._tryMatch(e);
    this._changed();
    return partner ? { status: 'matched', partnerId: partner.id } : { status: 'queued' };
  }

  /** Event: user cancelled / disconnected / became unavailable. */
  cancel(id) {
    const had = this.queue.delete(id);
    if (had) {
      this.reevaluate();
      this._changed();
    }
    return had;
  }

  /** Event: something relevant changed (block added, user available…). Re-checks every waiting user. */
  reevaluate() {
    let pairs = 0;
    let progressed;
    do {
      progressed = false;
      for (const e of [...this.queue.values()]) {
        if (!this.queue.has(e.id)) continue;
        if (this._tryMatch(e)) { progressed = true; pairs++; }
      }
    } while (progressed);
    if (pairs) this._changed();
    return pairs;
  }

  _blocked(a, b) {
    try { return !!this.isBlocked(a, b); } catch (_) { return true; } // fail safe
  }

  _findBest(e) {
    let best = null;
    let bestKey = null;
    let bestFits = null;
    for (const c of this.queue.values()) {
      if (c.id === e.id || c.hash === e.hash) continue; // never match yourself (also across tabs)
      if (this._blocked(e.hash, c.hash)) continue;
      const f1 = fit(e, c); // Department -> Hall -> Random, from the seeker's point of view
      const f2 = fit(c, e);
      const key = [f1.tier, f1.rank, f2.tier, f2.rank, c.seq];
      if (!bestKey || cmpKey(key, bestKey) < 0) { best = c; bestKey = key; bestFits = [f1, f2]; }
    }
    return best ? { best, f1: bestFits[0], f2: bestFits[1] } : null;
  }

  _tryMatch(e) {
    const r = this._findBest(e);
    if (!r) return null;
    // Atomic section: both leave the queue before anything else can happen.
    this.queue.delete(e.id);
    this.queue.delete(r.best.id);
    try {
      this.onMatch(e, r.best, { tierA: TIER_NAMES[r.f1.tier], tierB: TIER_NAMES[r.f2.tier] });
    } catch (err) {
      console.error('onMatch handler failed:', err);
    }
    return r.best;
  }

  _changed() {
    try { this.onQueueChange(this.queue.size); } catch (_) { /* ignore */ }
  }
}

module.exports = {
  DEPARTMENTS, HALLS, REPORT_CATEGORIES, TIER_NAMES, MAX_MESSAGE_LENGTH, MAX_NOTE_LENGTH,
  sanitizePrefs, cleanText, pickValid, Matcher,
};
