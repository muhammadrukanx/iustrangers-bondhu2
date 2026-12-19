'use strict';
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const { DEPARTMENTS, HALLS, sanitizePrefs, cleanText, Matcher } = require('../matching');
const { MemoryStore, dayStartMs } = require('../store');

function mk(blocked = []) {
  const pairs = [];
  const m = new Matcher({
    isBlocked: (a, b) => blocked.some(([x, y]) => (x === a && y === b) || (x === b && y === a)),
    onMatch: (a, b, info) => pairs.push({ a: a.id, b: b.id, ...info }),
  });
  return { m, pairs };
}
const u = (id, o = {}) => ({ id: String(id), hash: 'h' + id, wantDepts: [], wantHalls: [], myDept: null, myHall: null, ...o });

test('exactly 36 unique departments and 9 unique halls', () => {
  assert.strictEqual(DEPARTMENTS.length, 36);
  assert.strictEqual(new Set(DEPARTMENTS).size, 36);
  assert.strictEqual(HALLS.length, 9);
  assert.strictEqual(new Set(HALLS).size, 9);
  assert.ok(HALLS.includes("Ummul Mu'minin Ayesha Siddika Hall") && HALLS.includes('July 36 Hall'));
});

test('sanitizePrefs keeps selection order, dedupes, drops invalid, random mode ignores prefs', () => {
  const p = sanitizePrefs({ mode: 'iu', wantDepts: ['EEE', 'CSE', 'EEE', 'NOPE', 5], wantHalls: ['July 36 Hall', 'Lalon Shah Hall'], myDept: 'ACCE', myHall: 'bad' });
  assert.deepStrictEqual(p.wantDepts, ['EEE', 'CSE']);
  assert.deepStrictEqual(p.wantHalls, ['July 36 Hall', 'Lalon Shah Hall']);
  assert.strictEqual(p.myDept, 'ACCE');
  assert.strictEqual(p.myHall, null);
  const r = sanitizePrefs({ mode: 'random', wantDepts: ['CSE'] });
  assert.deepStrictEqual(r.wantDepts, []);
  assert.deepStrictEqual(sanitizePrefs(null).wantHalls, []);
});

test('all 36 departments and 9 halls are accepted by sanitizePrefs', () => {
  const p = sanitizePrefs({ mode: 'iu', wantDepts: [...DEPARTMENTS], wantHalls: [...HALLS] });
  assert.strictEqual(p.wantDepts.length, 36);
  assert.strictEqual(p.wantHalls.length, 9);
});

test('random users match each other; both leave the queue', () => {
  const { m, pairs } = mk();
  assert.strictEqual(m.join(u(1)).status, 'queued');
  assert.strictEqual(m.join(u(2)).status, 'matched');
  assert.strictEqual(pairs.length, 1);
  assert.strictEqual(m.size, 0);
});

const allPairs = (ids) => ids.flatMap((a, i) => ids.slice(i + 1).map((b) => ['h' + a, 'h' + b]));

test('department stage wins over hall and random; first selected department has priority', () => {
  const { m, pairs } = mk(allPairs([1, 2, 3])); // waiting users cannot match each other, so they stay queued
  m.join(u(1, { myDept: 'CSE' }));
  m.join(u(2, { myDept: 'EEE' }));
  m.join(u(3, { myHall: 'Lalon Shah Hall' }));
  // user 4 wants EEE first, then CSE: must get EEE (user 2) although user 1 waited longer
  const r = m.join(u(4, { wantDepts: ['EEE', 'CSE'] }));
  assert.strictEqual(r.partnerId, '2');
  assert.strictEqual(pairs[0].tierA, 'department');
});

test('hall stage used when no department match; hall priority independent of department', () => {
  const { m, pairs } = mk(allPairs([1, 2, 3]));
  m.join(u(1, { myHall: 'July 36 Hall' }));
  m.join(u(2, { myHall: 'Lalon Shah Hall' }));
  m.join(u(3, { myDept: 'LAW' }));
  const r = m.join(u(4, { wantDepts: ['CSE'], wantHalls: ['Lalon Shah Hall', 'July 36 Hall'] }));
  assert.strictEqual(r.partnerId, '2');
  assert.strictEqual(pairs[0].tierA, 'hall');
});

test('random fallback when nothing matches preferences (no timeout needed)', () => {
  const { m, pairs } = mk();
  m.join(u(1, { myDept: 'LAW' }));
  const r = m.join(u(2, { wantDepts: ['CSE'], wantHalls: ['July 36 Hall'] }));
  assert.strictEqual(r.status, 'matched');
  assert.strictEqual(pairs[0].tierA, 'random');
});

test('never matches a user with themselves (same hash, e.g. two tabs)', () => {
  const { m, pairs } = mk();
  m.join({ ...u(1), hash: 'same' });
  assert.strictEqual(m.join({ ...u(2), hash: 'same' }).status, 'queued');
  assert.strictEqual(pairs.length, 0);
  assert.strictEqual(m.size, 2);
});

test('duplicate join ignored; cancel removes from queue', () => {
  const { m } = mk();
  m.join(u(1));
  assert.strictEqual(m.join(u(1)).status, 'duplicate');
  assert.strictEqual(m.size, 1);
  assert.strictEqual(m.cancel('1'), true);
  assert.strictEqual(m.size, 0);
  assert.strictEqual(m.cancel('1'), false);
});

test('blocked users are never matched, in either direction', () => {
  const { m, pairs } = mk([['h1', 'h2']]);
  m.join(u(1));
  assert.strictEqual(m.join(u(2)).status, 'queued');
  assert.strictEqual(pairs.length, 0);
  assert.strictEqual(m.join(u(3)).status, 'matched'); // 3 is not blocked by anyone
  assert.strictEqual(pairs.length, 1);
});

test('reevaluate matches waiting users once a relevant state change happens', () => {
  const blocked = [['h1', 'h2']];
  const { m, pairs } = mk(blocked);
  m.join(u(1)); m.join(u(2));
  assert.strictEqual(m.reevaluate(), 0);
  blocked.length = 0; // block removed / state changed
  assert.strictEqual(m.reevaluate(), 1);
  assert.strictEqual(pairs.length, 1);
});

test('concurrency stress: 1001 simultaneous joins, nobody matched twice, nobody matches self', () => {
  const { m, pairs } = mk();
  for (let i = 0; i < 1001; i++) m.join(u(i, { wantDepts: [DEPARTMENTS[i % 36]], myDept: DEPARTMENTS[(i * 7) % 36] }));
  const seen = new Set();
  for (const p of pairs) {
    assert.notStrictEqual(p.a, p.b);
    assert.ok(!seen.has(p.a) && !seen.has(p.b), 'duplicate match');
    seen.add(p.a); seen.add(p.b);
  }
  assert.strictEqual(pairs.length, 500);
  assert.strictEqual(m.size, 1);
});

test('matcher has no timers (event-based only)', () => {
  const src = fs.readFileSync(path.join(__dirname, '..', 'matching.js'), 'utf8');
  assert.ok(!/setTimeout|setInterval/.test(src));
});

test('onMatch errors do not corrupt the queue', () => {
  const m = new Matcher({ onMatch: () => { throw new Error('boom'); } });
  const origErr = console.error; console.error = () => {};
  m.join(u(1)); m.join(u(2));
  console.error = origErr;
  assert.strictEqual(m.size, 0);
});

test('cleanText validates and sanitizes', () => {
  assert.strictEqual(cleanText('  hi  '), 'hi');
  assert.strictEqual(cleanText(''), null);
  assert.strictEqual(cleanText('   '), null);
  assert.strictEqual(cleanText(123), null);
  assert.strictEqual(cleanText('a'.repeat(1001)), null);
  assert.strictEqual(cleanText('a'.repeat(1000)).length, 1000);
  assert.strictEqual(cleanText('he\u0000l\u202Elo\u200B'), 'hello');
  assert.strictEqual(cleanText('a\n\n\n\n\nb'), 'a\n\nb');
  assert.strictEqual(cleanText('<script>x</script>'), '<script>x</script>'); // rendered with textContent on the client
});

test('MemoryStore: stats count unique people once; reports, blocks, cleanup work', async () => {
  const s = new MemoryStore();
  await s.touchVisitor('a'); await s.touchVisitor('a'); await s.touchVisitor('b');
  await s.createSession({ id: 's1', mode: 'random', stage: 'random', hashes: ['a', 'b'] });
  await s.createSession({ id: 's2', mode: 'iu', stage: 'hall', hashes: ['a', 'c'] });
  const st = await s.dbStats();
  assert.deepStrictEqual(st, { active24: 2, chats: 2, conns: 3 });
  await s.addBlock('a', 'b'); await s.addBlock('a', 'b');
  assert.strictEqual((await s.loadBlocks()).length, 1);
  await s.addReport({ sessionId: 's1', reporter: 'a', reported: 'b', category: 'Spam', note: null });
  assert.strictEqual(s.reports.length, 1);
  s.sessions.get('s1').startedAt = Date.now() - 8 * 86400e3;
  await s.cleanup();
  assert.ok(!s.sessions.has('s1'));
});

test('day boundary uses Bangladesh time (UTC+6)', () => {
  const d = new Date('2026-12-19T20:00:00Z'); // 02:00 on 20 Dec in Dhaka
  assert.strictEqual(new Date(dayStartMs(d.getTime())).toISOString(), '2026-12-19T18:00:00.000Z');
});

test('SQL migration contains all required tables and report categories', () => {
  const sql = fs.readFileSync(path.join(__dirname, '..', 'migrations', '001_init.sql'), 'utf8');
  for (const t of ['visitors', 'chat_sessions', 'session_members', 'blocks', 'reports']) assert.match(sql, new RegExp('CREATE TABLE ' + t));
  for (const c of ['Harassment', 'Spam', 'Inappropriate Content', 'Abusive Behaviour', 'Other']) assert.ok(sql.includes(`'${c}'`));
});

test('frontend: inline script is valid JS, no forbidden storage of PII, only 2 main options', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'index.html'), 'utf8');
  const script = html.split('<script>')[1].split('</script>')[0];
  assert.doesNotThrow(() => new Function(script));
  assert.ok(!/type="password"|type="email"|type="tel"/.test(html));
  assert.strictEqual((html.match(/id="btnRandom"/g) || []).length, 1);
  assert.strictEqual((html.match(/id="btnIU"/g) || []).length, 1);
  for (const c of ['#2864C5', '#278565', '#EAF2FF', '#EAF5F0', '#F7F9FC', '#FFFFFF', '#183B69', '#64748B']) assert.ok(html.toLowerCase().includes(c.toLowerCase()), c);
});
