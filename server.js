'use strict';
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const { Pool } = require('pg');

const pool = process.env.DATABASE_URL ? new Pool({ connectionString: process.env.DATABASE_URL, max: 5 }) : null;
if (pool) pool.on('error', e => console.error('DB:', e.message));
let dbReady = false;

async function initDb() {
  if (!pool) return console.error('DATABASE_URL تنظیم نشده است');
  try {
    await pool.query(`CREATE TABLE IF NOT EXISTS players (
      id TEXT PRIMARY KEY, key_hash TEXT NOT NULL, name TEXT NOT NULL,
      level INT NOT NULL, xp INT NOT NULL, trophies INT NOT NULL,
      score_at TIMESTAMPTZ NOT NULL DEFAULT now())`);
    await pool.query('CREATE INDEX IF NOT EXISTS players_rank ON players (trophies DESC, level DESC, xp DESC)');
    dbReady = true;
    console.log('Database ready');
  } catch (e) { console.error('DB init:', e.message); setTimeout(initDb, 5000); }
}

const server = http.createServer((req, res) => {
  if (req.url === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ ok: true, database: dbReady }));
  }
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('SHAR GUYS ONLINE SERVER');
});
const wss = new WebSocketServer({ server, maxPayload: 4096 });
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };

// ---------- Leaderboard ----------
const int = (v, max) => Math.max(0, Math.min(max, Math.floor(Number(v)) || 0));
const cleanName = v => String(v || '').replace(/[\u0000-\u001f\u007f<>\u202a-\u202e\u2066-\u2069]/g, '').trim().slice(0, 20) || 'SHAR_Player';
const sha = v => crypto.createHash('sha256').update(v).digest('hex');
const newAccounts = new Map();
setInterval(() => newAccounts.clear(), 3600e3);

async function sync(ws, m) {
  if (typeof m.id !== 'string' || typeof m.key !== 'string' || !/^[a-f0-9]{32}$/.test(m.id) || !/^[a-f0-9]{64}$/.test(m.key))
    return send(ws, { t: 'lb_err', msg: 'شناسه بازیکن نامعتبر است' });
  const p = { name: cleanName(m.name), level: int(m.level, 5000), xp: int(m.xp, 1000000), trophies: int(m.trophies, 1000000) };
  const found = await pool.query('SELECT key_hash, name, level, xp, trophies, EXTRACT(EPOCH FROM now() - score_at) AS age FROM players WHERE id=$1', [m.id]);
  const old = found.rows[0];
  if (!old) {
    const n = (newAccounts.get(ws.ip) || 0) + 1;
    if (n > 100) return send(ws, { t: 'lb_err', msg: 'تعداد ثبت‌نام زیاد است؛ بعداً تلاش کنید' });
    newAccounts.set(ws.ip, n);
    await pool.query('INSERT INTO players (id,key_hash,name,level,xp,trophies) VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (id) DO NOTHING',
      [m.id, sha(m.key), p.name, p.level, p.xp, p.trophies]);
  } else {
    if (old.key_hash !== sha(m.key)) return send(ws, { t: 'lb_err', msg: 'دسترسی مجاز نیست' });
    // محدودیت ساده ضدتقلب: حداکثر رشد جام متناسب با زمان گذشته
    p.trophies = Math.min(p.trophies, old.trophies + 5 + Math.floor(Number(old.age) / 15));
    const changed = ['name', 'level', 'xp', 'trophies'].some(k => p[k] !== old[k]);
    if (!changed) return send(ws, { t: 'lb_ok' });
    await pool.query(`UPDATE players SET name=$2, level=$3, xp=$4, trophies=$5,
      score_at = CASE WHEN $5::int > trophies THEN now() ELSE score_at END WHERE id=$1`,
      [m.id, p.name, p.level, p.xp, p.trophies]);
  }
  ws.playerId = m.id;
  send(ws, { t: 'lb_ok' });
  notifyChanged();
}

async function board(ws) {
  // id و کلید هیچ بازیکنی برای دیگران ارسال نمی‌شود
  const { rows } = await pool.query(`WITH r AS (
      SELECT id, name, level, xp, trophies,
        ROW_NUMBER() OVER (ORDER BY trophies DESC, level DESC, xp DESC, id) AS rank,
        COUNT(*) OVER () AS total FROM players)
    SELECT * FROM r WHERE rank <= 100 OR id = $1 ORDER BY rank`, [ws.playerId || '']);
  const list = rows.map(r => ({ rank: Number(r.rank), name: r.name, level: r.level, xp: r.xp, trophies: r.trophies, me: r.id === ws.playerId }));
  send(ws, { t: 'lb', list, total: rows.length ? Number(rows[0].total) : 0 });
}

let notifyTimer = null;
function notifyChanged() {
  if (notifyTimer) return;
  notifyTimer = setTimeout(() => {
    notifyTimer = null;
    wss.clients.forEach(c => { if (c.watching) send(c, { t: 'lb_changed' }); });
  }, 2000);
}

// ---------- Private rooms ----------
const rooms = new Map();
const MAPS = 30, MAX = 8, OPTS = ['hammers', 'spinners', 'bumpers', 'fastBots'];

function broadcast(r) {
  const players = r.members.map(c => ({ id: c.pid, name: c.name, ready: c.ready }));
  r.members.forEach(c => send(c, { t: 'room', code: r.code, host: r.host, you: c.pid, players, opts: r.opts }));
}
function leave(ws) {
  const r = ws.room;
  if (!r) return;
  ws.room = null;
  r.members = r.members.filter(c => c !== ws);
  if (!r.members.length) return rooms.delete(r.code);
  if (r.host === ws.pid) r.host = r.members[0].pid;
  broadcast(r);
}
function join(ws, r, name) {
  Object.assign(ws, { room: r, name: cleanName(name), ready: false });
  r.members.push(ws);
  broadcast(r);
}
function roomMsg(ws, m) {
  const r = ws.room;
  if (m.t === 'create') {
    leave(ws);
    let code;
    do code = 'SHAR-' + crypto.randomInt(1000, 10000); while (rooms.has(code));
    const nr = { code, host: ws.pid, members: [], opts: {} };
    rooms.set(code, nr);
    join(ws, nr, m.name);
  } else if (m.t === 'join') {
    leave(ws);
    const t = rooms.get(String(m.code || '').toUpperCase());
    if (!t) return send(ws, { t: 'err', msg: 'اتاقی با این کد پیدا نشد' });
    if (t.members.length >= MAX) return send(ws, { t: 'err', msg: 'اتاق پر است' });
    join(ws, t, m.name);
  } else if (m.t === 'leave') leave(ws);
  else if (!r) return;
  else if (m.t === 'ready') { ws.ready = !!m.v; broadcast(r); }
  else if (r.host !== ws.pid) return;
  else if (m.t === 'opt' && OPTS.includes(m.key)) { r.opts[m.key] = !!m.v; broadcast(r); }
  else if (m.t === 'kick') {
    const c = r.members.find(x => x.pid === m.id && x !== ws);
    if (c) { send(c, { t: 'kicked' }); leave(c); }
  } else if (m.t === 'start') {
    if (!r.members.every(c => c.pid === r.host || c.ready)) return send(ws, { t: 'err', msg: 'همه باید آماده باشند' });
    const map = crypto.randomInt(MAPS);
    r.members.forEach(c => { send(c, { t: 'start', map, opts: r.opts }); c.room = null; });
    rooms.delete(r.code);
  }
}

// ---------- Connections ----------
let nextPid = 1;
wss.on('connection', (ws, req) => {
  ws.pid = nextPid++;
  ws.ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress).split(',')[0].trim();
  ws.alive = true; ws.count = 0; ws.queue = Promise.resolve();
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('close', () => leave(ws));
  ws.on('message', data => {
    if (++ws.count > 40) return;
    let m; try { m = JSON.parse(data); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    if (m.t === 'ping') return send(ws, { t: 'pong' });
    if (!m.t.startsWith('lb_')) return roomMsg(ws, m);
    ws.queue = ws.queue.then(async () => {
      if (!dbReady) return send(ws, { t: 'lb_err', msg: 'دیتابیس سرور آماده نیست' });
      if (m.t === 'lb_sync') await sync(ws, m);
      else if (m.t === 'lb_get') { ws.watching = true; await board(ws); }
      else if (m.t === 'lb_stop') ws.watching = false;
    }).catch(e => { console.error(e.message); send(ws, { t: 'lb_err', msg: 'خطای سرور' }); });
  });
});
setInterval(() => wss.clients.forEach(ws => {
  if (!ws.alive) return ws.terminate();
  ws.alive = false; ws.ping();
}), 30000);
setInterval(() => wss.clients.forEach(ws => { ws.count = 0; }), 10000);

server.listen(process.env.PORT || 8080, '0.0.0.0', () => console.log('Server started'));
initDb();
