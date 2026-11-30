'use strict';
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const DIR = process.env.DATA_DIR || __dirname;
const DB = path.join(DIR, 'db.json');
const ICE = (() => { try { return JSON.parse(process.env.ICE_SERVERS || ''); } catch (e) { return null; } })() || [{ urls: 'stun:stun.l.google.com:19302' }, { urls: 'stun:stun1.l.google.com:19302' }];
const MAPS_N = 10;
const IDS = ['afghan', 'sabr', 'ghased', 'crab', 'vahdat', 'nouri', 'cc', 'cj'], PRICE = 35;

fs.mkdirSync(DIR, { recursive: true });
let db = { users: {}, tokens: {} };
try { db = JSON.parse(fs.readFileSync(DB, 'utf8')); } catch (e) { /* first run */ }
db.users = db.users || {}; db.tokens = db.tokens || {};
let dirty = false;
const flush = () => { if (!dirty) return; dirty = false; try { fs.writeFileSync(DB, JSON.stringify(db)); } catch (e) { console.error(e); } };
setInterval(flush, 2000);
process.on('SIGTERM', () => { flush(); process.exit(0); });

const hash = (pw, salt) => crypto.scryptSync(pw, salt, 32).toString('hex');
const pub = u => ({ username: u.name, best: u.best, coins: u.coins, owned: u.owned, sel: u.sel });
const userOf = req => { const k = db.tokens[req.headers['x-token']]; return k && db.users[k]; };
const J = (res, o, c = 200) => { res.writeHead(c, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' }); res.end(JSON.stringify(o)); };
const body = req => new Promise(r => { let s = ''; req.on('data', c => { s += c; if (s.length > 1e4) req.destroy(); }); req.on('end', () => { try { r(JSON.parse(s || '{}')); } catch (e) { r({}); } }); req.on('error', () => r({})); });

async function api(req, res, p) {
  if (p === 'ping') return J(res, { ok: true });
  if (p === 'leaderboard') {
    const all = Object.values(db.users).sort((a, b) => b.best - a.best || a.name.localeCompare(b.name));
    const me = userOf(req), i = me ? all.indexOf(me) : -1;
    return J(res, { ok: true, list: all.slice(0, 10).map(u => ({ username: u.name, best: u.best, sel: u.sel })), me: i >= 0 ? { rank: i + 1, total: all.length } : null });
  }
  if (p === 'me') { const u = userOf(req); return u ? J(res, { ok: true, user: pub(u) }) : J(res, { ok: false, error: 'auth' }, 401); }
  if (p === 'ice') return userOf(req) ? J(res, { ok: true, servers: ICE }) : J(res, { ok: false, error: 'auth' }, 401);
  if (req.method !== 'POST') return J(res, { ok: false, error: 'روش نامعتبر' }, 405);
  const b = await body(req);
  if (p === 'register' || p === 'login') {
    const name = String(b.username || '').trim(), pw = String(b.password || '');
    if (!/^[\w\u0600-\u06FF]{3,16}$/.test(name)) return J(res, { ok: false, error: 'نام کاربری باید ۳ تا ۱۶ حرف (فارسی، انگلیسی، عدد یا _) باشد' });
    if (pw.length < 4 || pw.length > 64) return J(res, { ok: false, error: 'رمز عبور حداقل ۴ کاراکتر باشد' });
    const k = name.toLowerCase();
    let u = db.users[k];
    if (p === 'register') {
      if (u) return J(res, { ok: false, error: 'این نام کاربری قبلا ثبت شده است' });
      const salt = crypto.randomBytes(16).toString('hex');
      u = db.users[k] = { name, salt, hash: hash(pw, salt), best: 0, coins: 0, owned: ['afghan'], sel: 'afghan' };
    } else if (!u || !crypto.timingSafeEqual(Buffer.from(hash(pw, u.salt)), Buffer.from(u.hash))) {
      return J(res, { ok: false, error: 'نام کاربری یا رمز عبور اشتباه است' });
    }
    const t = crypto.randomBytes(24).toString('hex');
    db.tokens[t] = k; dirty = true;
    return J(res, { ok: true, token: t, user: pub(u) });
  }
  const u = userOf(req);
  if (!u) return J(res, { ok: false, error: 'auth' }, 401);
  if (p === 'score') {
    const s = Math.max(0, Math.min(500, parseInt(b.score, 10) || 0));
    u.best = Math.max(u.best, s); u.coins += Math.floor(s / 2); dirty = true;
    return J(res, { ok: true, user: pub(u) });
  }
  if (p === 'buy') {
    if (!IDS.includes(b.id)) return J(res, { ok: false, error: 'شخصیت نامعتبر' });
    if (u.owned.includes(b.id)) return J(res, { ok: false, error: 'این شخصیت را قبلا خریده ای' });
    if (u.coins < PRICE) return J(res, { ok: false, error: 'سکه کافی نداری' });
    u.coins -= PRICE; u.owned.push(b.id); u.sel = b.id; dirty = true;
    return J(res, { ok: true, user: pub(u) });
  }
  if (p === 'select') {
    if (!u.owned.includes(b.id)) return J(res, { ok: false, error: 'اول باید این شخصیت را بخری' });
    u.sel = b.id; dirty = true;
    return J(res, { ok: true, user: pub(u) });
  }
  return J(res, { ok: false, error: 'یافت نشد' }, 404);
}

const PAGE = path.join(__dirname, 'index.html');
const server = http.createServer(async (req, res) => {
  try {
    const u = new URL(req.url, 'http://x');
    if (u.pathname.startsWith('/api/')) return await api(req, res, u.pathname.slice(5));
    if (u.pathname !== '/' && u.pathname !== '/index.html') { res.writeHead(404); return res.end('404'); }
    fs.readFile(PAGE, (e, d) => {
      if (e) { res.writeHead(500); return res.end('index.html not found'); }
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' }); res.end(d);
    });
  } catch (e) { res.writeHead(500); res.end(); }
});

// Matchmaking + signaling + match timer only. Game state flows phone-to-phone (WebRTC);
// the server relays it only if a direct connection cannot be made.
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024 });
const send = (w, o) => { if (w && w.readyState === 1) w.send(JSON.stringify(o)); };
let waiting = null;
const leave = ws => {
  if (waiting === ws) waiting = null;
  const r = ws.room;
  if (r) { clearTimeout(r.t); clearTimeout(r.t2); const o = r.a === ws ? r.b : r.a; o.room = null; ws.room = null; send(o, { t: 'gone' }); }
};
wss.on('connection', ws => {
  try { ws._socket.setNoDelay(true); } catch (e) { /* ignore */ }
  ws.alive = true; ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (m.t === 'find') {
      const k = db.tokens[m.token], u = k && db.users[k];
      if (!u) return send(ws, { t: 'err' });
      leave(ws); ws.me = { name: u.name, sel: u.sel };
      if (waiting && waiting !== ws && waiting.readyState === 1 && waiting.me.name !== u.name) {
        const a = waiting, b = ws, ms = +process.env.MATCH_MS || 240000; waiting = null;
        const r = { a, b }; a.room = b.room = r;
        r.t = setTimeout(() => { send(a, { t: 'end' }); send(b, { t: 'end' }); r.t2 = setTimeout(() => { if (a.room === r) a.room = null; if (b.room === r) b.room = null; }, 4000); }, ms + 1500); // room stays open briefly so the host can still send the final scores
        const map = Math.floor(Math.random() * MAPS_N);
        send(a, { t: 'match', host: true, peer: b.me, map, ms });
        send(b, { t: 'match', host: false, peer: a.me, map, ms });
      } else { waiting = ws; send(ws, { t: 'wait' }); }
    } else if (m.t === 'cancel') leave(ws);
    else if ((m.t === 'sig' || m.t === 'rel') && ws.room) send(ws.room.a === ws ? ws.room.b : ws.room.a, { t: m.t, d: m.d });
  });
  ws.on('close', () => leave(ws));
  ws.on('error', () => {});
});
setInterval(() => wss.clients.forEach(c => { if (!c.alive) return c.terminate(); c.alive = false; try { c.ping(); } catch (e) { /* closed */ } }), 25000);

server.listen(PORT, () => console.log('hamkelasi on :' + PORT));
