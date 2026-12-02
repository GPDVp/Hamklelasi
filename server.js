'use strict';
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), { promisify } = require('util');
const { WebSocketServer } = require('ws');
const scrypt = promisify(crypto.scrypt);

const PORT = process.env.PORT || 3000;
const DIR = process.env.DATA_DIR || __dirname, LOCAL = path.join(DIR, 'db.json');
const clean = v => String(v || '').trim().replace(/^["'`]+|["'`]+$/g, '').trim();
const GH = {
  token: clean(process.env.GH_TOKEN || process.env.GITHUB_TOKEN || process.env.GIT_TOKEN).replace(/^bearer\s+/i, ''),
  repo: clean(process.env.GH_REPO || process.env.GITHUB_REPO || process.env.GITHUB_REPOSITORY || (/\//.test(process.env.RENDER_GIT_REPO_SLUG || '') ? process.env.RENDER_GIT_REPO_SLUG : '') || ((process.env.GH_TOKEN || process.env.GITHUB_TOKEN || process.env.GIT_TOKEN) ? 'GPDVp/Size_hamkelas' : '')).replace(/^(?:https?:\/\/)?(?:www\.)?github\.com\//i, '').replace(/^\/+/, '').split('/').slice(0, 2).join('/').replace(/\.git$/i, ''),
  branch: clean(process.env.GH_BRANCH).replace(/^refs\/heads\//, '') || 'game-data',
  file: clean(process.env.GH_PATH) || 'db.json', api: (process.env.GH_API || 'https://api.github.com').replace(/\/$/, '')
};
const USE_GH = !!(GH.token && GH.repo), DEBOUNCE = +process.env.GH_DEBOUNCE_MS || 4000;
const MAPS_N = 10, PRICE = 35, WIN_BONUS = 5;
const IDS = ['afghan', 'sabr', 'ghased', 'crab', 'vahdat', 'nouri', 'cc', 'cj'];
const ICE = (() => { try { return JSON.parse(process.env.ICE_SERVERS || ''); } catch (e) { return null; } })() || [{ urls: 'stun:stun.l.google.com:19302' }, { urls: 'stun:stun1.l.google.com:19302' }];
const sleep = ms => new Promise(r => setTimeout(r, ms));
const log = (...a) => console.log(new Date().toISOString(), ...a);

/* ---------------- data model ---------------- */
const emptyDb = () => ({ v: 2, secret: crypto.randomBytes(32).toString('hex'), users: {} });
let db = emptyDb(), ready = false, degraded = false;
// one canonical form per name: Arabic/Persian letter variants, digits, diacritics, case
const norm = n => String(n).normalize('NFKC').replace(/[\u200b-\u200f\u202a-\u202e\u064b-\u065f\u0640]/g, '')
  .replace(/[يىئ]/g, 'ی').replace(/ك/g, 'ک').replace(/[ۀة]/g, 'ه').replace(/[٠-٩]/g, d => d.charCodeAt(0) - 0x660)
  .replace(/[۰-۹]/g, d => d.charCodeAt(0) - 0x6F0).toLowerCase().trim();
const fixUser = (k, u) => ({
  key: k, name: u.name, salt: u.salt, hash: u.hash, rcs: u.rcs || '', rch: u.rch || '', ver: u.ver | 0, best: u.best | 0, coins: u.coins | 0,
  rcl: u.rcl | 0, ops: Array.isArray(u.ops) ? u.ops.slice(-40).map(String) : [], owned: Array.isArray(u.owned) && u.owned.length ? u.owned : ['afghan'], sel: u.sel || 'afghan', wins: u.wins | 0, losses: u.losses | 0,
  games: u.games | 0, created: u.created || 0, upd: u.upd || 0
});
function fixDb(j) {
  const d = emptyDb(); if (j && j.secret) d.secret = j.secret;
  for (const old of Object.keys((j && j.users) || {})) {
    const u = j.users[old]; if (!u || !u.name || !u.salt || !u.hash) continue;
    const k = norm(u.name), n = fixUser(k, u);
    if (!d.users[k] || n.upd > d.users[k].upd || (n.upd === d.users[k].upd && n.best > d.users[k].best)) d.users[k] = n;
  }
  return d;
}
// merge a remote snapshot into memory: never deletes anyone, newest edit of each account wins
function mergeInto(local, remote) {
  for (const k of Object.keys(remote.users)) { const r = remote.users[k], l = local.users[k]; if (!l || r.upd > l.upd) local.users[k] = r; }
}
const touch = u => { u.upd = Date.now(); };

/* ---------------- GitHub storage ---------------- */
const ghState = { attempts: 0, ok: false, err: '', code: 0, lastOk: 0 };
const httpErr = (what, r) => Object.assign(new Error(what + ' ' + r.s + ' ' + ((r.j && r.j.message) || '')), { status: r.s });
const explain = e => {
  const c = e && e.status;
  if (c === 401) return 'توکن گیت‌هاب نامعتبر یا منقضی است (مقدار GH_TOKEN را در Render بررسی کن)';
  if (c === 403) return 'توکن دسترسی کافی ندارد یا محدودیت گیت‌هاب فعال است (دسترسی Contents: Read and write لازم است)';
  if (c === 404) return 'مخزن پیدا نشد؛ GH_REPO را به شکل نام‌کاربری/نام‌مخزن بنویس و مطمئن شو توکن به آن دسترسی دارد';
  if (c === 409 && /empty/i.test(String(e.message))) return 'مخزن خالی است؛ ابتدا فایل‌های بازی را در شاخه‌ی main آپلود کن';
  if (c >= 500) return 'گیت‌هاب موقتا پاسخ نمی‌دهد';
  if (c) return 'پاسخ غیرمنتظره از گیت‌هاب (' + c + ')';
  return 'ارتباط سرور با گیت‌هاب برقرار نیست';
};
const configErr = e => !!e && (e.status === 401 || e.status === 403 || e.status === 404 || (e.status === 409 && /empty/i.test(String(e.message))));
const setErr = e => { ghState.ok = false; ghState.err = explain(e); ghState.code = (e && e.status) || 0; };
let etag = '', shaCur = null, dirty = false, flushing = false, timer = null, failN = 0;
async function gh(method, p, body, accept, xh) {
  const r = await fetch(GH.api + '/repos/' + GH.repo + p, {
    method, signal: AbortSignal.timeout(20000), body: body ? JSON.stringify(body) : undefined,
    headers: { authorization: 'Bearer ' + GH.token, accept: accept || 'application/vnd.github+json', 'user-agent': 'hamkelasi', 'x-github-api-version': '2022-11-28', ...(body ? { 'content-type': 'application/json' } : {}), ...(xh || {}) }
  });
  let j = null, text = '';
  try { text = await r.text(); j = JSON.parse(text); } catch (e) { /* raw body */ }
  return { s: r.status, j, text, etag: r.headers.get('etag') || '' };
}
const fileUrl = () => '/contents/' + GH.file.split('/').map(encodeURIComponent).join('/');
async function ghEnsureBranch() {
  let r = await gh('GET', '/git/ref/heads/' + encodeURIComponent(GH.branch));
  if (r.s === 200) return; if (r.s !== 404) throw httpErr('branch check', r);
  const blob = await gh('POST', '/git/blobs', { content: JSON.stringify(emptyDb()), encoding: 'utf-8' }); if (blob.s !== 201) throw httpErr('blob', blob);
  const tree = await gh('POST', '/git/trees', { tree: [{ path: GH.file, mode: '100644', type: 'blob', sha: blob.j.sha }] }); if (tree.s !== 201) throw httpErr('tree', tree);
  const com = await gh('POST', '/git/commits', { message: 'init game data', tree: tree.j.sha, parents: [] }); if (com.s !== 201) throw httpErr('commit', com);
  r = await gh('POST', '/git/refs', { ref: 'refs/heads/' + GH.branch, sha: com.j.sha });
  if (r.s !== 201 && r.s !== 422) throw httpErr('ref', r);
  log('created data branch', GH.branch);
}
async function ghRead(cond) {
  const r = await gh('GET', fileUrl() + '?ref=' + encodeURIComponent(GH.branch), null, undefined, cond && etag ? { 'if-none-match': etag } : undefined);
  if (r.s === 304) return { same: true };
  if (r.s === 404) return null; if (r.s !== 200) throw httpErr('read', r);
  let text;
  if (r.j.content && r.j.encoding === 'base64') text = Buffer.from(r.j.content, 'base64').toString('utf8');
  else { const raw = await gh('GET', fileUrl() + '?ref=' + encodeURIComponent(GH.branch), null, 'application/vnd.github.raw+json'); if (raw.s !== 200) throw httpErr('raw', raw); text = raw.text; }
  etag = r.etag; return { sha: r.j.sha, text };
}
async function push(snap) {
  for (let a = 0; a < 5; a++) {
    const r = await gh('PUT', fileUrl(), { message: 'data: ' + new Date().toISOString() + ' (' + Object.keys(db.users).length + ' users)', content: Buffer.from(snap).toString('base64'), branch: GH.branch, ...(shaCur ? { sha: shaCur } : {}) });
    if (r.s === 200 || r.s === 201) { shaCur = r.j.content.sha; return; }
    if (r.s === 409 || r.s === 422) { // someone else changed the file: merge instead of overwriting
      const f = await ghRead();
      if (f) { mergeInto(db, fixDb(JSON.parse(f.text))); shaCur = f.sha; } else shaCur = null;
      snap = JSON.stringify(db); log('merged remote changes'); continue;
    }
    throw httpErr('put', r);
  }
  throw new Error('too many conflicts');
}
function localWrite(snap) { try { fs.writeFileSync(LOCAL + '.tmp', snap); fs.renameSync(LOCAL + '.tmp', LOCAL); } catch (e) { /* best effort */ } }
async function flush() {
  timer = null; if (!dirty || flushing || !ready) return;
  flushing = true; dirty = false; const snap = JSON.stringify(db); localWrite(snap);
  if (USE_GH) {
    if (degraded) { dirty = true; flushing = false; return; } // wait until GitHub is readable, then merge (never overwrite)
    try { await push(snap); failN = 0; ghState.ok = true; ghState.err = ''; ghState.lastOk = Date.now(); }
    catch (e) { dirty = true; failN++; setErr(e); log('github sync failed (will retry):', e.message); timer = setTimeout(flush, Math.min(120000, (+process.env.GH_RETRY_MS || 5000) * 2 ** failN)); }
  }
  flushing = false; if (dirty && !timer) timer = setTimeout(flush, 2000);
}
function save(now) { dirty = true; localWrite(JSON.stringify(db)); if (timer && !now) return; clearTimeout(timer); timer = setTimeout(flush, USE_GH && !now ? DEBOUNCE : 300); }
async function boot() {
  if (!USE_GH) {
    log('WARNING: GH_TOKEN / GH_REPO not set -> using local file only (data is lost when the host restarts)');
    try { db = fixDb(JSON.parse(fs.readFileSync(LOCAL, 'utf8'))); } catch (e) { if (fs.existsSync(LOCAL)) { try { fs.copyFileSync(LOCAL, LOCAL + '.corrupt-' + Date.now()); } catch (x) { /* ignore */ } } }
    ready = true; return;
  }
  log('GitHub storage:', GH.repo + '@' + GH.branch + '/' + GH.file);
  let local = null; try { local = fixDb(JSON.parse(fs.readFileSync(LOCAL, 'utf8'))); } catch (e) { /* no snapshot */ }
  const retry = +process.env.GH_BOOT_RETRY_MS || 1500, after = process.env.GH_DEGRADE_AFTER === undefined ? 3 : +process.env.GH_DEGRADE_AFTER;
  for (let i = 0; ; i++) {
    try {
      ghState.attempts++; await ghEnsureBranch(); const f = await ghRead();
      if (f) { const r = fixDb(JSON.parse(f.text)); if (degraded) { mergeInto(db, r); db.secret = r.secret; } else db = r; shaCur = f.sha; }
      else { shaCur = null; if (!degraded) db = emptyDb(); dirty = true; }
      const was = degraded; degraded = false; ready = true; ghState.ok = true; ghState.err = ''; ghState.lastOk = Date.now();
      log(was ? 'GitHub reachable again, local changes merged:' : 'data loaded:', Object.keys(db.users).length, 'users'); if (dirty || was) save(true); return;
    } catch (e) {
      setErr(e); log('cannot load data from GitHub:', e.message, '->', ghState.err);
      if (!ready && local && i >= after && !configErr(e)) { db = local; degraded = true; ready = true; shaCur = null; log('DEGRADED mode: serving the local snapshot; nothing is overwritten on GitHub'); }
      await sleep(Math.min(15000, retry * (i + 1)));
    }
  }
}
// pick up changes made elsewhere (another instance, a manual edit) – conditional request, free when nothing changed
setInterval(async () => {
  if (!USE_GH || !ready || degraded || dirty || flushing) return;
  try { const f = await ghRead(true); if (f && !f.same) { mergeInto(db, fixDb(JSON.parse(f.text))); shaCur = f.sha; } } catch (e) { /* next round */ }
}, +process.env.GH_PULL_MS || 45000).unref();
async function finalFlush() {
  clearTimeout(timer); const t0 = Date.now();
  while (ready && (dirty || flushing) && Date.now() - t0 < 20000) { if (!flushing) await flush(); else await sleep(200); }
  process.exit(0);
}
process.on('SIGTERM', finalFlush); process.on('SIGINT', finalFlush);

/* ---------------- accounts ---------------- */
const b64 = s => Buffer.from(s).toString('base64url');
const mac = p => crypto.createHmac('sha256', db.secret).update(p).digest('base64url').slice(0, 32);
const sign = u => { const p = b64(`${u.key}|${u.ver}|${Date.now() + 60 * 864e5}`); return p + '.' + mac(p); };
function userFromToken(t) {
  t = String(t || ''); const i = t.indexOf('.'); if (i < 1) return null;
  const p = t.slice(0, i), s = t.slice(i + 1), ex = mac(p);
  if (s.length !== ex.length || !crypto.timingSafeEqual(Buffer.from(s), Buffer.from(ex))) return null;
  const [k, v, e] = Buffer.from(p, 'base64url').toString().split('|'), u = db.users[k];
  return u && String(u.ver) === v && +e > Date.now() ? u : null;
}
const hashPw = async (pw, salt) => (await scrypt(pw, salt, 32)).toString('hex');
const codeHash = async (c, salt, light) => (await scrypt(c, salt, 32, light ? { N: 2048, r: 8, p: 1 } : { N: 16384, r: 8, p: 1 })).toString('hex');
const same = (a, b) => { const x = Buffer.from(a, 'hex'), y = Buffer.from(b, 'hex'); return x.length === y.length && crypto.timingSafeEqual(x, y); };
const genCode = () => { const A = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; let s = ''; for (let i = 0; i < 10; i++) s += A[crypto.randomInt(A.length)]; return s; };
const showCode = c => c.slice(0, 5) + '-' + c.slice(5);
const cleanCode = c => String(c || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
async function setPassword(u, pw) { u.salt = crypto.randomBytes(16).toString('hex'); u.hash = await hashPw(pw, u.salt); u.ver++; }
async function setCode(u) { const c = genCode(); u.rcs = crypto.randomBytes(16).toString('hex'); u.rcl = 1; u.rch = await codeHash(c, u.rcs, true); return showCode(c); }
const pub = u => ({ username: u.name, best: u.best, coins: u.coins, owned: u.owned, sel: u.sel, wins: u.wins, losses: u.losses, games: u.games, rc: !!u.rch });
const fails = new Map();
const ipOf = req => String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
const blocked = k => { const f = fails.get(k); return !!f && f.n >= 8 && Date.now() - f.t < 9e5; };
const fail = k => { const f = fails.get(k); if (!f || Date.now() - f.t > 9e5) fails.set(k, { n: 1, t: Date.now() }); else { f.n++; f.t = Date.now(); } };
setInterval(() => { for (const [k, f] of fails) if (Date.now() - f.t > 9e5) fails.delete(k); }, 6e5).unref();
const clamp = v => Math.max(0, Math.min(500, parseInt(v, 10) || 0));

/* ---------------- online match results ---------------- */
const pending = new Map();
function applyRep(u, my, win) {
  u.best = Math.max(u.best, my); u.coins += Math.floor(my / 2) + (win === true ? WIN_BONUS : 0); u.games++;
  if (win === true) u.wins++; else if (win === false) u.losses++; touch(u);
}
function resolve(m) {
  if (m.done) return; m.done = 1; clearTimeout(m.to);
  const ks = Object.keys(m.rep).filter(k => db.users[k]);
  if (ks.length === 2) { // both phones must agree on the score before a win/loss is recorded
    const [a, b] = ks.map(k => m.rep[k]), ok = a.my === b.opp && a.opp === b.my;
    ks.forEach(k => { const r = m.rep[k]; applyRep(db.users[k], r.my, ok ? (r.my > r.opp ? true : r.my < r.opp ? false : null) : null); });
  } else ks.forEach(k => applyRep(db.users[k], m.rep[k].my, null));
  save(); m.cbs.forEach(f => f()); setTimeout(() => pending.delete(m.id), 60000).unref();
}

/* ---------------- HTTP API ---------------- */
const J = (res, o, c = 200) => { res.writeHead(c, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' }); res.end(JSON.stringify(o)); };
const body = req => new Promise(r => { let s = ''; req.on('data', c => { s += c; if (s.length > 1e4) req.destroy(); }); req.on('end', () => { try { r(JSON.parse(s || '{}')); } catch (e) { r({}); } }); req.on('error', () => r({})); });
const E = (res, m, c = 200) => J(res, { ok: false, error: m }, c);
const validName = n => /^[\w\u0600-\u06FF]{3,16}$/.test(n) && norm(n).length >= 3;
const cmp = (a, b) => a.name.localeCompare(b.name);

async function api(req, res, p, url) {
  if (p === 'log' && req.method === 'POST') { // browser-side errors end up in the server log
    const lb = await body(req), ip0 = ipOf(req), k = 'log|' + ip0, f = fails.get(k);
    if (!f || Date.now() - f.t > 6e5) fails.set(k, { n: 1, t: Date.now() }); else f.n++;
    if (!f || f.n <= 30) log('CLIENT ERROR', ip0, String(lb.m || '').slice(0, 300));
    return J(res, { ok: true });
  }
  if (p === 'ping') return J(res, { ok: true, ready, degraded, storage: USE_GH ? 'github' : 'local', reason: ready ? '' : ghState.err });
  if (p === 'health') return J(res, { ok: true, ready, degraded, storage: USE_GH ? 'github' : 'local', repo: USE_GH ? GH.repo : '', branch: USE_GH ? GH.branch : '', users: ready ? Object.keys(db.users).length : 0, unsaved: dirty, lastSync: ghState.lastOk ? new Date(ghState.lastOk).toISOString() : null, lastError: ghState.err || null, attempts: ghState.attempts, env: Object.keys(process.env).filter(k => /^(GH|GITHUB|GIT|RENDER_GIT)/i.test(k)).sort(), hint: USE_GH ? null : 'GH_TOKEN تنظیم نشده؛ در Render > Environment مقدار GH_TOKEN را اضافه کن تا حساب‌ها در گیت‌هاب ذخیره شوند', uptimeSec: Math.round(process.uptime()), node: process.version });
  if (!ready) return J(res, { ok: false, loading: true, reason: ghState.err, error: 'در حال دریافت اطلاعات…' }, 503);
  if (p === 'leaderboard') {
    const by = url.searchParams.get('by') === 'wins' ? 'wins' : 'best';
    const all = Object.values(db.users).sort((a, b) => by === 'wins' ? (b.wins - a.wins || b.best - a.best || cmp(a, b)) : (b.best - a.best || b.wins - a.wins || cmp(a, b)));
    const me = userFromToken(req.headers['x-token']), i = me ? all.indexOf(me) : -1;
    return J(res, { ok: true, by, list: all.slice(0, 10).map(u => ({ username: u.name, best: u.best, wins: u.wins, sel: u.sel })), me: i >= 0 ? { rank: i + 1, total: all.length } : null });
  }
  if (p === 'me') { const u = userFromToken(req.headers['x-token']); return u ? J(res, { ok: true, user: pub(u) }) : E(res, 'auth', 401); }
  if (p === 'ice') return userFromToken(req.headers['x-token']) ? J(res, { ok: true, servers: ICE }) : E(res, 'auth', 401);
  if (req.method !== 'POST') return E(res, 'روش نامعتبر', 405);
  const b = await body(req), ip = ipOf(req);
  if (p === 'register') {
    const name = String(b.username || '').trim(), pw = String(b.password || '');
    if (!validName(name)) return E(res, 'نام کاربری باید ۳ تا ۱۶ حرف (فارسی، انگلیسی، عدد یا _) باشد');
    if (pw.length < 4 || pw.length > 64) return E(res, 'رمز عبور باید حداقل ۴ کاراکتر باشد');
    const k = norm(name); if (db.users[k]) return E(res, 'این نام کاربری قبلا ثبت شده است');
    const u = db.users[k] = { key: k, name, salt: '', hash: '', rcs: '', rch: '', rcl: 0, ops: [], ver: 0, best: 0, coins: 0, owned: ['afghan'], sel: 'afghan', wins: 0, losses: 0, games: 0, created: Date.now(), upd: Date.now() };
    const [, recovery] = await Promise.all([setPassword(u, pw), setCode(u)]); touch(u); save(true);
    return J(res, { ok: true, token: sign(u), user: pub(u), recovery });
  }
  if (p === 'login' || p === 'forgot') {
    const name = String(b.username || '').trim(), k = norm(name), fk = ip + '|' + k;
    if (blocked(fk)) return E(res, 'تلاش‌های ناموفق زیاد بود؛ چند دقیقه دیگر دوباره امتحان کن', 429);
    const u = db.users[k];
    if (p === 'login') {
      if (!u || !same(await hashPw(String(b.password || ''), u.salt), u.hash)) { fail(fk); return E(res, 'نام کاربری یا رمز عبور اشتباه است'); }
      return J(res, { ok: true, token: sign(u), user: pub(u) });
    }
    const pw = String(b.password || ''); if (pw.length < 4 || pw.length > 64) return E(res, 'رمز عبور جدید باید حداقل ۴ کاراکتر باشد');
    if (!u || !u.rch || !same(await codeHash(cleanCode(b.code), u.rcs, u.rcl), u.rch)) { fail(fk); return E(res, 'نام کاربری یا کد بازیابی درست نیست'); }
    await setPassword(u, pw); const recovery = await setCode(u); touch(u); save(true); fails.delete(fk);
    return J(res, { ok: true, token: sign(u), user: pub(u), recovery });
  }
  const u = userFromToken(req.headers['x-token']); if (!u) return E(res, 'auth', 401);
  if (p === 'passwd' || p === 'newcode') {
    const fk = ip + '|' + u.key; if (blocked(fk)) return E(res, 'تلاش‌های ناموفق زیاد بود؛ چند دقیقه دیگر دوباره امتحان کن', 429);
    if (!same(await hashPw(String(b.old || b.password || ''), u.salt), u.hash)) { fail(fk); return E(res, 'رمز عبور فعلی اشتباه است'); }
    if (p === 'newcode') { const recovery = await setCode(u); touch(u); save(true); return J(res, { ok: true, recovery, user: pub(u) }); }
    const pw = String(b.new || ''); if (pw.length < 4 || pw.length > 64) return E(res, 'رمز عبور جدید باید حداقل ۴ کاراکتر باشد');
    await setPassword(u, pw); touch(u); save(true); return J(res, { ok: true, token: sign(u), user: pub(u) });
  }
  if (p === 'score') { // idempotent: a retried request with the same op id is never counted twice
    const op = String(b.op || '').slice(0, 40);
    if (op && u.ops.includes(op)) return J(res, { ok: true, dup: true, user: pub(u) });
    const s = clamp(b.score); u.best = Math.max(u.best, s); u.coins += Math.floor(s / 2); u.games++;
    if (op) { u.ops.push(op); if (u.ops.length > 40) u.ops.shift(); }
    touch(u); save(); return J(res, { ok: true, user: pub(u) });
  }
  if (p === 'buy') {
    if (!IDS.includes(b.id)) return E(res, 'شخصیت نامعتبر');
    if (u.owned.includes(b.id)) return E(res, 'این شخصیت را قبلا خریده‌ای');
    if (u.coins < PRICE) return E(res, 'سکه کافی نداری');
    u.coins -= PRICE; u.owned.push(b.id); u.sel = b.id; touch(u); save(true); return J(res, { ok: true, user: pub(u) });
  }
  if (p === 'select') {
    if (!u.owned.includes(b.id)) return E(res, 'اول باید این شخصیت را بخری');
    u.sel = b.id; touch(u); save(); return J(res, { ok: true, user: pub(u) });
  }
  if (p === 'match') {
    const m = pending.get(String(b.mid));
    if (!m || !m.keys.includes(u.key)) return E(res, 'مسابقه نامعتبر');
    if (!m.rep[u.key] && !m.done) {
      m.rep[u.key] = { my: clamp(b.my), opp: clamp(b.opp) };
      if (Object.keys(m.rep).length === 2) resolve(m); else m.to = setTimeout(() => resolve(m), 8000);
    }
    await new Promise(r => { if (m.done) r(); else m.cbs.push(r); });
    return J(res, { ok: true, user: pub(u) });
  }
  return E(res, 'یافت نشد', 404);
}

const PAGE = path.join(__dirname, 'index.html');
const server = http.createServer(async (req, res) => {
  try {
    const u = new URL(req.url, 'http://x');
    if (u.pathname.startsWith('/api/')) return await api(req, res, u.pathname.slice(5), u);
    if (u.pathname !== '/' && u.pathname !== '/index.html') { res.writeHead(404); return res.end('404'); }
    fs.readFile(PAGE, (e, d) => {
      if (e) { res.writeHead(500); return res.end('index.html not found'); }
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' }); res.end(d);
    });
  } catch (e) { console.error(e); if (!res.headersSent) { res.writeHead(500); res.end(); } }
});

/* ---------------- matchmaking + signaling (game state itself goes phone-to-phone) ---------------- */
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
      if (!ready) return send(ws, { t: 'wait' });
      const u = userFromToken(m.token);
      if (!u) return send(ws, { t: 'err' });
      leave(ws); ws.me = { name: u.name, sel: u.sel, key: u.key };
      if (waiting && waiting !== ws && waiting.readyState === 1 && waiting.me.key !== u.key) {
        const a = waiting, b = ws, ms = +process.env.MATCH_MS || 240000; waiting = null;
        const r = { a, b }; a.room = b.room = r;
        r.t = setTimeout(() => { send(a, { t: 'end' }); send(b, { t: 'end' }); r.t2 = setTimeout(() => { if (a.room === r) a.room = null; if (b.room === r) b.room = null; }, 4000); }, ms + 1500);
        const map = Math.floor(Math.random() * MAPS_N), mid = crypto.randomBytes(8).toString('hex');
        pending.set(mid, { id: mid, keys: [a.me.key, b.me.key], rep: {}, cbs: [], done: 0 });
        setTimeout(() => pending.delete(mid), 20 * 60000).unref();
        send(a, { t: 'match', host: true, peer: b.me, map, mid, ms });
        send(b, { t: 'match', host: false, peer: a.me, map, mid, ms });
      } else { waiting = ws; send(ws, { t: 'wait' }); }
    } else if (m.t === 'cancel') leave(ws);
    else if ((m.t === 'sig' || m.t === 'rel') && ws.room) send(ws.room.a === ws ? ws.room.b : ws.room.a, { t: m.t, d: m.d });
  });
  ws.on('close', () => leave(ws));
  ws.on('error', () => { });
});
setInterval(() => wss.clients.forEach(c => { if (!c.alive) return c.terminate(); c.alive = false; try { c.ping(); } catch (e) { /* closed */ } }), 25000);

server.keepAliveTimeout = 120000; server.headersTimeout = 121000;
process.on('unhandledRejection', e => log('unhandledRejection', e && e.message));
process.on('uncaughtException', e => log('uncaughtException', e && e.stack));
server.listen(PORT, () => { log('hamkelasi on :' + PORT); boot().catch(e => log('boot error', e)); });
