'use strict';
/* XEROVANT accounts: email + password, Google sign-in, server-side sessions, per-user saved data, and the
   terminal itself (private/app.html) which is only handed out by this server. Zero npm dependencies. */
const crypto = require('node:crypto'), fs = require('node:fs'), zlib = require('node:zlib');
module.exports = function (o) {
  const log = o.log || console.log, db = o.db, GID = String(o.googleId || '').trim(), MAXDATA = 700 * 1024;
  const JWKS_URL = o.jwksUrl || 'https://www.googleapis.com/oauth2/v3/certs', SESS_MS = 30 * 864e5;
  db.exec(`CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT UNIQUE, pw TEXT, gsub TEXT, verified INTEGER, name TEXT, created INTEGER, last INTEGER);
CREATE TABLE IF NOT EXISTS sessions(h TEXT PRIMARY KEY, uid INTEGER, exp INTEGER, created INTEGER) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS udata(uid INTEGER PRIMARY KEY, d TEXT, rev INTEGER, upd INTEGER);
CREATE TABLE IF NOT EXISTS codes(email TEXT, kind TEXT, h TEXT, exp INTEGER, tries INTEGER, PRIMARY KEY(email,kind)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS sess_uid ON sessions(uid);`);
  const q = {
    uByEmail: db.prepare('SELECT * FROM users WHERE email=?'), uById: db.prepare('SELECT * FROM users WHERE id=?'),
    uNew: db.prepare('INSERT INTO users(email,pw,gsub,verified,name,created,last) VALUES(?,?,?,?,?,?,?)'),
    uPw: db.prepare('UPDATE users SET pw=?, verified=1 WHERE id=?'), uPwOnly: db.prepare('UPDATE users SET pw=? WHERE id=?'), uG: db.prepare('UPDATE users SET gsub=?, verified=1, name=COALESCE(NULLIF(name,\'\'),?) WHERE id=?'),
    uVer: db.prepare('UPDATE users SET verified=1 WHERE id=?'), uLast: db.prepare('UPDATE users SET last=? WHERE id=?'), uDel: db.prepare('DELETE FROM users WHERE id=?'), uN: db.prepare('SELECT COUNT(*) c FROM users'),
    uN24: db.prepare('SELECT COUNT(*) c FROM users WHERE created>?'),
    sNew: db.prepare('INSERT INTO sessions VALUES(?,?,?,?)'), sGet: db.prepare('SELECT * FROM sessions WHERE h=?'), sDel: db.prepare('DELETE FROM sessions WHERE h=?'),
    sDelU: db.prepare('DELETE FROM sessions WHERE uid=?'), sExt: db.prepare('UPDATE sessions SET exp=? WHERE h=?'), sGc: db.prepare('DELETE FROM sessions WHERE exp<?'),
    dGet: db.prepare('SELECT d,rev,upd FROM udata WHERE uid=?'), dPut: db.prepare('INSERT OR REPLACE INTO udata VALUES(?,?,?,?)'), dDel: db.prepare('DELETE FROM udata WHERE uid=?'),
    cGet: db.prepare('SELECT * FROM codes WHERE email=? AND kind=?'), cPut: db.prepare('INSERT OR REPLACE INTO codes VALUES(?,?,?,?,0)'), cTry: db.prepare('UPDATE codes SET tries=tries+1 WHERE email=? AND kind=?'), cDel: db.prepare('DELETE FROM codes WHERE email=? AND kind=?'),
  };
  /* ---------- helpers ---------- */
  const sha = s => crypto.createHash('sha256').update(s).digest('hex');
  const scrypt = (pw, salt) => new Promise((ok, no) => crypto.scrypt(pw, salt, 32, { N: 16384, r: 8, p: 1, maxmem: 64 * 1024 * 1024 }, (e, k) => e ? no(e) : ok(k)));
  async function hashPw(pw) { const salt = crypto.randomBytes(16); return 's1$' + salt.toString('base64') + '$' + (await scrypt(pw, salt)).toString('base64'); }
  async function checkPw(pw, stored) {
    const p = String(stored || '').split('$'); if (p[0] !== 's1' || p.length !== 3) { await scrypt(pw, Buffer.alloc(16)); return false; }   // equal work either way
    const want = Buffer.from(p[2], 'base64'), got = await scrypt(pw, Buffer.from(p[1], 'base64')); return want.length === got.length && crypto.timingSafeEqual(want, got);
  }
  const normEmail = e => { e = String(e || '').trim().toLowerCase(); return e.length <= 254 && /^[^\s@<>()"',;:\\]+@[^\s@<>()"',;:\\]+\.[a-z]{2,}$/.test(e) ? e : null; };
  const ipOf = req => String(req.headers['fly-client-ip'] || req.socket.remoteAddress || '');
  const bearer = req => { const m = /^Bearer\s+([A-Za-z0-9._-]{20,4096})$/.exec(String(req.headers.authorization || '')); return m ? m[1] : null; };
  function userOf(req) {
    if (sbMode) return req._u || null;
    const t = bearer(req); if (!t) return null; const h = sha(t), s = q.sGet.get(h), now = Date.now();
    if (!s || s.exp < now) { if (s) q.sDel.run(h); return null; }
    const u = q.uById.get(s.uid); if (!u) return null;
    if (s.exp - now < SESS_MS / 2) q.sExt.run(now + SESS_MS, h);
    return u;
  }
  function newSession(uid) { const t = crypto.randomBytes(32).toString('base64url'), now = Date.now(); q.sNew.run(sha(t), uid, now + SESS_MS, now); return t; }
  const pub = u => ({ id: u.id, email: u.email, name: u.name || '', google: !!u.gsub, password: !!u.pw });
  const hits = new Map();   // rate limits: key -> {n,t}
  function hit(key, max, ms) { const now = Date.now(); let r = hits.get(key); if (!r || now - r.t > ms) { r = { n: 0, t: now }; hits.set(key, r); } if (hits.size > 8000) for (const [k, v] of hits) if (now - v.t > 3600e3) hits.delete(k); return ++r.n > max; }
  const clear = key => hits.delete(key);
  function body(req, max, cb) {
    let b = '', dead = false; req.on('data', d => { if (dead) return; b += d; if (b.length > max) { dead = true; cb(null, 413); req.destroy(); } });
    req.on('end', () => { if (dead) return; try { cb(JSON.parse(b || '{}')); } catch { cb(null, 400); } });
  }
  function originOk(req) { const og = String(req.headers.origin || '').replace(/\/$/, ''); return !og || !o.origins || o.origins.includes('*') || o.origins.includes(og); }

  /* ---------- Supabase mode: Supabase Auth does sign-up / sign-in / emails / Google; we only verify its tokens ---------- */
  const SB_URL = String(process.env.SUPABASE_URL || '').trim().replace(/\/+$/, ''), SB_KEY = String(process.env.SUPABASE_ANON_KEY || '').trim(), SB_SVC = String(process.env.SUPABASE_SERVICE_KEY || '').trim();
  const NF_URL = String(process.env.IDENTITY_URL || '').trim().replace(/\/+$/, '');   // Netlify Identity: https://YOURSITE.netlify.app/.netlify/identity
  const GT = NF_URL || (SB_URL ? SB_URL + '/auth/v1' : ''), sbMode = !!(NF_URL || (SB_URL && SB_KEY)), sbGoogle = process.env.SUPABASE_GOOGLE === 'on' || process.env.IDENTITY_GOOGLE === 'on';
  const PROV = new Set(String(process.env.AUTH_PROVIDERS || '').toLowerCase().split(/[\s,]+/).filter(x => /^(google|github|gitlab|bitbucket)$/.test(x))); if (sbGoogle) PROV.add('google');
  const sbCache = new Map(), qBySub = db.prepare('SELECT * FROM users WHERE gsub=?');
  async function sbUser(tok) {
    const h = sha(tok), now = Date.now(), c = sbCache.get(h); if (c && c.exp > now) return c.u;
    let u = null;
    try {
      const r = await fetch(GT + '/user', { headers: Object.assign(SB_KEY ? { apikey: SB_KEY } : {}, { Authorization: 'Bearer ' + tok }), signal: AbortSignal.timeout(8000) });
      if (r.ok) { const j = await r.json(), email = normEmail(j.email); if (email && j.id && (j.email_confirmed_at || j.confirmed_at)) {
        const name = String((j.user_metadata && (j.user_metadata.name || j.user_metadata.full_name)) || '').slice(0, 80); let row = qBySub.get(String(j.id)) || q.uByEmail.get(email);
        if (!row) { const t = Date.now(), x = q.uNew.run(email, null, String(j.id), 1, name, t, t); row = q.uById.get(Number(x.lastInsertRowid)); notifyNew(email, 'supabase'); }
        else { if (row.gsub !== String(j.id)) db.prepare('UPDATE users SET gsub=? WHERE id=?').run(String(j.id), row.id); q.uLast.run(now, row.id); row = q.uById.get(row.id); }
        u = row; } }
      else if (r.status !== 401 && r.status !== 403) throw new Error('supabase ' + r.status);
    } catch (e) { log('auth: supabase check failed', e.message); return c ? c.u : null; }
    if (sbCache.size > 2000) sbCache.clear(); sbCache.set(h, { u, exp: now + (u ? 60e3 : 10e3) }); return u;
  }
  async function prime(req) { if (!sbMode || req._u !== undefined) return; const t = bearer(req); req._u = t ? await sbUser(t) : null; }
  /* ---------- email (optional) ---------- */
  const BREVO = process.env.BREVO_API_KEY || '', RESEND = process.env.RESEND_API_KEY || '', FROM = process.env.MAIL_FROM || '', FROM_NAME = process.env.MAIL_NAME || 'XEROVANT';
  const mailOn = () => !!(FROM && (BREVO || RESEND || o.mailer));
  async function mail(to, subject, text) {
    if (o.mailer) return o.mailer(to, subject, text);
    if (BREVO) { const r = await fetch('https://api.brevo.com/v3/smtp/email', { method: 'POST', headers: { 'api-key': BREVO, 'content-type': 'application/json' }, body: JSON.stringify({ sender: { email: FROM, name: FROM_NAME }, to: [{ email: to }], subject, textContent: text }), signal: AbortSignal.timeout(15000) }); if (!r.ok) throw new Error('brevo ' + r.status); return; }
    if (RESEND) { const r = await fetch('https://api.resend.com/emails', { method: 'POST', headers: { authorization: 'Bearer ' + RESEND, 'content-type': 'application/json' }, body: JSON.stringify({ from: `${FROM_NAME} <${FROM}>`, to: [to], subject, text }), signal: AbortSignal.timeout(15000) }); if (!r.ok) throw new Error('resend ' + r.status); return; }
    throw new Error('no mail provider');
  }
  async function sendCode(email, kind) {
    const code = String(crypto.randomInt(0, 1e6)).padStart(6, '0'); q.cPut.run(email, kind, sha(email + kind + code), Date.now() + 15 * 60000);
    await mail(email, kind === 'verify' ? 'Your XEROVANT verification code' : 'Your XEROVANT password reset code',
      `Your XEROVANT code is ${code}\n\nIt expires in 15 minutes. If you didn't ask for it, ignore this email - nobody can use it without access to this inbox.`);
  }
  function codeOk(email, kind, code) {
    const r = q.cGet.get(email, kind); if (!r || r.exp < Date.now() || r.tries >= 5) return false; q.cTry.run(email, kind);
    const a = Buffer.from(r.h), b = Buffer.from(sha(email + kind + String(code || '').replace(/\D/g, ''))); if (a.length === b.length && crypto.timingSafeEqual(a, b)) { q.cDel.run(email, kind); return true; } return false;
  }
  /* ---------- Google ID token ---------- */
  let jwks = null, jwksAt = 0;
  async function getKey(kid) {
    const now = Date.now(); if (!jwks || (now - jwksAt > 3600e3) || (!jwks.find(k => k.kid === kid) && now - jwksAt > 60e3)) { const r = await fetch(JWKS_URL, { signal: AbortSignal.timeout(10000) }); if (!r.ok) throw new Error('jwks ' + r.status); jwks = (await r.json()).keys || []; jwksAt = now; }
    return jwks.find(k => k.kid === kid) || null;
  }
  async function googleVerify(tok) {
    const p = String(tok || '').split('.'); if (p.length !== 3 || tok.length > 4096) throw new Error('bad token');
    const head = JSON.parse(Buffer.from(p[0], 'base64url')), pay = JSON.parse(Buffer.from(p[1], 'base64url'));
    if (head.alg !== 'RS256') throw new Error('alg');
    const jwk = await getKey(head.kid); if (!jwk) throw new Error('kid');
    const ok = crypto.verify('RSA-SHA256', Buffer.from(p[0] + '.' + p[1]), crypto.createPublicKey({ key: jwk, format: 'jwk' }), Buffer.from(p[2], 'base64url')); if (!ok) throw new Error('sig');
    if (pay.aud !== GID) throw new Error('aud'); if (pay.iss !== 'accounts.google.com' && pay.iss !== 'https://accounts.google.com') throw new Error('iss');
    if (!(pay.exp * 1000 > Date.now())) throw new Error('exp'); if (!pay.sub || !(pay.email_verified === true || pay.email_verified === 'true')) throw new Error('email');
    return { sub: String(pay.sub), email: normEmail(pay.email), name: String(pay.name || '').slice(0, 80) };
  }
  /* ---------- app delivery ---------- */
  let html = null; const load = () => { try { html = fs.readFileSync(o.appFile, 'utf8'); log('auth: app loaded', Math.round(html.length / 1024) + ' KB'); } catch (e) { html = null; log('auth: app missing', e.message); } };
  load();
  function serveApp(req, res, u, json) {
    const ip = ipOf(req); if (hit('app' + ip, 40, 600e3)) return json(429, { error: 'Too many loads. Try again in a few minutes.' });
    if (!originOk(req)) return json(403, { error: 'Not allowed from this site' });
    if (!html) load(); if (!html) return json(503, { error: 'App not installed on the server' });
    const us = userOf(req), lic = crypto.createHmac('sha256', o.secret || 'xv').update((us ? 'u' + us.id : 'g' + ip) + new Date().toISOString().slice(0, 10)).digest('hex').slice(0, 16);
    const mark = `<meta name="xv-licence" content="${lic}"><!-- XEROVANT terminal. Licensed use only. (c) XEROVANT. Copying or reselling is prohibited. Licence ${lic} -->`;
    const out = html.replace(/<head>/i, '<head>' + mark);
    const h = { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store', 'Access-Control-Allow-Origin': o.cors(req), 'Vary': 'Origin, Accept-Encoding, Authorization', 'X-Content-Type-Options': 'nosniff', 'Referrer-Policy': 'no-referrer', 'X-Robots-Tag': 'noindex' };
    if (/\bgzip\b/.test(req.headers['accept-encoding'] || '')) { h['Content-Encoding'] = 'gzip'; res.writeHead(200, h); res.end(zlib.gzipSync(out, { level: 5 })); } else { res.writeHead(200, h); res.end(out); }
  }
  /* ---------- routes ---------- */
  const NEWSESS = (u, extra) => Object.assign({ ok: true, token: newSession(u.id), user: pub(u) }, extra || {});
  const BAD = 'Wrong email or password.';
  function notifyNew(email, how) { try { if (o.admin && o.tgSend) { const n = q.uN.get().c; o.tgSend(String(o.admin), `New XEROVANT account (${how}): ${email}\nTotal users: ${n}`); } } catch {} }
  function handle(req, res, u, jsonFn) {
    const p = u.pathname, json = (c, x) => jsonFn(c, x);
    if (p === '/api/app' && req.method === 'GET') { serveApp(req, res, u, json); return true; }
    if (!p.startsWith('/api/auth/') && p !== '/api/me/data') return false;
    const ip = ipOf(req);
    if (p === '/api/auth/config' && req.method === 'GET') { json(200, sbMode ? { supabase: { base: GT, anon: SB_KEY, google: sbGoogle, providers: [...PROV], netlify: !!NF_URL } } : { google: GID || null, email: true, verify: mailOn(), reset: mailOn() }); return true; }
    if (p === '/api/auth/me' && req.method === 'GET') { const us = userOf(req); if (!us) json(401, { error: 'Not signed in' }); else json(200, { ok: true, user: pub(us) }); return true; }
    if (p === '/api/me/data') {
      const us = userOf(req); if (!us) { json(401, { error: 'Not signed in' }); return true; }
      if (req.method === 'GET') { const r = q.dGet.get(us.id); let d = {}; try { d = r ? JSON.parse(r.d) : {}; } catch {} json(200, { ok: true, d, rev: r ? r.rev : 0, upd: r ? r.upd : 0 }); return true; }
      if (req.method === 'PUT' || req.method === 'POST') {
        if (!originOk(req)) { json(403, { error: 'Not allowed from this site' }); return true; }
        if (hit('put' + us.id, 120, 60e3)) { json(429, { error: 'Slow down' }); return true; }
        body(req, MAXDATA + 2048, (b, err) => {
          if (!b || typeof b.d !== 'object' || Array.isArray(b.d) || !b.d) return json(err || 400, { error: err === 413 ? 'Too much data' : 'Bad request' });
          const d = {}; let n = 0; for (const [k, v] of Object.entries(b.d)) { if (!/^xv_.{1,120}$/s.test(k) || typeof v !== 'string') continue; d[k] = v; n++; if (n > 2000) break; }
          const s = JSON.stringify(d); if (s.length > MAXDATA) return json(413, { error: 'Too much data' });
          const rev = Date.now(); q.dPut.run(us.id, s, rev, rev); json(200, { ok: true, rev, bytes: s.length });
        }); return true;
      }
      json(405, { error: 'method' }); return true;
    }
    if (req.method !== 'POST') { json(405, { error: 'method' }); return true; }
    if (sbMode && p !== '/api/auth/delete' && p !== '/api/auth/logout') { json(404, { error: 'not found' }); return true; }
    if (!originOk(req)) { json(403, { error: 'Not allowed from this site' }); return true; }
    if (p === '/api/auth/logout') { const t = bearer(req); if (t) q.sDel.run(sha(t)); json(200, { ok: true }); return true; }
    body(req, 4096, async (b, err) => {
      try {
        if (!b) return json(err || 400, { error: 'Bad request' });
        if (p === '/api/auth/signup') {
          if (hit('su' + ip, 8, 3600e3)) return json(429, { error: 'Too many sign-ups from here. Try later.' });
          const email = normEmail(b.email), pw = String(b.password || ''), name = String(b.name || '').trim().slice(0, 80);
          if (!email) return json(400, { error: 'Enter a valid email address.' });
          if (pw.length < 8 || pw.length > 200) return json(400, { error: 'Password must be at least 8 characters.' });
          const ex = q.uByEmail.get(email);
          if (ex) { if (ex.verified || !mailOn()) return json(409, { error: 'An account with this email already exists. Sign in instead.' }); const h = await hashPw(pw); q.uPwOnly.run(h, ex.id); await sendCode(email, 'verify'); return json(200, { ok: true, verify: true }); }
          const h = await hashPw(pw), now = Date.now();
          if (mailOn()) { q.uNew.run(email, h, null, 0, name, now, now); try { await sendCode(email, 'verify'); } catch (e) { log('auth: mail failed', e.message); return json(502, { error: 'Could not send the verification email. Try again shortly.' }); } return json(200, { ok: true, verify: true }); }
          const r = q.uNew.run(email, h, null, 1, name, now, now); const us = q.uById.get(Number(r.lastInsertRowid)); notifyNew(email, 'email'); return json(200, NEWSESS(us));
        }
        if (p === '/api/auth/verify') {
          const email = normEmail(b.email); if (!email) return json(400, { error: 'Bad request' });
          if (hit('vf' + ip, 20, 900e3)) return json(429, { error: 'Too many attempts. Try later.' });
          const us = q.uByEmail.get(email); if (!us || !codeOk(email, 'verify', b.code)) return json(400, { error: 'That code is wrong or expired.' });
          q.uVer.run(us.id); q.uLast.run(Date.now(), us.id); notifyNew(email, 'email'); return json(200, NEWSESS(us));
        }
        if (p === '/api/auth/login') {
          const email = normEmail(b.email), pw = String(b.password || '').slice(0, 200), kE = 'le' + email, kI = 'li' + ip;
          if (!email || !pw) return json(401, { error: BAD });
          if (hit(kI + 'c', 60, 900e3) || (hits.get(kE) && hits.get(kE).n >= 8 && Date.now() - hits.get(kE).t < 900e3) || (hits.get(kI) && hits.get(kI).n >= 15 && Date.now() - hits.get(kI).t < 900e3)) return json(429, { error: 'Too many attempts. Try again in 15 minutes.' });
          const us = q.uByEmail.get(email), good = await checkPw(pw, us && us.pw);
          if (!us || !good) { hit(kE, 99, 900e3); hit(kI, 99, 900e3); return json(401, { error: us && !us.pw && us.gsub ? 'This account uses Google. Use "Continue with Google".' : BAD }); }
          if (!us.verified) { try { await sendCode(email, 'verify'); } catch {} return json(403, { error: 'Verify your email first - we sent a new code.', verify: true }); }
          clear(kE); q.uLast.run(Date.now(), us.id); return json(200, NEWSESS(us));
        }
        if (p === '/api/auth/google') {
          if (!GID) return json(503, { error: 'Google sign-in is not set up yet.' });
          if (hit('go' + ip, 30, 900e3)) return json(429, { error: 'Too many attempts. Try later.' });
          let g; try { g = await googleVerify(b.credential); } catch (e) { log('auth: google rejected', e.message); return json(401, { error: 'Google sign-in failed. Try again.' }); }
          if (!g.email) return json(401, { error: 'Google sign-in failed. Try again.' });
          let us = q.uByEmail.get(g.email), fresh = false;
          if (!us) { const now = Date.now(), r = q.uNew.run(g.email, null, g.sub, 1, g.name, now, now); us = q.uById.get(Number(r.lastInsertRowid)); fresh = true; }
          else { if (us.gsub && us.gsub !== g.sub) return json(401, { error: 'Google sign-in failed. Try again.' }); q.uG.run(g.sub, g.name, us.id); us = q.uById.get(us.id); q.uLast.run(Date.now(), us.id); }
          if (fresh) notifyNew(g.email, 'google'); return json(200, NEWSESS(us));
        }
        if (p === '/api/auth/forgot') {
          const email = normEmail(b.email); if (!mailOn()) return json(503, { error: 'Password reset by email is not available yet. Contact support.' });
          if (hit('fg' + ip, 6, 3600e3) || (email && hit('fe' + email, 4, 3600e3))) return json(429, { error: 'Too many requests. Try later.' });
          const us = email && q.uByEmail.get(email); if (us) { try { await sendCode(email, 'reset'); } catch (e) { log('auth: mail failed', e.message); } }
          return json(200, { ok: true });
        }
        if (p === '/api/auth/reset') {
          const email = normEmail(b.email), pw = String(b.password || ''); if (!email) return json(400, { error: 'Bad request' });
          if (pw.length < 8 || pw.length > 200) return json(400, { error: 'Password must be at least 8 characters.' });
          if (hit('rs' + ip, 20, 900e3)) return json(429, { error: 'Too many attempts. Try later.' });
          const us = q.uByEmail.get(email); if (!us || !codeOk(email, 'reset', b.code)) return json(400, { error: 'That code is wrong or expired.' });
          q.uPw.run(await hashPw(pw), us.id); q.sDelU.run(us.id); clear('le' + email); return json(200, NEWSESS(q.uById.get(us.id)));
        }
        if (p === '/api/auth/delete') {
          const us = userOf(req); if (!us) return json(401, { error: 'Not signed in' });
          if (sbMode) { let full = false; if (SB_SVC && SB_URL && !NF_URL && us.gsub) { try { const r = await fetch(SB_URL + '/auth/v1/admin/users/' + encodeURIComponent(us.gsub), { method: 'DELETE', headers: { apikey: SB_SVC, Authorization: 'Bearer ' + SB_SVC }, signal: AbortSignal.timeout(8000) }); full = r.ok; } catch {} }
            q.sDelU.run(us.id); q.dDel.run(us.id); q.uDel.run(us.id); sbCache.clear(); return json(200, { ok: true, full }); }
          if (us.pw && !(await checkPw(String(b.password || ''), us.pw))) return json(401, { error: 'Wrong password.' });
          q.sDelU.run(us.id); q.dDel.run(us.id); q.cDel.run(us.email, 'verify'); q.cDel.run(us.email, 'reset'); q.uDel.run(us.id); return json(200, { ok: true });
        }
        return json(404, { error: 'not found' });
      } catch (e) { log('auth error', p, e.message); json(500, { error: 'Something went wrong. Try again.' }); }
    });
    return true;
  }
  function command(chat, text) {
    if (!o.admin || chat !== String(o.admin)) return null; if (!/^\/users\b/.test(String(text || '').trim())) return null;
    return `XEROVANT users: ${q.uN.get().c} total, ${q.uN24.get(Date.now() - 864e5).c} in the last 24h.\nSign-in: email${GID ? ' + Google' : ''}. Email verification: ${mailOn() ? 'on' : 'OFF'}.`;
  }
  setInterval(() => { try { q.sGc.run(Date.now()); } catch {} }, 3600e3).unref();
  return { handle, command, userOf, prime, status: () => ({ supabase: sbMode, google: !!GID, mail: mailOn(), app: !!html, users: q.uN.get().c }) };
};
