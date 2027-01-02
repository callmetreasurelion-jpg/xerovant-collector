'use strict';
/* XEROVANT accounts: email + password, Google sign-in, server-side sessions, per-user saved data, and the
   terminal itself (private/app.html) which is only handed out by this server. Zero npm dependencies. */
const crypto = require('node:crypto'), fs = require('node:fs'), zlib = require('node:zlib');
module.exports = function (o) {
  const log = o.log || console.log, db = o.db, GID = String(o.googleId || '').trim(), MAXDATA = 700 * 1024;
  const JWKS_URL = o.jwksUrl || 'https://www.googleapis.com/oauth2/v3/certs', SESS_MS = 365 * 864e5;
  db.exec(`CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT UNIQUE, pw TEXT, gsub TEXT, verified INTEGER, name TEXT, created INTEGER, last INTEGER);
CREATE TABLE IF NOT EXISTS sessions(h TEXT PRIMARY KEY, uid INTEGER, exp INTEGER, created INTEGER) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS udata(uid INTEGER PRIMARY KEY, d TEXT, rev INTEGER, upd INTEGER);
CREATE TABLE IF NOT EXISTS codes(email TEXT, kind TEXT, h TEXT, exp INTEGER, tries INTEGER, PRIMARY KEY(email,kind)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS sess_uid ON sessions(uid);`);
  for (const c of ['plan TEXT', 'plan_until INTEGER', 'uname TEXT', 'portal TEXT', 'pay_note TEXT', 'uname_n INTEGER DEFAULT 0', 'uname_at INTEGER']) { try { db.exec('ALTER TABLE users ADD COLUMN ' + c); } catch {} }
  try { db.exec('CREATE UNIQUE INDEX IF NOT EXISTS users_uname ON users(uname COLLATE NOCASE)'); } catch {}
  const RESERVED = new Set(['admin', 'administrator', 'root', 'support', 'xerovant', 'staff', 'moderator', 'system', 'help', 'owner', 'official', 'null', 'undefined']);
  const unameErr = n => !/^[A-Za-z0-9_]{3,20}$/.test(n) ? 'Username must be 3 to 20 letters, numbers or underscores.' : RESERVED.has(n.toLowerCase()) ? 'That username is not available.' : null;
  const COMMON = ['password', 'passw0rd', '12345678', '123456789', '1234567890', 'qwertyuiop', 'iloveyou', 'letmein', 'welcome', 'admin123', 'abc12345', 'trading', 'bitcoin', 'xerovant'];
  const pwErr = (pw, email, un) => { pw = String(pw || ''); const l = pw.toLowerCase();
    if (pw.length < 10) return 'Password must be at least 10 characters.'; if (pw.length > 200) return 'Password is too long.';
    if (!/[a-z]/.test(pw) || !/[A-Z]/.test(pw) || !/\d/.test(pw) || !/[^A-Za-z0-9]/.test(pw)) return 'Password needs an uppercase letter, a lowercase letter, a number and a symbol.';
    if (COMMON.some(c => l.includes(c))) return 'That password is too easy to guess.';
    if (email && l.includes(String(email).split('@')[0].toLowerCase()) && String(email).split('@')[0].length >= 4) return 'Password must not contain your email name.';
    if (un && un.length >= 3 && l.includes(String(un).toLowerCase())) return 'Password must not contain your username.';
    if (/(.)\1{3,}/.test(pw)) return 'Avoid repeating the same character.'; return null; };
  const PLANS = process.env.PLANS !== 'off', ADMINS = new Set(['theerealhunter@gmail.com'].concat(String(process.env.ADMIN_EMAILS || '').toLowerCase().split(/[\s,]+/).filter(Boolean))), UPGRADE = String(process.env.UPGRADE_URL || '').trim();
  db.exec('CREATE TABLE IF NOT EXISTS promos(code TEXT PRIMARY KEY, kind TEXT, val INTEGER, max INTEGER, used INTEGER DEFAULT 0, exp INTEGER)');
  db.exec('CREATE TABLE IF NOT EXISTS redeemed(code TEXT, uid INTEGER, t INTEGER, PRIMARY KEY(code,uid))');
  db.exec('CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT)');
  db.exec('CREATE TABLE IF NOT EXISTS banned(email TEXT PRIMARY KEY, uname TEXT, t INTEGER, note TEXT)');
  const isBanned = e => !!db.prepare('SELECT 1 FROM banned WHERE email=?').get(String(e || '').trim().toLowerCase());
  try { if (!db.prepare("SELECT 1 FROM meta WHERE k='plans_reset_v13'").get()) { db.prepare("UPDATE users SET plan=NULL, plan_until=0, pay_note=NULL WHERE email NOT IN ('theerealhunter@gmail.com')").run(); db.prepare("INSERT INTO meta VALUES('plans_reset_v13','1')").run(); } } catch (e) { log && log('plans reset failed ' + e.message); }
  const planOf = u => !PLANS || !u ? (PLANS ? 'free' : 'pro') : (ADMINS.has(u.email) || (u.plan === 'pro' && (!u.plan_until || u.plan_until > Date.now()))) ? 'pro' : 'free';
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
    const u = q.uById.get(s.uid); if (!u) return null; if (isBanned(u.email)) { q.sDel.run(h); return null; }
    if (s.exp - now < SESS_MS / 2) q.sExt.run(now + SESS_MS, h);
    return u;
  }
  function newSession(uid) { const t = crypto.randomBytes(32).toString('base64url'), now = Date.now(); q.sNew.run(sha(t), uid, now + SESS_MS, now); return t; }
  const UN_GAP = 60 * 864e5;   // a username can be changed once every 60 days
  const pub = u => ({ id: u.id, email: u.email, name: u.name || '', google: !!u.gsub, password: !!u.pw, plan: planOf(u), until: u.plan_until || 0, username: u.uname || '', unameLeft: !u.uname || !u.uname_at || Date.now() - u.uname_at >= UN_GAP ? 1 : 0, unameNext: u.uname && u.uname_at ? u.uname_at + UN_GAP : 0, portal: u.portal || '', renew: u.pay_note || '', admin: ADMINS.has(u.email) });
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
  async function sbUser(tok, req) {
    const h = sha(tok), now = Date.now(), c = sbCache.get(h); if (c && c.exp > now) return c.u;
    let u = null;
    try {
      let r; for (let k = 0; k < 2; k++) { try { r = await fetch(GT + '/user', { headers: Object.assign(SB_KEY ? { apikey: SB_KEY } : {}, { Authorization: 'Bearer ' + tok }), signal: AbortSignal.timeout(7000) }); break; } catch (e) { if (k) throw e; await new Promise(z => setTimeout(z, 400)); } }
      if (r.ok) { const j = await r.json(), email = normEmail(j.email); if (email && j.id && (j.email_confirmed_at || j.confirmed_at) && !isBanned(email)) {
        const name = String((j.user_metadata && (j.user_metadata.name || j.user_metadata.full_name)) || '').slice(0, 80); let row = qBySub.get(String(j.id)) || q.uByEmail.get(email);
        if (!row) { const t = Date.now(), x = q.uNew.run(email, null, String(j.id), 1, name, t, t); row = q.uById.get(Number(x.lastInsertRowid)); notifyNew(email, 'supabase'); }
        else { if (row.gsub !== String(j.id)) db.prepare('UPDATE users SET gsub=? WHERE id=?').run(String(j.id), row.id); q.uLast.run(now, row.id); row = q.uById.get(row.id); }
        u = row; } }
      else if (r.status !== 401 && r.status !== 403) throw new Error('supabase ' + r.status);
    } catch (e) { log('auth: supabase check failed', e.message); if (c) return c.u; if (req) req._down = true; return null; }
    if (sbCache.size > 2000) sbCache.clear(); sbCache.set(h, { u, exp: now + (u ? 60e3 : 10e3) }); return u;
  }
  async function prime(req) { if (!sbMode || req._u !== undefined) return; const t = bearer(req); req._u = t ? await sbUser(t, req) : null; }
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
    const gateway = String(process.env.LIVE_GATEWAY_URL || '').trim();
    const safeGateway = /^wss:\/\/[a-z0-9.-]+(?::\d+)?\/api\/live$/i.test(gateway) ? gateway : '';
    const liveConfig = '<script>window.XV_LIVE_GATEWAY=' + JSON.stringify(safeGateway) + ';</script>';
    const out = html.replace(/<head>/i, '<head>' + mark + liveConfig);
    const h = { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store', 'Access-Control-Allow-Origin': o.cors(req), 'Vary': 'Origin, Accept-Encoding, Authorization', 'X-Content-Type-Options': 'nosniff', 'Referrer-Policy': 'no-referrer', 'X-Robots-Tag': 'noindex' };
    if (/\bgzip\b/.test(req.headers['accept-encoding'] || '')) { h['Content-Encoding'] = 'gzip'; res.writeHead(200, h); res.end(zlib.gzipSync(out, { level: 5 })); } else { res.writeHead(200, h); res.end(out); }
  }
  /* ---------- routes ---------- */
  const NEWSESS = (u, extra) => Object.assign({ ok: true, token: newSession(u.id), user: pub(u) }, extra || {});
  const BAD = 'Wrong email or password.';
  function notifyNew(email, how) { try { if (o.admin && o.tgSend) { const n = q.uN.get().c; o.tgSend(String(o.admin), `New XEROVANT account (${how}): ${email}\nTotal users: ${n}`); } } catch {} }

  /* ---------- billing: provider-agnostic checkout links + signed webhook ---------- */
  const envU = k => { const v = String(process.env[k] || '').trim(); return /^https:\/\//i.test(v) ? v : ''; };
  const BILL = { price: +process.env.PRICE_MONTH || 12, year: +process.env.PRICE_YEAR || 120, monthly: envU('CHECKOUT_MONTHLY') || UPGRADE || '', yearly: envU('CHECKOUT_YEARLY'), months: envU('CHECKOUT_MONTHS'), portal: envU('BILLING_PORTAL'), refundDays: 7, maxMonths: 36 };
  const PAY_SECRET = String(process.env.PAY_SECRET || '');
  const tse = (a, b) => { a = Buffer.from(String(a)); b = Buffer.from(String(b)); return a.length === b.length && crypto.timingSafeEqual(a, b); };
  function payOk(req, raw) {
    if (!PAY_SECRET) return false; const h = req.headers, hx = k => crypto.createHmac('sha256', k).update(raw).digest('hex');
    if (h['paddle-signature']) { const m = {}; String(h['paddle-signature']).split(';').forEach(x => { const i = x.indexOf('='); if (i > 0) m[x.slice(0, i).trim()] = x.slice(i + 1).trim(); }); if (!m.ts || !m.h1 || Math.abs(Date.now() / 1000 - +m.ts) > 600) return false; return tse(crypto.createHmac('sha256', PAY_SECRET).update(m.ts + ':' + raw).digest('hex'), m.h1); }
    if (h['webhook-signature'] && h['webhook-id'] && h['webhook-timestamp']) {   // Standard Webhooks (Polar, Dodo, Creem ...)
      if (Math.abs(Date.now() / 1000 - +h['webhook-timestamp']) > 600) return false; const msg = h['webhook-id'] + '.' + h['webhook-timestamp'] + '.' + raw, keys = [Buffer.from(PAY_SECRET)];
      try { keys.push(Buffer.from(PAY_SECRET.replace(/^whsec_/, ''), 'base64')); } catch {}
      const sigs = String(h['webhook-signature']).split(' ').map(x => x.replace(/^v1,/, ''));
      return keys.some(k => { const d = crypto.createHmac('sha256', k).update(msg).digest('base64'); return sigs.some(s => tse(d, s)); });
    }
    const g = String(h['x-signature'] || h['x-webhook-signature'] || h['x-hub-signature-256'] || '').replace(/^sha256=/, ''); return !!g && tse(hx(PAY_SECRET), g.toLowerCase());
  }
  const dig = (o, ps) => { for (const p of ps) { let v = o; for (const k of p.split('.')) v = v == null ? v : v[k]; if (v != null && v !== '') return v; } return null; };
  function payHook(req, json) {
    let raw = '', dead = false; req.on('data', d => { if (dead) return; raw += d; if (raw.length > 262144) { dead = true; json(413, { error: 'Too large' }); req.destroy(); } });
    req.on('end', () => {
      if (dead) return; if (!payOk(req, raw)) { log && log('pay webhook: bad signature'); return json(401, { error: 'Bad signature' }); }
      let ev; try { ev = JSON.parse(raw); } catch { return json(400, { error: 'Bad JSON' }); }
      const type = String(dig(ev, ['event_type', 'type', 'event', 'name']) || '').toLowerCase(), d = ev.data || ev.payload || ev;
      const em = normEmail(dig(d, ['custom_data.email', 'metadata.email', 'customer.email', 'customer_email', 'email', 'billing.email', 'user.email', 'buyer.email']) || dig(ev, ['email']));
      const us = em && q.uByEmail.get(em);
      const tell = t => { try { if (process.env.ADMIN_CHAT) o.tgSend(process.env.ADMIN_CHAT, t); } catch {} };
      if (!us) { tell('Payment event "' + type + '" but no XEROVANT account found for ' + (em || '(no email in payload)') + '. Grant manually: /pro email days'); return json(200, { ok: true, matched: false }); }
      if (/refund|chargeback|dispute/.test(type)) { db.prepare('UPDATE users SET plan=NULL, plan_until=0, pay_note=? WHERE id=?').run('refunded', us.id); sbCache.clear(); tell(em + ' refunded: set back to Free.'); return json(200, { ok: true }); }
      const portal = String(dig(d, ['urls.customer_portal', 'customer_portal_url', 'management_urls.cancel', 'portal_url', 'customer_portal.url']) || '');
      if (portal && /^https:\/\//i.test(portal)) db.prepare('UPDATE users SET portal=? WHERE id=?').run(portal.slice(0, 500), us.id);
      if (/cancel|expire|ended|revoke/.test(type) && !/uncancel/.test(type)) { db.prepare('UPDATE users SET pay_note=? WHERE id=?').run('cancelled \u2013 Pro stays until the paid period ends', us.id); sbCache.clear(); tell(em + ' cancelled (Pro stays to the end of the paid period).'); return json(200, { ok: true }); }
      if (/paid|complete|succe|activ|renew|created|confirmed|updated|resumed/.test(type) && !/fail|past_due|declin/.test(type)) {
        let end = Date.parse(dig(d, ['current_billing_period.ends_at', 'current_period_end', 'next_billed_at', 'next_billing_date', 'ends_at', 'expires_at', 'renews_at']) || '');
        const mo = +dig(d, ['custom_data.months', 'metadata.months', 'items.0.quantity']) || 0, yr = /year|annual/i.test(String(dig(d, ['billing_cycle.interval', 'recurring_interval', 'interval', 'items.0.price.billing_cycle.interval']) || ''));
        if (!(end > Date.now())) end = Date.now() + (mo > 0 ? Math.min(mo, 36) * 31 : yr ? 366 : 32) * 864e5;
        end = Math.min(end + 2 * 864e5, Date.now() + 400 * 864e5); if (us.plan_until && us.plan_until > end && us.plan === 'pro') end = us.plan_until;
        db.prepare('UPDATE users SET plan=?, plan_until=?, pay_note=? WHERE id=?').run('pro', end, 'active', us.id); sbCache.clear(); tell(em + ' paid (' + type + '): Pro until ' + new Date(end).toISOString().slice(0, 10) + '.'); return json(200, { ok: true });
      }
      json(200, { ok: true, ignored: type });
    });
  }
  function handle(req, res, u, jsonFn) {
    const p = u.pathname, json = (c, x) => jsonFn(c, x);
    if (p === '/api/app' && req.method === 'GET') { serveApp(req, res, u, json); return true; }
    if (p === '/api/pay/webhook' && req.method === 'POST') { payHook(req, json); return true; }
    if (!p.startsWith('/api/auth/') && !p.startsWith('/api/admin/') && p !== '/api/me/data' && p !== '/api/me/username' && p !== '/api/me/profile' && p !== '/api/me/redeem' && p !== '/api/me/password') return false;
    const ip = ipOf(req);
    if (p.startsWith('/api/admin/')) {
      const us = userOf(req); if (!us || !ADMINS.has(us.email)) { json(404, { error: 'Not found' }); return true; }
      if (hit('adm' + us.id, 240, 60e3)) { json(429, { error: 'Slow down' }); return true; }
      if (p === '/api/admin/users' && req.method === 'GET') {
        const qs = String(u.searchParams.get('q') || '').trim().toLowerCase().replace(/^@/, ''), mode = String(u.searchParams.get('mode') || 'all'), pg = Math.max(1, +u.searchParams.get('page') || 1);
        const all = db.prepare('SELECT * FROM users ORDER BY id DESC').all(), pro = all.filter(x => planOf(x) === 'pro');
        let L = mode === 'pro' ? pro : mode === 'free' ? all.filter(x => planOf(x) !== 'pro') : mode === 'new' ? all.filter(x => x.created > Date.now() - 7 * 864e5) : all;
        if (qs) L = L.filter(x => x.email.includes(qs) || String(x.uname || '').toLowerCase().includes(qs));
        const bn = db.prepare('SELECT * FROM banned ORDER BY t DESC LIMIT 100').all();
        json(200, { total: all.length, pro: pro.length, free: all.length - pro.length, count: L.length, page: pg, banned: bn.map(b => ({ email: b.email, uname: b.uname, note: b.note })),
          users: L.slice((pg - 1) * 25, pg * 25).map(x => ({ email: x.email, uname: x.uname || '', plan: planOf(x), until: x.plan_until || 0, created: x.created, last: x.last, admin: ADMINS.has(x.email) })) }); return true;
      }
      if (p === '/api/admin/cmd' && req.method === 'POST') { body(req, 4096, (b, err) => { if (!b) return json(err || 400, { error: 'Bad request' }); const t = String(b.text || '').slice(0, 400); if (!/^\/[a-z]+/i.test(t)) return json(400, { error: 'Bad command' }); let out; try { out = command(String(o.admin || 'admin'), t, true); } catch (e) { out = 'Error: ' + e.message; } json(200, { ok: true, out: out || 'Unknown command. Try /help' }); }); return true; }
      json(404, { error: 'Not found' }); return true;
    }
    if (p === '/api/auth/config' && req.method === 'GET') { json(200, Object.assign(sbMode ? { supabase: { base: GT, anon: SB_KEY, google: sbGoogle, providers: [...PROV], netlify: !!NF_URL } } : { google: GID || null, email: true, verify: mailOn(), reset: mailOn() }, { plans: PLANS, upgrade: UPGRADE, username: true, pwMin: 10, billing: BILL })); return true; }
    if (p === '/api/auth/me' && req.method === 'GET') { const us = userOf(req); if (!us) (req._down ? json(503, { error: 'Sign-in check is slow right now. Retrying...', retry: true }) : json(401, { error: 'Not signed in' })); else json(200, { ok: true, user: pub(us) }); return true; }
    if (p === '/api/me/password' && req.method === 'POST') {
      const us = userOf(req); if (!us) { (req._down ? json(503, { error: 'Sign-in check is slow right now. Retrying...', retry: true }) : json(401, { error: 'Not signed in' })); return true; }
      if (!originOk(req)) { json(403, { error: 'Not allowed from this site' }); return true; }
      if (sbMode) { json(400, { error: 'Change your password with the sign-in provider (use Forgot password on the sign-in page).' }); return true; }
      body(req, 1024, async (b, err) => {
        if (!b) return json(err || 400, { error: 'Bad request' }); if (hit('pw' + us.id, 8, 3600e3)) return json(429, { error: 'Too many tries. Try later.' });
        const full = q.uById.get(us.id); if (!full.pw || !(await checkPw(String(b.old || ''), full.pw))) return json(403, { error: 'Your current password is wrong.' });
        const np = String(b.pw || ''), pe = pwErr(np, full.email, full.uname); if (pe) return json(400, { error: pe });
        db.prepare('UPDATE users SET pw=? WHERE id=?').run(await hashPw(np), us.id); json(200, { ok: true });
      }); return true;
    }
    if (p === '/api/me/redeem' && req.method === 'POST') {
      const us = userOf(req); if (!us) { (req._down ? json(503, { error: 'Sign-in check is slow right now. Retrying...', retry: true }) : json(401, { error: 'Not signed in' })); return true; }
      if (!originOk(req)) { json(403, { error: 'Not allowed from this site' }); return true; }
      body(req, 512, (b, err) => {
        if (!b) return json(err || 400, { error: 'Bad request' }); if (hit('rd' + us.id, 10, 3600e3)) return json(429, { error: 'Too many tries. Try later.' });
        const cd = String(b.code || '').trim().toUpperCase().replace(/[^A-Z0-9_-]/g, '').slice(0, 30), c = cd && db.prepare('SELECT * FROM promos WHERE code=?').get(cd);
        if (!c || (c.exp && c.exp < Date.now()) || (c.max && c.used >= c.max)) return json(404, { error: 'That code is not valid.' });
        if (c.kind === 'percent') return json(200, { ok: true, kind: 'percent', percent: c.val, code: cd });
        if (db.prepare('SELECT 1 FROM redeemed WHERE code=? AND uid=?').get(cd, us.id)) return json(409, { error: 'You already used this code.' });
        const base = us.plan === 'pro' && us.plan_until > Date.now() ? us.plan_until : Date.now(), end = base + c.val * 864e5;
        db.prepare('UPDATE users SET plan=?, plan_until=?, pay_note=? WHERE id=?').run('pro', end, 'code ' + cd, us.id); db.prepare('UPDATE promos SET used=used+1 WHERE code=?').run(cd); db.prepare('INSERT INTO redeemed VALUES(?,?,?)').run(cd, us.id, Date.now()); sbCache.clear();
        json(200, { ok: true, kind: 'days', days: c.val, user: pub(q.uById.get(us.id)) });
      }); return true;
    }
    if (p === '/api/me/profile' && req.method === 'PUT') {
      const us = userOf(req); if (!us) { (req._down ? json(503, { error: 'Sign-in check is slow right now. Retrying...', retry: true }) : json(401, { error: 'Not signed in' })); return true; }
      if (!originOk(req)) { json(403, { error: 'Not allowed from this site' }); return true; }
      body(req, 2048, (b, err) => {
        if (!b) return json(err || 400, { error: 'Bad request' });
        const nm = String(b.name == null ? '' : b.name).replace(/[\u0000-\u001f<>]/g, '').replace(/\s+/g, ' ').trim();
        if (nm.length > 40) return json(400, { error: 'Display name can be at most 40 characters.' });
        db.prepare('UPDATE users SET name=? WHERE id=?').run(nm, us.id); sbCache.clear(); json(200, { ok: true, user: pub(q.uById.get(us.id)) });
      }); return true;
    }
    if (p === '/api/me/username' && req.method === 'POST') {
      const us = userOf(req); if (!us) { (req._down ? json(503, { error: 'Sign-in check is slow right now. Retrying...', retry: true }) : json(401, { error: 'Not signed in' })); return true; }
      if (!originOk(req)) { json(403, { error: 'Not allowed from this site' }); return true; }
      body(req, 1024, (b, err) => {
        if (!b) return json(err || 400, { error: 'Bad request' }); if (us.uname && us.uname_at && Date.now() - us.uname_at < UN_GAP) return json(409, { error: 'You can change your username again in ' + Math.ceil((us.uname_at + UN_GAP - Date.now()) / 864e5) + ' days (once every 60 days).' });
        if (hit('un' + us.id, 15, 3600e3)) return json(429, { error: 'Too many tries. Try later.' });
        const un = String(b.username || '').trim(), ue = unameErr(un); if (ue) return json(400, { error: ue });
        try { const first = !us.uname; if (!first && un === us.uname) return json(400, { error: 'That is already your username.' }); const r = db.prepare('UPDATE users SET uname=?, uname_n=?, uname_at=' + Date.now() + ' WHERE id=? AND NOT EXISTS (SELECT 1 FROM users WHERE uname=? COLLATE NOCASE AND id<>?)').run(un, first ? 0 : 1, us.id, un, us.id);
          if (!r.changes) return json(409, { error: 'That username is taken.' }); sbCache.clear(); json(200, { ok: true, user: pub(q.uById.get(us.id)) }); } catch (e) { json(409, { error: 'That username is taken.' }); }
      }); return true;
    }
    if (p === '/api/me/data') {
      const us = userOf(req); if (!us) { (req._down ? json(503, { error: 'Sign-in check is slow right now. Retrying...', retry: true }) : json(401, { error: 'Not signed in' })); return true; }
      if (req.method === 'GET') { const r = q.dGet.get(us.id); let d = {}; try { d = r ? JSON.parse(r.d) : {}; } catch {} json(200, { ok: true, d, rev: r ? r.rev : 0, upd: r ? r.upd : 0 }); return true; }
      if (req.method === 'PUT' || req.method === 'POST') {
        if (!us.uname) { json(403, { error: 'Choose a username first.', needUsername: true }); return true; }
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
          const email = normEmail(b.email), pw = String(b.password || ''), name = String(b.username || b.name || '').trim().slice(0, 80), un = String(b.username || '').trim();
          if (!email) return json(400, { error: 'Enter a valid email address.' });
          if (isBanned(email)) return json(403, { error: 'This account is not allowed to use XEROVANT.' });
          const ue = unameErr(un); if (ue) return json(400, { error: ue });
          if (db.prepare('SELECT id FROM users WHERE uname=? COLLATE NOCASE').get(un)) return json(409, { error: 'That username is taken.' });
          const pe = pwErr(pw, email, un); if (pe) return json(400, { error: pe });
          const ex = q.uByEmail.get(email);
          if (ex) { if (ex.verified || !mailOn()) return json(409, { error: 'An account with this email already exists. Sign in instead.' }); const h = await hashPw(pw); q.uPwOnly.run(h, ex.id); await sendCode(email, 'verify'); return json(200, { ok: true, verify: true }); }
          const h = await hashPw(pw), now = Date.now();
          if (mailOn()) { q.uNew.run(email, h, null, 0, name, now, now); db.prepare('UPDATE users SET uname=? WHERE email=?').run(un, email); try { await sendCode(email, 'verify'); } catch (e) { log('auth: mail failed', e.message); return json(502, { error: 'Could not send the verification email. Try again shortly.' }); } return json(200, { ok: true, verify: true }); }
          const r = q.uNew.run(email, h, null, 1, name, now, now); db.prepare('UPDATE users SET uname=? WHERE id=?').run(un, Number(r.lastInsertRowid)); const us = q.uById.get(Number(r.lastInsertRowid)); notifyNew(email, 'email'); return json(200, NEWSESS(us));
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
          if (isBanned(email)) return json(403, { error: 'This account is not allowed to use XEROVANT.' });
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
          if (isBanned(g.email)) return json(403, { error: 'This account is not allowed to use XEROVANT.' });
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
          { const pe2 = pwErr(pw, email, (q.uByEmail.get(email) || {}).uname); if (pe2) return json(400, { error: pe2 }); }
          if (hit('rs' + ip, 20, 900e3)) return json(429, { error: 'Too many attempts. Try later.' });
          const us = q.uByEmail.get(email); if (!us || !codeOk(email, 'reset', b.code)) return json(400, { error: 'That code is wrong or expired.' });
          q.uPw.run(await hashPw(pw), us.id); q.sDelU.run(us.id); clear('le' + email); return json(200, NEWSESS(q.uById.get(us.id)));
        }
        if (p === '/api/auth/delete') {
          const us = userOf(req); if (!us) return (req._down ? json(503, { error: 'Sign-in check is slow right now. Retrying...', retry: true }) : json(401, { error: 'Not signed in' }));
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
  function command(chat, text, asAdmin) {
    const t = String(text || '').trim();
    if (/^\/id(?:@\w+)?\s*$/i.test(t)) return 'Your Telegram chat ID is: ' + chat + (o.admin && chat === String(o.admin) ? '\nYou are the XEROVANT admin. Commands: /pro, /free, /code, /codes, /delcode, /users' : '');
    if (!asAdmin && chat !== String(o.admin || '')) {
      const m0 = t.match(/^\/(?:support|chat)(?:@\w+)?\s*([\s\S]*)$/i); if (!m0) return null;
      if (!o.admin) return 'Live chat is not set up yet. Email XEROVANTsite@proton.me';
      const msgT = m0[1].trim(); if (!msgT) return 'Type your message after the command, for example:\n/support I need help with my account';
      if (hit('sup' + chat, 10, 3600e3)) return 'You have sent a lot of messages. Please wait a while or email XEROVANTsite@proton.me';
      try { o.tgSend(String(o.admin), 'Support message from chat ' + chat + ':\n' + msgT.slice(0, 1500) + '\n\nReply with:\n/reply ' + chat + ' your answer'); } catch {}
      return 'Message sent. We will reply here. For urgent things, email XEROVANTsite@proton.me';
    }
    const mr = t.match(/^\/reply\s+(-?\d{4,20})\s+([\s\S]+)$/i); if (mr) { try { o.tgSend(mr[1], 'XEROVANT support:\n' + mr[2].slice(0, 3000)); } catch { return 'Could not send.'; } return 'Reply sent to ' + mr[1] + '.'; }
    if (/^\/help(?:@\w+)?\s*$/i.test(t)) return 'XEROVANT admin commands\n/pro <email|username> [days]  grant Pro (no days = no end)\n/free <email|username>  revoke Pro (also /revoke)\n/delete <email|username>  remove the person and all their data (they may sign up again)\n/ban <email|username> [reason]  delete and block for good\n/unban <email|username>   /banned  list\n/extend <email|username> 30  add days to Pro\n/subs  active Pro subscribers and expiry dates\n/who <email|username>  show plan and expiry\n/code NAME 20% uses=50 exp=30  discount code\n/code NAME 7d unlimited  free-days code\n/gen 30  one-time secret code worth 30 Pro days (/gen 30 5 = five codes)\n/codes  list codes\n/delcode NAME  cancel a code\n/users  counts; /users pro|free|new|all lists\n/plans  plan summary and expiring soon\n/reply <chatId> text  answer a support message\n/id  your chat ID';
    const findU = x => { x = String(x || '').trim().replace(/^@/, ''); return x.includes('@') ? q.uByEmail.get(normEmail(x)) : db.prepare('SELECT * FROM users WHERE uname=? COLLATE NOCASE').get(x); };
    let m = t.match(/^\/pro\s+(\S+)(?:\s+(\d+))?\s*$/i);
    if (m) { const us = findU(m[1]); if (!us) return 'No account with that email or username. They must sign up first.'; const until = m[2] ? Date.now() + (+m[2]) * 864e5 : 0; db.prepare('UPDATE users SET plan=?, plan_until=?, pay_note=? WHERE id=?').run('pro', until, 'granted by admin', us.id); sbCache.clear(); return us.email + (us.uname ? ' (@' + us.uname + ')' : '') + ' is now Pro' + (m[2] ? ' for ' + m[2] + ' days' : ' (no end date)') + '.'; }
    m = t.match(/^\/code\s+([A-Za-z0-9_-]{3,30})\s+(\d+)(%|d)((?:\s+\S+)*)\s*$/i);
    if (m) { const kind = m[3] === '%' ? 'percent' : 'days', v = +m[2]; if (kind === 'percent' && (v < 1 || v > 100)) return 'Percent must be 1-100.'; if (kind === 'days' && (v < 1 || v > 3650)) return 'Days must be 1-3650.';
      let mx = 0, ex = 0; for (const w of m[4].trim().split(/\s+/).filter(Boolean)) { let k; if (/^unlimited$/i.test(w)) mx = 0; else if ((k = w.match(/^(?:uses|max)=(\d+)$/i)) || (k = w.match(/^(\d+)$/))) mx = +k[1]; else if ((k = w.match(/^(?:exp|expires?)=(\d+)d?$/i))) ex = Date.now() + (+k[1]) * 864e5; else return 'Did not understand "' + w + '". Use uses=50 (or unlimited) and exp=30 (days until the code stops working).'; }
      db.prepare('INSERT OR REPLACE INTO promos(code,kind,val,max,used,exp) VALUES(?,?,?,?,0,?)').run(m[1].toUpperCase(), kind, v, mx, ex); return 'Code ' + m[1].toUpperCase() + ' saved: ' + (kind === 'percent' ? v + '% off (create the same coupon code at your payment provider)' : v + ' free Pro days') + ' | ' + (mx ? 'max ' + mx + ' uses' : 'unlimited uses') + ' | ' + (ex ? 'expires ' + new Date(ex).toISOString().slice(0, 10) : 'never expires') + '.'; }
    if (/^\/codes\s*$/i.test(t)) { const r = db.prepare('SELECT * FROM promos').all(); return r.length ? r.map(c => c.code + ' · ' + (c.kind === 'percent' ? c.val + '%' : c.val + ' days') + ' · used ' + c.used + (c.max ? '/' + c.max : ' (unlimited)') + ' · ' + (c.exp ? (c.exp < Date.now() ? 'EXPIRED ' : 'expires ') + new Date(c.exp).toISOString().slice(0, 10) : 'no expiry')).join('\n') : 'No codes yet. Create one: /code SUMMER 20% uses=50 exp=30   or   /code FREEWEEK 7d unlimited'; }
    m = t.match(/^\/who\s+(\S+)\s*$/i);
    if (m) { const us = findU(m[1]); if (!us) return 'No account with that email or username.'; return (us.uname ? '@' + us.uname : '(no username)') + ' ' + us.email + '\nPlan: ' + planOf(us) + (us.plan_until ? ' until ' + new Date(us.plan_until).toISOString().slice(0, 10) : (planOf(us) === 'pro' ? ' (no end date)' : '')) + (us.pay_note ? '\nNote: ' + us.pay_note : ''); }
    m = t.match(/^\/delcode\s+(\S+)\s*$/i); if (m) { db.prepare('DELETE FROM promos WHERE code=?').run(m[1].toUpperCase()); return 'Deleted ' + m[1].toUpperCase() + '.'; }
    m = t.match(/^\/(?:free|revoke)\s+(\S+)\s*$/i);
    if (m) { const us = findU(m[1]); if (!us) return 'No account with that email or username.'; db.prepare('UPDATE users SET plan=NULL, plan_until=0 WHERE id=?').run(us.id); sbCache.clear(); return us.email + ' is back on Free.'; }
    m = t.match(/^\/gen(?:erate)?\s+(\d+)(?:\s+(\d+))?((?:\s+\S+)*)\s*$/i);
    if (m) { const days = +m[1], n = Math.min(Math.max(+m[2] || 1, 1), 20); if (days < 1 || days > 3650) return 'Days must be 1-3650.'; let ex = 0; const em = m[3] && m[3].match(/exp(?:ires?)?=(\d+)/i); if (em) ex = Date.now() + (+em[1]) * 864e5;
      const AL = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789', mk = () => { const b = crypto.randomBytes(12); let s = ''; for (let k = 0; k < 12; k++) s += AL[b[k] % AL.length]; return 'XV-' + s.slice(0, 4) + '-' + s.slice(4, 8) + '-' + s.slice(8); }, out = [];
      for (let k = 0; k < n; k++) { const c = mk(); db.prepare('INSERT OR REPLACE INTO promos(code,kind,val,max,used,exp) VALUES(?,?,?,?,0,?)').run(c, 'days', days, 1, ex); out.push(c); }
      return n + ' one-time code' + (n > 1 ? 's' : '') + ', each gives ' + days + ' days of Pro' + (ex ? ', valid until ' + new Date(ex).toISOString().slice(0, 10) : ', no expiry') + '. Send one to each person; they enter it under Plan & billing in the app:\n' + out.join('\n'); }
    const row = u => (u.uname ? '@' + u.uname : '(no username)') + ' \u00b7 ' + u.email + ' \u00b7 ' + planOf(u) + (planOf(u) === 'pro' && u.plan_until ? ' until ' + new Date(u.plan_until).toISOString().slice(0, 10) : '');
    m = t.match(/^\/users(?:@\w+)?(?:\s+(all|pro|free|new))?(?:\s+(\d+))?\s*$/i);
    if (m) { const all = db.prepare('SELECT * FROM users ORDER BY id DESC').all(), pro = all.filter(u => planOf(u) === 'pro'), mode = (m[1] || '').toLowerCase();
      const head = 'XEROVANT users: ' + all.length + ' total \u00b7 ' + pro.length + ' Pro \u00b7 ' + (all.length - pro.length) + ' Free \u00b7 ' + all.filter(u => u.created > Date.now() - 864e5).length + ' new in 24h.' + (PLANS ? '' : '\nNote: PLANS is off, so everyone currently counts as Pro.');
      if (!mode) return head + '\nSee lists: /users pro, /users free, /users new, /users all\nSign-in: email' + (GID ? ' + Google' : '') + '. Email verification: ' + (mailOn() ? 'on' : 'OFF') + '.';
      const L = mode === 'pro' ? pro : mode === 'free' ? all.filter(u => planOf(u) !== 'pro') : mode === 'new' ? all.filter(u => u.created > Date.now() - 7 * 864e5) : all; const pg = Math.max(1, +m[2] || 1), sl = L.slice((pg - 1) * 25, pg * 25);
      return head + '\n\n' + mode.toUpperCase() + ' page ' + pg + ' of ' + Math.max(1, Math.ceil(L.length / 25)) + ' (' + L.length + ' people):\n' + (sl.map(row).join('\n') || 'nobody') + (L.length > pg * 25 ? '\n\nNext page: /users ' + mode + ' ' + (pg + 1) : ''); }
    m = t.match(/^\/subs(?:@\w+)?(?:\s+(\d+))?\s*$/i);
    if (m) { const now = Date.now(), L = db.prepare('SELECT * FROM users').all().filter(u => planOf(u) === 'pro').sort((a, b) => (a.plan_until || 9e15) - (b.plan_until || 9e15)), pg = Math.max(1, +m[1] || 1), sl = L.slice((pg - 1) * 25, pg * 25);
      const fmt = u => (u.uname ? '@' + u.uname : '(no username)') + ' \u00b7 ' + u.email + ' \u00b7 ' + (ADMINS.has(u.email) ? 'admin (never expires)' : u.plan_until ? 'expires ' + new Date(u.plan_until).toISOString().slice(0, 10) + ' (' + Math.max(0, Math.ceil((u.plan_until - now) / 864e5)) + ' days left)' : 'no end date');
      return 'ACTIVE PRO SUBSCRIBERS: ' + L.length + ' (soonest to expire first)\n\n' + (sl.map(fmt).join('\n') || 'nobody yet') + (L.length > pg * 25 ? '\n\nNext page: /subs ' + (pg + 1) : '') + '\n\nRevoke: /free name   Add days: /extend name 30'; }
    m = t.match(/^\/extend\s+(\S+)\s+(\d+)\s*$/i);
    if (m) { const us = findU(m[1]); if (!us) return 'No account with that email or username.'; const d = +m[2]; if (d < 1 || d > 3650) return 'Days must be 1-3650.'; if (ADMINS.has(us.email)) return 'That is an admin account. It never expires.';
      if (planOf(us) === 'pro' && !us.plan_until) return 'That person has Pro with no end date. Set one with /pro name days.'; const base = planOf(us) === 'pro' ? us.plan_until : Date.now(), end = base + d * 864e5;
      db.prepare('UPDATE users SET plan=?, plan_until=?, pay_note=? WHERE id=?').run('pro', end, 'extended by admin', us.id); sbCache.clear(); return (us.uname ? '@' + us.uname : us.email) + ' now has Pro until ' + new Date(end).toISOString().slice(0, 10) + ' (+' + d + ' days).'; }
    const wipe = us => { db.prepare('DELETE FROM sessions WHERE uid=?').run(us.id); db.prepare('DELETE FROM udata WHERE uid=?').run(us.id); db.prepare('DELETE FROM redeemed WHERE uid=?').run(us.id); db.prepare('DELETE FROM codes WHERE email=?').run(us.email); db.prepare('DELETE FROM users WHERE id=?').run(us.id); sbCache.clear(); };
    m = t.match(/^\/(?:delete|remove)\s+(\S+)\s*$/i);
    if (m) { const us = findU(m[1]); if (!us) return 'No account with that email or username.'; if (ADMINS.has(us.email)) return 'That is an admin account. It can not be removed.'; wipe(us); return 'Removed ' + (us.uname ? '@' + us.uname + ' ' : '') + us.email + ' completely: profile, saved layouts and settings, sessions, plan and redeemed codes are gone. They can sign up again later as a brand new user. To block them for good use /ban instead.'; }
    m = t.match(/^\/ban\s+(\S+)(?:\s+([\s\S]+))?$/i);
    if (m) { const us = findU(m[1]); if (!us) return 'No account with that email or username.'; if (ADMINS.has(us.email)) return 'That is an admin account. It can not be banned.'; db.prepare('INSERT OR REPLACE INTO banned(email,uname,t,note) VALUES(?,?,?,?)').run(us.email, us.uname || '', Date.now(), String(m[2] || '').slice(0, 120)); wipe(us); return 'Banned ' + (us.uname ? '@' + us.uname + ' ' : '') + us.email + ' permanently. Their data is deleted, they are signed out everywhere and can not sign up or sign in again. Undo with /unban ' + us.email; }
    m = t.match(/^\/unban\s+(\S+)\s*$/i);
    if (m) { const x = m[1].replace(/^@/, '').toLowerCase(), r = db.prepare('DELETE FROM banned WHERE email=? OR LOWER(uname)=?').run(x, x); return Number(r.changes) ? 'Unbanned ' + x + '. They can sign up again.' : 'Nobody banned with that email or username. See /banned'; }
    if (/^\/banned\s*$/i.test(t)) { const r = db.prepare('SELECT * FROM banned ORDER BY t DESC LIMIT 60').all(); return r.length ? 'BANNED (' + r.length + ')\n' + r.map(b => (b.uname ? '@' + b.uname + ' \u00b7 ' : '') + b.email + (b.note ? ' \u00b7 ' + b.note : '')).join('\n') : 'Nobody is banned.'; }
    if (/^\/plans?(?:@\w+)?\s*$/i.test(t)) { const all = db.prepare('SELECT * FROM users').all(), now = Date.now(), pro = all.filter(u => planOf(u) === 'pro'), adm = pro.filter(u => ADMINS.has(u.email)), lim = pro.filter(u => !ADMINS.has(u.email) && u.plan_until), open = pro.filter(u => !ADMINS.has(u.email) && !u.plan_until), soon = lim.filter(u => u.plan_until < now + 7 * 864e5).sort((a, b) => a.plan_until - b.plan_until), pm = db.prepare('SELECT * FROM promos').all();
      return 'PLANS (' + (PLANS ? 'gating ON' : 'gating OFF: everyone is Pro') + ')\nFree: ' + (all.length - pro.length) + '\nPro total: ' + pro.length + '\n  admins: ' + adm.length + '\n  with end date: ' + lim.length + '\n  no end date: ' + open.length + '\nExpiring in 7 days: ' + (soon.length ? '\n' + soon.map(row).join('\n') : 'none') + '\nCodes: ' + pm.length + ' (' + pm.filter(c => c.max && c.used >= c.max).length + ' fully used, ' + pm.filter(c => !(c.max && c.used >= c.max) && !(c.exp && c.exp < now)).length + ' still usable)\nPrices: $' + BILL.price + '/month, $' + BILL.year + '/year.'; }
    return null;
  }
  setInterval(() => { try { q.sGc.run(Date.now()); } catch {} }, 3600e3).unref();
  return { handle, command, userOf, prime, isPro: u => planOf(u) === 'pro', plansOn: PLANS, down: req => !!req._down, status: () => ({ supabase: sbMode, google: !!GID, mail: mailOn(), app: !!html, users: q.uN.get().c }) };
};
