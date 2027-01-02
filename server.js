'use strict';
/* XEROVANT collector: records Binance spot trades into per-minute, per-price-level
   bid/ask volume (SQLite), backfills from data.binance.vision, serves it over HTTP.
   Zero npm dependencies. Needs Node 22.13+ (node:sqlite, global WebSocket, fetch). */
const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');
const { DatabaseSync } = require('node:sqlite');

const PORT = +process.env.PORT || 8080;
const DB_FILE = process.env.DB_FILE || './xerovant.db';
const SYMBOLS = (process.env.SYMBOLS || 'BTCUSDT,ETHUSDT,SOLUSDT').toUpperCase().split(',').map(s => s.trim()).filter(Boolean);
const BACKFILL_DAYS = +(process.env.BACKFILL_DAYS ?? 7);
const ORIGINS = (process.env.ALLOW_ORIGIN || '*').split(',').map(x => x.trim().replace(/\/$/, '')).filter(Boolean);   // comma list; '*' = any site
const corsOf = req => ORIGINS.includes('*') ? '*' : (ORIGINS.includes(String(req.headers.origin || '').replace(/\/$/, '')) ? req.headers.origin : ORIGINS[0]);
const T0 = Date.now(), VERSION = '15.0';
const ROWS = Object.assign({ BTCUSDT: .5, ETHUSDT: .05, SOLUSDT: .01, BNBUSDT: .05, XRPUSDT: .0001, DOGEUSDT: .00001, PAXGUSDT: .1 },
  process.env.ROWS ? JSON.parse(process.env.ROWS) : {});
const HLS = [...new Set([...(process.env.HL_SYMBOLS ?? 'xyz:GOLD,xyz:XYZ100,xyz:SILVER,xyz:EUR,xyz:JPY').split(',').map(s => s.trim()).filter(Boolean), 'xyz:SP500'])];   /* SP500 is always recorded, even if HL_SYMBOLS on Fly omits it */   // Hyperliquid HIP-3 markets (gold, Nasdaq, silver...)
Object.assign(ROWS, { 'xyz:GOLD': .1, 'xyz:XYZ100': 1, 'xyz:SILVER': .01, 'xyz:SP500': .25, 'xyz:CL': .01, 'xyz:PLATINUM': .1, 'xyz:EUR': .00005, 'xyz:GBP': .00005, 'xyz:JPY': .005, 'xyz:KRW': .1, 'xyz:DXY': .005, 'xyz:AUD': .00005, 'xyz:CHF': .00005, 'xyz:CAD': .00005 }, process.env.ROWS ? JSON.parse(process.env.ROWS) : {});
const ALL = SYMBOLS.concat(HLS);
const symOf = q => ALL.find(s => s.toLowerCase() === String(q || '').toLowerCase());
const rowOf = s => ROWS[s] || 0.01;
const REST = ['https://api.binance.com', 'https://data-api.binance.vision'];
const log = (...a) => console.log(new Date().toISOString(), ...a);
const sleep = ms => new Promise(r => setTimeout(r, ms));

/* ---------- storage ---------- */
const db = new DatabaseSync(DB_FILE);
db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA cache_size=-65536; PRAGMA temp_store=MEMORY;
CREATE TABLE IF NOT EXISTS minutes(sym TEXT, t INTEGER, o REAL,h REAL,l REAL,c REAL, buy REAL, sell REAL, lv TEXT, PRIMARY KEY(sym,t)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS days(sym TEXT, day TEXT, PRIMARY KEY(sym,day));
CREATE TABLE IF NOT EXISTS alerts(id TEXT, chat TEXT, sym TEXT, type TEXT, val REAL, dir TEXT, side TEXT, once INTEGER, name TEXT, created INTEGER, PRIMARY KEY(chat,id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS bigs(sym TEXT, t INTEGER, m INTEGER, p REAL, q REAL, usd REAL, tl INTEGER, PRIMARY KEY(sym,t,m)) WITHOUT ROWID;`);
const depth = require('./depth')({ dbFile: path.join(path.dirname(DB_FILE), 'depth.db'), symbols: [...new Set(SYMBOLS.concat(HLS))], log, step: +process.env.DEPTH_STEP || 5, days: +process.env.DEPTH_DAYS || 7,
  onSample: sample => queueStreamEvent({ type: 'depth_sample', ...sample }), onBook: book => queueStreamEvent(book), fetchSnap: async sym => { let err; for (const h of REST) { try { const r = await fetch(`${h}/api/v3/depth?symbol=${sym}&limit=5000`, { signal: AbortSignal.timeout(10000) }); if (r.ok) return await r.json(); err = new Error('HTTP ' + r.status); } catch (e) { err = e; } } throw err; } });
let gate = null;   // created after the helpers below exist
const BIG_MIN = +(process.env.BIG_MIN_USD ?? 20000);      // store every sweep-merged trade worth at least this
const qBigPut = db.prepare('INSERT OR REPLACE INTO bigs VALUES(?,?,?,?,?,?,?)');
const qBigRange = db.prepare('SELECT t,m,p,q,usd,tl FROM bigs WHERE sym=? AND t>=? AND t<? AND usd>=? ORDER BY usd DESC LIMIT ?');
const qPut = db.prepare('INSERT OR REPLACE INTO minutes VALUES(?,?,?,?,?,?,?,?,?)');
const qRange = db.prepare('SELECT t,o,h,l,c,buy,sell,lv FROM minutes WHERE sym=? AND t>=? AND t<? ORDER BY t');
const qMax = db.prepare('SELECT MAX(t) m, MIN(t) n, COUNT(*) c FROM minutes WHERE sym=?');
const qDel = db.prepare('DELETE FROM minutes WHERE sym=? AND t>=?');
const qDayHas = db.prepare('SELECT 1 FROM days WHERE sym=? AND day=?');
const qDayPut = db.prepare('INSERT OR REPLACE INTO days VALUES(?,?)');

/* ---------- aggregation ---------- */
class Agg {
  constructor(sym) { this.sym = sym; this.row = rowOf(sym); this.m = new Map(); this.bc = null; }
  big(t, p, q, m) {                     // merge sweeps (same side within 250ms) into one big-trade event, persist when large
    const c = this.bc;
    if (c && c.m === m && t >= c.tl && t - c.tl <= 250) { c.pq += p * q; c.q += q; c.tl = t; return; }
    this.bflush(); this.bc = { t, tl: t, m, pq: p * q, q };
  }
  bflush(now) {
    const c = this.bc; if (!c || (now && now - c.tl < 1500)) return;
    if (c.pq >= BIG_MIN) { try { qBigPut.run(this.sym, c.t, c.m ? 1 : 0, +(c.pq / c.q).toFixed(6), +c.q.toFixed(6), +c.pq.toFixed(2), c.tl); } catch (e) { log('big put', e.message); } }
    this.bc = null;
  }
  add(t, p, q, sellerAggr) {            // sellerAggr = Binance "m" (buyer is maker => market sell)
    this.big(t, p, q, sellerAggr);
    const key = Math.floor(t / 60000) * 60000;
    let r = this.m.get(key);
    if (!r) { r = { o: p, h: p, l: p, c: p, buy: 0, sell: 0, lv: new Map() }; this.m.set(key, r); }
    if (p > r.h) r.h = p; if (p < r.l) r.l = p; r.c = p;
    if (sellerAggr) r.sell += q; else r.buy += q;
    const k = Math.floor(p / this.row + 1e-9);
    let a = r.lv.get(k); if (!a) { a = [0, 0]; r.lv.set(k, a); }
    a[sellerAggr ? 0 : 1] += q;           // [bid(sell volume), ask(buy volume)]
  }
  flush(before) {                       // write + drop every minute older than `before`
    db.exec('BEGIN');
    try {
      for (const [t, r] of [...this.m]) if (t < before) {
        const flat = []; for (const [k, a] of r.lv) flat.push(k, +a[0].toFixed(6), +a[1].toFixed(6));
        qPut.run(this.sym, t, r.o, r.h, r.l, r.c, +r.buy.toFixed(6), +r.sell.toFixed(6), JSON.stringify(flat));
        this.m.delete(t);
      }
      db.exec('COMMIT');
    } catch (e) { db.exec('ROLLBACK'); throw e; }
  }
  snapshot() {                          // current (unflushed) minutes so clients see "now"
    const out = [];
    for (const [t, r] of this.m) {
      const flat = []; for (const [k, a] of r.lv) flat.push(k, a[0], a[1]);
      out.push([t, r.o, r.h, r.l, r.c, r.buy, r.sell, flat]);
    }
    return out;
  }
}

/* ---------- live ingest (WebSocket aggTrade) ---------- */
const live = {};   // sym -> {agg, lastId, buf, ready}
function startLive() {
  const streams = SYMBOLS.map(s => s.toLowerCase() + '@aggTrade').join('/');
  const hosts = ['wss://stream.binance.com:9443', 'wss://data-stream.binance.vision'];
  let hi = 0;
  const open = () => {
    const url = `${hosts[hi % hosts.length]}/stream?streams=${streams}`;
    const ws = new WebSocket(url);
    let alive = Date.now();
    const wd = setInterval(() => { if (Date.now() - alive > 30000) { try { ws.close(); } catch {} } }, 5000);
    ws.onopen = () => log('live connected', url);
    ws.onmessage = ev => {
      alive = Date.now();
      let d; try { d = JSON.parse(ev.data).data; } catch { return; }
      if (!d || d.e !== 'aggTrade') return;
      const L = live[d.s]; if (!L) return;
      const tr = { id: d.a, t: d.T, p: +d.p, q: +d.q, m: d.m };
      if (!L.ready) { L.buf.push(tr); return; }
      applyLive(L, tr);
    };
    const again = () => { clearInterval(wd); hi++; log('live reconnect'); onReconnect(); setTimeout(open, 2000); };
    ws.onclose = again; ws.onerror = () => { try { ws.close(); } catch {} };
  };
  for (const s of SYMBOLS) live[s] = { sym: s, agg: new Agg(s), lastId: 0, buf: [], ready: false };
  open();
}
/* Hyperliquid live trades -> same per-minute per-level store (free, no key). No history API exists, so we record 24/7. */
function startHL() {
  if (!HLS.length) return;
  for (const c of HLS) live[c] = { sym: c, agg: new Agg(c), lastId: 0, buf: [], ready: true, hl: true };
  const open = () => {
    const ws = new WebSocket('wss://api.hyperliquid.xyz/ws');
    let alive = Date.now();
    const wd = setInterval(() => { if (Date.now() - alive > 60000) { try { ws.close(); } catch {} } else { try { ws.send('{"method":"ping"}'); } catch {} } }, 20000);
    ws.onopen = () => { for (const c of HLS) ws.send(JSON.stringify({ method: 'subscribe', subscription: { type: 'trades', coin: c } })); log('hyperliquid connected', HLS.join(',')); };
    ws.onmessage = ev => {
      alive = Date.now();
      let m; try { m = JSON.parse(ev.data); } catch { return; }
      if (m.channel !== 'trades' || !Array.isArray(m.data)) return;
      for (const d of m.data) { const L = live[d.coin]; if (L) { L.agg.add(+d.time, +d.px, +d.sz, d.side === 'A'); alertTrade(d.coin, +d.px, +d.sz, d.side === 'A'); } }
    };
    const again = () => { clearInterval(wd); log('hyperliquid reconnect'); setTimeout(open, 2000); };
    ws.onclose = again; ws.onerror = () => { try { ws.close(); } catch {} };
  };
  open();
}
function applyLive(L, tr) { if (tr.id <= L.lastId) return; L.lastId = tr.id; L.agg.add(tr.t, tr.p, tr.q, tr.m); alertTrade(L.sym, tr.p, tr.q, tr.m); }
async function onReconnect() {          // connection dropped: refill the hole from REST, then resume
  for (const L of Object.values(live)) { if (L.hl) continue; L.ready = false; L.buf = []; }
  await sleep(2500);
  for (const L of Object.values(live)) if (!L.hl) gapfill(L).catch(e => log('gapfill error', L.sym, e.message));
}

async function jget(path) {
  let err;
  for (const h of REST) {
    try { const r = await fetch(h + path); if (r.status === 429 || r.status === 418) { await sleep(15000); throw new Error('rate'); } if (!r.ok) throw new Error('HTTP ' + r.status); return await r.json(); }
    catch (e) { err = e; }
  }
  throw err;
}

/* Fill from the last stored minute (or today 00:00 UTC) up to the first live trade we hold. */
async function gapfill(L) {
  const { sym, agg } = L;
  const dayStart = Math.floor(Date.now() / 86400000) * 86400000;
  const mx = qMax.get(sym).m;
  const start = Math.max(mx ? mx : 0, dayStart - 0) || dayStart;
  // wait until we hold at least one live trade so we know where REST must stop
  for (let i = 0; i < 40 && !L.buf.length; i++) await sleep(250);
  const firstLive = L.buf.length ? L.buf[0].id : Infinity;
  qDel.run(sym, start); agg.m.clear();
  let from = null, pages = 0, n = 0;
  for (;;) {
    const a = await jget(from === null ? `/api/v3/aggTrades?symbol=${sym}&startTime=${start}&limit=1000`
                                       : `/api/v3/aggTrades?symbol=${sym}&fromId=${from}&limit=1000`);
    if (!a.length) break;
    let stop = false;
    for (const x of a) { if (x.a >= firstLive) { stop = true; break; } agg.add(x.T, +x.p, +x.q, x.m); L.lastId = x.a; n++; }
    if (stop || a.length < 1000) break;
    from = a[a.length - 1].a + 1; pages++;
    agg.flush(Math.floor(a[a.length - 1].T / 60000) * 60000);
    await sleep(120);
  }
  for (const tr of L.buf) applyLive(L, tr);
  L.buf = []; L.ready = true;
  log('gapfill', sym, 'trades', n, 'pages', pages);
}

/* ---------- backfill from data.binance.vision daily zips ---------- */
function zipEntry(buf) {                // single-file zip: locate via central directory
  let e = buf.length - 22;
  while (e >= 0 && buf.readUInt32LE(e) !== 0x06054b50) e--;
  if (e < 0) throw new Error('bad zip');
  const cd = buf.readUInt32LE(e + 16);
  const method = buf.readUInt16LE(cd + 10), csize = buf.readUInt32LE(cd + 20), lho = buf.readUInt32LE(cd + 42);
  const start = lho + 30 + buf.readUInt16LE(lho + 26) + buf.readUInt16LE(lho + 28);
  return { method, data: buf.subarray(start, start + csize) };
}
async function parseCsv(stream, agg) {   // aggTrades csv: id,price,qty,first,last,time,isBuyerMaker,isBestMatch
  let tail = '', n = 0;
  for await (const chunk of stream) {
    const s = tail + chunk.toString('latin1'); const lines = s.split('\n'); tail = lines.pop();
    for (const ln of lines) {
      const c = ln.split(','); if (c.length < 7) continue;
      let t = +c[5]; if (!(t > 0)) continue; if (t > 1e14) t = Math.floor(t / 1000);   // spot files moved to microseconds in 2025
      agg.add(t, +c[1], +c[2], c[6][0] === 'T' || c[6][0] === 't');
      n++;
      if ((n & 0x3fff) === 0) agg.flush(Math.floor(t / 60000) * 60000 - 60000);
    }
  }
  return n;
}
async function backfillDay(sym, day) {
  const url = `https://data.binance.vision/data/spot/daily/aggTrades/${sym}/${sym}-aggTrades-${day}.zip`;
  const r = await fetch(url);
  if (r.status === 404) { log('backfill none yet', sym, day); return false; }
  if (!r.ok) throw new Error('HTTP ' + r.status);
  const { method, data } = zipEntry(Buffer.from(await r.arrayBuffer()));
  const agg = new Agg(sym);
  const { Readable } = require('node:stream');
  const src = Readable.from([data]).pipe(method === 8 ? zlib.createInflateRaw() : new (require('node:stream').PassThrough)());
  const n = await parseCsv(src, agg);
  agg.flush(Infinity); agg.bflush(); qDayPut.run(sym, 'b1:' + day);
  log('backfilled', sym, day, 'trades', n);
  return true;
}
async function backfillAll() {
  const today = Math.floor(Date.now() / 86400000);
  for (let d = 1; d <= BACKFILL_DAYS; d++) {
    const day = new Date((today - d) * 86400000).toISOString().slice(0, 10);
    for (const s of SYMBOLS) {
      if (qDayHas.get(s, 'b1:' + day)) continue;
      try { await backfillDay(s, day); } catch (e) { log('backfill error', s, day, e.message); }
    }
  }
  log('backfill pass complete');
}

/* ---------- HTTP API ---------- */
/* ---------- push alerts (Telegram): price + whale alerts keep working while the app is closed ---------- */
const TG = process.env.TG_TOKEN || '';
let tgUser = '';
const AL = new Map();                  // sym -> [{id,chat,type,val,dir,side,once,name,px,last}]
const sent = new Map();                // chat -> [timestamps] (rate limit)
try { db.exec('ALTER TABLE alerts ADD COLUMN x TEXT'); } catch (e) { /* column exists */ }
const qAlDel = db.prepare('DELETE FROM alerts WHERE chat=?'), qAlPut = db.prepare('INSERT OR REPLACE INTO alerts(id,chat,sym,type,val,dir,side,once,name,created,x) VALUES(?,?,?,?,?,?,?,?,?,?,?)'), qAlOff = db.prepare('DELETE FROM alerts WHERE chat=? AND id=?');
function alLoad() { const keep = new Map(); for (const [sy, l] of AL) for (const a of l) keep.set(a.chat + '|' + a.id + '|' + sy, a); AL.clear(); for (const r of db.prepare('SELECT * FROM alerts').all()) { if (!AL.has(r.sym)) AL.set(r.sym, []); let x = {}; try { x = JSON.parse(r.x || '{}'); } catch {} const o = keep.get(r.chat + '|' + r.id + '|' + r.sym); AL.get(r.sym).push({ ...r, ...x, px: o ? o.px : null, last: o ? o.last : 0, bt: o ? o.bt : undefined, day: o ? o.day : undefined, setDay: o ? o.setDay : undefined, upDay: o ? o.upDay : undefined, dnDay: o ? o.dnDay : undefined, seen: o ? o.seen : undefined, base: o ? o.base : undefined, p0: o ? o.p0 : undefined, sbk: o ? o.sbk : undefined, _d: undefined }); } }
const tgInfo = { lastOk: 0, lastErr: '', errAt: 0 };
const tgFail = m => { tgInfo.lastErr = String(m).slice(0, 160); tgInfo.errAt = Date.now(); };
async function tgSend(chat, text) {
  if (!TG || /^\d{15}$/.test(chat)) return false;   // 15-digit codes are phone-notification devices, not Telegram chats
  const now = Date.now(), l = (sent.get(chat) || []).filter(t => now - t < 3600000);
  if (l.length >= 60) return false; l.push(now); sent.set(chat, l);
  for (let k = 0; k < 4; k++) {
    try {
      const r = await fetch(`https://api.telegram.org/bot${TG}/sendMessage`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ chat_id: chat, text, disable_web_page_preview: true }), signal: AbortSignal.timeout(10000) });
      if (r.ok) { tgInfo.lastOk = Date.now(); return true; }
      if (r.status === 429) { let w = 3; try { w = ((await r.json()).parameters || {}).retry_after || 3; } catch {} await new Promise(z => setTimeout(z, Math.min(w, 15) * 1000)); continue; }
      if (r.status >= 400 && r.status < 500) { let d = ''; try { d = (await r.json()).description || ''; } catch {} tgFail(r.status + ' ' + d); log('tg', 'send refused ' + r.status + ' ' + d); return false; }
    } catch (e) { tgFail(e.message); log('tg', e.message); }
    await new Promise(z => setTimeout(z, 1500 * (k + 1)));
  }
  return false;
}

/* ---------- Web Push: phone notifications with sound + vibration, even when the app is closed ----------
   The push carries no text (no payload encryption needed). The service worker wakes up and asks /api/push/msg for it. */
const crypto = require('node:crypto');
db.exec('CREATE TABLE IF NOT EXISTS pushsubs(endpoint TEXT PRIMARY KEY, chat TEXT, sub TEXT, created INTEGER)');
const qPsPut = db.prepare('INSERT OR REPLACE INTO pushsubs(endpoint,chat,sub,created) VALUES(?,?,?,?)'), qPsBy = db.prepare('SELECT * FROM pushsubs WHERE chat=?'), qPsDel = db.prepare('DELETE FROM pushsubs WHERE endpoint=?'), qPsN = db.prepare('SELECT COUNT(*) c FROM pushsubs');
const VAPID_FILE = path.join(path.dirname(DB_FILE), 'vapid.json');
let VAPID = null; try { VAPID = JSON.parse(fs.readFileSync(VAPID_FILE, 'utf8')); } catch {}
if (!VAPID) {
  const { privateKey, publicKey } = crypto.generateKeyPairSync('ec', { namedCurve: 'prime256v1' }), j = publicKey.export({ format: 'jwk' });
  VAPID = { pub: Buffer.concat([Buffer.from([4]), Buffer.from(j.x, 'base64url'), Buffer.from(j.y, 'base64url')]).toString('base64url'), priv: privateKey.export({ format: 'jwk' }) };
  try { fs.writeFileSync(VAPID_FILE, JSON.stringify(VAPID), { mode: 0o600 }); } catch (e) { log('vapid', e.message); }
}
const vKey = crypto.createPrivateKey({ key: VAPID.priv, format: 'jwk' });
const b64u = o => Buffer.from(typeof o === 'string' ? o : JSON.stringify(o)).toString('base64url');
const PUSH_OK = /^https:\/\/([a-z0-9-]+\.)*(googleapis\.com|mozilla\.com|push\.apple\.com|notify\.windows\.com)\//;   // only real push services, never arbitrary hosts
function vapidHeader(ep) {
  const d = b64u({ typ: 'JWT', alg: 'ES256' }) + '.' + b64u({ aud: new URL(ep).origin, exp: Math.floor(Date.now() / 1000) + 12 * 3600, sub: process.env.VAPID_SUB || 'mailto:alerts@xerovant.app' });
  return `vapid t=${d}.${crypto.sign('sha256', Buffer.from(d), { key: vKey, dsaEncoding: 'ieee-p1363' }).toString('base64url')}, k=${VAPID.pub}`;
}
const pmsg = new Map(), sid = ep => crypto.createHash('sha256').update(ep).digest('hex').slice(0, 32);
async function pushNotify(chat, title, body) {
  const now = Date.now(), l0 = (sent.get('p' + chat) || []).filter(t => now - t < 3600000);
  if (l0.length >= 60) return; l0.push(now); sent.set('p' + chat, l0);
  for (const r of qPsBy.all(chat)) {
    const id = sid(r.endpoint), l = (pmsg.get(id) || []).filter(m => now - m.ts < 900000); l.push({ t: title, b: body, ts: now }); pmsg.set(id, l.slice(-8));
    try { const x = await fetch(r.endpoint, { method: 'POST', headers: { TTL: '3600', Urgency: 'high', Authorization: vapidHeader(r.endpoint) } });
      if (x.status === 404 || x.status === 410) { qPsDel.run(r.endpoint); pmsg.delete(id); } else if (!x.ok) log('push', x.status); }
    catch (e) { log('push', e.message); }
  }
}
const tzTxt = a => { const z = a.tz == null || a.tz === '' ? 2 : +a.tz, d = new Date(Date.now() + z * 36e5); return String(d.getUTCHours()).padStart(2, '0') + ':' + String(d.getUTCMinutes()).padStart(2, '0') + ' (UTC' + (z < 0 ? '-' : '+') + Math.abs(z) + ')'; };
function alertOut(a, msg) { tgSend(a.chat, (a.name ? a.name + '\n' : '') + msg + '\n\u{1F551} ' + tzTxt(a) + ' \u00b7 XEROVANT'); const [t, ...r] = msg.split('\n'); pushNotify(a.chat, (a.name ? a.name + ' · ' : '') + t, r.join(' ')); }
const fmt = (p) => p >= 100 ? p.toFixed(2) : p >= 1 ? p.toFixed(4) : p.toPrecision(5);
const nm = s => s.replace(/^(xyz|dv|bq):/, '').replace(/^frx/, '').replace(/USDT$/, '');
function alertTrade(sym, p, q, sell) {
  const l = AL.get(sym); if (!l || !l.length) return; const now = Date.now();
  for (let i = l.length - 1; i >= 0; i--) {
    const a = l[i]; let msg = null;
    if (a.type === 'px') { const pv = a.px; a.px = p; if (pv != null) { const up = pv < a.val && p >= a.val, dn = pv > a.val && p <= a.val; if (a.dir === 'up' ? up : a.dir === 'dn' ? dn : (up || dn)) msg = `🔔 ${nm(sym)} ${p >= a.val ? 'crossed above' : 'crossed below'} ${fmt(a.val)}\nPrice now ${fmt(p)}`; } }
    else if (a.type === 'whale') { if (q >= a.val && (a.side === 'any' || (a.side === 'buy' && !sell) || (a.side === 'sell' && sell))) msg = `🐋 ${nm(sym)} ${sell ? 'SELL' : 'BUY'} ${q.toFixed(q < 10 ? 3 : 1)} @ ${fmt(p)}  ($${Math.round(p * q).toLocaleString('en-US')})`; }
    else if (a.type === 'lvl') { const lv = dayLevels(sym, now)[a.lv], pv = a.px; a.px = p; if (lv != null && pv != null && ((pv < lv && p >= lv) || (pv > lv && p <= lv))) msg = `🔔 ${nm(sym)} touched ${LVN[a.lv] || a.lv} ${fmt(lv)}\nPrice now ${fmt(p)}`; }
    if (msg && now - a.last > 3000) { a.last = now; alertOut(a, msg); if (a.once) { l.splice(i, 1); qAlOff.run(a.chat, a.id); } }
  }
}
const LVN = { pdh: 'previous day high', pdl: 'previous day low', pdc: 'previous day close', dop: 'day open' };
const lvc = new Map();
function dayLevels(sym, now) {
  const k = sym, c = lvc.get(k); if (c && c.exp > now) return c.v;
  const d0 = Math.floor(now / 864e5) * 864e5, y = fp(sym, d0 - 864e5, d0), td = fp(sym, d0, d0 + 864e5);
  const v = { pdh: y.length ? Math.max(...y.map(r => r[2])) : null, pdl: y.length ? Math.min(...y.map(r => r[3])) : null, pdc: y.length ? y[y.length - 1][4] : null, dop: td.length ? td[0][1] : null };
  lvc.set(k, { v, exp: now + 300000 }); return v;
}
const tfMin = t => { const m = /^(\d+)([mhdw])$/.exec(String(t || '')); return m ? +m[1] * ({ m: 1, h: 60, d: 1440, w: 10080 }[m[2]]) : 15; };
/* opening-range sessions (same rules as the app): New York 9:30, London 8:00, or the daily 00:00 UTC open */
const nthSunS = (y, mo, n) => { const f = (7 - new Date(Date.UTC(y, mo, 1)).getUTCDay()) % 7 + 1; return n > 0 ? f + (n - 1) * 7 : (l => l.getUTCDate() - l.getUTCDay())(new Date(Date.UTC(y, mo + 1, 0))); };
const usDstS = t => { const y = new Date(t).getUTCFullYear(); return t >= Date.UTC(y, 2, nthSunS(y, 2, 2)) && t < Date.UTC(y, 10, nthSunS(y, 10, 1)); };
const euDstS = t => { const y = new Date(t).getUTCFullYear(); return t >= Date.UTC(y, 2, nthSunS(y, 2, -1)) && t < Date.UTC(y, 9, nthSunS(y, 9, -1)); };
const orbStartS = (d, ses) => ses === 'ny' ? d + (usDstS(d) ? 13.5 : 14.5) * 36e5 : ses === 'ldn' ? d + (euDstS(d) ? 7 : 8) * 36e5 : d;
/* clock-driven alerts (time, candle close, bar delta) so they also reach you while the app is closed */
function alClock() {
  const now = Date.now(), d = new Date(now), hh = String(d.getUTCHours()).padStart(2, '0') + ':' + String(d.getUTCMinutes()).padStart(2, '0'), day = d.getUTCDate();
  for (const [sym, l] of AL) for (let i = l.length - 1; i >= 0; i--) {
    const a = l[i]; let msg = null;
    try {
      if (a.type === 'time') { if (hh === a.hhmm && a.day !== day) { a.day = day; msg = `⏰ ${a.label || 'Scheduled time'} · ${nm(sym)}`; } }
      else if (a.type === 'close' || a.type === 'delta') {
        const tf = tfMin(a.tf) * 60000, b = Math.floor(now / tf) * tf;
        if (a.type === 'close') {
          if (a.bt == null) { a.bt = b; continue; }
          if (b !== a.bt && now - b >= 2500) { const rows = fp(sym, a.bt, b); a.bt = b; if (rows.length) { const c = rows[rows.length - 1][4], dl = rows.reduce((s, r) => s + r[5] - r[6], 0), v = rows.reduce((s, r) => s + r[5] + r[6], 0); msg = `🕯 ${nm(sym)} ${a.tf || ''} candle closed ${fmt(c)}\nDelta ${dl.toFixed(1)} · volume ${v.toFixed(1)}`; } }
        } else if (a.bt !== b) {
          const rows = fp(sym, b, now + 1), dl = rows.reduce((s, r) => s + r[5] - r[6], 0);
          if (a.dir === 'dn' ? dl <= -a.val : dl >= a.val) { a.bt = b; msg = `📊 ${nm(sym)} ${a.tf || ''} bar delta ${dl.toFixed(1)}`; }
        }
      }
      else if (a.type === 'orb') {   /* opening range: set, and candle closes beyond it (with that candle's delta) */
        const om = Math.max(1, +a.val || 15), tf = tfMin(a.tf) * 60000, b = Math.floor(now / tf) * tf, win = (+a.win || 4) * 36e5;
        if (a.bt == null) { a.bt = b; continue; }
        if (b !== a.bt) {
          const cl = a.bt; a.bt = b; const d0 = Math.floor(cl / 864e5) * 864e5, st = orbStartS(d0, a.ses || 'ny'), en = st + om * 60000;
          const rg = fp(sym, st, en); if (!rg.length) continue; let hi = -1e18, lo = 1e18; for (const r of rg) { if (r[2] > hi) hi = r[2]; if (r[3] < lo) lo = r[3]; }
          if (cl < en && b >= en) { if (a.dir === 'set' || a.dir === 'any') { if (a.setDay !== d0) { a.setDay = d0; msg = `📐 ${nm(sym)} opening range set\nHigh ${fmt(hi)} · Low ${fmt(lo)}`; } } }
          else if (cl >= en && cl < en + win && a.dir !== 'set') {
            const rows = fp(sym, cl, b); if (rows.length) {
              const c = rows[rows.length - 1][4], dl = rows.reduce((q, r) => q + r[5] - r[6], 0), up = c > hi, dn = c < lo;
              if (up && a.upDay !== d0) { a.upDay = d0; msg = `🚀 ${nm(sym)} ${a.tf} candle closed ABOVE the opening range (${fmt(hi)}) at ${fmt(c)}\nDelta ${dl >= 0 ? '+' : ''}${dl.toFixed(1)} ${dl > 0 ? '· buyers confirm' : '· delta does NOT confirm'}`; }
              else if (dn && a.dnDay !== d0) { a.dnDay = d0; msg = `🔻 ${nm(sym)} ${a.tf} candle closed BELOW the opening range (${fmt(lo)}) at ${fmt(c)}\nDelta ${dl >= 0 ? '+' : ''}${dl.toFixed(1)} ${dl < 0 ? '· sellers confirm' : '· delta does NOT confirm'}`; }
            }
          }
        }
      }
    } catch (e) { log('alClock', e.message); }
    if (msg && now - a.last > 3000) { a.last = now; alertOut(a, msg); if (a.once) { l.splice(i, 1); qAlOff.run(a.chat, a.id); } }
  }
}
setInterval(alClock, 1000);

/* ---------- strategy alerts, server side: the app's own strategy code runs here (stcore.js) on fresh candles, so they reach you with the app closed ---------- */
let STC = null; try { STC = require('./stcore.js'); } catch (e) { log('stcore not loaded', e.message); }
const STB = new Map(), IVS = { '1m': 1, '3m': 3, '5m': 5, '15m': 15, '30m': 30, '1h': 60, '2h': 120, '4h': 240, '1d': 1440 };
async function stBars(sym, tf, bk) {
  const key = sym + '|' + tf, now = Date.now(), c = STB.get(key); if (c && c.t > now - 25000 && (!bk || c.t >= bk)) return c.p;   // never reuse data fetched before the candle closed
  const ms = IVS[tf] * 60000, p = (async () => {
    if (symOf(sym)) {
      const k = await jget('/api/v3/klines?symbol=' + sym + '&interval=' + tf + '&limit=900');
      return k.map(x => ({ t: +x[0], o: +x[1], h: +x[2], l: +x[3], c: +x[4], v: +x[5], buy: +x[9], sell: +x[5] - +x[9] }));
    }
    if (/^bq:/i.test(sym)) {
      const raw = sym.slice(3).toUpperCase(); let rows;
      if (/=F$/.test(raw)) rows = await yfBars(raw, tf, 900); else if (/^[A-Z]{6}$/.test(raw)) { rows = await fxcmBars(raw, tf, 900); if (!rows.length) rows = await yfBars(raw + '=X', tf, 900); } else rows = [];
      const out = rows.map(b => { const t = Date.parse(b.openTime), v = +b.tickVolume || 0; return { t, o: +b.open, h: +b.high, l: +b.low, c: +b.close, v, buy: v / 2, sell: v / 2 }; });
      if (out.length) { const l = out[out.length - 1], t = Math.floor(now / ms) * ms; if (l.t < t) out.push({ t, o: l.c, h: l.c, l: l.c, c: l.c, v: 0, buy: 0, sell: 0 }); }
      return out;
    }
    const r = await fetch('https://api.hyperliquid.xyz/info', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ type: 'candleSnapshot', req: { coin: sym, interval: tf, startTime: now - 900 * ms, endTime: now } }), signal: AbortSignal.timeout(12000) });
    if (!r.ok) throw new Error('HL ' + r.status); const k = await r.json();
    return (Array.isArray(k) ? k : []).map(x => ({ t: +x.t, o: +x.o, h: +x.h, l: +x.l, c: +x.c, v: +x.v, buy: +x.v / 2, sell: +x.v / 2 }));
  })();
  STB.set(key, { t: now, p }); p.catch(() => STB.delete(key)); if (STB.size > 80) for (const [k2, v] of STB) if (v.t < now - 120000) STB.delete(k2);
  return p;
}
let stBusy = false;
async function stTick() {
  if (stBusy || !STC) return; stBusy = true;
  try {
    const now = Date.now();
    for (const [sym, l] of AL) for (let i = l.length - 1; i >= 0; i--) {
      const a = l[i]; if (a.type !== 'st' || !IVS[a.tf]) continue;
      const ms = IVS[a.tf] * 60000, bk = Math.floor(now / ms) * ms;
      if (a.sbk === bk || now - bk < 2000) continue;            // once per candle, two seconds after it closed
      if (a.sbkT !== bk) { a.sbkT = bk; a.sbN = 0; } if (++a.sbN > 20) { a.sbk = bk; continue; }   // give up on this candle after 20 tries
      try {
        const bars = await stBars(sym, a.tf, bk); if (!bars || bars.length < 80) continue;
        if (symOf(sym) && bars[bars.length - 1].t < bk && now - bk < 45000) { STB.delete(sym + '|' + a.tf); continue; }   // exchange has not published the new candle yet: try again on the next tick
        a.sbk = bk;
        const msg = STC.evalAlert(a, bars);
        if (msg && now - (a.last || 0) > 3000) { a.last = now; alertOut(a, '\u{1F4C8} ' + nm(sym) + ' \u00b7 ' + a.tf + '\n' + msg); }
      } catch (e) { log('stTick', a.stId, sym, e.message); }
    }
  } finally { stBusy = false; }
}
setInterval(stTick, 3000);

/* ---------- Deriv + Biquote price alerts, server side (work with the app closed) ----------
   Only the symbols that have an active price alert are watched. A closed market sends no ticks, so nothing can fire falsely at the weekend;
   when it reopens (Monday) the feeds resume on their own, a real gap through your level still alerts. */
const EXT_RE = /^(dv|bq):[A-Za-z0-9_.\-=]{2,24}$/i;
const extOf = q => { q = String(q || ''); return EXT_RE.test(q) ? q.slice(0, 3).toLowerCase() + q.slice(3) : null; };
const extSyms = k => { const o = []; for (const [s, l] of AL) if (s.startsWith(k + ':') && l.some(a => a.type === 'px')) o.push(s.slice(3)); return o.slice(0, 30); };
const DVU = ['wss://api.derivws.com/trading/v1/options/ws/public', 'wss://ws.derivws.com/websockets/v3?app_id=1089'];
let dvWs = null, dvUi = 0, dvOpening = false, dvLastMsg = 0; const dvSubbed = new Set();
function dvOpen() {
  if (dvWs || dvOpening || typeof WebSocket === 'undefined') return; dvOpening = true; let ws;
  try { ws = new WebSocket(process.env.DERIV_WS || DVU[dvUi % DVU.length]); } catch (e) { dvOpening = false; dvUi++; return; }
  ws.onopen = () => { dvOpening = false; dvWs = ws; dvSubbed.clear(); dvLastMsg = Date.now(); log('deriv alerts feed up'); extSync(); };
  ws.onmessage = ev => { dvLastMsg = Date.now(); let m; try { m = JSON.parse(ev.data); } catch { return; } if (m.tick && m.tick.symbol) { const p = +m.tick.quote; if (p > 0) alertTrade('dv:' + m.tick.symbol, p, 1, false); } };
  ws.onerror = () => {};
  ws.onclose = () => { if (dvWs === ws) dvWs = null; dvOpening = false; dvSubbed.clear(); dvUi++; };
}
function extSync() {
  const want = extSyms('dv');
  if (!want.length) { if (dvWs) { try { dvWs.close(); } catch {} dvWs = null; dvSubbed.clear(); } }
  else if (!dvWs) dvOpen();
  else if (dvWs.readyState === 1) {
    if (Date.now() - dvLastMsg > 90000) { try { dvWs.close(); } catch {} dvWs = null; dvSubbed.clear(); dvUi++; }   // silent socket (not even a pong): rebuild it
    else {
      try { dvWs.send(JSON.stringify({ ping: 1 })); for (const s of want) if (!dvSubbed.has(s)) { dvWs.send(JSON.stringify({ ticks: s, subscribe: 1 })); dvSubbed.add(s); } } catch {}
    }
  }
}

/* ---------- delayed futures (Yahoo Finance chart data, free, about 10-15 minutes behind). The browser can not call Yahoo itself, so it asks here ---------- */
const YF_SYM = /^(?:[A-Z0-9]{1,6}=F|[A-Z]{6}=X)$/, YF_IV = { '1m': ['1m', 60, 7], '5m': ['5m', 300, 58], '15m': ['15m', 900, 58], '30m': ['30m', 1800, 58], '1h': ['60m', 3600, 700], '4h': ['60m', 14400, 700], '1d': ['1d', 86400, 3650] };
const yfCache = new Map(), yfHosts = ['query1.finance.yahoo.com', 'query2.finance.yahoo.com'];
async function yfRaw(sym, q) {
  let err;
  for (const h of yfHosts) {
    try {
      const r = await fetch('https://' + h + '/v8/finance/chart/' + encodeURIComponent(sym) + '?' + q, { headers: { 'User-Agent': 'Mozilla/5.0 (compatible; XEROVANT)', Accept: 'application/json' }, signal: AbortSignal.timeout(9000) });
      if (!r.ok) { err = new Error('yahoo ' + r.status); continue; }
      const j = await r.json(), res = j && j.chart && j.chart.result && j.chart.result[0];
      if (!res) { err = new Error('no data'); continue; } return res;
    } catch (e) { err = e; }
  }
  throw err || new Error('yahoo unreachable');
}
function yfCached(key, ttl, fn) {
  const now = Date.now(), c = yfCache.get(key); if (c && c.t > now) return c.p;
  const p = fn(); yfCache.set(key, { t: now + ttl, p }); p.catch(() => yfCache.delete(key));
  if (yfCache.size > 400) for (const [k, v] of yfCache) if (v.t < now) yfCache.delete(k); return p;
}
function yfBars(sym, iv, limit, end) {
  const sp = YF_IV[iv]; if (!sp) return Promise.reject(new Error('interval'));
  limit = Math.max(10, Math.min(1000, +limit || 500)); const endS = end ? Math.floor(+end / 1000) : Math.floor(Date.now() / 1000), key = 'b|' + sym + '|' + iv + '|' + limit + '|' + (end ? Math.floor(endS / 60) : 0);
  return yfCached(key, end ? 600e3 : (iv === '1m' ? 20e3 : 60e3), async () => {
    const [yi, sec, maxd] = sp, nowS = Math.floor(Date.now() / 1000);
    let p1 = endS - Math.min(limit * (iv === '4h' ? 4 : 1) * sec * 1.7, maxd * 86400); if (p1 < nowS - maxd * 86400) p1 = nowS - maxd * 86400;
    if (iv === '1m' && endS - p1 > 6.9 * 86400) p1 = endS - 6.9 * 86400; if (endS <= p1) return [];
    const res = await yfRaw(sym, 'interval=' + yi + '&period1=' + Math.floor(p1) + '&period2=' + endS + '&includePrePost=false'), T = res.timestamp || [], Q = (res.indicators && res.indicators.quote && res.indicators.quote[0]) || {};
    let out = []; for (let i = 0; i < T.length; i++) { const c = Q.close && Q.close[i]; if (!(c > 0)) continue; out.push({ t: T[i] * 1000, o: +Q.open[i] || c, h: +Q.high[i] || c, l: +Q.low[i] || c, c, v: +(Q.volume && Q.volume[i]) || 0 }); }
    if (iv === '4h') { const m = new Map(), g = []; for (const b of out) { const k = Math.floor(b.t / 14400000) * 14400000; let r = m.get(k); if (!r) { r = { t: k, o: b.o, h: b.h, l: b.l, c: b.c, v: 0 }; m.set(k, r); g.push(r); } if (b.h > r.h) r.h = b.h; if (b.l < r.l) r.l = b.l; r.c = b.c; r.v += b.v; } out = g; }
    return out.slice(-limit).map(b => ({ openTime: new Date(b.t).toISOString(), open: b.o, high: b.h, low: b.l, close: b.c, tickVolume: b.v }));
  });
}
function yfQuote(sym) {
  return yfCached('q|' + sym, 12e3, async () => {
    const res = await yfRaw(sym, 'interval=1m&range=1d'), m = res.meta || {}, T = res.timestamp || [], Q = (res.indicators && res.indicators.quote && res.indicators.quote[0]) || {};
    let p = +m.regularMarketPrice, t = (+m.regularMarketTime || 0) * 1000; for (let i = T.length - 1; i >= 0 && !(p > 0); i--) { if (Q.close && Q.close[i] > 0) { p = Q.close[i]; t = T[i] * 1000; } }
    return { bid: 0, ask: 0, mid: p, last: p, t, delayed: true, marketState: p > 0 && Date.now() - t < 30 * 60e3 ? 'open' : 'closed' };
  });
}

/* ---------- FXCM free historical candles (candledata.fxcorporate.com): 21 forex pairs, 1-minute / hourly / daily files, UTC, personal-use licence. Used only to extend forex history further back; if a file is missing it simply returns nothing ---------- */
const FXCM_PAIRS = new Set('AUDCAD AUDCHF AUDJPY AUDNZD CADCHF EURAUD EURCHF EURGBP EURJPY EURUSD GBPCHF GBPJPY GBPNZD GBPUSD NZDCAD NZDCHF NZDJPY NZDUSD USDCAD USDCHF USDJPY'.split(' '));
const FXCM_BASE = process.env.FXCM_DATA || 'https://candledata.fxcorporate.com', fxFiles = new Map();
const FXCM_IV = { '1m': [60, 'm1'], '5m': [300, 'm1'], '15m': [900, 'm1'], '30m': [1800, 'm1'], '1h': [3600, 'H1'], '4h': [14400, 'H1'], '1d': [86400, 'D1'] };
function isoWeek(ms) { const d = new Date(ms); d.setUTCHours(0, 0, 0, 0); d.setUTCDate(d.getUTCDate() + 4 - (d.getUTCDay() || 7)); const y = d.getUTCFullYear(); return [y, Math.ceil(((d - Date.UTC(y, 0, 1)) / 864e5 + 1) / 7)]; }
function fxParse(txt) {
  const L = txt.split(/\r?\n/).filter(x => x.trim()); if (!L.length) return [];
  let h = L[0].split(',').map(x => x.trim().toLowerCase()), start = 0, ix = { t: 0, bo: 1, bh: 2, bl: 3, bc: 4, ao: 5, ah: 6, al: 7, ac: 8, v: -1 };
  if (/[a-z]/.test(h[0])) { start = 1; const f = n => h.findIndex(x => x === n); ix = { t: Math.max(0, h.findIndex(x => x.includes('date') || x === 'time')), bo: f('bidopen'), bh: f('bidhigh'), bl: f('bidlow'), bc: f('bidclose'), ao: f('askopen'), ah: f('askhigh'), al: f('asklow'), ac: f('askclose'), v: h.findIndex(x => x.includes('tick') || x.includes('volume')) }; if (ix.bc < 0) { const o = f('open'); if (o >= 0) ix = { t: ix.t, bo: o, bh: f('high'), bl: f('low'), bc: f('close'), ao: -1, ah: -1, al: -1, ac: -1, v: ix.v }; else return []; } }
  const rows = L.slice(start).map(l => l.split(',')); let dmy = false;
  for (const r of rows.slice(0, 400)) { const m = /^(\d{1,2})\/(\d{1,2})\/\d{4}/.exec((r[ix.t] || '').trim()); if (m && +m[1] > 12) { dmy = true; break; } }
  const out = [];
  for (const r of rows) {
    const ts = (r[ix.t] || '').trim(); let t = NaN, m;
    if ((m = /^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):?(\d{2})?/.exec(ts))) t = Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +(m[6] || 0));
    else if ((m = /^(\d{1,2})\/(\d{1,2})\/(\d{4})[ T](\d{1,2}):(\d{2}):?(\d{2})?/.exec(ts))) t = dmy ? Date.UTC(+m[3], +m[2] - 1, +m[1], +m[4], +m[5], +(m[6] || 0)) : Date.UTC(+m[3], +m[1] - 1, +m[2], +m[4], +m[5], +(m[6] || 0));
    if (!isFinite(t)) continue;
    const mid = (b, a) => { const B = +r[b], A = a >= 0 ? +r[a] : NaN; return B > 0 && A > 0 ? (B + A) / 2 : B > 0 ? B : NaN; };
    const o = mid(ix.bo, ix.ao), hh = mid(ix.bh, ix.ah), l = mid(ix.bl, ix.al), c = mid(ix.bc, ix.ac); if (!(c > 0)) continue;
    out.push({ t, o: o || c, h: hh || c, l: l || c, c, v: ix.v >= 0 ? (+r[ix.v] || 0) : 0 });
  }
  return out;
}
async function fxFile(pair, per, y, w) {
  const url = FXCM_BASE + '/' + per + '/' + pair + '/' + y + (per === 'D1' ? '' : '/' + w) + '.csv.gz', c = fxFiles.get(url); if (c && c.t > Date.now()) return c.p;
  const p = (async () => { const r = await fetch(url, { signal: AbortSignal.timeout(12000) }); if (!r.ok) return []; return fxParse(require('zlib').gunzipSync(Buffer.from(await r.arrayBuffer())).toString('utf8')); })().catch(() => []);
  fxFiles.set(url, { t: Date.now() + 6 * 3600e3, p }); if (fxFiles.size > 40) fxFiles.delete(fxFiles.keys().next().value); return p;
}
async function fxcmBars(pair, iv, limit, end, only) {
  const sp = FXCM_IV[iv]; if (!sp || !FXCM_PAIRS.has(pair)) return [];
  limit = Math.max(10, Math.min(1000, +limit || 500)); const sec = sp[0], per = only || sp[1], ms = sec * 1000, endMs = +end || Date.now(); let rows = [], cur = endMs - 1;
  for (let i = 0; i < 12; i++) {
    const [y, w] = isoWeek(cur), part = await fxFile(pair, per, y, w);
    if (per === 'D1') { rows = part.filter(x => x.t < endMs).concat(rows); if (rows.length >= limit) break; cur = Date.UTC(y, 0, 1) - 1; if (y < 2012) break; }
    else { if (!part.length && !rows.length && i > 1) break; rows = part.filter(x => x.t < endMs).concat(rows); const g = new Set(rows.map(x => Math.floor(x.t / ms))); if (g.size >= limit + 2) break; cur = Date.UTC(...(() => { const d = new Date(cur); d.setUTCDate(d.getUTCDate() - 7); return [d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate(), d.getUTCHours(), d.getUTCMinutes()]; })()); if (cur < Date.UTC(2012, 0, 1)) break; }
  }
  const m = new Map(), out = []; rows.sort((a, b) => a.t - b.t);
  for (const b of rows) { const k = Math.floor(b.t / ms) * ms; let r = m.get(k); if (!r) { r = { t: k, o: b.o, h: b.h, l: b.l, c: b.c, v: 0 }; m.set(k, r); out.push(r); } if (b.h > r.h) r.h = b.h; if (b.l < r.l) r.l = b.l; r.c = b.c; r.v += b.v; }
  if (!out.length && per === 'H1' && !only) return fxcmBars(pair, iv, limit, end, 'm1');
  return out.filter(b => b.t + ms <= endMs).slice(-limit).map(b => ({ openTime: new Date(b.t).toISOString(), open: b.o, high: b.h, low: b.l, close: b.c, tickVolume: b.v }));
}

/* ---------- Twelve Data: historical candles + extra coverage (needs the TD_KEY secret; without it nothing changes). Free plan = 8 requests/min, 800/day,
   so requests are queued, cached and counted; any failure falls back to the FXCM files, then Yahoo. ---------- */
const TD_KEY = process.env.TD_KEY || '', TD_IV = { '1m': '1min', '5m': '5min', '15m': '15min', '30m': '30min', '1h': '1h', '4h': '4h', '1d': '1day' };
const tdCache = new Map(), tdSt = { day: '', n: 0, last: 0, err: '', ok: 0 }; let tdChain = Promise.resolve(), tdQ = 0;
function tdSymbol(p) { return p.slice(0, 3) + '/' + p.slice(3); }
function tdBars(pair, iv, limit, end) {
  if (!TD_KEY) return Promise.reject(new Error('no key')); const interval = TD_IV[iv]; if (!interval) return Promise.reject(new Error('interval'));
  limit = Math.max(10, Math.min(1500, +limit || 500)); const endMs = +end || 0, key = pair + '|' + iv + '|' + limit + '|' + (endMs ? Math.floor(endMs / 60000) : 'now'), now = Date.now(), c = tdCache.get(key);
  if (c && c.exp > now) return Promise.resolve(c.rows);
  if (tdQ >= 5) return Promise.reject(new Error('busy'));
  tdQ++;
  const run = tdChain.then(async () => {
    const d = new Date().toISOString().slice(0, 10); if (tdSt.day !== d) { tdSt.day = d; tdSt.n = 0; }
    if (tdSt.n >= 780) throw new Error('daily limit');
    const wait = tdSt.last + 8000 - Date.now(); if (wait > 0) await new Promise(r => setTimeout(r, wait));
    tdSt.last = Date.now(); tdSt.n++;
    let u = 'https://api.twelvedata.com/time_series?symbol=' + encodeURIComponent(tdSymbol(pair)) + '&interval=' + interval + '&outputsize=' + limit + '&timezone=UTC&order=asc&apikey=' + encodeURIComponent(TD_KEY);
    if (endMs) u += '&end_date=' + new Date(endMs - 1).toISOString().slice(0, 19);
    const r = await fetch(u, { signal: AbortSignal.timeout(15000) }), j = await r.json();
    if (!j || j.status === 'error' || !Array.isArray(j.values)) throw new Error(String(j && j.message || 'bad answer').slice(0, 120));
    const rows = j.values.map(x => ({ openTime: new Date(String(x.datetime).replace(' ', 'T') + (String(x.datetime).length > 10 ? 'Z' : 'T00:00:00Z')).toISOString(), open: +x.open, high: +x.high, low: +x.low, close: +x.close, tickVolume: +x.volume || 0 }))
      .filter(x => x.close > 0 && isFinite(Date.parse(x.openTime))).sort((a, b) => Date.parse(a.openTime) - Date.parse(b.openTime));
    if (!rows.length) throw new Error('no rows');
    tdSt.ok++; tdSt.err = ''; if (tdCache.size > 120) tdCache.delete(tdCache.keys().next().value); tdCache.set(key, { rows, exp: Date.now() + (endMs ? 3600e3 : 25e3) }); return rows;
  });
  tdChain = run.catch(() => {}).then(() => { tdQ--; });
  return run.catch(e => { tdSt.err = e.message; throw e; });
}
/* ---------- FXCM live quotes (broker prices): FXCM Socket REST API, needs the FXCM_TOKEN secret (and FXCM_HOST=api-demo.fxcm.com for a demo token).
   Plain engine.io v3 / socket.io v2 over Node's built-in WebSocket, no packages. Without a token nothing happens. ---------- */
const FXM_TOKEN = process.env.FXCM_TOKEN || '', FXM_HOST = process.env.FXCM_HOST || 'api.fxcm.com', FXQ = new Map(), fxm = { on: false, conn: false, err: '', n: 0, ws: null, t: 0 };
const FXM_PAIRS = [...FXCM_PAIRS, 'XAUUSD', 'XAGUSD'];
function fxmStart(delay) {
  if (!FXM_TOKEN || typeof WebSocket === 'undefined') return; fxm.on = true;
  setTimeout(() => {
    let ws, ping = 0, sid = '', closed = false;
    const fail = e => { if (closed) return; closed = true; clearInterval(ping); fxm.conn = false; fxm.err = String(e && e.message || e || 'closed').slice(0, 100); try { ws.close(); } catch {} fxmStart(Math.min(60000, 4000 + (fxm.n++) * 4000)); };
    try { ws = new WebSocket('wss://' + FXM_HOST + '/socket.io/?EIO=3&transport=websocket&access_token=' + encodeURIComponent(FXM_TOKEN)); } catch (e) { return fail(e); }
    fxm.ws = ws;
    ws.onmessage = async ev => {
      const m = String(ev.data);
      if (m[0] === '0') { try { const o = JSON.parse(m.slice(1)); sid = o.sid; clearInterval(ping); ping = setInterval(() => { try { ws.send('2'); } catch {} }, Math.max(5000, (o.pingInterval || 25000) - 2000)); } catch {} return; }
      if (m.startsWith('40') && sid) {
        try {
          for (const p of FXM_PAIRS) {
            const r = await fetch('https://' + FXM_HOST + '/subscribe', { method: 'POST', headers: { Authorization: 'Bearer ' + sid + FXM_TOKEN, 'Content-Type': 'application/x-www-form-urlencoded', Accept: 'application/json' }, body: 'pairs=' + encodeURIComponent(p.slice(0, 3) + '/' + p.slice(3)), signal: AbortSignal.timeout(10000) });
            if (!r.ok) throw new Error('subscribe HTTP ' + r.status);
          }
          fxm.conn = true; fxm.err = ''; fxm.n = 0;
        } catch (e) { fail(e); }
        return;
      }
      if (m.startsWith('42')) {
        try {
          const a = JSON.parse(m.slice(2)), d = typeof a[1] === 'string' ? JSON.parse(a[1]) : a[1], sym = String(d.Symbol || a[0]).replace('/', ''), R = d.Rates || [];
          if (FXM_PAIRS.includes(sym) && R[0] > 0 && R[1] > 0) FXQ.set(sym, { bid: +R[0], ask: +R[1], mid: (+R[0] + +R[1]) / 2, t: Date.now() });
        } catch {}
      }
    };
    ws.onerror = () => fail('socket error'); ws.onclose = () => fail('closed');
  }, delay || 0);
}
fxmStart(3000);
let bqBusy = false;
async function bqTick() {
  if (bqBusy) return; const list = extSyms('bq'); if (!list.length) return; bqBusy = true;
  try {
    for (const s of list.slice(0, 20)) {
      try {
        let j; if (/=F$/i.test(s)) j = await yfQuote(s.toUpperCase()); else { const r = await fetch((process.env.BIQUOTE || 'https://biquote.io') + '/api/' + encodeURIComponent(s), { signal: AbortSignal.timeout(6000) }); if (!r.ok) continue; j = await r.json(); }
        if (j.marketState === 'closed') continue;
        const bid = +j.bid, ask = +j.ask, p = +j.mid || ((bid + ask) / 2); if (p > 0) alertTrade('bq:' + s, p, 1, false);
      } catch {}
    }
  } finally { bqBusy = false; }
}
if (!process.env.NO_EXT) { setInterval(extSync, 10000); setInterval(bqTick, 3000); }
function alCmd(chat, text) {
  const t = String(text || '').trim(); if (!/^\/(alerts?|alertoff|alertsclear)\b/i.test(t)) return null;
  const mine = []; for (const [sy, l] of AL) for (const a of l) if (a.chat === chat) mine.push({ a, sy }); mine.sort((x, y) => String(x.a.id).localeCompare(String(y.a.id)));
  const desc = ({ a, sy }, n) => n + '. ' + nm(sy) + ' \u00b7 ' + (a.name || ({ px: 'price ' + (a.dir === 'up' ? 'above ' : a.dir === 'dn' ? 'below ' : 'cross ') + fmt(a.val), whale: 'whale \u2265 ' + a.val, delta: 'bar delta ' + a.val + ' ' + (a.tf || ''), close: (a.tf || '') + ' candle close', time: (a.label || 'time') + ' ' + a.hhmm + ' UTC', lvl: 'level ' + (LVN[a.lv] || a.lv) })[a.type] || a.type) + (a.once ? ' (once)' : ' (repeats)');
  let m = t.match(/^\/alertoff\s+(\d+)\s*$/i);
  if (m) { const x = mine[+m[1] - 1]; if (!x) return 'No alert with that number. Send /alerts to see the list.'; const l = AL.get(x.sy), k = l.indexOf(x.a); if (k >= 0) l.splice(k, 1); qAlOff.run(chat, x.a.id); return 'Alert removed: ' + desc(x, m[1]) + '\n(If you still have it in the app it comes back the next time the app syncs.)'; }
  if (/^\/alertsclear\s*$/i.test(t)) { qAlDel.run(chat); alLoad(); return mine.length + ' alert(s) removed from the server. They stay in the app until you delete them there.'; }
  return mine.length ? 'Your server alerts (' + mine.length + '), active even when the app is closed:\n' + mine.slice(0, 40).map((x, i) => desc(x, i + 1)).join('\n') + '\n\nRemove one: /alertoff 2\nRemove all: /alertsclear' : 'No server alerts yet. Create alerts in the app (Alerts, then Push tab) and they appear here.';
}
let tgBeat = Date.now(), tgGen = 0;
function tgHandle(u) {
  const c = u.message && u.message.chat; if (!c) return; const id = String(c.id), tx = u.message.text || '';
  try {
    const ar = alCmd(id, tx); if (ar) return tgSend(id, ar);
    const gr = gate.command(id, tx); if (gr) return tgSend(id, gr);
  } catch (e) { log('tg cmd', e.message); return tgSend(id, 'Something went wrong, please try again in a moment.'); }
  tgSend(id, `XEROVANT chat code:\n${id}\n\nOpen the app, go to Alerts, Push tab and paste this code. Price, level, whale, time, candle-close and delta alerts will then reach you here even when the app is closed.\n\nSee your alerts: /alerts\nNeed help? Send /support and your message, for example:\n/support I need help with my account`);
}
/* long polling that can not get stuck: every request has a time limit, a webhook is cleared, errors back off and retry, a watchdog restarts a silent loop */
async function tgLoop(gen) {
  let off = 0, bad = 0;
  try { await fetch(`https://api.telegram.org/bot${TG}/deleteWebhook`, { signal: AbortSignal.timeout(10000) }); } catch {}
  try { const m = await (await fetch(`https://api.telegram.org/bot${TG}/getMe`, { signal: AbortSignal.timeout(10000) })).json(); tgUser = m.result && m.result.username || ''; } catch {}
  while (gen === tgGen) {
    try {
      const r = await fetch(`https://api.telegram.org/bot${TG}/getUpdates?timeout=20&offset=${off}&allowed_updates=%5B%22message%22%5D`, { signal: AbortSignal.timeout(35000) });
      const j = await r.json(); tgBeat = Date.now();
      if (!j.ok) { bad++; tgFail('getUpdates ' + r.status + ' ' + (j.description || '')); log('tg getUpdates', r.status, j.description || ''); if (r.status === 409) { try { await fetch(`https://api.telegram.org/bot${TG}/deleteWebhook`, { signal: AbortSignal.timeout(10000) }); } catch {} } await sleep(Math.min(30000, 1000 * bad)); continue; }
      bad = 0;
      for (const u of j.result || []) { off = u.update_id + 1; try { tgHandle(u); } catch (e) { log('tg handle', e.message); } }
    } catch (e) { tgBeat = Date.now(); bad++; if (bad < 4 || bad % 20 === 0) log('tg poll', e.message); await sleep(Math.min(15000, 500 * bad)); }
  }
}
function tgPoll() {
  if (!TG) return Promise.resolve();
  const start = () => { tgGen++; tgLoop(tgGen).catch(e => log('tgloop', e.message)); };
  start(); setInterval(() => { if (Date.now() - tgBeat > 90000) { log('tg watchdog: restarting the Telegram loop'); tgBeat = Date.now(); start(); } }, 30000);
  return Promise.resolve();
}
const rc = new Map();
const REQ_AUTH = process.env.REQUIRE_AUTH !== 'off', PROTECTED = /^\/api\/(fp|bigs|depth(?:\/l2)?|alerts|push\/sub|push\/off|push\/test|tg\/test|tg\/say)$/;
gate = require('./auth')({ db, log, googleId: process.env.GOOGLE_CLIENT_ID, secret: process.env.GATE_SECRET || process.env.AUTH_SECRET, admin: process.env.ADMIN_CHAT, origins: ORIGINS, appFile: path.join(__dirname, 'private', 'app.html'), cors: req => corsOf(req), tgSend: (c, t) => tgSend(c, t), jwksUrl: process.env.GOOGLE_JWKS_URL });   // accounts + app delivery
function readBody(req, cb) { let b = ''; req.on('data', d => { b += d; if (b.length > 65536) req.destroy(); }); req.on('end', () => { try { cb(JSON.parse(b || '{}')); } catch { cb(null); } }); }
function send(req, res, code, obj, ttl) {
  const body = Buffer.from(JSON.stringify(obj));
  const h = { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': corsOf(req), 'Vary': 'Origin', 'Cache-Control': ttl ? 'public, max-age=' + ttl : 'no-store' };
  if (/\bgzip\b/.test(req.headers['accept-encoding'] || '') && body.length > 1024) {
    const z = zlib.gzipSync(body, { level: 4 }); h['Content-Encoding'] = 'gzip'; h['Vary'] = 'Origin, Accept-Encoding';
    if (ttl && code === 200) { if (rc.size > 80) rc.delete(rc.keys().next().value); rc.set(req.url, { z, h, exp: Date.now() + ttl * 1000 }); }
    res.writeHead(code, h); res.end(z);
  } else { res.writeHead(code, h); res.end(body); }
}
function fp(sym, from, to) {
  const rows = qRange.all(sym, from, to).map(r => [r.t, r.o, r.h, r.l, r.c, r.buy, r.sell, JSON.parse(r.lv)]);
  const L = live[sym];
  if (L) for (const m of L.agg.snapshot()) if (m[0] >= from && m[0] < to) rows.push(m);
  return rows;
}

/* ---------- authenticated server-to-server live stream for Netlify Server ---------- */
const STREAM_SECRET = String(process.env.STREAM_SECRET || ''), STREAM_READY = STREAM_SECRET.length >= 32;
const streamClients = new Set(), streamPending = new Map();
let streamTimer = null;
function queueStreamEvent(event) {
  if (!STREAM_SECRET || !streamClients.size) return;
  if (event.type === 'trade') {
    const k = event.symbol, p = streamPending.get(k) || { type: 'trade_summary', symbol: k, count: 0, volume: 0, buyVolume: 0, sellVolume: 0, last: 0, high: -Infinity, low: Infinity, t: 0 };
    p.count++; p.volume += event.size; p.last = event.price; p.t = event.time;
    p.high = Math.max(p.high, event.price); p.low = Math.min(p.low, event.price);
    if (event.sellerAggressor) p.sellVolume += event.size; else p.buyVolume += event.size;
    streamPending.set(k, p);
  } else {
    streamPending.set((event.type === 'book_snapshot' ? 'book:' : 'event:') + event.type + ':' + event.symbol, event);
  }
  if (!streamTimer) streamTimer = setTimeout(() => {
    streamTimer = null;
    const payload = { type: 'market_batch', time: Date.now(), updates: [...streamPending.values()].map(x => x.type === 'trade_summary' ? ({ ...x, high: Number.isFinite(x.high) ? x.high : x.last, low: Number.isFinite(x.low) ? x.low : x.last }) : x) };
    streamPending.clear();
    const frame = 'data: ' + JSON.stringify(payload) + '\n\n';
    for (const res of [...streamClients]) { try { res.write(frame); } catch { streamClients.delete(res); } }
  }, 100);
}
function streamKeyOk(req) {
  const got = String(req.headers['x-xv-stream-key'] || '');
  if (!STREAM_READY || got.length !== STREAM_SECRET.length) return false;
  try { return crypto.timingSafeEqual(Buffer.from(got), Buffer.from(STREAM_SECRET)); } catch { return false; }
}
function openStream(req, res) {
  if (streamClients.size >= 100) return send(req, res, 503, { error: 'stream capacity reached' });
  if (!streamKeyOk(req)) return send(req, res, STREAM_READY ? 401 : 503, { error: STREAM_READY ? 'unauthorized' : 'stream not configured; set a 32+ character STREAM_SECRET' });
  res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8', 'Cache-Control': 'no-cache, no-transform', 'Connection': 'keep-alive', 'X-Accel-Buffering': 'no' });
  res.write('retry: 3000\n: XEROVANT stream connected\n\n');
  streamClients.add(res);
  const heartbeat = setInterval(() => { try { res.write(': keepalive ' + Date.now() + '\n\n'); } catch { clearInterval(heartbeat); streamClients.delete(res); } }, 20000);
  const close = () => { clearInterval(heartbeat); streamClients.delete(res); };
  req.on('close', close); res.on('close', close);
}

/* ---------- hardening: per-IP rate limit, error counter, daily database backup ---------- */
let ERRN = 0;
process.on('unhandledRejection', e => { ERRN++; console.error('unhandledRejection', e && e.message || e); });
process.on('uncaughtException', e => { ERRN++; console.error('uncaughtException', e && e.message || e); });
const _aggAdd = Agg.prototype.add; Agg.prototype.add = function (...a) { this.at = Date.now(); const r = _aggAdd.apply(this, a); queueStreamEvent({ type: 'trade', symbol: this.sym, time: +a[0] || Date.now(), price: +a[1], size: +a[2], sellerAggressor: !!a[3] }); return r; };
const RL = new Map();
function rateHit(req, p) {
  if (p === '/health') return false;
  const ip = String(req.headers['fly-client-ip'] || req.socket.remoteAddress || ''), post = req.method === 'POST', lim = post ? 40 : 240, k = ip + (post ? 'P' : 'G'), now = Date.now();
  let r = RL.get(k); if (!r || now - r.t > 60000) { r = { t: now, n: 0 }; RL.set(k, r); }
  if (RL.size > 5000) for (const [kk, v] of RL) if (now - v.t > 60000) RL.delete(kk);
  return ++r.n > lim;
}
function backupDb() {
  try {
    const dir = path.dirname(DB_FILE), day = new Date().toISOString().slice(0, 10);
    const name = 'backup-' + day + '.db', f = path.join(dir, name);
    if (!fs.existsSync(f)) { db.exec("VACUUM INTO '" + f.replace(/'/g, "''") + "'"); log('backup written', name); }
    const depthName = 'backup-depth-' + day + '.db', df = path.join(dir, depthName);
    if (!fs.existsSync(df)) depth.backup(df);
    for (const prefix of ['backup-', 'backup-depth-']) {
      const files = fs.readdirSync(dir).filter(x => new RegExp('^' + prefix.replace('-', '\\-') + '\\d{4}-\\d{2}-\\d{2}\\.db$').test(x)).sort();
      const old = files.slice(0, Math.max(0, files.length - 3));
      for (const x of old) fs.unlinkSync(path.join(dir, x));
    }
  } catch (e) { ERRN++; log('backup failed', e.message); }
}
if (process.env.BACKUP !== 'off') { setTimeout(backupDb, 60000); setInterval(backupDb, 6 * 3600 * 1000); }
const handler = (req, res) => {
  const u = new URL(req.url, 'http://x');
  if (req.method === 'OPTIONS') { res.writeHead(204, { 'Access-Control-Allow-Origin': corsOf(req), 'Access-Control-Allow-Headers': 'Content-Type, Authorization', 'Access-Control-Allow-Methods': 'GET, POST, PUT, DELETE, OPTIONS', 'Access-Control-Max-Age': '86400' }); return res.end(); }
  if (rateHit(req, u.pathname)) return send(req, res, 429, { error: 'too many requests' });
  if (u.pathname === '/api/stream' && req.method === 'GET') return openStream(req, res);
  if (u.pathname === '/health') {
    const now = Date.now(), lastAge = {}; for (const s of ALL) { const L = live[s]; lastAge[s] = L && L.agg && L.agg.at ? Math.round((now - L.agg.at) / 1000) : null; }
    let dbMB = null; try { dbMB = +(fs.statSync(DB_FILE).size / 1048576).toFixed(1); } catch {}
    return send(req, res, 200, { ok: true, machine: process.env.FLY_MACHINE_ID || '', region: process.env.FLY_REGION || '', version: VERSION, uptimeSec: Math.round((now - T0) / 1000), lastTradeAgeSec: lastAge, dbMB, alerts: [...AL.values()].reduce((a, l) => a + l.length, 0), telegram: !!TG, twelvedata: !!TD_KEY, fxcmLive: fxm.on ? (fxm.conn ? 'connected' : 'connecting') : 'off', auth: gate.status(), push: qPsN.get().c, memMB: Math.round(process.memoryUsage().rss / 1048576), errors: ERRN, streamClients: streamClients.size, streamEnabled: STREAM_READY, depth: depth.status() });
  }
  if (u.pathname === '/api/td/status') return send(req, res, 200, { td: !!TD_KEY, tdErr: tdSt.err, tdToday: tdSt.n, fxq: fxm.on && fxm.conn, fxqErr: fxm.err });
  if (u.pathname.startsWith('/api/fxq/')) {
    const p = decodeURIComponent(u.pathname.slice(9)).toUpperCase(), q = FXQ.get(p);
    if (!q || Date.now() - q.t > 15000) return send(req, res, 404, { error: 'no live quote' });
    return send(req, res, 200, { bid: q.bid, ask: q.ask, mid: q.mid, t: q.t, src: 'FXCM' });
  }
  if (u.pathname.startsWith('/api/td/')) {
    const m = /^\/api\/td\/([A-Za-z]{6})\/ohlc$/.exec(u.pathname); if (!m) return send(req, res, 400, { error: 'unknown pair' });
    const pair = m[1].toUpperCase(), iv = u.searchParams.get('interval') || '1m', lim = u.searchParams.get('limit'), end = u.searchParams.get('end');
    (async () => {
      let rows = [], src = '';
      try { rows = await tdBars(pair, iv, lim, end); src = 'twelvedata'; } catch (e) {}
      if (!rows.length) { try { rows = await fxcmBars(pair, iv, lim, end); src = 'fxcm'; } catch (e) {} }
      if (!rows.length) { try { rows = await yfBars(pair + '=X', iv, lim, end); src = 'yahoo'; } catch (e) {} }
      if (!rows.length) return send(req, res, 502, { error: 'no history source answered' });
      res.setHeader && 0; send(req, res, 200, rows);
    })(); return;
  }
  if (u.pathname.startsWith('/api/fxcm/')) {
    const m = /^\/api\/fxcm\/([A-Za-z]{6})\/ohlc$/.exec(u.pathname);
    if (!m) return send(req, res, 400, { error: 'unknown pair' });
    fxcmBars(m[1].toUpperCase(), u.searchParams.get('interval') || '1m', u.searchParams.get('limit'), u.searchParams.get('end')).then(j => send(req, res, 200, j), e => send(req, res, 502, { error: 'history source unreachable' })); return;
  }
  if (u.pathname.startsWith('/api/yf/')) {
    const m = /^\/api\/yf\/([^/]+)(?:\/(ohlc))?$/.exec(u.pathname), sym = m ? decodeURIComponent(m[1]).toUpperCase() : '';
    if (!m || !YF_SYM.test(sym)) return send(req, res, 400, { error: 'unknown futures symbol' });
    const task = m[2] ? yfBars(sym, u.searchParams.get('interval') || '1m', u.searchParams.get('limit'), u.searchParams.get('end')) : yfQuote(sym);
    task.then(j => send(req, res, 200, j), e => send(req, res, 502, { error: 'delayed futures feed unreachable: ' + (e && e.message || 'error') })); return;
  }
  if (REQ_AUTH && PROTECTED.test(u.pathname) && !gate.userOf(req)) return gate.down(req) ? send(req, res, 503, { error: 'Sign-in check is slow right now. Retrying...', retry: true }) : send(req, res, 401, { error: 'Sign in to use this feature', auth: true });   // before the response cache
  if (REQ_AUTH && gate.plansOn && /^\/api\/(fp|bigs|depth(?:\/l2)?)$/.test(u.pathname) && !gate.isPro(gate.userOf(req))) return send(req, res, 402, { error: 'Pro plan required', pro: true });
  if (req.method === 'GET' && (u.pathname === '/api/fp' || u.pathname === '/api/bigs')) { const c = rc.get(req.url); if (c && c.exp > Date.now() && /\bgzip\b/.test(req.headers['accept-encoding'] || '')) { res.writeHead(200, c.h); return res.end(c.z); } }
  if (u.pathname === '/api/tg') { let na = 0; for (const l of AL.values()) na += l.length; return send(req, res, 200, { enabled: !!TG, bot: tgUser, push: true, lastOk: tgInfo.lastOk, lastErr: tgInfo.lastErr, errAt: tgInfo.errAt, alerts: na, devices: qPsN.get().c, now: Date.now() }); }
  if (u.pathname === '/api/push/key') return send(req, res, 200, { key: VAPID.pub });
  if (req.method === 'GET' && u.pathname === '/api/push/msg') { const id = String(u.searchParams.get('id') || ''); if (!/^[0-9a-f]{32}$/.test(id)) return send(req, res, 400, { error: 'bad id' }); const l = pmsg.get(id) || []; pmsg.delete(id); return send(req, res, 200, { msgs: l.map(m => ({ t: m.t, b: m.b })) }); }
  if (req.method === 'POST' && u.pathname === '/api/push/sub') return readBody(req, b => {
    const ep = String(b && b.sub && b.sub.endpoint || '');
    if (!b || !/^-?\d{4,20}$/.test(String(b.chat || '')) || ep.length > 700 || !PUSH_OK.test(ep)) return send(req, res, 400, { error: 'bad request' });
    if (qPsN.get().c > 500) return send(req, res, 503, { error: 'too many devices' });
    qPsPut.run(ep, String(b.chat), '{}', Date.now()); send(req, res, 200, { ok: true });
  });
  if (req.method === 'POST' && u.pathname === '/api/push/off') return readBody(req, b => { const ep = String(b && b.endpoint || ''); if (PUSH_OK.test(ep)) { qPsDel.run(ep); pmsg.delete(sid(ep)); } send(req, res, 200, { ok: true }); });
  if (req.method === 'POST' && u.pathname === '/api/push/test') return readBody(req, async b => { if (!b || !/^-?\d{4,20}$/.test(String(b.chat || ''))) return send(req, res, 400, { error: 'bad chat' }); const n = qPsBy.all(String(b.chat)).length; await pushNotify(String(b.chat), '✅ XEROVANT notifications work', 'Alerts will ring like this, even when the app is closed.'); send(req, res, 200, { ok: n > 0, devices: n }); });
  if (req.method === 'POST' && u.pathname === '/api/tg/test') return readBody(req, async b => { if (!b || !/^-?\d{4,20}$/.test(String(b.chat || ''))) return send(req, res, 400, { error: 'bad chat code' }); tgInfo.lastErr = ''; const ok = await tgSend(String(b.chat), '✅ XEROVANT is connected. Your alerts will arrive here.'); send(req, res, 200, { ok, error: ok ? '' : (!TG ? 'The server has no Telegram bot token (TG_TOKEN)' : tgInfo.lastErr || 'unknown') }); });
  if (req.method === 'POST' && u.pathname === '/api/tg/say') return readBody(req, async b => { if (!b || !/^-?\d{4,20}$/.test(String(b.chat || '')) || typeof b.text !== 'string') return send(req, res, 400, { error: 'bad request' }); const k = 'say' + b.chat, now = Date.now(); const q = (global.__say = global.__say || new Map()); const l = (q.get(k) || []).filter(t => now - t < 60000); if (l.length >= 20) return send(req, res, 429, { error: 'slow down' }); l.push(now); q.set(k, l); const ok = await tgSend(String(b.chat), b.text.slice(0, 600) + '\n\u{1F551} XEROVANT strategy alert'); send(req, res, 200, { ok }); });
  if (req.method === 'POST' && u.pathname === '/api/alerts') return readBody(req, b => {
    if (!b || !/^-?\d{4,20}$/.test(String(b.chat || '')) || !Array.isArray(b.alerts)) return send(req, res, 400, { error: 'bad request' });
    const chat = String(b.chat); qAlDel.run(chat); let n = 0, skipped = 0;
    for (const a of b.alerts.slice(0, 50)) {
      if (a && a.type === 'st') {
        const ssym = String(a.sym || ''), okSym = symOf(ssym) || (/^[A-Za-z0-9]+:[A-Za-z0-9._\-=]{1,24}$/.test(ssym) && !/^dv:/i.test(ssym));
        if (!STC || !a.active || !okSym || !STC.ids.includes(a.stId) || a.stId === 'crt' || !/^[a-z0-9]{1,12}$/i.test(String(a.ev || '')) || !/^\d{1,2}[mhd]$/.test(String(a.tf || ''))) { skipped++; continue; }
        const cf = {}; if (a.cf && typeof a.cf === 'object') for (const k of Object.keys(a.cf).slice(0, 120)) { const v = a.cf[k]; if (/^[A-Za-z0-9_]{1,24}$/.test(k) && (typeof v === 'number' || typeof v === 'boolean' || (typeof v === 'string' && v.length <= 40))) cf[k] = v; }
        qAlPut.run(String(a.id).slice(0, 40), chat, symOf(ssym) || ssym, 'st', 0, 'any', 'any', 0, String(a.name || '').slice(0, 80), Date.now(), JSON.stringify({ tz: isFinite(+b.tz) && b.tz !== null && b.tz !== '' ? +b.tz : 2, tf: String(a.tf), stId: String(a.stId), ev: String(a.ev), cf })); n++; continue;
      }
      const ex = extOf(a.sym), sym = ex ? (['px', 'time'].includes(a.type) ? ex : null) : symOf(a.sym); if (!sym || !a.active || !['px', 'whale', 'time', 'close', 'delta', 'lvl', 'orb'].includes(a.type) || (['px', 'whale', 'delta', 'orb'].includes(a.type) && !(+a.val > 0)) || (a.type === 'lvl' && !LVN[a.lv]) || (a.type === 'time' && !/^\d\d:\d\d$/.test(String(a.hhmm || '')))) { skipped++; continue; }
      qAlPut.run(String(a.id).slice(0, 40), chat, sym, a.type, +a.val || 0, a.dir || 'any', a.side || 'any', a.once === false ? 0 : 1, String(a.name || '').slice(0, 80), Date.now(), JSON.stringify({ tz: isFinite(+b.tz) && b.tz !== null && b.tz !== '' ? +b.tz : 2, hhmm: a.hhmm || '', label: String(a.label || '').slice(0, 40), tf: String(a.tf || '15m').slice(0, 4), lv: a.lv || '', ses: ['ny', 'ldn', 'day'].includes(a.ses) ? a.ses : 'ny', win: Math.min(24, Math.max(.5, +a.win || 4)) })); n++;
    }
    alLoad(); send(req, res, 200, { ok: true, n, skipped });
  });
  if (u.pathname === '/api/status') {
    const o = {}; for (const s of ALL) { const x = qMax.get(s); o[s] = { row: rowOf(s), from: x.n, to: x.m, minutes: x.c, live: !!(live[s] && live[s].ready) }; }
    return send(req, res, 200, { symbols: o, now: Date.now() });
  }
  if (u.pathname === '/api/fp') {
    const sym = symOf(u.searchParams.get('symbol'));
    if (!sym) return send(req, res, 404, { error: 'symbol not tracked', tracked: ALL });
    const to = Math.min(+u.searchParams.get('to') || Date.now() + 60000, Date.now() + 60000);
    const from = Math.max(+u.searchParams.get('from') || to - 86400000, to - 3 * 86400000);   // max 3 days per call
    return send(req, res, 200, { symbol: sym, row: rowOf(sym), from, to, m: fp(sym, from, to) }, to < Date.now() - 180000 ? 600 : 0);
  }
  if (u.pathname === '/api/bigs') {
    const sym = symOf(u.searchParams.get('symbol'));
    if (!sym) return send(req, res, 404, { error: 'symbol not tracked', tracked: ALL });
    const to = Math.min(+u.searchParams.get('to') || Date.now() + 60000, Date.now() + 60000);
    const from = Math.max(+u.searchParams.get('from') || to - 86400000, to - 8 * 86400000);   // max 8 days per call
    const min = Math.max(BIG_MIN, +u.searchParams.get('min') || 0);
    const rows = qBigRange.all(sym, from, to, min, 30000).map(r => [r.t, r.m, r.p, r.q, r.usd, r.tl]).sort((a, b) => a[0] - b[0]);
    return send(req, res, 200, { symbol: sym, from, to, min, b: rows }, to < Date.now() - 180000 ? 300 : 0);
  }
  if (gate.handle(req, res, u, (code, obj) => send(req, res, code, obj))) return;
  if (u.pathname === '/api/depth/status') return send(req, res, 200, depth.status());
  if (u.pathname === '/api/depth/l2') {
    const sym = symOf(u.searchParams.get('symbol'));
    if (!sym || !ALL.includes(sym)) return send(req, res, 404, { error: 'no depth recorded for this symbol', tracked: ALL });
    const to = Math.min(+u.searchParams.get('to') || Date.now() + 60000, Date.now() + 60000);
    const from = Math.max(+u.searchParams.get('from') || to - 3600000, to - 3 * 86400000);
    let step = Math.max(5000, +u.searchParams.get('step') || 5000); step = Math.max(step, Math.ceil((to - from) / 2000 / 5000) * 5000);
    const q = depth.querySides(sym, from, to, step);
    return send(req, res, 200, { symbol: sym, from, to, step: q.step, bk: q.bk, n: depth.N, qk: depth.QK, qb: depth.QB, rows: q.rows }, 0);
  }
  if (u.pathname === '/api/depth') {
    const sym = symOf(u.searchParams.get('symbol'));
    if (!sym || !ALL.includes(sym)) return send(req, res, 404, { error: 'no depth recorded for this symbol', tracked: ALL });
    const to = Math.min(+u.searchParams.get('to') || Date.now() + 60000, Date.now() + 60000);
    const from = Math.max(+u.searchParams.get('from') || to - 3600000, to - 3 * 86400000);
    let step = Math.max(5000, +u.searchParams.get('step') || 5000); step = Math.max(step, Math.ceil((to - from) / 2000 / 5000) * 5000);
    const q = depth.query(sym, from, to, step);
    return send(req, res, 200, { symbol: sym, from, to, step: q.step, bk: q.bk, n: depth.N, qk: depth.QK, qb: depth.QB, rows: q.rows }, 0);
  }
  send(req, res, 404, { error: 'not found' });
};
const server = http.createServer((req, res) => { gate.prime(req).then(() => handler(req, res), () => handler(req, res)); });   // Supabase tokens are checked before routing
let shuttingDown = false;
function shutdown(signal) {
  if (shuttingDown) return; shuttingDown = true; log('shutdown requested', signal);
  for (const res of [...streamClients]) { try { res.end(); } catch {} }
  streamClients.clear();
  server.close(() => { try { depth.close(); } catch {} try { db.exec('PRAGMA wal_checkpoint(TRUNCATE)'); } catch {} try { db.close(); } catch {} });
  const force = setTimeout(() => process.exit(0), 4000); force.unref();
}
process.once('SIGTERM', () => shutdown('SIGTERM'));
process.once('SIGINT', () => shutdown('SIGINT'));

/* ---------- boot ---------- */
async function main() {
  alLoad(); tgPoll().catch(e => log('tgpoll', e.message));
  server.listen(PORT, () => log('XEROVANT collector on :' + PORT, 'symbols', SYMBOLS.join(',')));
  setInterval(() => { for (const L of Object.values(live)) { try { L.agg.bflush(Date.now()); L.agg.flush(Math.floor(Date.now() / 60000) * 60000 - 60000); } catch (e) { log('flush', e.message); } } }, 2000);
  if (!process.env.NO_LIVE) {
    startLive();
    for (const L of Object.values(live)) gapfill(L).catch(e => log('gapfill error', L.sym, e.message));
    startHL();
    if (process.env.DEPTH !== 'off') depth.start();
  }
  if (!process.env.NO_BACKFILL) { backfillAll().catch(e => log('backfill', e.message)); setInterval(() => backfillAll().catch(() => {}), 6 * 3600 * 1000); }
}
if (require.main === module) main();
module.exports = { tdBars, FXQ, stTick, STB, fxcmBars, fxParse, yfBars, yfQuote, extSync, bqTick, extOf, depth, Agg, zipEntry, parseCsv, fp, db, alertTrade, alLoad, AL, alClock, dayLevels, qAlPut };
