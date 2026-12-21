'use strict';
/* XEROVANT collector: records Binance spot trades into per-minute, per-price-level
   bid/ask volume (SQLite), backfills from data.binance.vision, serves it over HTTP.
   Zero npm dependencies. Needs Node 22.13+ (node:sqlite, global WebSocket, fetch). */
const http = require('node:http');
const zlib = require('node:zlib');
const { DatabaseSync } = require('node:sqlite');

const PORT = +process.env.PORT || 8080;
const DB_FILE = process.env.DB_FILE || './xerovant.db';
const SYMBOLS = (process.env.SYMBOLS || 'BTCUSDT,ETHUSDT,SOLUSDT').toUpperCase().split(',').map(s => s.trim()).filter(Boolean);
const BACKFILL_DAYS = +(process.env.BACKFILL_DAYS ?? 7);
const ORIGIN = process.env.ALLOW_ORIGIN || '*';
const ROWS = Object.assign({ BTCUSDT: .5, ETHUSDT: .05, SOLUSDT: .01, BNBUSDT: .05, XRPUSDT: .0001, DOGEUSDT: .00001, PAXGUSDT: .1 },
  process.env.ROWS ? JSON.parse(process.env.ROWS) : {});
const HLS = (process.env.HL_SYMBOLS ?? 'xyz:GOLD,xyz:XYZ100,xyz:SILVER').split(',').map(s => s.trim()).filter(Boolean);   // Hyperliquid HIP-3 markets (gold, Nasdaq, silver...)
Object.assign(ROWS, { 'xyz:GOLD': .1, 'xyz:XYZ100': 1, 'xyz:SILVER': .01, 'xyz:SP500': .25, 'xyz:CL': .01, 'xyz:PLATINUM': .1 }, process.env.ROWS ? JSON.parse(process.env.ROWS) : {});
const ALL = SYMBOLS.concat(HLS);
const symOf = q => ALL.find(s => s.toLowerCase() === String(q || '').toLowerCase());
const rowOf = s => ROWS[s] || 0.01;
const REST = ['https://api.binance.com', 'https://data-api.binance.vision'];
const log = (...a) => console.log(new Date().toISOString(), ...a);
const sleep = ms => new Promise(r => setTimeout(r, ms));

/* ---------- storage ---------- */
const db = new DatabaseSync(DB_FILE);
db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
CREATE TABLE IF NOT EXISTS minutes(sym TEXT, t INTEGER, o REAL,h REAL,l REAL,c REAL, buy REAL, sell REAL, lv TEXT, PRIMARY KEY(sym,t)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS days(sym TEXT, day TEXT, PRIMARY KEY(sym,day));`);
const qPut = db.prepare('INSERT OR REPLACE INTO minutes VALUES(?,?,?,?,?,?,?,?,?)');
const qRange = db.prepare('SELECT t,o,h,l,c,buy,sell,lv FROM minutes WHERE sym=? AND t>=? AND t<? ORDER BY t');
const qMax = db.prepare('SELECT MAX(t) m, MIN(t) n, COUNT(*) c FROM minutes WHERE sym=?');
const qDel = db.prepare('DELETE FROM minutes WHERE sym=? AND t>=?');
const qDayHas = db.prepare('SELECT 1 FROM days WHERE sym=? AND day=?');
const qDayPut = db.prepare('INSERT OR REPLACE INTO days VALUES(?,?)');

/* ---------- aggregation ---------- */
class Agg {
  constructor(sym) { this.sym = sym; this.row = rowOf(sym); this.m = new Map(); }
  add(t, p, q, sellerAggr) {            // sellerAggr = Binance "m" (buyer is maker => market sell)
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
      for (const d of m.data) { const L = live[d.coin]; if (L) L.agg.add(+d.time, +d.px, +d.sz, d.side === 'A'); }
    };
    const again = () => { clearInterval(wd); log('hyperliquid reconnect'); setTimeout(open, 2000); };
    ws.onclose = again; ws.onerror = () => { try { ws.close(); } catch {} };
  };
  open();
}
function applyLive(L, tr) { if (tr.id <= L.lastId) return; L.lastId = tr.id; L.agg.add(tr.t, tr.p, tr.q, tr.m); }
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
  agg.flush(Infinity); qDayPut.run(sym, day);
  log('backfilled', sym, day, 'trades', n);
  return true;
}
async function backfillAll() {
  const today = Math.floor(Date.now() / 86400000);
  for (let d = 1; d <= BACKFILL_DAYS; d++) {
    const day = new Date((today - d) * 86400000).toISOString().slice(0, 10);
    for (const s of SYMBOLS) {
      if (qDayHas.get(s, day)) continue;
      try { await backfillDay(s, day); } catch (e) { log('backfill error', s, day, e.message); }
    }
  }
  log('backfill pass complete');
}

/* ---------- HTTP API ---------- */
function send(req, res, code, obj) {
  const body = Buffer.from(JSON.stringify(obj));
  const h = { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': ORIGIN, 'Cache-Control': 'no-store' };
  if (/\bgzip\b/.test(req.headers['accept-encoding'] || '') && body.length > 1024) {
    h['Content-Encoding'] = 'gzip'; res.writeHead(code, h); res.end(zlib.gzipSync(body, { level: 5 }));
  } else { res.writeHead(code, h); res.end(body); }
}
function fp(sym, from, to) {
  const rows = qRange.all(sym, from, to).map(r => [r.t, r.o, r.h, r.l, r.c, r.buy, r.sell, JSON.parse(r.lv)]);
  const L = live[sym];
  if (L) for (const m of L.agg.snapshot()) if (m[0] >= from && m[0] < to) rows.push(m);
  return rows;
}
const server = http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x');
  if (req.method === 'OPTIONS') { res.writeHead(204, { 'Access-Control-Allow-Origin': ORIGIN, 'Access-Control-Allow-Headers': '*' }); return res.end(); }
  if (u.pathname === '/health') return send(req, res, 200, { ok: true });
  if (u.pathname === '/api/status') {
    const o = {}; for (const s of ALL) { const x = qMax.get(s); o[s] = { row: rowOf(s), from: x.n, to: x.m, minutes: x.c, live: !!(live[s] && live[s].ready) }; }
    return send(req, res, 200, { symbols: o, now: Date.now() });
  }
  if (u.pathname === '/api/fp') {
    const sym = symOf(u.searchParams.get('symbol'));
    if (!sym) return send(req, res, 404, { error: 'symbol not tracked', tracked: ALL });
    const to = Math.min(+u.searchParams.get('to') || Date.now() + 60000, Date.now() + 60000);
    const from = Math.max(+u.searchParams.get('from') || to - 86400000, to - 3 * 86400000);   // max 3 days per call
    return send(req, res, 200, { symbol: sym, row: rowOf(sym), from, to, m: fp(sym, from, to) });
  }
  send(req, res, 404, { error: 'not found' });
});

/* ---------- boot ---------- */
async function main() {
  server.listen(PORT, () => log('XEROVANT collector on :' + PORT, 'symbols', SYMBOLS.join(',')));
  setInterval(() => { for (const L of Object.values(live)) { try { L.agg.flush(Math.floor(Date.now() / 60000) * 60000 - 60000); } catch (e) { log('flush', e.message); } } }, 10000);
  if (!process.env.NO_LIVE) {
    startLive();
    for (const L of Object.values(live)) gapfill(L).catch(e => log('gapfill error', L.sym, e.message));
    startHL();
  }
  if (!process.env.NO_BACKFILL) { backfillAll().catch(e => log('backfill', e.message)); setInterval(() => backfillAll().catch(() => {}), 6 * 3600 * 1000); }
}
if (require.main === module) main();
module.exports = { Agg, zipEntry, parseCsv, fp, db };
