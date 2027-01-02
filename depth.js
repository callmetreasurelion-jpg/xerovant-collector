'use strict';
/* XEROVANT depth recorder: keeps a REAL local order book per symbol (Binance diff stream + REST snapshot, or Hyperliquid full L2 snapshots), samples it every STEP seconds into a price grid around mid, stores it compressed
   (1 byte per bucket, log scale of USD notional) in its own SQLite file. Nothing is simulated. */
const { DatabaseSync } = require('node:sqlite');
const N = 401, HALF = 200;               // buckets per snapshot, centred on mid
const QK = 11, QB = 50;                  // v8 = round(log2(1 + usd/QB) * QK)
const niceBk = x => { const e = Math.pow(10, Math.floor(Math.log10(x))), m = x / e; return (m < 1.5 ? 1 : m < 3.5 ? 2 : m < 7.5 ? 5 : 10) * e; };
module.exports = function (o) {
  const log = o.log || console.log, STEP = Math.max(1, +o.step || 5) * 1000, DAYS = +o.days || 7;
  const db = new DatabaseSync(o.dbFile);
  db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
  CREATE TABLE IF NOT EXISTS depth(sym TEXT, t INTEGER, bk REAL, lo INTEGER, b BLOB, PRIMARY KEY(sym,t)) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS depth_side(sym TEXT, t INTEGER, bk REAL, lo INTEGER, bids BLOB, asks BLOB, PRIMARY KEY(sym,t)) WITHOUT ROWID;`);
  const qPut = db.prepare('INSERT OR REPLACE INTO depth VALUES(?,?,?,?,?)');
  const qSidePut = db.prepare('INSERT OR REPLACE INTO depth_side VALUES(?,?,?,?,?,?)');
  const qSideRange = db.prepare('SELECT t,bk,lo,bids,asks FROM depth_side WHERE sym=? AND t>=? AND t<? ORDER BY t LIMIT 60000');
  const qRange = db.prepare('SELECT t,bk,lo,b FROM depth WHERE sym=? AND t>=? AND t<? ORDER BY t LIMIT 60000');
  const qSt = db.prepare('SELECT MIN(t) a, MAX(t) z, COUNT(*) n FROM depth WHERE sym=?');
  const qBk = db.prepare('SELECT bk FROM depth WHERE sym=? ORDER BY t DESC LIMIT 1');
  const qDel = db.prepare('DELETE FROM depth WHERE t<?');
  const qSideDel = db.prepare('DELETE FROM depth_side WHERE t<?');
  const books = {};
  let stopped = false, binanceSocket = null, binanceWatchdog = null, binanceRetry = null;
  let hlSocket = null, hlWatchdog = null, hlRetry = null, samplerTimer = null, pruneTimer = null, pruneStartTimer = null;
  for (const s of o.symbols) { const r = qBk.get(s); books[s] = { sym: s, source: s.includes(':') ? 'hyperliquid' : 'binance', bids: new Map(), asks: new Map(), last: 0, ok: false, snap: false, buf: [], bk: r ? r.bk : 0, n: 0, resync: 0, updatedAt: 0 }; }
  const lvl = (m, arr) => { for (const [p, q] of arr) { const P = +p, Q = +q; if (Q === 0) m.delete(P); else m.set(P, Q); } };
  const bestOf = B => { let bb = 0, ba = Infinity; for (const p of B.bids.keys()) if (p > bb) bb = p; for (const p of B.asks.keys()) if (p < ba) ba = p; return bb > 0 && ba < Infinity ? [bb, ba] : null; };
  function emitBook(B) {
    if (!o.onBook) return;
    const now = Date.now(); if (now - (B.lastEmit || 0) < 100) return; B.lastEmit = now;
    const bids = [...B.bids.entries()].sort((a,b) => b[0]-a[0]).slice(0,20);
    const asks = [...B.asks.entries()].sort((a,b) => a[0]-b[0]).slice(0,20);
    if (bids.length && asks.length) { try { o.onBook({ type:'book_snapshot', symbol:B.sym, source:B.source, time:now, bids, asks }); } catch {} }
  }
  function apply(B, d) {
    if (d.u <= B.last) return true;
    if (!B.ok) { if (d.U > B.last + 1) return false; }
    else if (d.U !== B.last + 1) return false;
    lvl(B.bids, d.b); lvl(B.asks, d.a); B.last = d.u; B.ok = true; emitBook(B); return true;
  }
  function need(B) { B.snap = false; B.ok = false; B.buf = []; B.resync++; }
  function ingest(sym, d) {
    const B = books[sym]; if (!B) return;
    if (!B.snap) { if (B.buf.length < 8000) B.buf.push(d); return; }
    if (!apply(B, d)) { need(B); loadSnap(B); }
  }
  async function loadSnap(B) {
    for (let a = 0; a < 6; a++) {
      try {
        const j = await o.fetchSnap(B.sym);
        B.bids = new Map(); B.asks = new Map(); lvl(B.bids, j.bids); lvl(B.asks, j.asks); B.last = j.lastUpdateId; B.ok = false;
        const buf = B.buf; B.buf = []; B.snap = true;
        for (const d of buf) { if (!apply(B, d)) { need(B); throw new Error('gap while syncing'); } }
        log('depth synced', B.sym, B.bids.size + '/' + B.asks.size); return;
      } catch (e) { log('depth snapshot', B.sym, e.message); await new Promise(r => setTimeout(r, 1500 * (a + 1))); B.snap = false; }
    }
  }
  // Hyperliquid l2Book messages contain a complete level-2 book, not Binance-style diffs.
  // Replace both sides atomically; never merge stale levels from an earlier snapshot.
  function updateSnapshot(sym, levels, at = Date.now()) {
    const B = books[sym]; if (!B || B.source !== 'hyperliquid' || !Array.isArray(levels) || levels.length < 2) return false;
    const parse = side => {
      const m = new Map();
      for (const x of (Array.isArray(side) ? side : [])) {
        const p = +(Array.isArray(x) ? x[0] : x && x.px), q = +(Array.isArray(x) ? x[1] : x && x.sz);
        if (Number.isFinite(p) && p > 0 && Number.isFinite(q) && q > 0) m.set(p, q);
      }
      return m;
    };
    const bids = parse(levels[0]), asks = parse(levels[1]);
    if (!bids.size || !asks.size) return false;
    B.bids = bids; B.asks = asks; B.snap = true; B.ok = true; B.updatedAt = +at || Date.now(); emitBook(B);
    return true;
  }
  function sample(now) {
    const t = Math.floor(now / STEP) * STEP;
    for (const B of Object.values(books)) {
      if (!B.snap || (B.source === 'hyperliquid' && now - B.updatedAt > 30000)) continue; const bo = bestOf(B); if (!bo) continue; const mid = (bo[0] + bo[1]) / 2;
      if (!B.bk) B.bk = niceBk(mid * 0.0001);
      const bk = B.bk, lo = Math.round(mid / bk) - HALF, u = new Float64Array(N), sideU = [new Float64Array(N), new Float64Array(N)];
      for (const [M, side] of [[B.bids, 0], [B.asks, 1]]) for (const [p, q] of M) { const i = Math.round(p / bk) - lo; if (i >= 0 && i < N) { u[i] += p * q; sideU[side][i] += p * q; } }
      const buf = Buffer.alloc(N); let any = false;
      for (let i = 0; i < N; i++) { if (u[i] > 0) { buf[i] = Math.min(255, Math.max(1, Math.round(Math.log2(1 + u[i] / QB) * QK))); any = true; } }
      if (!any) continue;
      try {
        const bidBuf = Buffer.alloc(N), askBuf = Buffer.alloc(N);
        for (let i = 0; i < N; i++) {
          if (sideU[0][i] > 0) bidBuf[i] = Math.min(255, Math.max(1, Math.round(Math.log2(1 + sideU[0][i] / QB) * QK)));
          if (sideU[1][i] > 0) askBuf[i] = Math.min(255, Math.max(1, Math.round(Math.log2(1 + sideU[1][i] / QB) * QK)));
        }
        qPut.run(B.sym, t, bk, lo, buf);
        qSidePut.run(B.sym, t, bk, lo, bidBuf, askBuf);
        B.n++; if (o.onSample) { try { o.onSample({ symbol: B.sym, t, mid, bucket: bk }); } catch {} } } catch (e) { log('depth put', e.message); }
      for (const M of [B.bids, B.asks]) if (M.size > 9000) for (const p of M.keys()) if (Math.abs(p - mid) / mid > 0.06) M.delete(p);   // drop far levels
    }
  }
  function query(sym, from, to, step) {
    const base = STEP, st = Math.max(base, Math.round((+step || base) / base) * base);
    const rows = qRange.all(sym, from, to); if (!rows.length) return { rows: [], step: st, bk: 0 };
    const bk = rows[rows.length - 1].bk, out = []; let g = null;
    const flush = () => { if (!g) return; let a = Infinity, z = -Infinity; for (const r of g.r) { a = Math.min(a, r.lo); z = Math.max(z, r.lo + N - 1); } const w = z - a + 1, m = Buffer.alloc(w);
      for (const r of g.r) { const off = r.lo - a, b = r.b; for (let i = 0; i < N; i++) if (b[i] > m[off + i]) m[off + i] = b[i]; } out.push([g.t, a, m.toString('base64')]); g = null; };
    for (const r of rows) { if (r.bk !== bk) continue; const k = Math.floor(r.t / st) * st; if (!g || g.t !== k) { flush(); g = { t: k, r: [] }; } g.r.push({ lo: r.lo, b: r.b }); }
    flush(); return { rows: out, step: st, bk };
  }
  function querySides(sym, from, to, step) {
    const base = STEP, st = Math.max(base, Math.round((+step || base) / base) * base);
    const rows = qSideRange.all(sym, from, to); if (!rows.length) return { rows: [], step: st, bk: 0 };
    const bk = rows[rows.length - 1].bk, out = []; let g = null;
    const flush = () => {
      if (!g) return;
      let a = Infinity, z = -Infinity;
      for (const r of g.r) { a = Math.min(a, r.lo); z = Math.max(z, r.lo + N - 1); }
      const width = z - a + 1, bids = Buffer.alloc(width), asks = Buffer.alloc(width);
      for (const r of g.r) {
        const off = r.lo - a, b = r.bids, q = r.asks;
        for (let i = 0; i < N; i++) { if (b[i] > bids[off + i]) bids[off + i] = b[i]; if (q[i] > asks[off + i]) asks[off + i] = q[i]; }
      }
      out.push([g.t, a, bids.toString('base64'), asks.toString('base64')]); g = null;
    };
    for (const r of rows) {
      if (r.bk !== bk) continue;
      const k = Math.floor(r.t / st) * st;
      if (!g || g.t !== k) { flush(); g = { t: k, r: [] }; }
      g.r.push(r);
    }
    flush(); return { rows: out, step: st, bk };
  }
  const statusBase = () => { const o2 = {}; for (const s of Object.keys(books)) { const r = qSt.get(s), B = books[s]; o2[s] = { from: r.a, to: r.z, rows: r.n, live: B.snap && B.ok, resyncs: B.resync, bucket: B.bk || null }; } return { stepSec: STEP / 1000, days: DAYS, levels: N, symbols: o2 }; };
  function start() {
    const binanceSymbols = o.symbols.filter(s => !s.includes(':'));
    if (!binanceSymbols.length) { startHyperliquid(); startSampler(); return; }
    const streams = binanceSymbols.map(s => s.toLowerCase() + '@depth@100ms').join('/'), hosts = o.wsHosts || ['wss://stream.binance.com:9443', 'wss://data-stream.binance.vision']; let hi = 0;
    const open = () => {
      if (stopped) return;
      const ws = new WebSocket(`${hosts[hi % hosts.length]}/stream?streams=${streams}`); binanceSocket = ws; let alive = Date.now();
      const wd = setInterval(() => { if (Date.now() - alive > 20000) { try { ws.close(); } catch {} } }, 5000); binanceWatchdog = wd;
      ws.onopen = () => { log('depth ws open'); for (const B of Object.values(books)) if (B.source === 'binance') { need(B); loadSnap(B); } };
      ws.onmessage = ev => { alive = Date.now(); let m; try { m = JSON.parse(ev.data).data; } catch { return; } if (m && m.e === 'depthUpdate') ingest(m.s, { U: m.U, u: m.u, b: m.b, a: m.a }); };
      const again = () => { clearInterval(wd); if (binanceWatchdog === wd) binanceWatchdog = null; hi++; for (const B of Object.values(books)) if (B.source === 'binance') need(B); if (!stopped) binanceRetry = setTimeout(open, 2500); };
      ws.onclose = again; ws.onerror = () => { try { ws.close(); } catch {} };
    };
    open(); startHyperliquid(); startSampler();
  }
  let samplerStarted = false, hlStarted = false;
  function startSampler() {
    if (samplerStarted) return; samplerStarted = true;
    samplerTimer = setInterval(() => { try { sample(Date.now()); } catch (e) { log('depth sample', e.message); } }, STEP);
    const prune = () => { try { const cut = Date.now() - DAYS * 86400000; qDel.run(cut); qSideDel.run(cut); } catch (e) { log('depth prune', e.message); } };
    pruneStartTimer = setTimeout(prune, 60000); pruneTimer = setInterval(prune, 3600000);
  }
  function startHyperliquid() {
    if (hlStarted) return; const syms = o.symbols.filter(s => s.includes(':')); if (!syms.length || typeof WebSocket === 'undefined') return; hlStarted = true;
    const connect = () => {
      if (stopped) return;
      try { hlSocket = new WebSocket(o.hlWs || 'wss://api.hyperliquid.xyz/ws'); }
      catch (e) { log('HL depth socket', e.message); hlRetry = setTimeout(connect, 3000); return; }
      let last = Date.now();
      hlWatchdog = setInterval(() => { if (Date.now() - last > 45000) { try { hlSocket.close(); } catch {} } else { try { hlSocket.send('{"method":"ping"}'); } catch {} } }, 15000);
      hlSocket.onopen = () => { for (const coin of syms) hlSocket.send(JSON.stringify({ method: 'subscribe', subscription: { type: 'l2Book', coin } })); log('HL depth subscribed', syms.join(',')); };
      hlSocket.onmessage = ev => {
        last = Date.now(); let m; try { m = JSON.parse(ev.data); } catch { return; }
        if (m.channel !== 'l2Book' || !m.data) return;
        const coin = String(m.data.coin || ''); if (!syms.includes(coin)) return;
        updateSnapshot(coin, m.data.levels, m.data.time || Date.now());
      };
      const again = () => { if (hlWatchdog) clearInterval(hlWatchdog); hlWatchdog = null; if (!stopped) hlRetry = setTimeout(connect, 2500); };
      hlSocket.onclose = again; hlSocket.onerror = () => { try { hlSocket.close(); } catch {} };
    };
    connect();
  }
  function close() {
    stopped = true;
    for (const t of [binanceWatchdog, binanceRetry, hlWatchdog, hlRetry, samplerTimer, pruneTimer, pruneStartTimer]) if (t) { clearTimeout(t); clearInterval(t); }
    for (const ws of [binanceSocket, hlSocket]) { try { ws && ws.close(1000, 'collector shutdown'); } catch {} }
    try { db.exec('PRAGMA wal_checkpoint(TRUNCATE)'); } catch {}
    try { db.close(); } catch {}
  }
  function backup(file) {
    try { db.exec('PRAGMA wal_checkpoint(FULL)'); db.exec("VACUUM INTO '" + String(file).replace(/'/g, "''") + "'"); return true; }
    catch (e) { log('depth backup failed', e.message); return false; }
  }
  const oldStatus = statusBase;
  function status() {
    const out = oldStatus();
    for (const s of Object.keys(out.symbols)) { const B = books[s]; out.symbols[s].source = B.source; out.symbols[s].updatedAt = B.updatedAt || null; }
    return out;
  }
  return { start, startHyperliquid, updateSnapshot, query, querySides, status, ingest, sample, loadSnap, backup, close, books, N, QK, QB };
};
