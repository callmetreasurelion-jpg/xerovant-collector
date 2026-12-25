'use strict';
/* XEROVANT depth recorder: keeps a REAL local order book per symbol (Binance diff stream + REST snapshot, the
   documented sync procedure), samples it every STEP seconds into a price grid around mid, stores it compressed
   (1 byte per bucket, log scale of USD notional) in its own SQLite file. Nothing is simulated. */
const { DatabaseSync } = require('node:sqlite');
const N = 401, HALF = 200;               // buckets per snapshot, centred on mid
const QK = 11, QB = 50;                  // v8 = round(log2(1 + usd/QB) * QK)
const niceBk = x => { const e = Math.pow(10, Math.floor(Math.log10(x))), m = x / e; return (m < 1.5 ? 1 : m < 3.5 ? 2 : m < 7.5 ? 5 : 10) * e; };
module.exports = function (o) {
  const log = o.log || console.log, STEP = Math.max(1, +o.step || 5) * 1000, DAYS = +o.days || 7;
  const db = new DatabaseSync(o.dbFile);
  db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
  CREATE TABLE IF NOT EXISTS depth(sym TEXT, t INTEGER, bk REAL, lo INTEGER, b BLOB, PRIMARY KEY(sym,t)) WITHOUT ROWID;`);
  const qPut = db.prepare('INSERT OR REPLACE INTO depth VALUES(?,?,?,?,?)');
  const qRange = db.prepare('SELECT t,bk,lo,b FROM depth WHERE sym=? AND t>=? AND t<? ORDER BY t LIMIT 60000');
  const qSt = db.prepare('SELECT MIN(t) a, MAX(t) z, COUNT(*) n FROM depth WHERE sym=?');
  const qBk = db.prepare('SELECT bk FROM depth WHERE sym=? ORDER BY t DESC LIMIT 1');
  const qDel = db.prepare('DELETE FROM depth WHERE t<?');
  const books = {};
  for (const s of o.symbols) { const r = qBk.get(s); books[s] = { sym: s, bids: new Map(), asks: new Map(), last: 0, ok: false, snap: false, buf: [], bk: r ? r.bk : 0, n: 0, resync: 0 }; }
  const lvl = (m, arr) => { for (const [p, q] of arr) { const P = +p, Q = +q; if (Q === 0) m.delete(P); else m.set(P, Q); } };
  const bestOf = B => { let bb = 0, ba = Infinity; for (const p of B.bids.keys()) if (p > bb) bb = p; for (const p of B.asks.keys()) if (p < ba) ba = p; return bb > 0 && ba < Infinity ? [bb, ba] : null; };
  function apply(B, d) {
    if (d.u <= B.last) return true;
    if (!B.ok) { if (d.U > B.last + 1) return false; }
    else if (d.U !== B.last + 1) return false;
    lvl(B.bids, d.b); lvl(B.asks, d.a); B.last = d.u; B.ok = true; return true;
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
  function sample(now) {
    const t = Math.floor(now / STEP) * STEP;
    for (const B of Object.values(books)) {
      if (!B.snap) continue; const bo = bestOf(B); if (!bo) continue; const mid = (bo[0] + bo[1]) / 2;
      if (!B.bk) B.bk = niceBk(mid * 0.0001);
      const bk = B.bk, lo = Math.round(mid / bk) - HALF, u = new Float64Array(N);
      for (const [M, side] of [[B.bids, 0], [B.asks, 1]]) for (const [p, q] of M) { const i = Math.round(p / bk) - lo; if (i >= 0 && i < N) u[i] += p * q; }
      const buf = Buffer.alloc(N); let any = false;
      for (let i = 0; i < N; i++) { if (u[i] > 0) { buf[i] = Math.min(255, Math.max(1, Math.round(Math.log2(1 + u[i] / QB) * QK))); any = true; } }
      if (!any) continue;
      try { qPut.run(B.sym, t, bk, lo, buf); B.n++; } catch (e) { log('depth put', e.message); }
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
  const status = () => { const o2 = {}; for (const s of Object.keys(books)) { const r = qSt.get(s), B = books[s]; o2[s] = { from: r.a, to: r.z, rows: r.n, live: B.snap && B.ok, resyncs: B.resync, bucket: B.bk || null }; } return { stepSec: STEP / 1000, days: DAYS, levels: N, symbols: o2 }; };
  function start() {
    const streams = o.symbols.map(s => s.toLowerCase() + '@depth@100ms').join('/'), hosts = o.wsHosts || ['wss://stream.binance.com:9443', 'wss://data-stream.binance.vision']; let hi = 0;
    const open = () => {
      const ws = new WebSocket(`${hosts[hi % hosts.length]}/stream?streams=${streams}`); let alive = Date.now();
      const wd = setInterval(() => { if (Date.now() - alive > 20000) { try { ws.close(); } catch {} } }, 5000);
      ws.onopen = () => { log('depth ws open'); for (const B of Object.values(books)) { need(B); loadSnap(B); } };
      ws.onmessage = ev => { alive = Date.now(); let m; try { m = JSON.parse(ev.data).data; } catch { return; } if (m && m.e === 'depthUpdate') ingest(m.s, { U: m.U, u: m.u, b: m.b, a: m.a }); };
      const again = () => { clearInterval(wd); hi++; for (const B of Object.values(books)) need(B); setTimeout(open, 2500); };
      ws.onclose = again; ws.onerror = () => { try { ws.close(); } catch {} };
    };
    open(); setInterval(() => { try { sample(Date.now()); } catch (e) { log('depth sample', e.message); } }, STEP);
    const prune = () => { try { qDel.run(Date.now() - DAYS * 86400000); } catch (e) { log('depth prune', e.message); } }; setTimeout(prune, 60000); setInterval(prune, 3600000);
  }
  return { start, query, status, ingest, sample, loadSnap, books, N, QK, QB };
};
