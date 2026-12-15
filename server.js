// 자이언트 워터슬라이드 레이스 - 온라인 서버 (정적 파일 + WebSocket)
// 실행: npm install && npm start   →  http://localhost:3000
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const DATA = process.env.DATA_FILE || path.join(__dirname, 'data.json');
const INDEX = [path.join(__dirname, 'index.html'), path.join(__dirname, 'public', 'index.html')].find(f => fs.existsSync(f)) || path.join(__dirname, 'index.html');

let db = {};
try { db = JSON.parse(fs.readFileSync(DATA, 'utf8')); } catch (e) {}
let dirty = false;
setInterval(() => {
  if (!dirty) return; dirty = false;
  const o = {}; for (const c in db) if (!c.startsWith('lv_')) o[c] = db[c];
  fs.writeFile(DATA, JSON.stringify(o), () => {});
}, 5000);

const OK_COL = /^(accounts|rooms|(bd|rn|lv)_[a-z0-9]{1,20})$/;
const OK_ID = /^[A-Za-z0-9_.:@+~-]{1,200}$/;
const MAXDOC = { accounts: 20000, rooms: 1000, bd: 3000, rn: 5000, lv: 2000 };

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/index.html') {
    fs.readFile(INDEX, (e, b) => {
      if (e) { res.writeHead(500); return res.end('index.html missing'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(b);
    });
  } else if (req.url === '/health') { res.writeHead(200); res.end('ok'); }
  else { res.writeHead(404); res.end('not found'); }
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024 });
const clients = new Set();
let nextId = 1, flushT = null, presDirty = false;
const dirtyCols = new Set();

function snapDocs(col, f, dir, limit) {
  let a = Object.values(db[col] || {});
  if (f) {
    a = a.filter(d => d && typeof d[f] !== 'undefined');
    a.sort((x, y) => (dir === 'desc' ? (y[f] > x[f] ? 1 : -1) : (x[f] > y[f] ? 1 : -1)));
  }
  return a.slice(0, Math.min(+limit || 200, 200));
}
function pushSnap(c, sid, s) {
  if (c.ws.readyState === 1) c.ws.send(JSON.stringify({ t: 'snap', sid, docs: snapDocs(s.col, s.f, s.dir, s.limit) }));
}
function notify(col) {
  dirtyCols.add(col);
  if (flushT) return;
  flushT = setTimeout(() => {
    flushT = null; const cs = [...dirtyCols]; dirtyCols.clear();
    for (const c of clients) for (const sid in c.subs) { const s = c.subs[sid]; if (cs.includes(s.col)) pushSnap(c, sid, s); }
  }, 200);
}
function prune(col) {
  const d = db[col], kind = col.split('_')[0], max = MAXDOC[kind] || 2000, k = Object.keys(d);
  if (k.length <= max) return;
  k.sort((a, b) => ((d[a] && d[a].ts) || 0) - ((d[b] && d[b].ts) || 0));
  for (let i = 0; i < k.length - max; i++) delete d[k[i]];
}
setInterval(() => { // 접속 끊긴 온라인 레이스 위치 정리
  const now = Date.now();
  for (const col in db) if (col.startsWith('lv_')) for (const id in db[col]) if (now - (db[col][id].ts || 0) > 60000) delete db[col][id];
}, 30000);
setInterval(() => {
  if (!presDirty) return; presDirty = false;
  const list = [...clients].filter(c => c.pr).map(c => ({ p: c.id, pr: c.pr }));
  for (const c of clients) if (c.ws.readyState === 1) c.ws.send(JSON.stringify({ t: 'peers', me: c.id, list }));
}, 100);

wss.on('connection', ws => {
  if (clients.size > 400) { ws.close(); return; }
  const c = { ws, id: 'p' + (nextId++).toString(36) + Math.random().toString(36).slice(2, 6), subs: {}, pr: null, cnt: 0, rs: Date.now() };
  clients.add(c);
  ws.send(JSON.stringify({ t: 'hello', me: c.id }));
  const reply = (m, o) => ws.readyState === 1 && ws.send(JSON.stringify(Object.assign({ t: 'res', id: m.id }, o)));
  ws.on('message', buf => {
    const now = Date.now(); if (now - c.rs > 1000) { c.rs = now; c.cnt = 0; } if (++c.cnt > 80) return;
    let m; try { m = JSON.parse(buf.toString()); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'pres') {
      const p = m.patch; if (!p || typeof p !== 'object') return;
      const pr = Object.assign({}, c.pr || {});
      for (const k in p) { if (!/^[A-Za-z_][A-Za-z0-9_]{0,23}$/.test(k)) continue; if (p[k] === null) delete pr[k]; else pr[k] = p[k]; }
      if (JSON.stringify(pr).length > 4096) return;
      c.pr = pr; presDirty = true; return;
    }
    if (m.t === 'unsub') { delete c.subs[m.sid]; return; }
    if (!OK_COL.test(m.col || '')) return m.id && reply(m, { err: 'bad collection' });
    if (m.t === 'sub') {
      if (m.col === 'accounts') return; // 계정 목록은 구독 불가
      c.subs[m.sid] = { col: m.col, f: m.f, dir: m.dir, limit: m.limit }; pushSnap(c, m.sid, c.subs[m.sid]); return;
    }
    if (!OK_ID.test(m.doc || '')) return reply(m, { err: 'bad id' });
    if (m.t === 'get') { const d = (db[m.col] || {})[m.doc]; return reply(m, { exists: !!d, data: d || null }); }
    if (m.t === 'set') {
      const d = m.data; if (!d || typeof d !== 'object' || JSON.stringify(d).length > 6000) return reply(m, { err: 'bad data' });
      db[m.col] = db[m.col] || {};
      const old = db[m.col][m.doc];
      if (m.col === 'accounts' && old && old.hash !== d.hash) return reply(m, { err: 'forbidden' }); // 다른 사람 계정 덮어쓰기 방지
      db[m.col][m.doc] = d; prune(m.col);
      if (!m.col.startsWith('lv_')) dirty = true;
      notify(m.col); return reply(m, { ok: true });
    }
  });
  ws.on('close', () => { clients.delete(c); presDirty = true; });
  ws.on('error', () => {});
});
server.listen(PORT, () => console.log('워터슬라이드 서버 실행 중: http://localhost:' + PORT));
