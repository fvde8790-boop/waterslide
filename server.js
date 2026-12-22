// 자이언트 워터슬라이드 레이스 - 온라인 서버 (정적 파일 + WebSocket)
// 실행: npm install && npm start   →  http://localhost:3000
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const crypto = require('crypto');
const PORT = process.env.PORT || 3000;
const DATA = process.env.DATA_FILE || path.join(__dirname, 'data.json');
const INDEX = [path.join(__dirname, 'index.html'), path.join(__dirname, 'public', 'index.html')].find(f => fs.existsSync(f)) || path.join(__dirname, 'index.html');

// ---- 저장소: 환경변수 UPSTASH_REDIS_REST_URL / UPSTASH_REDIS_REST_TOKEN 이 있으면 외부 저장소(Upstash Redis)에 저장
//      (서버가 꺼지거나 재배포돼도 계정·기록이 남아요). 없으면 data.json 파일에 저장해요.
const RURL = process.env.UPSTASH_REDIS_REST_URL, RTOK = process.env.UPSTASH_REDIS_REST_TOKEN, RKEY = process.env.PERSIST_KEY || 'waterslide:data';
const FLUSH_MS = +process.env.FLUSH_MS || (RURL ? 20000 : 5000);
let db = {}, dirty = false, remoteOK = !RURL;
async function redis(cmd) {
  const r = await fetch(RURL, { method: 'POST', headers: { Authorization: 'Bearer ' + RTOK, 'Content-Type': 'application/json' }, body: JSON.stringify(cmd) });
  if (!r.ok) throw new Error('redis ' + r.status);
  const j = await r.json(); if (j.error) throw new Error(j.error); return j.result;
}
function snapshot() { const o = {}; for (const c in db) if (!c.startsWith('lv_')) o[c] = db[c]; return o; }
async function loadRemote() {
  if (!RURL) { try { db = JSON.parse(fs.readFileSync(DATA, 'utf8')); } catch (e) {} return; }
  for (let i = 0; i < 3; i++) {
    try {
      const v = await redis(['GET', RKEY]);
      if (v) { const r = JSON.parse(v); for (const c in r) db[c] = Object.assign({}, r[c], db[c] || {}); }
      remoteOK = true; console.log('원격 저장소에서 불러왔어요'); return;
    } catch (e) { console.log('원격 저장소 불러오기 실패:', e.message); await new Promise(r => setTimeout(r, 2000)); }
  }
  console.log('원격 저장소에 연결하지 못했어요. 저장을 잠시 보류하고 다시 시도해요.');
  setTimeout(loadRemote, 30000);
}
async function flush(force) {
  if (!dirty && !force) return;
  const s = JSON.stringify(snapshot()); dirty = false;
  if (RURL) {
    if (!remoteOK) { dirty = true; return; } // 불러오기에 성공하기 전에는 덮어쓰지 않아요
    try { await redis(['SET', RKEY, s]); } catch (e) { dirty = true; console.log('원격 저장 실패:', e.message); }
  } else fs.writeFile(DATA, s, () => {});
}
setInterval(() => { flush(); }, FLUSH_MS);
for (const sig of ['SIGTERM', 'SIGINT']) process.on(sig, () => { flush(true).finally(() => process.exit(0)); });

// ---- 관리자 / 계정 보안 설정
const ADMIN = String(process.env.ADMIN_NAME || '패이드').toLowerCase();   // 이 닉네임의 계정이 관리자예요 (환경변수 ADMIN_NAME 으로 바꿀 수 있어요)
const hexName = (n, lower) => 'n_' + Buffer.from(lower ? String(n).toLowerCase() : String(n), 'utf8').toString('hex');
const isAdminId = id => id === hexName(ADMIN, true);
const fails = new Map(); // 비밀번호 틀린 횟수 (무차별 대입 방지)
const OK_COL = /^(accounts|rooms|um|(bd|rn|lv|rk|gh)_[a-z0-9]{1,20})$/;
const OK_ID = /^[A-Za-z0-9_.:@+~-]{1,200}$/;
const MAXDOC = { accounts: 20000, rooms: 1000, bd: 3000, rn: 2000, rk: 3000, lv: 2000 };

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/index.html') {
    fs.readFile(INDEX, (e, b) => {
      if (e) { res.writeHead(500); return res.end('index.html missing'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(b);
    });
  } else if (req.url === '/health') { res.writeHead(200); res.end('ok ' + (RURL ? 'persist=redis' : 'persist=file')); }
  else if (req.url === '/status') { res.writeHead(200, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ persist: RURL ? 'redis(영구 저장)' : 'file(임시 저장: 재배포하면 사라질 수 있어요)', remoteOK, accounts: Object.keys(db.accounts || {}).length })); }
  else { res.writeHead(404); res.end('not found'); }
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 160 * 1024 });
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

const pubAcc = d => { if (!d) return null; const o = Object.assign({}, d); delete o.hash; return o; };
const now0 = () => Date.now();
const acctOf = c => (c.user && db.accounts && db.accounts[c.user]) || null;
function restricted(c) { // 밴·타임아웃 여부 → 메시지(없으면 null)
  const a = acctOf(c); if (!a) return null;
  if (a.ban && a.ban.on) return '정지된 계정이에요' + (a.ban.reason ? ' (' + a.ban.reason + ')' : '');
  if (a.tout && a.tout > now0()) return '타임아웃 중이에요 (' + Math.ceil((a.tout - now0()) / 60000) + '분 남음)';
  return null;
}
function saveSoon() { dirty = true; setTimeout(() => flush(), 1500); }
function toUser(id, o) { for (const c of clients) if (c.user === id && c.ws.readyState === 1) c.ws.send(JSON.stringify(o)); }
function kickUser(id, text) { for (const c of [...clients]) if (c.user === id) { c.ws.send(JSON.stringify({ t: 'notice', text, kick: true })); c.user = null; c.admin = false; setTimeout(() => { try { c.ws.close(); } catch (e) {} }, 300); } }

wss.on('connection', ws => {
  if (clients.size > 400) { ws.close(); return; }
  const c = { ws, id: 'p' + (nextId++).toString(36) + Math.random().toString(36).slice(2, 6), subs: {}, pr: null, cnt: 0, rs: Date.now(), user: null, uname: null, admin: false, bad: 0 };
  clients.add(c);
  ws.send(JSON.stringify({ t: 'hello', me: c.id }));
  const reply = (m, o) => ws.readyState === 1 && ws.send(JSON.stringify(Object.assign({ t: 'res', id: m.id }, o)));
  ws.on('message', buf => {
    const now = Date.now(); if (now - c.rs > 1000) { c.rs = now; c.cnt = 0; } if (++c.cnt > 80) return;
    let m; try { m = JSON.parse(buf.toString()); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'pres') {
      const p = m.patch; if (!p || typeof p !== 'object') return;
      const ra = acctOf(c), ban = ra && ra.ban && ra.ban.on;
      if (ban) return;
      const pr = Object.assign({}, c.pr || {});
      const mute = !c.user || !!restricted(c); // 로그인 안 했거나 타임아웃이면 채팅·이모티콘 불가
      for (const k in p) { if (!/^[A-Za-z_][A-Za-z0-9_]{0,23}$/.test(k)) continue; if (mute && (k === 'c' || k === 'e')) continue; if (p[k] === null) delete pr[k]; else pr[k] = p[k]; }
      if (pr.pz === 1) pr.nm = c.uname || '손님'; // 이름 사칭 방지
      if (JSON.stringify(pr).length > 4096) return;
      c.pr = pr; presDirty = true; return;
    }
    if (m.t === 'unsub') { delete c.subs[m.sid]; return; }
    // ---- 계정 인증 (비밀번호 해시는 서버 밖으로 나가지 않아요)
    if (m.t === 'verify') {
      const id = String(m.doc || ''), a = (db.accounts || {})[id], f = fails.get(id) || { n: 0, t: 0 };
      if (f.n >= 10 && Date.now() - f.t < 600000) return reply(m, { ok: false, locked: true });
      if (!a || typeof m.hash !== 'string' || a.hash !== m.hash) { f.n++; f.t = Date.now(); fails.set(id, f); if (++c.bad > 8) ws.close(); return reply(m, { ok: false }); }
      fails.delete(id);
      const ban = a.ban && a.ban.on ? a.ban : null;
      if (ban) return reply(m, { ok: true, ban });
      c.user = id; c.uname = a.name; c.admin = isAdminId(id);
      return reply(m, { ok: true, tout: a.tout && a.tout > Date.now() ? a.tout : 0, admin: c.admin });
    }
    if (m.t === 'logout') { c.user = null; c.uname = null; c.admin = false; return; }
    if (m.t === 'del') { // 유저 맵 삭제 (주인 또는 관리자)
      if (m.col !== 'um' || !c.user) return reply(m, { err: 'forbidden' });
      const mp = (db.um || {})[m.doc]; if (!mp) return reply(m, { err: 'no map' });
      if (mp.author !== c.uname && !c.admin) return reply(m, { err: 'forbidden' });
      delete db.um[m.doc]; dirty = true; setTimeout(() => flush(), 1500); notify('um'); return reply(m, { ok: true });
    }
    if (m.t === 'claim') { // 관리자가 준 보상 받기
      const a = acctOf(c); if (!a) return reply(m, { err: 'login required' });
      const p = a.pend || {}; a.pend = null; saveSoon(); return reply(m, { coins: p.coins || 0, evc: p.evc || 0 });
    }
    if (m.t === 'adm') return handleAdmin(c, m, reply);
    if (!OK_COL.test(m.col || '')) return m.id && reply(m, { err: 'bad collection' });
    if (m.t === 'sub') {
      if (m.col === 'accounts') return; // 계정 목록은 구독 불가
      c.subs[m.sid] = { col: m.col, f: m.f, dir: m.dir, limit: m.limit }; pushSnap(c, m.sid, c.subs[m.sid]); return;
    }
    if (!OK_ID.test(m.doc || '')) return reply(m, { err: 'bad id' });
    if (m.t === 'get') {
      const d = (db[m.col] || {})[m.doc];
      if (m.col === 'accounts') { const o = pubAcc(d); if (o) { o.adm = isAdminId(m.doc); if (!(o.tout > Date.now())) delete o.tout; } return reply(m, { exists: !!d, data: o }); }
      return reply(m, { exists: !!d, data: d || null });
    }
    if (m.t === 'set') {
      const d = m.data; if (!d || typeof d !== 'object' || JSON.stringify(d).length > (m.col.startsWith('gh_') ? 90000 : m.col === 'um' ? 5000 : 6000)) return reply(m, { err: 'bad data' });
      db[m.col] = db[m.col] || {};
      if (m.col === 'accounts') {
        const old = db.accounts[m.doc];
        if (typeof d.name !== 'string' || d.name.length < 2 || d.name.length > 12 || /[\u0000-\u001f]/.test(d.name) || hexName(d.name, true) !== m.doc) return reply(m, { err: 'bad account' });
        if (typeof d.hash !== 'string' || d.hash.length < 8 || d.hash.length > 200 || typeof d.salt !== 'string') return reply(m, { err: 'bad account' });
        if (old && old.hash !== d.hash) return reply(m, { err: 'forbidden' }); // 다른 사람 계정 덮어쓰기 방지
        const n = Object.assign({}, d); delete n.ban; delete n.tout; delete n.pend; delete n.adm;
        if (old) { n.ban = old.ban; n.tout = old.tout; n.pend = old.pend; n.created = old.created || n.created; n.salt = old.salt; }
        db.accounts[m.doc] = n; saveSoon(); return reply(m, { ok: true });
      }
      // 계정·기록 쓰기는 로그인(인증)된 연결만, 이름 위조 불가, 밴/타임아웃이면 거부
      if (!c.user) return reply(m, { err: 'login required' });
      const why = restricted(c); if (why) { ws.send(JSON.stringify({ t: 'notice', text: '🚫 ' + why })); return reply(m, { err: 'restricted' }); }
      if (m.col === 'um') { // 유저 맵 게시
        const ok = typeof d.name === 'string' && d.name.length >= 2 && d.name.length <= 14 && d.author === c.uname && d.id === m.doc && /^u[a-z0-9]{3,18}$/.test(m.doc) &&
          Array.isArray(d.pts) && d.pts.length >= 6 && d.pts.length <= 80 && d.pts.every(q => Array.isArray(q) && q.length === 2 && Number.isFinite(q[0]) && Number.isFinite(q[1]) && Math.abs(q[0]) < 6000 && Math.abs(q[1]) < 6000) &&
          Number.isFinite(d.H) && d.H >= 300 && d.H <= 1400;
        if (!ok) return reply(m, { err: 'bad map' });
        const mine = Object.values(db.um || {}).filter(x => x && x.author === c.uname && x.id !== m.doc).length;
        if (mine >= 5) return reply(m, { err: 'map limit' });
        const old = (db.um || {})[m.doc]; if (old && old.author !== c.uname) return reply(m, { err: 'forbidden' });
        db.um[m.doc] = { id: d.id, name: d.name, author: d.author, pts: d.pts.map(q => [Math.round(q[0]), Math.round(q[1])]), H: Math.round(d.H), len: Math.round(+d.len || 0), created: old ? old.created : Date.now(), v: 1 };
        prune('um'); dirty = true; setTimeout(() => flush(), 1500); notify('um'); return reply(m, { ok: true });
      }
      if (m.col.startsWith('gh_')) { // 고스트: 1등 기록보다 빠를 때만 저장
        const old = db[m.col].top;
        if (m.doc !== 'top' || d.name !== c.uname || !Number.isFinite(d.t) || !Array.isArray(d.pts) || d.pts.length < 6 || d.pts.length > 3600 || d.pts.some(v => !Number.isFinite(v))) return reply(m, { err: 'bad ghost' });
        if (old && !(d.t < old.t)) return reply(m, { err: 'not better' });
        db[m.col].top = { name: d.name, t: +d.t.toFixed(2), pts: d.pts.map(v => Math.round(v)), sk: String(d.sk || 'kid').slice(0, 12), ts: Date.now() };
        dirty = true; setTimeout(() => flush(), 1500); return reply(m, { ok: true });
      }
      const kind = m.col.split('_')[0];
      if (kind === 'bd' || kind === 'rk') { if (d.name !== c.uname || m.doc !== hexName(c.uname, false)) return reply(m, { err: 'name mismatch' }); }
      else if (kind === 'rn') { if (d.name !== c.uname || !m.doc.startsWith(hexName(c.uname, false) + '_')) return reply(m, { err: 'name mismatch' }); }
      else if (kind === 'lv') { if (d.name !== c.uname) return reply(m, { err: 'name mismatch' }); }
      db[m.col][m.doc] = d; prune(m.col);
      if (!m.col.startsWith('lv_')) dirty = true;
      if (m.col.startsWith('rk_')) setTimeout(() => flush(), 1500);
      notify(m.col); return reply(m, { ok: true });
    }
  });
  ws.on('close', () => { clients.delete(c); presDirty = true; });
  ws.on('error', () => {});
});

function handleAdmin(c, m, reply) {
  if (!c.admin) return reply(m, { err: 'forbidden' });
  const A = db.accounts || (db.accounts = {}), id = String(m.doc || ''), a = A[id];
  const need = () => { if (!a) { reply(m, { err: '없는 계정이에요' }); return false; } if (isAdminId(id) && m.cmd !== 'reward' && m.cmd !== 'grant') { reply(m, { err: '관리자 계정에는 쓸 수 없어요' }); return false; } return true; };
  switch (m.cmd) {
    case 'list': {
      const online = new Set([...clients].map(x => x.user).filter(Boolean));
      const list = Object.keys(A).map(k => { const x = A[k]; return { doc: k, name: x.name, coins: x.coins || 0, evc: x.evc || 0, rpA: x.rpA, rpO: x.rpO, created: x.created, ts: x.ts, ban: x.ban && x.ban.on ? x.ban : null, tout: x.tout > Date.now() ? x.tout : 0, pend: x.pend || null, online: online.has(k), admin: isAdminId(k) }; });
      list.sort((p, q) => (q.ts || 0) - (p.ts || 0));
      return reply(m, { ok: true, list: list.slice(0, 1000) });
    }
    case 'status': return reply(m, { ok: true, persist: RURL ? 'redis' : 'file', remoteOK, accounts: Object.keys(A).length, online: clients.size });
    case 'ban': if (!need()) return; a.ban = { on: true, reason: String(m.reason || '').slice(0, 60), ts: Date.now() }; saveSoon(); kickUser(id, '🚫 계정이 정지됐어요' + (a.ban.reason ? ' (' + a.ban.reason + ')' : '')); return reply(m, { ok: true });
    case 'unban': if (!need()) return; a.ban = null; saveSoon(); return reply(m, { ok: true });
    case 'timeout': { if (!need()) return; const mins = Math.max(0, Math.min(60 * 24 * 30, +m.mins || 0)); a.tout = mins ? Date.now() + mins * 60000 : 0; saveSoon(); toUser(id, { t: 'notice', text: mins ? '⏳ 타임아웃 ' + mins + '분: 온라인·랭크·채팅을 쓸 수 없어요' : '타임아웃이 해제됐어요', refresh: true }); return reply(m, { ok: true }); }
    case 'reward': { if (!a) return reply(m, { err: '없는 계정이에요' }); const co = Math.max(0, Math.min(100000, Math.floor(+m.coins || 0))), ev = Math.max(0, Math.min(100000, Math.floor(+m.evc || 0))); if (!co && !ev) return reply(m, { err: '금액을 입력하세요' });
      const p = a.pend || { coins: 0, evc: 0 }; a.pend = { coins: (p.coins || 0) + co, evc: (p.evc || 0) + ev }; saveSoon(); toUser(id, { t: 'notice', text: '🎁 관리자 보상이 도착했어요!', claim: true }); return reply(m, { ok: true }); }
    case 'resetpw': { if (!need()) return; const pw = String(m.pw || ''); if (pw.length < 4 || pw.length > 30) return reply(m, { err: '비밀번호는 4~30자' });
      const salt = crypto.randomBytes(8).toString('hex'); a.salt = salt; a.hash = crypto.pbkdf2Sync(pw, salt, 60000, 32, 'sha256').toString('hex'); saveSoon(); kickUser(id, '🔑 비밀번호가 초기화됐어요. 새 비밀번호로 로그인하세요'); return reply(m, { ok: true }); }
    case 'rm': { const col = String(m.col || ''); if (!/^((bd|rn|rk)_[a-z0-9]{1,20}|um)$/.test(col) || !OK_ID.test(id)) return reply(m, { err: 'bad target' }); if (db[col]) delete db[col][id]; dirty = true; notify(col); return reply(m, { ok: true }); }
    case 'grant': { if (!need()) return; const ns = Math.max(0, Math.min(60, Math.floor(+m.ns || 0))), np = Math.max(0, Math.min(60, Math.floor(+m.np || 0))); if (!ns && !np) return reply(m, { err: '스킨 목록이 비어 있어요' });
      const o0 = a.own || { s: [0, 1], p: [0, 1] }, su = new Set(o0.s || [0, 1]), pu = new Set(o0.p || [0, 1]); for (let i = 0; i < ns; i++) su.add(i); for (let i = 0; i < np; i++) pu.add(i);
      a.own = { s: [...su].filter(i => i >= 0 && i < ns).sort((x, y) => x - y), p: [...pu].filter(i => i >= 0 && i < np).sort((x, y) => x - y) }; saveSoon(); toUser(id, { t: 'notice', text: '🎨 관리자가 모든 스킨을 해금했어요!', refresh: true }); return reply(m, { ok: true }); }
    default: return reply(m, { err: 'unknown command' });
  }
}
loadRemote().then(() => server.listen(PORT, () => console.log('워터슬라이드 서버 실행 중: http://localhost:' + PORT + (RURL ? ' (원격 저장소 사용)' : ' (파일 저장)'))));
