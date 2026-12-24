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
const EV_CD = process.env.EVENT_CD_MS !== undefined ? +process.env.EVENT_CD_MS : 4000; // 같은 이벤트 중복 방지 간격(테스트용 환경변수)
const MPLAY_CD = process.env.MAP_PLAY_CD_MS !== undefined ? +process.env.MAP_PLAY_CD_MS : 4000; // 같은 접속에서 같은 유저 맵 플레이 중복 집계 방지 간격(테스트용 환경변수)
const ADMIN = String(process.env.ADMIN_NAME || '패이드').toLowerCase();   // 이 닉네임의 계정이 관리자예요 (환경변수 ADMIN_NAME 으로 바꿀 수 있어요)
const hexName = (n, lower) => 'n_' + Buffer.from(lower ? String(n).toLowerCase() : String(n), 'utf8').toString('hex');
const isAdminId = id => id === hexName(ADMIN, true);
const fails = new Map(); // 비밀번호 틀린 횟수 (무차별 대입 방지)
const OK_COL = /^(accounts|rooms|um|fr|(bd|rn|lv|rk|gh)_[a-z0-9]{1,20})$/;
const OK_ID = /^[A-Za-z0-9_.:@+~-]{1,200}$/;
const MAXDOC = { accounts: 20000, rooms: 1000, bd: 3000, rn: 2000, rk: 3000, lv: 2000, fr: 20000, gh: 20 };

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/index.html') {
    fs.readFile(INDEX, (e, b) => {
      if (e) { res.writeHead(500); return res.end('index.html missing'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(b);
    });
  } else if (req.url.startsWith('/changelog/')) {
    const nm = path.basename(String(req.url).split('?')[0]).replace(/[^a-zA-Z0-9_.-]/g, '');
    const fp = path.join(__dirname, 'public', 'changelog', nm);
    const ext = path.extname(fp).toLowerCase();
    const ct = ext === '.webp' ? 'image/webp' : ext === '.png' ? 'image/png' : ext === '.jpg' || ext === '.jpeg' ? 'image/jpeg' : 'application/octet-stream';
    fs.readFile(fp, (e, b) => { if (e) { res.writeHead(404); return res.end('not found'); } res.writeHead(200, { 'Content-Type': ct, 'Cache-Control': 'public, max-age=86400' }); res.end(b); });
  } else if (req.url.split('?')[0] === '/sw.js') {
    fs.readFile(path.join(__dirname, 'sw.js'), (e, b) => {
      if (e) { res.writeHead(404); return res.end('not found'); }
      res.writeHead(200, { 'Content-Type': 'application/javascript; charset=utf-8', 'Cache-Control': 'no-cache', 'Service-Worker-Allowed': '/' });
      res.end(b);
    });
  } else if (req.url === '/health') { res.writeHead(200); res.end('ok ' + (RURL ? 'persist=redis' : 'persist=file')); }
  else if (req.url === '/status') { res.writeHead(200, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ persist: RURL ? 'redis(영구 저장)' : 'file(임시 저장: 재배포하면 사라질 수 있어요)', remoteOK, accounts: Object.keys(db.accounts || {}).length, friends: Object.keys(db.fr || {}).length, ghosts: Object.keys(db).filter(k => k.startsWith('gh_')).length, notices: Object.keys(db.notices || {}).length, missions: Object.keys(db.ms || {}).length, titles: Object.keys(db.tt || {}).length, customTitles: Object.keys(db.ctitles || {}).length, codes: Object.keys(db.codes || {}).length, cskins: Object.keys(db.cskins || {}).length, profiles: Object.keys(db.prof || {}).length, passes: Object.keys(db.pass || {}).length, rtRooms: RT_ROOMS.size })); }
  else if (req.url.startsWith('/api/profile')) { try { const u = new URL(req.url, 'http://x'); const nm = u.searchParams.get('name') || ''; const id = findAcctId(nm); res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(id ? { ok: true, profile: profPublic(id) } : { ok: false, err: '없는 닉네임이에요' })); } catch (e) { res.writeHead(500); res.end('{}'); } }
  else if (req.url === '/api/custom-skins') { res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(JSON.stringify({ ok: true, list: cskinList() })); }
  else if (req.url === '/api/titles') { res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(JSON.stringify({ ok: true, eq: titlePublicMap(), custom: Object.values(ttCustom()) })); }
  else if (req.url.startsWith('/api/ghost')) { handleGhostHttp(req, res); }
  else if (req.url.startsWith('/api/notices')) { res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' }); res.end(JSON.stringify({ ok: true, notices: noticeList().map(noticePublic) })); }
  else if (req.url.startsWith('/api/missions')) { try { const u = new URL(req.url, 'http://x'); const nm = String(u.searchParams.get('name') || '').toLowerCase(); const uid = 'n_' + Buffer.from(nm, 'utf8').toString('hex'); const a = (db.accounts || {})[uid]; res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' }); res.end(JSON.stringify(a ? msState(uid) : { ok: false, err: 'no account' })); } catch (e) { res.writeHead(500); res.end('{}'); } }
  else { res.writeHead(404); res.end('not found'); }
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 160 * 1024 });
const clients = new Set();
let nextId = 1, flushT = null, presDirty = false;
const dirtyCols = new Set();

// ---- 실시간 레이스 · 관전 허브 (WebSocket 브로드캐스트 · Redis에는 저장하지 않아요) ----
const RT_ROOMS = new Map();
function rtRoom(key, map) { let r = RT_ROOMS.get(key); if (!r) { r = { key, map: map || '', members: new Set(), watchers: new Set(), states: new Map(), meta: new Map(), dirty: true, t: 0 }; RT_ROOMS.set(key, r); } return r; }
function rtSendTo(r, obj) { const s = JSON.stringify(obj); for (const c of r.members) if (c.ws.readyState === 1) c.ws.send(s); for (const c of r.watchers) if (c.ws.readyState === 1) c.ws.send(s); }
function rtLeaveMember(c) {
  if (!c.rtKey) return;
  const nmp = (c.rtMeta && c.rtMeta.name) || c.uname || '';
  const r = RT_ROOMS.get(c.rtKey); c.rtKey = null; c.rtState = null; c.rtMeta = null;
  if (!r) return;
  r.members.delete(c); r.states.delete(c); r.meta.delete(c); r.dirty = true;
  const gs = JSON.stringify({ t: 'rtGone', key: r.key, id: c.id, name: nmp, reason: 'left' });
  for (const w of r.watchers) if (w.ws.readyState === 1) w.ws.send(gs);
  if (!r.members.size) {
    const es = JSON.stringify({ t: 'rtEnd', key: r.key, reason: 'empty' });
    for (const w of r.watchers) { if (w.ws.readyState === 1) w.ws.send(es); w.watchKey = null; }
    r.watchers.clear(); RT_ROOMS.delete(r.key);
  }
}
function rtUnwatch(c) {
  if (!c.watchKey) return;
  const r = RT_ROOMS.get(c.watchKey); c.watchKey = null;
  if (!r) return; r.watchers.delete(c);
  if (!r.members.size && !r.watchers.size) RT_ROOMS.delete(r.key); else r.dirty = true;
}
setInterval(() => {
  if (!RT_ROOMS.size) return;
  const now = Date.now();
  for (const r of [...RT_ROOMS.values()]) {
    if (!r.dirty && now - r.t < 120) continue;
    r.dirty = false; r.t = now;
    const list = [];
    for (const m of r.members) {
      const st = m.rtState, mt = m.rtMeta || {};
      if (!st) continue;
      list.push([m.id, mt.name || m.uname || '플레이어', mt.skin || 'kid'].concat(st));
    }
    rtSendTo(r, { t: 'rtSnap', key: r.key, map: r.map, ts: now, list });
  }
}, 66);
// ---- 친구 · 접속 상태 ----
function locOf(c) {
  if (c.rtKey) { const mt = c.rtMeta || {}; return { online: true, s: 'race', map: mt.map || '', mapName: mt.mapName || '', round: mt.round || 0, key: c.rtKey, umId: mt.umId || '' }; }
  if (c.loc && c.loc.s) { const l = c.loc; return { online: true, s: l.s, map: l.map || '', mapName: l.mapName || '', round: l.round || 0, key: l.key || '', umId: l.umId || '' }; }
  if (c.pr && c.pr.pz === 1) return { online: true, s: 'plaza', map: '', mapName: '', round: 0, key: '', umId: '' };
  return { online: true, s: 'lobby', map: '', mapName: '', round: 0, key: '', umId: '' };
}
function statusOfUser(uid, name) {
  let best = null;
  const rank = { race: 4, wr: 3, plaza: 2, lobby: 1 };
  for (const c of clients) if (c.user === uid && c.ws.readyState === 1) {
    const l = locOf(c), r = rank[l.s] || 0;
    if (!best || r > best._r) best = Object.assign({ _r: r }, l);
  }
  if (!best) return { online: false, s: 'offline', map: '', mapName: '', round: 0, key: '', umId: '' };
  delete best._r; best.name = name; return best;
}
const FR_LIMIT = 200, FR_REQ_LIMIT = 50;
function frDoc(uid) { if (!db.fr) db.fr = {}; let d = db.fr[uid]; if (!d || typeof d !== 'object') d = db.fr[uid] = { list: [], req: [] }; if (!Array.isArray(d.list)) d.list = []; if (!Array.isArray(d.req)) d.req = []; return d; }
function frPeek(uid) { const d = db.fr && db.fr[uid]; return d && typeof d === 'object' ? { list: Array.isArray(d.list) ? d.list : [], req: Array.isArray(d.req) ? d.req : [] } : { list: [], req: [] }; }
function frSave() { dirty = true; setTimeout(() => flush(), 1500); }
function frNotify(uid, o) { const s = JSON.stringify(o); for (const c of clients) if (c.user === uid && c.ws.readyState === 1) c.ws.send(s); }
function acctName(id) { const a = db.accounts && db.accounts[id]; return a ? a.name : ''; }
function handleFriends(c, m, reply) {
  if (!c.user) return reply(m, { err: 'login required' });
  const cmd = String(m.cmd || ''), meId = c.user, meName = c.uname || acctName(meId) || '';
  const me = frDoc(meId);
  const clean = () => { me.list = me.list.filter(x => x && x.id && x.id !== meId && acctName(x.id)); me.req = me.req.filter(x => x && x.id && x.id !== meId && acctName(x.id)); };
  if (cmd === 'list') {
    clean();
    const list = me.list.map(f => { const s = statusOfUser(f.id, f.name); return Object.assign({ id: f.id, name: acctName(f.id) || f.name, ts: f.ts || 0, tb: ttEquipped(f.id) }, s); });
    list.sort((a, b) => (b.online ? 1 : 0) - (a.online ? 1 : 0) || (a.name < b.name ? -1 : 1));
    const req = me.req.map(r => ({ id: r.id, name: acctName(r.id) || r.name, ts: r.ts || 0 }));
    return reply(m, { ok: true, list, req, me: { id: meId, name: meName } });
  }
  if (cmd === 'count') return reply(m, { ok: true, req: me.req.filter(r => r && acctName(r.id)).length, friends: me.list.length });
  if (cmd === 'search') {
    const q = String(m.q || '').trim().toLowerCase().slice(0, 20); if (q.length < 1) return reply(m, { ok: true, list: [] });
    const out = [];
    for (const id in (db.accounts || {})) {
      if (id === meId || out.length >= 12) continue;
      const a = db.accounts[id]; if (!a || typeof a.name !== 'string') continue;
      if (!a.name.toLowerCase().includes(q)) continue;
      const st = statusOfUser(id, a.name), pd = frPeek(id);
      const rel = me.list.some(x => x.id === id) ? 'friend' : me.req.some(x => x.id === id) ? 'in' : pd.req.some(x => x.id === meId) ? 'sent' : 'none';
      out.push(Object.assign({ id, name: a.name, rel, tb: ttEquipped(id) }, st));
    }
    out.sort((a, b) => (a.rel === 'none' ? 1 : 0) - (b.rel === 'none' ? 1 : 0) || (a.name < b.name ? -1 : 1));
    return reply(m, { ok: true, list: out });
  }
  if (cmd === 'request') {
    const tid = String(m.fid || ''); const ta = db.accounts && db.accounts[tid]; if (!ta) return reply(m, { err: '없는 닉네임이에요' });
    if (tid === meId) return reply(m, { err: '자기 자신에게는 신청할 수 없어요' });
    if (me.list.some(x => x.id === tid)) return reply(m, { err: '이미 친구예요' });
    const td = frDoc(tid);
    if (td.req.some(x => x.id === meId)) {
      td.req = td.req.filter(x => x.id !== meId);
      if (me.list.length >= FR_LIMIT || td.list.length >= FR_LIMIT) return reply(m, { err: '친구가 너무 많아요' });
      if (!me.list.some(x => x.id === tid)) me.list.push({ id: tid, name: ta.name, ts: Date.now() });
      if (!td.list.some(x => x.id === meId)) td.list.push({ id: meId, name: meName, ts: Date.now() });
      frSave(); titleEval(meId); titleEval(tid); frNotify(tid, { t: 'frN', kind: 'accepted', by: { id: meId, name: meName } });
      return reply(m, { ok: true, accepted: true });
    }
    if (!td.req.some(x => x.id === meId)) {
      if (td.req.length >= FR_REQ_LIMIT) return reply(m, { err: '상대의 요청함이 가득 찼어요' });
      td.req.push({ id: meId, name: meName, ts: Date.now() }); frSave(); frNotify(tid, { t: 'frN', kind: 'req', from: { id: meId, name: meName } });
    }
    return reply(m, { ok: true });
  }
  if (cmd === 'accept') {
    const tid = String(m.fid || ''); const r = me.req.find(x => x.id === tid); if (!r) return reply(m, { err: '요청이 없어요' });
    const ta = db.accounts && db.accounts[tid]; if (!ta) return reply(m, { err: '없는 계정이에요' });
    if (me.list.length >= FR_LIMIT || frPeek(tid).list.length >= FR_LIMIT) return reply(m, { err: '친구가 너무 많아요' });
    me.req = me.req.filter(x => x.id !== tid);
    if (!me.list.some(x => x.id === tid)) me.list.push({ id: tid, name: ta.name, ts: Date.now() });
    const td = frDoc(tid); td.req = td.req.filter(x => x.id !== meId);
    if (!td.list.some(x => x.id === meId)) td.list.push({ id: meId, name: meName, ts: Date.now() });
    frSave(); titleEval(meId); titleEval(tid); frNotify(tid, { t: 'frN', kind: 'accepted', by: { id: meId, name: meName } });
    return reply(m, { ok: true });
  }
  if (cmd === 'decline') { const tid = String(m.fid || ''); me.req = me.req.filter(x => x.id !== tid); frSave(); return reply(m, { ok: true }); }
  if (cmd === 'remove') {
    const tid = String(m.fid || ''); me.list = me.list.filter(x => x.id !== tid);
    if (db.fr && db.fr[tid]) { const td = frDoc(tid); td.list = td.list.filter(x => x.id !== meId); }
    frSave(); return reply(m, { ok: true });
  }
  return reply(m, { err: 'unknown command' });
}
// ---- 고스트 저장/조회 (맵별 사용자 최고 기록 + 서버 1등 top) ----
const GH_LIMIT = 10;
function ghCol(map) { const col = 'gh_' + map; return db[col] || (db[col] = {}); }
function ghHex(n) { return 'u_' + Buffer.from(String(n).toLowerCase(), 'utf8').toString('hex'); }
function ghPublic(g) { return g ? { name: g.name, t: g.t, sk: g.sk || 'kid', dt: g.dt || 0.125, ts: g.ts || 0 } : null; }
function ghPrune(map) { const col = ghCol(map); const ks = Object.keys(col).filter(k => k !== 'top' && col[k]).sort((a, b) => (col[a].t || 1e9) - (col[b].t || 1e9)); for (let i = GH_LIMIT; i < ks.length; i++) delete col[ks[i]]; }
function ghList(map) { const col = db['gh_' + map] || {}; const seen = new Set(), out = []; for (const k of Object.keys(col)) { const g = col[k]; if (!g || typeof g.t !== 'number' || seen.has(g.name)) continue; seen.add(g.name); out.push({ name: g.name, t: g.t, sk: g.sk || 'kid', dt: g.dt || 0.125, ts: g.ts || 0, top: k === 'top' }); } out.sort((a, b) => a.t - b.t); return out.slice(0, GH_LIMIT + 1); }
function ghGet(map, name) { const col = db['gh_' + map] || {}; if (!name) return col.top || null; let g = col[ghHex(name)]; if (g) return g; if (col.top && col.top.name === name) return col.top; for (const k in col) { const x = col[k]; if (x && x.name === name) return x; } return null; }
function ghClean(d) {
  if (!d || typeof d !== 'object') return null;
  if (!Number.isFinite(d.t) || d.t <= 0 || d.t > 36000) return null;
  if (!Array.isArray(d.pts) || d.pts.length < 6 || d.pts.length > 4500 || d.pts.length % 3 !== 0 || d.pts.some(v => !Number.isFinite(v))) return null;
  const dt = Number.isFinite(d.dt) ? Math.max(0.02, Math.min(5, +d.dt)) : 0.125;
  return { name: String(d.name || '').slice(0, 12), t: +(+d.t).toFixed(2), pts: d.pts.map(v => Math.round(v)), sk: String(d.sk || 'kid').slice(0, 16), dt, ts: Date.now() };
}
function ghSave(map, c, d) {
  const g = ghClean(d); if (!g) return { err: 'bad ghost' };
  const col = ghCol(map), key = ghHex(c.uname), old = col[key];
  let improved = false;
  if (!old || g.t < old.t) { col[key] = Object.assign({}, g, { name: c.uname, ts: Date.now() }); improved = true; }
  const myBest = col[key] || old;
  let isTop = false;
  if (myBest && (!col.top || myBest.t < col.top.t)) { col.top = Object.assign({}, myBest, { name: c.uname }); isTop = true; }
  ghPrune(map); dirty = true; setTimeout(() => flush(), 1500);
  return { ok: true, improved, isTop, best: myBest ? myBest.t : g.t, top: col.top ? col.top.t : null, topName: col.top ? col.top.name : '' };
}
function handleGhost(c, m, reply) {
  const map = String(m.map || '').toLowerCase();
  if (!/^[a-z0-9_]{1,20}$/.test(map)) return reply(m, { err: 'bad map' });
  const cmd = String(m.cmd || '');
  if (cmd === 'list') return reply(m, { ok: true, limit: GH_LIMIT, list: ghList(map), top: ghPublic((db['gh_' + map] || {}).top || null) });
  if (cmd === 'get') { const g = ghGet(map, String(m.name || '').slice(0, 12)); if (!g) return reply(m, { ok: false, ghost: null }); return reply(m, { ok: true, ghost: Object.assign({}, ghPublic(g), { pts: g.pts }) }); }
  if (cmd === 'save') {
    if (!c.user) return reply(m, { err: 'login required' });
    const why = restricted(c); if (why) return reply(m, { err: 'restricted' });
    if (m.name !== c.uname) return reply(m, { err: 'name mismatch' });
    return reply(m, ghSave(map, c, { name: c.uname, t: m.time, pts: m.pts, sk: m.sk, dt: m.dt }));
  }
  return reply(m, { err: 'unknown command' });
}

// ---- 공지사항 (db.notices · Redis 영구 저장) ----
function noticeList() { const m = db.notices || {}; return Object.values(m).filter(n => n && n.id).sort((a, b) => (b.pin ? 1 : 0) - (a.pin ? 1 : 0) || ((b.ts || 0) - (a.ts || 0))); }
function noticePublic(n) { return { id: n.id, title: n.title, body: n.body, pin: !!n.pin, ts: n.ts || 0, edited: n.edited || 0, author: n.author || '관리자' }; }
function handleNotice(c, m, reply) {
  const cmd = String(m.cmd || '');
  if (cmd === 'list') return reply(m, { ok: true, notices: noticeList().map(noticePublic) });
  if (!c.admin) return reply(m, { err: 'forbidden' });
  if (cmd === 'add' || cmd === 'edit') {
    const title = String(m.title || '').trim().slice(0, 80), body = String(m.body || '').trim().slice(0, 1000);
    if (title.length < 2 || !body.length) return reply(m, { err: '제목(2자 이상)과 내용을 입력하세요' });
    if (!db.notices) db.notices = {};
    let n;
    if (cmd === 'edit') { const id = String(m.fid || ''); if (!db.notices[id]) return reply(m, { err: '없는 공지예요' }); n = db.notices[id]; n.title = title; n.body = body; n.pin = !!m.pin; n.edited = Date.now(); }
    else { n = { id: 'nt' + Date.now().toString(36) + Math.random().toString(36).slice(2, 5), title, body, pin: !!m.pin, ts: Date.now(), author: c.uname || '관리자' }; db.notices[n.id] = n; }
    saveSoon();
    // 새 공지·수정된 공지 모두 접속 중인 모든 클라이언트에게 즉시 알림 broadcast
    const kind = cmd === 'add' ? 'new' : 'edit';
    const o = JSON.stringify({ t: 'nt', kind, notice: noticePublic(n) }); for (const cl of clients) if (cl.ws.readyState === 1) cl.ws.send(o);
    return reply(m, { ok: true, notice: noticePublic(n), notices: noticeList().map(noticePublic) });
  }
  if (cmd === 'del') { const id = String(m.fid || ''); if (!db.notices || !db.notices[id]) return reply(m, { err: '없는 공지예요' }); delete db.notices[id]; saveSoon(); return reply(m, { ok: true, notices: noticeList().map(noticePublic) }); }
  return reply(m, { err: 'unknown command' });
}
// ---- 임무 (데일리 KST 자정 리셋 · 영구 업적 · db.ms[uid]) ----
const MISSION_DAILY = [{ id: 'd_finish1', n: '🏁 레이스 1회 완주', goal: 1, coins: 50 }, { id: 'd_fast1', n: '⚡ 3분 이내 완주', goal: 1, coins: 80 }, { id: 'd_ghost1', n: '👻 고스트 1v1 도전', goal: 1, coins: 60 }, { id: 'd_item1', n: '🎁 아이템·부스트 1회 사용', goal: 1, coins: 40 }, { id: 'd_finish3', n: '🔥 레이스 3회 완주', goal: 3, evc: 3 }];
const MISSION_ACH = [{ id: 'a_race10', n: '🏆 누적 완주 10회', goal: 10, coins: 200 }, { id: 'a_skin5', n: '🎨 스킨 5종 보유', goal: 5, coins: 150 }, { id: 'a_friend1', n: '👥 친구 1명 추가', goal: 1, coins: 100 }, { id: 'a_record1', n: '✨ 신기록 달성 1회', goal: 1, coins: 150 }, { id: 'a_ghost1', n: '👑 고스트 1v1 첫 승리', goal: 1, coins: 200 }];
function kstDay() { return new Date(Date.now() + 9 * 3600 * 1000).toISOString().slice(0, 10); }
function msDoc(uid) { if (!db.ms) db.ms = {}; let d = db.ms[uid]; if (!d || typeof d !== 'object') d = db.ms[uid] = {}; d.uid = uid; const day = kstDay(); if (d.day !== day) { d.day = day; d.d = {}; d.claimD = {}; } if (!d.d) d.d = {}; if (!d.claimD) d.claimD = {}; if (!d.tot) d.tot = {}; if (!d.claimA) d.claimA = {}; return d; }
function msProg(d, id) {
  const a = (db.accounts || {})[d.uid];
  switch (id) { case 'd_finish1': case 'd_finish3': return d.d.finish || 0; case 'd_fast1': return d.d.fast || 0; case 'd_ghost1': return d.d.ghost || 0; case 'd_item1': return d.d.item || 0; case 'a_race10': return d.tot.race || 0; case 'a_skin5': return a && a.own ? ((a.own.s || []).length + (a.own.p || []).length) : 0; case 'a_friend1': return frPeek(d.uid).list.length; case 'a_record1': return d.tot.record || 0; case 'a_ghost1': return d.tot.ghostWin || 0; }
  return 0;
}
function msState(uid) { const d = msDoc(uid); const a = (db.accounts || {})[uid];
  const mk = (list, claims) => { let cc = 0; const arr = list.map(x => { const raw = msProg(d, x.id), done = raw >= x.goal, claimed = !!claims[x.id], can = done && !claimed; if (can) cc++; return { id: x.id, n: x.n, goal: x.goal, prog: Math.min(raw, x.goal), raw, done, claimed, canClaim: can, coins: x.coins || 0, evc: x.evc || 0 }; }); return { arr, cc }; };
  const dy = mk(MISSION_DAILY, d.claimD), ac = mk(MISSION_ACH, d.claimA);
  return { ok: true, day: d.day, daily: dy.arr, ach: ac.arr, canClaim: dy.cc + ac.cc, coins: a ? a.coins || 0 : 0, evc: a ? a.evc || 0 : 0 };
}
function handleMission(c, m, reply) {
  if (!c.user) return reply(m, { err: 'login required' });
  const uid = c.user, d = msDoc(uid), cmd = String(m.cmd || ''), now = Date.now(); d.lastEv = d.lastEv || {};
  if (cmd === 'state') return reply(m, msState(uid));
  if (cmd === 'event') {
    const ev = String(m.ev || '');
    if (ev === 'finish') { const t = +m.time; if (!Number.isFinite(t) || t < 3 || t > 7200) return reply(m, { err: 'bad time' }); if (now - (d.lastEv.finish || 0) < EV_CD) return reply(m, Object.assign({ ok: true, ignored: true }, msState(uid))); d.lastEv.finish = now; d.d.finish = (d.d.finish || 0) + 1; d.tot.race = (d.tot.race || 0) + 1; if (t <= 180) d.d.fast = (d.d.fast || 0) + 1; const td = ttDoc(uid); td.c.fin = (td.c.fin || 0) + 1; if (!td.c.bestT || t < td.c.bestT) td.c.bestT = t; const aw = titleEval(uid, false); passAddXp(uid, 20); saveSoon(); return reply(m, Object.assign({ ok: true, awarded: aw.map(awPub) }, msState(uid))); }
    if (ev === 'ghost') { if (now - (d.lastEv.ghost || 0) < EV_CD) return reply(m, Object.assign({ ok: true, ignored: true }, msState(uid))); d.lastEv.ghost = now; d.d.ghost = (d.d.ghost || 0) + 1; d.tot.ghost = (d.tot.ghost || 0) + 1; const td = ttDoc(uid); if (m.win) { d.tot.ghostWin = (d.tot.ghostWin || 0) + 1; td.c.gw = (td.c.gw || 0) + 1; } const aw = titleEval(uid, false); passAddXp(uid, 15); saveSoon(); return reply(m, Object.assign({ ok: true, awarded: aw.map(awPub) }, msState(uid))); }
    if (ev === 'item') { if (now - (d.lastEv.item || 0) < 1500) return reply(m, Object.assign({ ok: true, ignored: true }, msState(uid))); d.lastEv.item = now; d.d.item = (d.d.item || 0) + 1; saveSoon(); return reply(m, Object.assign({ ok: true }, msState(uid))); }
    if (ev === 'record') { d.tot.record = (d.tot.record || 0) + 1; ttDoc(uid).c.rec = (ttDoc(uid).c.rec || 0) + 1; const aw = titleEval(uid, false); saveSoon(); return reply(m, Object.assign({ ok: true, awarded: aw.map(awPub) }, msState(uid))); }
    return reply(m, { err: 'unknown event' });
  }
  if (cmd === 'claim') {
    const id = String(m.fid || ''), dl = MISSION_DAILY.find(x => x.id === id), ac = MISSION_ACH.find(x => x.id === id), def = dl || ac;
    if (!def) return reply(m, { err: '없는 임무예요' });
    const claims = dl ? d.claimD : d.claimA; if (claims[id]) return reply(m, { err: '이미 받은 보상이에요' });
    if (msProg(d, id) < def.goal) return reply(m, { err: '아직 완료하지 않았어요' });
    const a = (db.accounts || {})[uid]; if (!a) return reply(m, { err: '계정을 찾을 수 없어요' });
    claims[id] = Date.now(); a.coins = Math.max(0, Math.min(1e7, (a.coins || 0) + (def.coins || 0))); if (def.evc) a.evc = Math.max(0, Math.min(1e7, (a.evc || 0) + def.evc)); passAddXp(uid, 10); saveSoon();
    return reply(m, { ok: true, mid: id, coins: a.coins, evc: a.evc || 0, reward: { coins: def.coins || 0, evc: def.evc || 0 }, state: msState(uid) });
  }
  return reply(m, { err: 'unknown command' });
}
function handleGhostHttp(req, res) {
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  try {
    const u = new URL(req.url, 'http://x');
    const map = String(u.searchParams.get('map') || '').toLowerCase();
    if (!/^[a-z0-9_]{1,20}$/.test(map)) { res.writeHead(400); return res.end(JSON.stringify({ ok: false, err: 'bad map' })); }
    const name = u.searchParams.get('name');
    if (name) { const g = ghGet(map, name.slice(0, 12)); res.writeHead(200); return res.end(JSON.stringify({ ok: !!g, map, ghost: g ? Object.assign({}, ghPublic(g), { pts: g.pts }) : null })); }
    const top = (db['gh_' + map] || {}).top || null;
    res.writeHead(200); return res.end(JSON.stringify({ ok: true, map, top: ghPublic(top), list: ghList(map) }));
  } catch (e) { res.writeHead(500); res.end(JSON.stringify({ ok: false, err: 'error' })); }
}


// ===================== v3: 🏅 칭호 · 🎁 코드 · 🎨 커스텀 스킨 =====================
const TITLE_BUILTIN = [
  { id: 'first', emoji: '🐣', name: '첫 물보라', color: '#7cff9a', desc: '첫 완주를 달성했어요!', cond: { type: 'race', n: 1 } },
  { id: 'fast30', emoji: '💨', name: '스피드스터', color: '#9ad8ff', desc: '30초 안에 도착!', cond: { type: 'time', n: 30 } },
  { id: 'fast10', emoji: '⚡', name: '번개', color: '#ffe066', desc: '10초 안에 도착! 번개처럼 질주했어요.', cond: { type: 'time', n: 10 } },
  { id: 'racer10', emoji: '🔥', name: '질주왕', color: '#ff9a6a', desc: '레이스 10회 완주', cond: { type: 'race', n: 10 } },
  { id: 'racer50', emoji: '🚀', name: '워터로켓', color: '#ff6b6b', desc: '레이스 50회 완주', cond: { type: 'race', n: 50 } },
  { id: 'slide100', emoji: '🌊', name: '슬라이드 마스터', color: '#31c6ff', desc: '레이스 100회 완주', cond: { type: 'race', n: 100 } },
  { id: 'veteran', emoji: '🎖', name: '전설의 베테랑', color: '#ffb347', desc: '레이스 500회 완주', cond: { type: 'race', n: 500 } },
  { id: 'maker10', emoji: '🛠', name: '맵 장인', color: '#b6f23c', desc: '슬라이드 맵 10개 제작', cond: { type: 'umc', n: 10 } },
  { id: 'architect', emoji: '🏗', name: '건축가', color: '#ffd447', desc: '내 맵 플레이 수 100 달성 · 맵 길이/크기 제한 해제', cond: { type: 'umplays', n: 100 }, special: 'unlimited_map' },
  { id: 'ghosthunter', emoji: '👻', name: '고스트 헌터', color: '#c79bff', desc: '고스트 1v1 첫 승리', cond: { type: 'ghostwin', n: 1 } },
  { id: 'ghost10', emoji: '🕵️', name: '고스트 사냥꾼', color: '#c79bff', desc: '고스트 1v1 10승', cond: { type: 'ghostwin', n: 10 } },
  { id: 'record', emoji: '🏆', name: '신기록러', color: '#ffd447', desc: '신기록 달성!', cond: { type: 'record', n: 1 } },
  { id: 'record10', emoji: '📈', name: '기록 제왕', color: '#ffd447', desc: '신기록 10회 달성', cond: { type: 'record', n: 10 } },
  { id: 'fashion', emoji: '🎨', name: '패셔니스타', color: '#ff9ec8', desc: '스킨 10종 보유', cond: { type: 'skins', n: 10 } },
  { id: 'skins30', emoji: '👗', name: '컬렉터', color: '#ff9ec8', desc: '스킨 30종 보유', cond: { type: 'skins', n: 30 } },
  { id: 'pop', emoji: '🤝', name: '인기스타', color: '#9ff5ff', desc: '친구 3명 이상', cond: { type: 'friends', n: 3 } },
  { id: 'friends10', emoji: '🫂', name: '친구왕', color: '#9ff5ff', desc: '친구 10명 이상', cond: { type: 'friends', n: 10 } },
  { id: 'admin', emoji: '👑', name: '관리자', color: '#ffd447', desc: '운영자 전용 칭호', cond: { type: 'admin', n: 1 } },
  { id: 'pass_challenger', emoji: '🎫', name: '시즌 도전자', color: '#31c6ff', desc: '시즌 패스 스페셜 트랙 해금!', cond: { type: 'manual' } },
  { id: 'pass_master', emoji: '👑', name: '패스 마스터', color: '#ffd447', desc: '시즌 패스 20레벨 달성!', cond: { type: 'manual' } }
];
function ttCol() { if (!db.tt) db.tt = {}; return db.tt; }
function ttDoc(uid) { const col = ttCol(); let d = col[uid]; if (!d || typeof d !== 'object') d = col[uid] = { own: [], eq: '' }; if (!Array.isArray(d.own)) d.own = []; if (typeof d.eq !== 'string') d.eq = ''; if (!d.c || typeof d.c !== 'object') d.c = {}; return d; }
function ttCustom() { if (!db.ctitles) db.ctitles = {}; return db.ctitles; }
function ttDefs() { const arr = TITLE_BUILTIN.map(t => Object.assign({ builtin: 1 }, t)); const ct = ttCustom(); for (const id in ct) { const t = ct[id]; if (t && t.id) arr.push(Object.assign({ builtin: 0, custom: 1 }, t)); } return arr; }
function ttDef(id) { return ttDefs().find(t => t.id === id) || null; }
function awPub(t) { return { id: t.id, emoji: t.emoji || '🏅', name: t.name, color: t.color || '#ffd447' }; }
function ttEquipped(uid) { const d = ttCol()[uid]; if (!d || !d.eq) return null; if (!Array.isArray(d.own) || !d.own.includes(d.eq)) return null; const def = ttDef(d.eq); if (!def) return null; return { id: def.id, emoji: def.emoji || '🏅', name: def.name, color: def.color || '#ffd447' }; }
function ttUnlimited(uid) { if (isAdminId(uid)) return true; const d = ttCol()[uid]; if (!d || !Array.isArray(d.own)) return false; return d.own.includes('architect'); }
function umPlaysSum(uid) { const a = (db.accounts || {})[uid], nm = a && a.name; let s = 0; if (nm) for (const id in (db.um || {})) { const m = db.um[id]; if (m && m.author === nm) s += Math.max(0, +m.plays || 0); } return s; }
function ttCount(uid, type) { const d = ttDoc(uid), a = (db.accounts || {})[uid], c = d.c; switch (type) { case 'race': return c.fin || 0; case 'umc': return c.umc || 0; case 'umplays': return Math.max(c.umplays || 0, umPlaysSum(uid)); case 'ghostwin': return c.gw || 0; case 'record': return c.rec || 0; case 'skins': return a && a.own ? ((a.own.s || []).length + (a.own.p || []).length) : 0; case 'friends': return frPeek(uid).list.length; case 'time': return c.bestT || 0; case 'admin': return isAdminId(uid) ? 1 : 0; } return 0; }
function ttProg(def, uid) {
  const t = def.cond || { type: 'manual' }, n = Math.max(1, +t.n || 1), v = ttCount(uid, t.type);
  if (t.type === 'time') { const b = +v || 0, ok = b > 0 && b <= n; return { goal: n, prog: ok ? n : (b > 0 ? Math.max(1, Math.min(n - 1, Math.round(n * n / b))) : 0), text: (b > 0 ? '내 최고 ' + b.toFixed(2) + '초' : '아직 기록 없음') + ' · 목표 ' + n + '초 이내', ok }; }
  if (t.type === 'manual') return { goal: 1, prog: 0, text: '관리자 수동 지급 전용', ok: false };
  if (t.type === 'umplays') return { goal: n, prog: Math.min(v, n), text: v + ' / ' + n, ok: v >= n };
  const names = { race: '회 완주', umc: '개 맵 제작', ghostwin: '승 (고스트 1v1)', record: '회 신기록', skins: '종 스킨 보유', friends: '명 친구', admin: '관리자' };
  return { goal: n, prog: Math.min(v, n), text: v + ' / ' + n + (names[t.type] || ''), ok: v >= n };
}
function titleEval(uid, notify) {
  if (!db.accounts || !db.accounts[uid]) return [];
  const d = ttDoc(uid), got = [];
  for (const def of ttDefs()) { if (d.own.includes(def.id)) continue; const t = def.cond || {}; if (!t.type || t.type === 'manual') continue; if (ttProg(def, uid).ok) { d.own.push(def.id); got.push(def); } }
  if (d.eq && !d.own.includes(d.eq)) d.eq = '';
  if (got.length) { saveSoon(); if (notify !== false) toUser(uid, { t: 'titleAward', titles: got.map(awPub) }); }
  return got;
}
function titleState(uid) {
  const d = ttDoc(uid);
  const list = ttDefs().map(def => { const p = ttProg(def, uid), own = d.own.includes(def.id), cond = def.cond || { type: 'manual' }; return { id: def.id, emoji: def.emoji || '🏅', name: def.name, color: def.color || '#ffd447', desc: def.desc || '', cond: { type: cond.type || 'manual', n: +cond.n || 0 }, custom: def.custom ? 1 : 0, own, eq: d.eq === def.id, prog: own ? p.goal : p.prog, goal: p.goal, progText: p.text, special: def.special || '' }; });
  return { ok: true, own: [...d.own], eq: d.eq, eqTitle: ttEquipped(uid), list, mapUnlimited: ttUnlimited(uid), stats: { fin: d.c.fin || 0, umc: d.c.umc || 0, umplays: ttCount(uid, 'umplays'), gw: d.c.gw || 0, rec: d.c.rec || 0, bestT: d.c.bestT || 0 } };
}
function titlePublicMap() { const out = {}, col = ttCol(), A = db.accounts || {}; for (const uid in col) { const t = ttEquipped(uid), a = A[uid]; if (t && a && a.name) out[a.name.toLowerCase()] = { emoji: t.emoji, name: t.name, color: t.color }; } return out; }
function handleTitle(c, m, reply) {
  const cmd = String(m.cmd || '');
  if (cmd === 'pub') return reply(m, { ok: true, eq: titlePublicMap() });
  if (!c.user) return reply(m, { err: 'login required', needLogin: true });
  const uid = c.user, d = ttDoc(uid);
  if (cmd === 'state') { const aw = titleEval(uid, false); return reply(m, Object.assign(titleState(uid), aw.length ? { awarded: aw.map(awPub) } : {})); }
  if (cmd === 'equip') { const tid = String(m.tid || ''); if (tid) { if (!ttDef(tid)) return reply(m, { err: '없는 칭호예요' }); if (!d.own.includes(tid)) return reply(m, { err: '가지고 있지 않은 칭호예요' }); } d.eq = tid; saveSoon(); return reply(m, Object.assign({ ok: true }, titleState(uid))); }
  return reply(m, { err: 'unknown command' });
}
function codeNorm(s) { return String(s || '').trim().toUpperCase().replace(/\s+/g, ''); }
function codePublic(x) { const used = Object.keys(x.usedBy || {}).length; return { id: x.id, code: x.code, rewards: x.rewards || {}, max: x.max || 0, used, active: x.active !== 0, exp: x.exp || 0, created: x.created || 0, expired: !!(x.exp && x.exp < Date.now()) }; }
function codeList() { return Object.values(db.codes || {}).filter(x => x && x.id).sort((a, b) => (b.created || 0) - (a.created || 0)).map(codePublic); }
function handleCode(c, m, reply) {
  const cmd = String(m.cmd || '');
  if (cmd === 'redeem') {
    if (!c.user) return reply(m, { err: '로그인이 필요해요', needLogin: true });
    const a = acctOf(c); if (!a) return reply(m, { err: '계정을 찾을 수 없어요' });
    const why = restricted(c); if (why) return reply(m, { err: why });
    const code = codeNorm(m.code); if (code.length < 2) return reply(m, { err: '코드를 입력하세요' });
    const x = Object.values(db.codes || {}).find(v => v && v.code === code);
    if (!x) return reply(m, { err: '없는 코드예요. 코드를 다시 확인해 주세요' });
    if (x.active === 0) return reply(m, { err: '비활성화된 코드예요' });
    if (x.exp && Date.now() > x.exp) return reply(m, { err: '만료된 코드예요' });
    x.usedBy = x.usedBy || {};
    if (x.usedBy[c.user]) return reply(m, { err: '이미 사용한 코드예요 (1계정 1회)' });
    if (x.max > 0 && Object.keys(x.usedBy).length >= x.max) return reply(m, { err: '사용 횟수가 모두 소진됐어요' });
    const r = x.rewards || {}, got = { coins: 0, evc: 0, title: null, skins: [] };
    if (r.coins > 0) { a.coins = Math.max(0, Math.min(1e7, (a.coins || 0) + Math.floor(r.coins))); got.coins = Math.floor(r.coins); }
    if (r.evc > 0) { a.evc = Math.max(0, Math.min(1e7, (a.evc || 0) + Math.floor(r.evc))); got.evc = Math.floor(r.evc); }
    if (r.title) { const def = ttDef(r.title); if (def) { const d = ttDoc(c.user); if (!d.own.includes(def.id)) d.own.push(def.id); got.title = awPub(def); } }
    if (Array.isArray(r.skins)) for (const sk of r.skins) { if (!sk || (sk.k !== 'p' && sk.k !== 's')) continue; if (sk.cid) { const cs = (db.cskins || {})[sk.cid]; if (cs && !cs.d) got.skins.push({ k: sk.k, cid: sk.cid }); } else if (Number.isFinite(+sk.bi)) got.skins.push({ k: sk.k, bi: Math.floor(+sk.bi) }); }
    x.usedBy[c.user] = Date.now(); x.used = (x.used || 0) + 1;
    saveSoon();
    if (got.title) toUser(c.user, { t: 'titleAward', titles: [got.title] });
    return reply(m, { ok: true, got, coins: a.coins || 0, evc: a.evc || 0, code: x.code });
  }
  if (!c.admin) return reply(m, { err: 'forbidden' });
  if (cmd === 'list') return reply(m, { ok: true, list: codeList() });
  if (cmd === 'add') {
    const code = codeNorm(m.code); if (!/^[A-Z0-9_-]{3,24}$/.test(code)) return reply(m, { err: '코드는 영문·숫자·- _ 로 3~24자로 입력하세요' });
    const col = db.codes || (db.codes = {}); if (Object.values(col).some(v => v && v.code === code)) return reply(m, { err: '이미 있는 코드예요' });
    const rr = m.rewards || {}, rew = {};
    const coins = Math.max(0, Math.min(1000000, Math.floor(+rr.coins || 0))), evc = Math.max(0, Math.min(1000000, Math.floor(+rr.evc || 0)));
    if (coins) rew.coins = coins; if (evc) rew.evc = evc;
    if (rr.title) { const def = ttDef(String(rr.title)); if (!def) return reply(m, { err: '없는 칭호예요' }); rew.title = def.id; }
    const skins = []; if (Array.isArray(rr.skins)) for (const sk of rr.skins.slice(0, 4)) { if (!sk || (sk.k !== 'p' && sk.k !== 's')) continue; if (sk.cid && (db.cskins || {})[sk.cid] && !db.cskins[sk.cid].d) skins.push({ k: sk.k, cid: sk.cid }); else if (Number.isFinite(+sk.bi) && +sk.bi >= 0) skins.push({ k: sk.k, bi: Math.floor(+sk.bi) }); }
    if (skins.length) rew.skins = skins;
    if (!rew.coins && !rew.evc && !rew.title && !skins.length) return reply(m, { err: '보상을 하나 이상 선택하세요' });
    const max = Math.max(0, Math.min(1000000, Math.floor(+m.max || 0))), exp = +m.exp || 0; if (exp && exp < Date.now()) return reply(m, { err: '만료일이 이미 지났어요' });
    const id = 'cd' + Date.now().toString(36) + Math.random().toString(36).slice(2, 4);
    col[id] = { id, code, rewards: rew, max, exp, active: 1, used: 0, usedBy: {}, created: Date.now(), by: c.uname || '관리자' }; saveSoon();
    return reply(m, { ok: true, code: codePublic(col[id]), list: codeList() });
  }
  if (cmd === 'toggle') { const x = (db.codes || {})[String(m.fid || '')]; if (!x) return reply(m, { err: '없는 코드예요' }); x.active = x.active === 0 ? 1 : 0; saveSoon(); return reply(m, { ok: true, list: codeList() }); }
  if (cmd === 'del') { const id = String(m.fid || ''); if (!db.codes || !db.codes[id]) return reply(m, { err: '없는 코드예요' }); delete db.codes[id]; saveSoon(); return reply(m, { ok: true, list: codeList() }); }
  return reply(m, { err: 'unknown command' });
}
const CS_GRADES = ['일반', '희귀', '영웅', '전설', '관리자'];
const CS_ACC = ['none', 'bunny', 'cat', 'bear', 'crown', 'ribbon', 'hat', 'horns', 'wings', 'halo', 'antenna'];
const CS_PAT = ['plain', 'gradient', 'stripe', 'dots', 'grid', 'heart', 'star', 'paw', 'bubble', 'swirl', 'check'];
const hexCol = (v, d) => /^#[0-9a-fA-F]{6}$/.test(String(v || '')) ? String(v).toLowerCase() : d;
function cskinList() { if (!db.cskins) db.cskins = {}; return Object.values(db.cskins).filter(x => x && x.id).sort((a, b) => (a.created || 0) - (b.created || 0)).map(x => Object.assign({}, x, { d: x.d ? 1 : 0 })); }
function handleCSkin(c, m, reply) {
  const cmd = String(m.cmd || '');
  if (cmd === 'list') return reply(m, { ok: true, list: cskinList() });
  if (!c.admin) return reply(m, { err: 'forbidden' });
  if (cmd === 'save') {
    const s = m.skin || {}, kind = s.kind === 's' ? 's' : 'p';
    const name = String(s.name || '').trim().slice(0, 20); if (name.length < 1) return reply(m, { err: '스킨 이름을 입력하세요' });
    const emoji = String(s.emoji || '🎨').trim().slice(0, 8) || '🎨';
    const grade = CS_GRADES.includes(s.grade) ? s.grade : '일반';
    const price = Math.max(0, Math.min(1000000, Math.floor(+s.price || 0)));
    const sale = ['shop', 'code', 'admin'].includes(s.sale) ? s.sale : 'shop';
    const desc = String(s.desc || '').trim().slice(0, 100);
    const data = {};
    if (kind === 'p') { data.suit = hexCol(s.suit, '#66ccff'); data.skin = hexCol(s.skin, '#ffd2a8'); data.ring = hexCol(s.ring, '#ff6b9a'); data.shoe = hexCol(s.shoe, '#ffffff'); data.acc = CS_ACC.includes(s.acc) ? s.acc : 'none'; data.metal = s.metal ? 1 : 0; }
    else { data.c1 = hexCol(s.c1, '#0a6fd0'); data.c2 = hexCol(s.c2, '#3fd0ff'); data.c3 = hexCol(s.c3, '#0a6fd0'); data.ln = hexCol(s.ln, '#ffffff'); data.wc = hexCol(s.wc, '#66d8ff'); data.pat = CS_PAT.includes(s.pat) ? s.pat : 'swirl'; }
    const col = db.cskins || (db.cskins = {}); let x; const editId = String(s.id || '');
    if (editId) { x = col[editId]; if (!x || x.d) return reply(m, { err: '없는 스킨이에요' }); x.name = name; x.emoji = emoji; x.kind = kind; x.grade = grade; x.price = price; x.sale = sale; x.desc = desc; x.data = data; x.edited = Date.now(); }
    else { const id = 'cs' + Date.now().toString(36) + Math.random().toString(36).slice(2, 3); x = col[id] = { id, kind, name, emoji, grade, price, sale, desc, data, created: Date.now(), by: c.uname || '관리자' }; }
    saveSoon();
    const list = cskinList(), o = JSON.stringify({ t: 'cskins', list }); for (const cl of clients) if (cl.ws.readyState === 1) cl.ws.send(o);
    return reply(m, { ok: true, skin: Object.assign({}, x), list });
  }
  if (cmd === 'del') { const id = String(m.cid || ''); const x = (db.cskins || {})[id]; if (!x || x.d) return reply(m, { err: '없는 스킨이에요' }); x.d = 1; x.deleted = Date.now(); saveSoon(); const list = cskinList(), o = JSON.stringify({ t: 'cskins', list }); for (const cl of clients) if (cl.ws.readyState === 1) cl.ws.send(o); return reply(m, { ok: true, list }); }
  return reply(m, { err: 'unknown command' });
}


// ===================== v3.5: 🪪 프로필 · 🎫 시즌 패스 =====================
const PROF_BANNERS = ['aurora', 'sunset', 'ocean', 'candy', 'forest', 'galaxy', 'lava', 'gold', 'ice', 'rainbow'];
const PROF_FRAMES = ['basic', 'gold', 'neon', 'rainbow', 'ice', 'fire', 'royal'];
function profDoc(uid) { if (!db.prof) db.prof = {}; let p = db.prof[uid]; if (!p || typeof p !== 'object') p = db.prof[uid] = {}; return p; }
function passLevel(xp) { return Math.min(PASS_MAX, Math.floor((xp || 0) / PASS_XP) + 1); }
function passDoc(uid) { if (!db.pass) db.pass = {}; let d = db.pass[uid]; if (!d || typeof d !== 'object') d = db.pass[uid] = {}; if (typeof d.xp !== 'number' || !Number.isFinite(d.xp)) d.xp = 0; if (!d.special) d.special = 0; if (!Array.isArray(d.cf)) d.cf = []; if (!Array.isArray(d.cs)) d.cs = []; return d; }
function profPublic(id) {
  const a = (db.accounts || {})[id]; if (!a) return null; const pr = profDoc(id); const own = a.own || {}; const skins = (own.s || []).length + (own.p || []).length; const t = ttDoc(id); const ps = passDoc(id);
  return { id, name: a.name, admin: isAdminId(id), banner: PROF_BANNERS.includes(pr.banner) ? pr.banner : 'aurora', frame: PROF_FRAMES.includes(pr.frame) ? pr.frame : 'basic', emoji: String(pr.emoji || '🎨').slice(0, 4) || '🎨', bio: String(pr.bio || '').slice(0, 60), updated: pr.updated || 0, title: ttEquipped(id), stats: { finishes: t.c.fin || 0, maps: t.c.umc || 0, skins, passLv: passLevel(ps.xp), passXp: ps.xp || 0, bestT: t.c.bestT || 0, ghostWins: t.c.gw || 0, friends: frPeek(id).list.length } };
}
function findAcctId(name) { const q = String(name || '').toLowerCase(); for (const id in (db.accounts || {})) { const a = db.accounts[id]; if (a && a.name && a.name.toLowerCase() === q) return id; } return null; }
function handleProfile(c, m, reply) {
  const cmd = String(m.cmd || '');
  if (cmd === 'get') {
    const id = findAcctId(m.name); if (!id) return reply(m, { err: '없는 닉네임이에요' });
    const p = profPublic(id), st = statusOfUser(id, p.name);
    let rel = 'none';
    if (c.user) { if (c.user === id) rel = 'me'; else { const me = frPeek(c.user), them = frPeek(id); rel = me.list.some(x => x.id === id) ? 'friend' : (them.req.some(x => x.id === c.user) ? 'sent' : (me.req.some(x => x.id === id) ? 'in' : 'none')); } }
    return reply(m, { ok: true, profile: Object.assign({}, p, { online: st, rel }) });
  }
  if (cmd === 'save') {
    if (!c.user) return reply(m, { err: '로그인이 필요해요' });
    const a = acctOf(c); if (!a) return reply(m, { err: '계정을 찾을 수 없어요' });
    const pr = profDoc(c.user);
    if (m.banner !== undefined) pr.banner = PROF_BANNERS.includes(m.banner) ? m.banner : 'aurora';
    if (m.frame !== undefined) pr.frame = PROF_FRAMES.includes(m.frame) ? m.frame : 'basic';
    if (m.emoji !== undefined) pr.emoji = String(m.emoji || '').trim().replace(/[\u0000-\u001f]/g, '').slice(0, 4) || '🎨';
    if (m.bio !== undefined) pr.bio = String(m.bio || '').replace(/[\u0000-\u001f]/g, '').trim().slice(0, 60);
    pr.uid = c.user; pr.updated = Date.now(); saveSoon();
    return reply(m, { ok: true, profile: profPublic(c.user) });
  }
  return reply(m, { err: 'unknown command' });
}
// ---- 🎫 시즌 패스 (현금 결제 없음 · 게임 내 코인/무료 해금) ----
const PASS_MAX = 20, PASS_XP = 100, PASS_COST = 500;
const PASS_TRACKS = [
  { lv: 1, free: { coins: 100 }, special: { title: 'pass_challenger' } },
  { lv: 2, free: { evc: 2 }, special: { coins: 300 } },
  { lv: 3, free: { coins: 200 }, special: { skin: { k: 'p', cid: 'cspass1' } } },
  { lv: 4, free: { evc: 3 }, special: { coins: 400 } },
  { lv: 5, free: { coins: 300 }, special: { evc: 10 } },
  { lv: 6, free: { evc: 3 }, special: { coins: 400 } },
  { lv: 7, free: { coins: 300 }, special: { evc: 12 } },
  { lv: 8, free: { evc: 5 }, special: { coins: 500 } },
  { lv: 9, free: { coins: 400 }, special: { evc: 15 } },
  { lv: 10, free: { evc: 5 }, special: { coins: 600 } },
  { lv: 11, free: { coins: 500 }, special: { evc: 15 } },
  { lv: 12, free: { evc: 6 }, special: { coins: 700 } },
  { lv: 13, free: { coins: 500 }, special: { evc: 15 } },
  { lv: 14, free: { evc: 8 }, special: { coins: 800 } },
  { lv: 15, free: { coins: 600 }, special: { skin: { k: 's', cid: 'cspass2' } } },
  { lv: 16, free: { evc: 8 }, special: { coins: 900 } },
  { lv: 17, free: { coins: 700 }, special: { evc: 20 } },
  { lv: 18, free: { evc: 10 }, special: { coins: 1000 } },
  { lv: 19, free: { coins: 800 }, special: { evc: 25 } },
  { lv: 20, free: { coins: 1000 }, special: { title: 'pass_master' } }
];
function passSeedSkins() {
  if (!db.cskins) db.cskins = {};
  let ch = false;
  if (!db.cskins['cspass1']) { db.cskins['cspass1'] = { id: 'cspass1', kind: 'p', name: '별빛 기사', emoji: '🌠', grade: '전설', price: 0, sale: 'admin', desc: '시즌 패스 스페셜 전용 스킨', data: { suit: '#2a3a8a', skin: '#ffe6d0', ring: '#ffd447', shoe: '#ffd447', acc: 'crown', metal: 1 }, created: 1, by: '시즌 패스', pass: 1 }; ch = true; }
  if (!db.cskins['cspass2']) { db.cskins['cspass2'] = { id: 'cspass2', kind: 's', name: '오로라 글라이드', emoji: '🌌', grade: '전설', price: 0, sale: 'admin', desc: '시즌 패스 스페셜 전용 슬라이드 스킨', data: { c1: '#0f0c29', c2: '#6a2cff', c3: '#00ffd5', ln: '#7ffcff', wc: '#9a7bff', pat: 'swirl' }, created: 2, by: '시즌 패스', pass: 1 }; ch = true; }
  if (ch) { dirty = true; setTimeout(() => flush(), 1500); }
}
function passRewardPub(r) { if (!r) return null; const o = {}; if (r.coins) o.coins = r.coins; if (r.evc) o.evc = r.evc; if (r.title) { const t = ttDef(r.title); if (t) o.title = awPub(t); } if (r.skin) { const cs = (db.cskins || {})[r.skin.cid]; o.skin = { k: r.skin.k, cid: r.skin.cid, name: cs ? ((cs.emoji || '') + ' ' + cs.name) : '패스 스킨' }; } return Object.keys(o).length ? o : null; }
function passState(uid) {
  const a = (db.accounts || {})[uid] || {}, d = passDoc(uid), lv = passLevel(d.xp);
  const tracks = PASS_TRACKS.map(t => ({ lv: t.lv, free: { lv: t.lv, reward: passRewardPub(t.free), claimed: d.cf.includes(t.lv) }, special: { lv: t.lv, reward: passRewardPub(t.special), claimed: d.cs.includes(t.lv), locked: !d.special } }));
  const canF = tracks.filter(t => t.lv <= lv && !t.free.claimed).length, canS = d.special ? tracks.filter(t => t.lv <= lv && !t.special.claimed).length : 0;
  const maxed = lv >= PASS_MAX, cur = maxed ? PASS_XP : Math.max(0, Math.min(PASS_XP, d.xp - (lv - 1) * PASS_XP));
  return { ok: true, xp: d.xp, level: lv, maxLv: PASS_MAX, xpPer: PASS_XP, cur, need: PASS_XP, maxed, special: d.special ? 1 : 0, cost: PASS_COST, coins: a.coins || 0, evc: a.evc || 0, tracks, canClaimFree: canF, canClaimSpecial: canS, canClaim: canF + canS, admin: isAdminId(uid) };
}
function passClaimOne(uid, a, d, lv, track) {
  const t = PASS_TRACKS[lv - 1]; if (!t) return { err: '없는 레벨이에요' };
  if (lv > passLevel(d.xp)) return { err: '아직 도달하지 않은 레벨이에요' };
  if (track === 'special' && !d.special) return { err: '스페셜 트랙을 먼저 해금하세요' };
  const arr = track === 'special' ? d.cs : d.cf; if (arr.includes(lv)) return { err: '이미 받은 보상이에요' };
  const r = track === 'special' ? t.special : t.free, got = [];
  if (r.coins) { a.coins = Math.max(0, Math.min(1e7, (a.coins || 0) + r.coins)); got.push({ coins: r.coins }); }
  if (r.evc) { a.evc = Math.max(0, Math.min(1e7, (a.evc || 0) + r.evc)); got.push({ evc: r.evc }); }
  if (r.title) { const def = ttDef(r.title); if (def) { const td = ttDoc(uid); if (!td.own.includes(def.id)) td.own.push(def.id); got.push({ title: awPub(def) }); toUser(uid, { t: 'titleAward', titles: [awPub(def)] }); } }
  if (r.skin) got.push({ skin: { k: r.skin.k, cid: r.skin.cid } });
  arr.push(lv); saveSoon(); return { ok: true, got };
}
function passAddXp(uid, n) { if (!db.accounts || !db.accounts[uid] || !(n > 0)) return; const d = passDoc(uid); const oldL = passLevel(d.xp); d.xp = Math.min(PASS_MAX * PASS_XP + 5000, (d.xp || 0) + n); const nl = passLevel(d.xp); saveSoon(); toUser(uid, { t: 'passN', xp: d.xp, level: nl, levelUp: nl > oldL }); }
function handlePass(c, m, reply) {
  if (!c.user) return reply(m, { err: '로그인이 필요해요', needLogin: true });
  const uid = c.user, a = acctOf(c); if (!a) return reply(m, { err: '계정을 찾을 수 없어요' });
  const cmd = String(m.cmd || ''), d = passDoc(uid);
  if (cmd === 'state') return reply(m, passState(uid));
  if (cmd === 'unlock') {
    if (d.special) return reply(m, Object.assign({ err: '이미 해금됐어요' }, passState(uid)));
    if (m.free && isAdminId(uid)) { d.special = 1; saveSoon(); return reply(m, Object.assign({ ok: true, freeUnlock: 1 }, passState(uid))); }
    if ((a.coins || 0) < PASS_COST) return reply(m, Object.assign({ err: '코인이 부족해요 (🪙' + PASS_COST + ' 필요)' }, passState(uid)));
    a.coins = (a.coins || 0) - PASS_COST; d.special = 1; saveSoon(); return reply(m, Object.assign({ ok: true }, passState(uid)));
  }
  if (cmd === 'claim') { const lv = Math.max(1, Math.min(PASS_MAX, Math.floor(+m.lv || 1))), track = m.track === 'special' ? 'special' : 'free'; const r = passClaimOne(uid, a, d, lv, track); if (r.err) return reply(m, Object.assign({ err: r.err }, passState(uid))); return reply(m, Object.assign({ ok: true, got: r.got }, passState(uid))); }
  if (cmd === 'claimAll') { const track = m.track === 'special' ? 'special' : 'free'; if (track === 'special' && !d.special) return reply(m, Object.assign({ err: '스페셜 트랙을 먼저 해금하세요' }, passState(uid))); const L = passLevel(d.xp), got = []; let n = 0; for (let lv = 1; lv <= L; lv++) { const r = passClaimOne(uid, a, d, lv, track); if (r.ok) { n++; for (const g of r.got) got.push(Object.assign({ lv }, g)); } } if (!n) return reply(m, Object.assign({ err: '받을 수 있는 보상이 없어요' }, passState(uid))); return reply(m, Object.assign({ ok: true, got, count: n }, passState(uid))); }
  return reply(m, { err: 'unknown command' });
}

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
    if (m.t === 'loc') {
      const ls = ['lobby', 'wr', 'race', 'plaza', 'spec'].includes(m.s) ? m.s : 'lobby';
      c.loc = { s: ls, map: /^[a-z0-9]{1,20}$/.test(String(m.map || '')) ? String(m.map) : '', mapName: String(m.mapName || '').slice(0, 40), round: Math.max(0, Math.min(1e9, Math.floor(+m.round || 0))), key: String(m.key || '').slice(0, 60), umId: /^u[a-z0-9]{3,18}$/.test(String(m.umId || '')) ? m.umId : '' };
      return;
    }
    if (m.t === 'rtJoin') {
      if (!c.user) return;
      const key = String(m.key || ''); if (!/^[a-z0-9]{1,20}:[0-9]{1,10}$/.test(key)) return;
      if (c.rtKey && c.rtKey !== key) rtLeaveMember(c);
      const map = key.split(':')[0];
      c.rtMeta = { name: (c.uname || String(m.name || '플레이어')).slice(0, 12), skin: String(m.skin || 'kid').slice(0, 16), map, mapName: String(m.mname || '').slice(0, 40), round: Math.max(0, Math.min(1e9, Math.floor(+m.round || 0))), umId: /^u[a-z0-9]{3,18}$/.test(String(m.umId || '')) ? m.umId : '' };
      if (c.rtKey !== key) { c.rtKey = key; c.rtState = null; rtRoom(key, map).members.add(c); }
      const r = RT_ROOMS.get(key); if (r) r.dirty = true;
      return;
    }
    if (m.t === 'rtState') {
      if (!c.rtKey || String(m.key || '') !== c.rtKey) return;
      const d = m.d; if (!Array.isArray(d) || d.length !== 17) return;
      for (let i = 0; i < 17; i++) if (typeof d[i] !== 'number' || !Number.isFinite(d[i])) return;
      const r = RT_ROOMS.get(c.rtKey); if (!r) return;
      c.rtState = d; r.dirty = true; return;
    }
    if (m.t === 'rtLeave') { rtLeaveMember(c); c.loc = { s: 'lobby' }; return; }
    if (m.t === 'rtWatch') {
      const key = String(m.key || ''); if (!/^[a-z0-9]{1,20}:[0-9]{1,10}$/.test(key)) return;
      rtUnwatch(c);
      const r = RT_ROOMS.get(key);
      if (!r || !r.members.size) { try { ws.send(JSON.stringify({ t: 'rtEnd', key, reason: r ? 'empty' : 'gone' })); } catch (e) {} return; }
      c.watchKey = key; r.watchers.add(c); r.dirty = true; try { ws.send(JSON.stringify({ t: 'rtWatchOk', key, map: r.map })); } catch (e) {} return;
    }
    if (m.t === 'rtUnwatch') { rtUnwatch(c); return; }
    if (m.t === 'mplay') { // 유저 맵 레이스 시작 시 플레이 수 +1 (영구 저장 · 건축가 칭호 조건)
      const id = String(m.map || '');
      if (!/^u[a-z0-9]{3,18}$/.test(id)) return reply(m, { ok: false, err: 'bad map' });
      const mp = (db.um || {})[id]; if (!mp) return reply(m, { ok: false, err: 'no map' });
      c.mpLast = c.mpLast || {};
      if (now - (c.mpLast[id] || 0) < MPLAY_CD) return reply(m, { ok: true, ignored: true, plays: +mp.plays || 0 });
      c.mpLast[id] = now;
      mp.plays = Math.min(1e9, (+mp.plays || 0) + 1);
      let aw = []; const cuid = findAcctId(mp.author);
      if (cuid) { const td = ttDoc(cuid); td.c.umplays = Math.max(td.c.umplays || 0, umPlaysSum(cuid)); aw = titleEval(cuid); }
      dirty = true; saveSoon(); notify('um');
      return reply(m, { ok: true, plays: mp.plays, awarded: aw.map(awPub) });
    }
    if (m.t === 'fr') return handleFriends(c, m, reply);
    if (m.t === 'ghost') return handleGhost(c, m, reply);
    if (m.t === 'notice') return handleNotice(c, m, reply);
    if (m.t === 'mission') return handleMission(c, m, reply);
    if (m.t === 'title') return handleTitle(c, m, reply);
    if (m.t === 'code') return handleCode(c, m, reply);
    if (m.t === 'cskin') return handleCSkin(c, m, reply);
    if (m.t === 'pass') return handlePass(c, m, reply);
    if (m.t === 'profile') return handleProfile(c, m, reply);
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
      if (m.col === 'accounts' || m.col === 'fr') return; // 계정 목록·친구 문서는 구독 불가
      c.subs[m.sid] = { col: m.col, f: m.f, dir: m.dir, limit: m.limit }; pushSnap(c, m.sid, c.subs[m.sid]); return;
    }
    if (!OK_ID.test(m.doc || '')) return reply(m, { err: 'bad id' });
    if (m.t === 'get') {
      if (m.col === 'fr') return reply(m, { err: 'forbidden' });
      const d = (db[m.col] || {})[m.doc];
      if (m.col === 'accounts') { const o = pubAcc(d); if (o) { o.adm = isAdminId(m.doc); if (!(o.tout > Date.now())) delete o.tout; } return reply(m, { exists: !!d, data: o }); }
      return reply(m, { exists: !!d, data: d || null });
    }
    if (m.t === 'set') {
      if (m.col === 'fr') return reply(m, { err: 'forbidden' });
      const d = m.data; if (!d || typeof d !== 'object' || JSON.stringify(d).length > (m.col.startsWith('gh_') ? 90000 : m.col === 'um' ? (ttUnlimited(c.user) ? 120000 : 5000) : 6000)) return reply(m, { err: 'bad data' });
      db[m.col] = db[m.col] || {};
      if (m.col === 'accounts') {
        const old = db.accounts[m.doc];
        if (typeof d.name !== 'string' || d.name.length < 2 || d.name.length > 12 || /[\u0000-\u001f]/.test(d.name) || hexName(d.name, true) !== m.doc) return reply(m, { err: 'bad account' });
        if (typeof d.hash !== 'string' || d.hash.length < 8 || d.hash.length > 200 || typeof d.salt !== 'string') return reply(m, { err: 'bad account' });
        if (old && old.hash !== d.hash) return reply(m, { err: 'forbidden' }); // 다른 사람 계정 덮어쓰기 방지
        const n = Object.assign({}, d); delete n.ban; delete n.tout; delete n.pend; delete n.adm;
        if (old) { n.ban = old.ban; n.tout = old.tout; n.pend = old.pend; n.created = old.created || n.created; n.salt = old.salt; }
        db.accounts[m.doc] = n; saveSoon(); if (c.user === m.doc) titleEval(m.doc); return reply(m, { ok: true });
      }
      // 계정·기록 쓰기는 로그인(인증)된 연결만, 이름 위조 불가, 밴/타임아웃이면 거부
      if (!c.user) return reply(m, { err: 'login required' });
      const why = restricted(c); if (why) { ws.send(JSON.stringify({ t: 'notice', text: '🚫 ' + why })); return reply(m, { err: 'restricted' }); }
      if (m.col === 'um') { // 유저 맵 게시
        const unlm = ttUnlimited(c.user); const maxPts = unlm ? 500 : 80, maxC = unlm ? 60000 : 6000;
        const ok = typeof d.name === 'string' && d.name.length >= 2 && d.name.length <= 14 && d.author === c.uname && d.id === m.doc && /^u[a-z0-9]{3,18}$/.test(m.doc) &&
          Array.isArray(d.pts) && d.pts.length >= 6 && d.pts.length <= maxPts && d.pts.every(q => Array.isArray(q) && q.length === 2 && Number.isFinite(q[0]) && Number.isFinite(q[1]) && Math.abs(q[0]) < maxC && Math.abs(q[1]) < maxC) &&
          Number.isFinite(d.H) && d.H >= 300 && d.H <= 1400;
        if (!ok) return reply(m, { err: 'bad map' });
        const mine = Object.values(db.um || {}).filter(x => x && x.author === c.uname && x.id !== m.doc).length;
        if (mine >= 5) return reply(m, { err: 'map limit' });
        const old = (db.um || {})[m.doc]; if (old && old.author !== c.uname) return reply(m, { err: 'forbidden' });
        db.um[m.doc] = { id: d.id, name: d.name, author: d.author, pts: d.pts.map(q => [Math.round(q[0]), Math.round(q[1])]), H: Math.round(d.H), len: Math.round(+d.len || 0), created: old ? old.created : Date.now(), plays: old ? (+old.plays || 0) : 0, v: 1 };
        if (!old) { const td = ttDoc(c.user); td.c.umc = (td.c.umc || 0) + 1; titleEval(c.user); passAddXp(c.user, 30); }
        prune('um'); dirty = true; setTimeout(() => flush(), 1500); notify('um'); return reply(m, { ok: true });
      }
      if (m.col.startsWith('gh_')) { // 고스트: 1등 기록보다 빠를 때만 저장 (구버전 클라이언트 호환)
        const old = db[m.col].top, map = m.col.slice(3), gg = ghClean(d);
        if (m.doc !== 'top' || d.name !== c.uname || !gg) return reply(m, { err: 'bad ghost' });
        if (old && !(gg.t < old.t)) return reply(m, { err: 'not better' });
        db[m.col].top = Object.assign({}, gg, { name: d.name });
        db[m.col][ghHex(c.uname)] = Object.assign({}, db[m.col].top);
        ghPrune(map); dirty = true; setTimeout(() => flush(), 1500); return reply(m, { ok: true });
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
  ws.on('close', () => { rtLeaveMember(c); rtUnwatch(c); clients.delete(c); presDirty = true; });
  ws.on('error', () => {});
});

function handleAdmin(c, m, reply) {
  if (!c.admin) return reply(m, { err: 'forbidden' });
  const A = db.accounts || (db.accounts = {}), id = String(m.doc || ''), a = A[id];
  const need = () => { if (!a) { reply(m, { err: '없는 계정이에요' }); return false; } if (isAdminId(id) && m.cmd !== 'reward' && m.cmd !== 'grant' && m.cmd !== 'revokeskins' && m.cmd !== 'tgrant' && m.cmd !== 'trevoke') { reply(m, { err: '관리자 계정에는 쓸 수 없어요' }); return false; } return true; };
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
    case 'delacct': { if (!a || isAdminId(id)) return reply(m, { err: '관리자 계정은 삭제할 수 없어요' }); const nmD = a.name; delete A[id]; if (db.tt) delete db.tt[id]; if (db.fr) { delete db.fr[id]; for (const k in db.fr) { const d0 = db.fr[k]; if (d0) { d0.list = (d0.list || []).filter(x => x.id !== id); d0.req = (d0.req || []).filter(x => x.id !== id); } } } for (const col in db) if (col.startsWith('gh_')) delete db[col][ghHex(nmD)]; if (db.ms) delete db.ms[id]; dirty = true; saveSoon(); kickUser(id, '계정이 삭제됐어요'); return reply(m, { ok: true }); }
    case 'rm': { const col = String(m.col || ''); if (!/^((bd|rn|rk)_[a-z0-9]{1,20}|um)$/.test(col) || !OK_ID.test(id)) return reply(m, { err: 'bad target' }); if (db[col]) delete db[col][id]; dirty = true; notify(col); return reply(m, { ok: true }); }
    case 'grant': { if (!need()) return; const ns = Math.max(0, Math.min(300, Math.floor(+m.ns || 0))), np = Math.max(0, Math.min(300, Math.floor(+m.np || 0))); if (!ns && !np) return reply(m, { err: '스킨 목록이 비어 있어요' });
      const o0 = a.own || { s: [0, 1], p: [0, 1] }, su = new Set(o0.s || [0, 1]), pu = new Set(o0.p || [0, 1]); for (let i = 0; i < ns; i++) su.add(i); for (let i = 0; i < np; i++) pu.add(i);
      a.own = { s: [...su].filter(i => i >= 0 && i < ns).sort((x, y) => x - y), p: [...pu].filter(i => i >= 0 && i < np).sort((x, y) => x - y) }; saveSoon(); titleEval(id); toUser(id, { t: 'notice', text: '🎨 관리자가 모든 스킨을 해금했어요!', refresh: true }); return reply(m, { ok: true }); }
    case 'revokeskins': { if (!need()) return; a.own = { s: [0, 1], p: [0, 1] }; saveSoon(); toUser(id, { t: 'notice', text: '🎨 관리자가 스킨 목록을 기본 상태로 초기화했어요.', refresh: true, skinsReset: true }); return reply(m, { ok: true }); }
    case 'titleadd': case 'titleedit': {
      const name = String(m.name || '').trim().slice(0, 20), emoji = (String(m.emoji || '🏅').trim().slice(0, 8) || '🏅'), color = /^#[0-9a-fA-F]{6}$/.test(String(m.color || '')) ? m.color : '#ffd447', desc = String(m.desc || '').trim().slice(0, 120);
      if (name.length < 1) return reply(m, { err: '칭호 이름을 입력하세요' });
      const cT = String((m.cond && m.cond.type) || 'manual'); if (!['manual', 'time', 'race', 'umc', 'umplays', 'ghostwin', 'record', 'skins', 'friends', 'admin'].includes(cT)) return reply(m, { err: 'bad cond' });
      const cN = Math.max(1, Math.min(1000000, Math.floor(+(m.cond && m.cond.n) || 1)));
      const titles = ttCustom(); let t; const editId = String(m.tid || '');
      if (editId) { const ex = titles[editId]; if (!ex) return reply(m, { err: '없는 커스텀 칭호예요' }); t = ex; t.name = name; t.emoji = emoji; t.color = color; t.desc = desc; t.cond = { type: cT, n: cN }; t.edited = Date.now(); }
      else { const tid = 'ct' + Date.now().toString(36) + Math.random().toString(36).slice(2, 5); t = titles[tid] = { id: tid, name, emoji, color, desc, cond: { type: cT, n: cN }, created: Date.now(), by: c.uname || '관리자', custom: 1 }; }
      saveSoon(); return reply(m, { ok: true, title: t, titles: Object.values(titles) });
    }
    case 'titledel': { const tid = String(m.tid || ''); const titles = ttCustom(); if (!titles[tid]) return reply(m, { err: '없는 커스텀 칭호예요' }); delete titles[tid]; const tc = ttCol(); for (const uid in tc) { const d0 = tc[uid]; if (d0) { d0.own = (d0.own || []).filter(x => x !== tid); if (d0.eq === tid) d0.eq = ''; } } saveSoon(); return reply(m, { ok: true }); }
    case 'tgrant': { if (!a) return reply(m, { err: '없는 계정이에요' }); const tid = String(m.tid || ''); const def = ttDef(tid); if (!def) return reply(m, { err: '없는 칭호예요' }); const d = ttDoc(id); if (!d.own.includes(tid)) d.own.push(tid); saveSoon(); toUser(id, { t: 'titleAward', titles: [awPub(def)], byAdmin: 1 }); return reply(m, { ok: true, own: [...d.own] }); }
    case 'trevoke': { if (!a) return reply(m, { err: '없는 계정이에요' }); const tid = String(m.tid || ''); const d = ttDoc(id); d.own = (d.own || []).filter(x => x !== tid); if (d.eq === tid) d.eq = ''; saveSoon(); toUser(id, { t: 'titleAward', revoked: tid, titles: [] }); return reply(m, { ok: true, own: [...d.own] }); }
    case 'codeadd': case 'codelist': case 'codetoggle': case 'codedel': return handleCode(c, Object.assign({}, m, { cmd: String(m.cmd).slice(4) }), reply);
    case 'passgift': { if (!a) return reply(m, { err: '없는 계정이에요' }); const d = passDoc(id); d.special = 1; saveSoon(); toUser(id, { t: 'notice', text: '🎫 시즌 패스 스페셜 트랙이 무료로 열렸어요!', refresh: true }); toUser(id, { t: 'passN', levelUp: false }); return reply(m, { ok: true }); }
    default: return reply(m, { err: 'unknown command' });
  }
}
loadRemote().then(() => { try { passSeedSkins(); } catch (e) {} server.listen(PORT, () => console.log('워터슬라이드 서버 실행 중: http://localhost:' + PORT + (RURL ? ' (원격 저장소 사용)' : ' (파일 저장)'))); });
