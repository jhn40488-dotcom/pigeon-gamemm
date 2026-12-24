// خادم لعبة الحمام الأونلاين — بدون أي مكتبات خارجية (Node.js 18+ فقط)
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = +process.env.MAX_PLAYERS || 100;          // كل سيرفر يستقبل 100 لاعب
const MAX_ROOM = MAX_PLAYERS, MAX_TOTAL = +process.env.MAX_TOTAL || 1000000, MAX_WORLDS = +process.env.MAX_WORLDS || 100;
const DATA = process.env.DATA_FILE || path.join(__dirname, 'data', 'players.json');
let profiles = {}; try { profiles = JSON.parse(fs.readFileSync(DATA, 'utf8')) } catch (e) {}
let saveT = null;
const saveProfiles = () => { clearTimeout(saveT); saveT = setTimeout(() => { try { fs.mkdirSync(path.dirname(DATA), { recursive: true }); fs.writeFileSync(DATA, JSON.stringify(profiles)) } catch (e) {} }, 2000) };
const hpass = (p, salt) => crypto.scryptSync(p, salt, 32).toString('hex');
const roofs = new Map();                                   // room -> Map(roofId -> clientId)
const roofsOf = r => { if (!roofs.has(r)) roofs.set(r, new Map()); return roofs.get(r) };
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const fs0 = require('fs');
const INDEX = fs0.existsSync(path.join(__dirname, 'index.html')) ? path.join(__dirname, 'index.html') : path.join(__dirname, 'public', 'index.html');

const clients = new Map();          // id -> client
const rooms = new Map();            // roomName -> Set(id)
const slotsUsed = new Map();         // roomName -> Set(slot)  (كل لاعب له سطح خاص رقمه slot)
const markets = new Map();          // roomName -> Map(lid -> listing)   (السوق المفتوح)
let seq = 0, lseq = 0;
const mkt = r => { if (!markets.has(r)) markets.set(r, new Map()); return markets.get(r); };
const pubL = l => ({ id: l.id, sid: l.sid, sname: l.sname, kind: l.kind, sx: l.sx, nm: l.nm, stars: l.stars, price: l.price });

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/health') { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('ok'); }
  if (url === '/servers') {
    const list = []; for (const [name, set] of rooms) if (name[0] === 'w') list.push({ name, count: set.size });
    list.sort((a, b) => b.count - a.count);
    res.writeHead(200, { 'content-type': 'application/json', 'access-control-allow-origin': '*' });
    return res.end(JSON.stringify({ max: MAX_ROOM, total: list.length, list: list.slice(0, 200) }));
  }
  if (url === '/' || url === '/index.html') {
    return fs.readFile(INDEX, (e, d) => {
      if (e) { res.writeHead(500); return res.end('public/index.html غير موجود'); }
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
      res.end(d);
    });
  }
  res.writeHead(404); res.end('not found');
});

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (req.url.split('?')[0] !== '/ws' || (req.headers.upgrade || '').toLowerCase() !== 'websocket' || !key) { sock.destroy(); return; }
  if (clients.size >= MAX_TOTAL) { sock.write('HTTP/1.1 503 Service Unavailable\r\n\r\n'); sock.destroy(); return; }
  const acc = crypto.createHash('sha1').update(key + GUID).digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n\r\n');
  const c = { id: ++seq, sock, buf: Buffer.alloc(0), room: null, name: '', alive: true, cnt: 0, lastChat: 0, st: null };
  clients.set(c.id, c);
  sock.setNoDelay(true);
  sock.on('data', d => { c.buf = Buffer.concat([c.buf, d]); if (c.buf.length > 16384) return kill(c); parse(c); });
  sock.on('close', () => drop(c));
  sock.on('error', () => drop(c));
});

function frame(op, data) {
  const n = data.length; let h;
  if (n < 126) h = Buffer.from([128 | op, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 128 | op; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 128 | op; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, data]);
}
function send(c, obj, op = 1) {
  if (c.sock.destroyed) return;
  const data = Buffer.isBuffer(obj) ? obj : Buffer.from(JSON.stringify(obj));
  try { c.sock.write(frame(op, data)); } catch (e) {}
}
function kill(c) { try { c.sock.write(frame(8, Buffer.alloc(0))); } catch (e) {} c.sock.destroy(); drop(c); }

function parse(c) {
  for (;;) {
    const b = c.buf; if (b.length < 2) return;
    const fin = !!(b[0] & 128), op = b[0] & 15, masked = !!(b[1] & 128);
    let len = b[1] & 127, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
    if (!masked || len > 4096 || !fin || op === 0) return kill(c);
    if (b.length < off + 4 + len) return;
    const mask = b.slice(off, off + 4), pay = Buffer.alloc(len);
    for (let i = 0; i < len; i++) pay[i] = b[off + 4 + i] ^ mask[i & 3];
    c.buf = b.slice(off + 4 + len);
    if (op === 8) return kill(c);
    if (op === 9) { send(c, pay, 10); continue; }
    if (op === 10) { c.alive = true; continue; }
    if (op === 1) { if (++c.cnt > 60) return kill(c); try { onMsg(c, JSON.parse(pay.toString('utf8'))); } catch (e) {} }
  }
}

const clean = (s, n) => String(s == null ? '' : s).replace(/[\u0000-\u001f\u007f<>]/g, '').trim().slice(0, n);
const num = (v, lo, hi) => { v = +v; return Number.isFinite(v) ? Math.max(lo, Math.min(hi, v)) : lo; };
const inRoom = c => (rooms.get(c.room) || new Set());
function bcast(c, obj, includeSelf) { for (const id of inRoom(c)) { if (id === c.id && !includeSelf) continue; const o = clients.get(id); if (o) send(o, obj); } }
const pub = c => ({ id: c.id, slot: c.slot, name: c.name, x: c.st ? c.st.x : 0, z: c.st ? c.st.z : 8, y: c.st ? c.st.y : 0, h: c.st ? c.st.h : 0, f: c.st ? c.st.f : 0, n: c.st ? c.st.n : 0, m: c.st ? c.st.m : 0 });
function board(room) {
  const list = [...(rooms.get(room) || [])].map(id => clients.get(id)).filter(c => c && c.st)
    .map(c => ({ name: c.name, score: Math.round(c.st.m + 40 * c.st.n), n: c.st.n }))
    .sort((a, b) => b.score - a.score).slice(0, 10);
  return list;
}

function onMsg(c, m) {
  if (!m || typeof m !== 'object') return;
  if (m.t === 'join') {
    if (c.room) return;
    c.name = clean(m.name, 14) || ('لاعب' + c.id);
    const pin = String(m.pin || '').slice(0, 64), email = String(m.email || '').trim().toLowerCase().slice(0, 120);
    if (!pin) return send(c, { t: 'err', e: 'pin' });
    {
      if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email)) return send(c, { t: 'err', e: 'email' });
      if (pin.length < 6) return send(c, { t: 'err', e: 'pin' });
      let pr = profiles[email];
      if (m.mode === 'signup') { if (pr) return send(c, { t: 'err', e: 'exists' }) }
      else if (!pr) return send(c, { t: 'err', e: 'nouser' });
      if (!pr) { const salt = crypto.randomBytes(16).toString('hex'); pr = profiles[email] = { salt, ph: hpass(pin, salt), name: c.name, money: 500, food: 60, water: 60, birds: [], roofs: [] }; saveProfiles() }
      else if (pr.ph !== hpass(pin, pr.salt)) return send(c, { t: 'err', e: 'pin' });
      c.key = email; c.profile = pr;
      if (pr.name && !String(m.name || '').trim()) c.name = pr.name;
    }
    let want = String(m.room || 'auto'), r = null;
    if (/^w\d{1,5}$/.test(want) && +want.slice(1) >= 1 && +want.slice(1) <= MAX_WORLDS) {
      r = want; if ((rooms.get(r) || new Set()).size >= MAX_ROOM) return send(c, { t: 'err', e: 'full' });
    } else {
      let best = null, bc = -1;
      for (const [name, set] of rooms) if (name[0] === 'w' && set.size < MAX_ROOM && set.size > bc) { best = name; bc = set.size }
      if (!best) for (let k = 1; k <= MAX_WORLDS; k++) if (!rooms.has('w' + k)) { best = 'w' + k; break }
      if (!best) return send(c, { t: 'err', e: 'full' });
      r = best;
    }
    c.room = r; if (!rooms.has(r)) rooms.set(r, new Set());
    if (!slotsUsed.has(r)) slotsUsed.set(r, new Set());
    { const used = slotsUsed.get(r); let sl = 0; while (used.has(sl)) sl++; c.slot = sl; used.add(sl); }
    const others = [...rooms.get(r)].map(id => clients.get(id)).filter(Boolean).map(pub);
    rooms.get(r).add(c.id);
    send(c, { t: 'welcome', id: c.id, slot: c.slot, max: MAX_PLAYERS, room: r, players: others, board: board(r), roofs: [...roofsOf(r)], profile: (c.profile ? { money: c.profile.money, food: c.profile.food, water: c.profile.water, birds: c.profile.birds, roofs: c.profile.roofs } : null), market: [...mkt(r).values()].map(pubL) });
    bcast(c, { t: 'join', id: c.id, slot: c.slot, name: c.name });
    return;
  }
  if (!c.room) return;
  if (m.t === 's') {
    c.st = { x: num(m.x, -500, 500), z: num(m.z, -500, 500), y: num(m.y, -7, 7), h: num(m.h, -50, 500), f: Math.round(num(m.f, 0, 60)), n: Math.round(num(m.n, 0, 60)), m: Math.round(num(m.m, 0, 1e7)) };
    bcast(c, Object.assign({ t: 's', id: c.id }, c.st));
  } else if (m.t === 'mlist') {
    const p = m.p || {}, price = Math.round(+m.price);
    if (!(price >= 10 && price <= 1000000) || (p.kind !== 0 && p.kind !== 1) || (p.sx !== 'M' && p.sx !== 'F')) return;
    const M = mkt(c.room); if ([...M.values()].filter(l => l.sid === c.id).length >= 5) return;
    const l = { id: 'L' + (++lseq), sid: c.id, sname: c.name, kind: p.kind, sx: p.sx, nm: clean(p.nm, 14) || 'طير', stars: Math.max(1, Math.min(3, Math.round(+p.stars) || 1)), price };
    M.set(l.id, l); bcast(c, { t: 'mnew', l: pubL(l) }, true);
  } else if (m.t === 'mbuy') {
    const M = mkt(c.room), l = M.get(String(m.lid)); if (!l || l.sid === c.id) return;
    M.delete(l.id); bcast(c, { t: 'mgone', lid: l.id }, true);
    send(c, { t: 'mbought', l: pubL(l) });
    const sel = clients.get(l.sid); if (sel) send(sel, { t: 'msold', l: pubL(l) });
  } else if (m.t === 'munlist') {
    const M = mkt(c.room), l = M.get(String(m.lid)); if (!l || l.sid !== c.id) return;
    M.delete(l.id); bcast(c, { t: 'mgone', lid: l.id }, true); send(c, { t: 'mback', l: pubL(l) });
  } else if (m.t === 'save') {
    if (!c.profile) return;
    const pr = c.profile, n2 = (v, lo, hi) => Math.max(lo, Math.min(hi, Math.round(+v) || 0));
    pr.money = n2(m.money, 0, 1e9); pr.food = n2(m.food, 0, 100); pr.water = n2(m.water, 0, 100);
    pr.birds = (Array.isArray(m.birds) ? m.birds : []).slice(0, 60).filter(b => b && (b.kind === 0 || b.kind === 1) && (b.sx === 'M' || b.sx === 'F'))
      .map(b => ({ kind: b.kind, sx: b.sx, nm: clean(b.nm, 14) || 'طير', stars: Math.max(1, Math.min(3, Math.round(+b.stars) || 1)) }));
    pr.roofs = (Array.isArray(m.roofs) ? m.roofs : []).filter(n => Number.isInteger(n) && n >= 0 && n < 1000).slice(0, 200);
    saveProfiles();
  } else if (m.t === 'roof_take') {
    const R = roofsOf(c.room), id = +m.id, uid = c.profile ? 'acc:' + c.key : String(m.uid || ('c' + c.id)).slice(0, 40); if (!(id >= 0 && id < 1000)) return;
    if (c.profile && !c.profile.roofs.includes(id)) { c.profile.roofs.push(id); saveProfiles() }
    if (R.has(id) && R.get(id) !== uid) return send(c, { t: 'roof_busy', id });
    R.set(id, uid); bcast(c, { t: 'roof', id, occ: uid }, true); send(c, { t: 'roof_ok', id });
  } else if (m.t === 'roof_leave') {
    const R = roofsOf(c.room), id = +m.id; if (R.get(id) === c.id) { R.delete(id); bcast(c, { t: 'roof', id, occ: null }, true); }
  } else if (m.t === 'chat') {
    const now = Date.now(); if (now - c.lastChat < 800) return; c.lastChat = now;
    const text = clean(m.text, 120); if (!text) return;
    bcast(c, { t: 'chat', id: c.id, name: c.name, text });
  }
}

function drop(c) {
  if (!clients.has(c.id)) return;
  clients.delete(c.id);
  if (c.room && rooms.has(c.room)) {
    const M = mkt(c.room);
    for (const l of [...M.values()]) if (l.sid === c.id) { M.delete(l.id); for (const id of rooms.get(c.room)) { const o = clients.get(id); if (o && id !== c.id) send(o, { t: 'mgone', lid: l.id }); } }
    rooms.get(c.room).delete(c.id);
    if (slotsUsed.has(c.room)) slotsUsed.get(c.room).delete(c.slot);
    for (const id of rooms.get(c.room)) { const o = clients.get(id); if (o) send(o, { t: 'leave', id: c.id }); }
    if (!rooms.get(c.room).size) { rooms.delete(c.room); markets.delete(c.room); slotsUsed.delete(c.room); roofs.delete(c.room); }
  }
}

setInterval(() => { for (const c of clients.values()) c.cnt = 0; }, 1000);
setInterval(() => { for (const c of [...clients.values()]) { if (!c.alive) { kill(c); continue; } c.alive = false; send(c, Buffer.alloc(0), 9); } }, 20000);
setInterval(() => { for (const [r, set] of rooms) { const b = board(r); for (const id of set) { const o = clients.get(id); if (o) send(o, { t: 'board', list: b }); } } }, 5000);

if (require.main === module) server.listen(PORT, () => console.log('Pigeon server on port ' + PORT));
module.exports = { server };
