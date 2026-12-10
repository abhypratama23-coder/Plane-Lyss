/* PlaneLyss - server Mabar (tanpa dependensi, cukup Node.js 16+)
   Jalankan:  node server.js        (port default 8080, ganti dengan PORT=3000 node server.js)
   Letakkan planelyss.html di folder yang sama: game bisa dibuka di http://ALAMAT:PORT/ dan otomatis terhubung. */
const http = require('http'), crypto = require('crypto'), fs = require('fs'), path = require('path');
const PORT = +process.env.PORT || 8080;
const DB = path.join(__dirname, 'users.json');
let users = {};
try { users = JSON.parse(fs.readFileSync(DB, 'utf8')); } catch (e) {}
let dirty = false;
setInterval(() => { if (dirty) { dirty = false; try { fs.writeFileSync(DB, JSON.stringify(users)); } catch (e) {} } }, 15000);

const server = http.createServer((req, res) => {
  const u = req.url.split('?')[0];
  if (u === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
  if (u === '/' || u === '/index.html' || u === '/planelyss.html') {
    const f = path.join(__dirname, 'planelyss.html');
    if (fs.existsSync(f)) { res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' }); return fs.createReadStream(f).pipe(res); }
  }
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('PlaneLyss server berjalan. Pemain online: ' + clients.size + ', room: ' + rooms.size);
});

/* ---------- WebSocket minimal ---------- */
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const clients = new Map(); // sock -> client
const rooms = new Map();   // id -> room
let nextId = 1;

function frame(str) {
  const p = Buffer.from(str), n = p.length;
  let h;
  if (n < 126) h = Buffer.from([0x81, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x81; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x81; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, p]);
}
function send(c, obj) { if (c.sock.destroyed || !c.ready) return; try { c.sock.write(frame(JSON.stringify(obj))); } catch (e) {} }

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) { sock.destroy(); return; }
  const acc = crypto.createHash('sha1').update(key + GUID).digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n\r\n');
  const c = { sock, ready: true, uid: nextId++, id: '', name: 'Pemain', plane: 'lyss', liv: null, room: null, buf: Buffer.alloc(0), msgs: 0, t0: Date.now() };
  clients.set(sock, c);
  sock.setNoDelay(true);
  sock.on('data', d => {
    c.buf = Buffer.concat([c.buf, d]);
    if (c.buf.length > 600000) { sock.destroy(); return; }
    for (;;) {
      const b = c.buf; if (b.length < 2) break;
      const op = b[0] & 15, masked = !!(b[1] & 128); let len = b[1] & 127, off = 2;
      if (len === 126) { if (b.length < 4) break; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (b.length < 10) break; len = Number(b.readBigUInt64BE(2)); off = 10; }
      if (len > 400000) { sock.destroy(); return; }
      if (b.length < off + (masked ? 4 : 0) + len) break;
      let payload;
      if (masked) { const m = b.slice(off, off + 4); payload = Buffer.from(b.slice(off + 4, off + 4 + len)); for (let i = 0; i < len; i++) payload[i] ^= m[i & 3]; off += 4; }
      else payload = b.slice(off, off + len);
      c.buf = b.slice(off + len);
      if (op === 8) { sock.end(); return; }
      if (op === 9) { try { sock.write(Buffer.concat([Buffer.from([0x8a, payload.length]), payload])); } catch (e) {} continue; }
      if (op === 1) { let m; try { m = JSON.parse(payload.toString()); } catch (e) { continue; } handle(c, m); }
    }
  });
  const gone = () => { if (!clients.has(sock)) return; leave(c); clients.delete(sock); };
  sock.on('close', gone); sock.on('error', gone);
});

/* ---------- logika ---------- */
const clean = (s, n) => String(s == null ? '' : s).replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, n);
const roomInfo = r => ({ id: r.id, name: r.name, lock: !!r.code, n: r.members.size, max: r.max, host: r.host.name });
const players = r => [...r.members].map(m => ({ id: m.id, name: m.name, plane: m.plane, liv: m.liv, host: m === r.host }));
function toRoom(r, obj, except) { for (const m of r.members) if (m !== except) send(m, obj); }
function leave(c) {
  const r = c.room; if (!r) return; c.room = null; r.members.delete(c);
  if (!r.members.size) { rooms.delete(r.id); return; }
  if (r.host === c) { r.host = [...r.members][0]; }
  toRoom(r, { t: 'pleft', id: c.id, name: c.name, host: r.host.id });
}
function handle(c, m) {
  if (++c.msgs > 100000) return;
  switch (m.t) {
    case 'hello': {
      c.id = clean(m.id, 12) || String(c.uid); c.name = clean(m.name, 16) || 'Pemain'; c.plane = clean(m.plane, 12) || 'lyss'; c.liv = m.liv && typeof m.liv === 'object' ? { k: clean(m.liv.k, 8), c1: clean(m.liv.c1, 9), c2: clean(m.liv.c2, 9) } : null;
      users[c.id] = { name: c.name, seen: Date.now() }; dirty = true;
      send(c, { t: 'hello', ok: 1, online: clients.size }); break; }
    case 'plane': c.plane = clean(m.plane, 12) || c.plane; c.liv = m.liv && typeof m.liv === 'object' ? { k: clean(m.liv.k, 8), c1: clean(m.liv.c1, 9), c2: clean(m.liv.c2, 9) } : c.liv;
      if (c.room) toRoom(c.room, { t: 'pplane', id: c.id, plane: c.plane, liv: c.liv }, c); break;
    case 'rooms': send(c, { t: 'rooms', list: [...rooms.values()].map(roomInfo) }); break;
    case 'create': {
      leave(c);
      const name = clean(m.name, 24) || (c.name + ' room'), code = clean(m.code, 12), max = Math.max(2, Math.min(16, +m.max || 8));
      const r = { id: 'r' + Math.random().toString(36).slice(2, 8), name, code, max, host: c, members: new Set([c]), env: null };
      rooms.set(r.id, r); c.room = r;
      send(c, { t: 'joined', room: roomInfo(r), me: c.id, host: c.id, players: players(r), env: null }); break; }
    case 'join': {
      const r = rooms.get(clean(m.room, 16));
      if (!r) return send(c, { t: 'err', m: 'Room tidak ditemukan' });
      if (r.code && r.code !== clean(m.code, 12)) return send(c, { t: 'err', m: 'Kode room salah' });
      if (r.members.size >= r.max) return send(c, { t: 'err', m: 'Room penuh' });
      leave(c); r.members.add(c); c.room = r;
      send(c, { t: 'joined', room: roomInfo(r), me: c.id, host: r.host.id, players: players(r), env: r.env });
      toRoom(r, { t: 'pjoin', p: { id: c.id, name: c.name, plane: c.plane, liv: c.liv } }, c); break; }
    case 'leave': leave(c); send(c, { t: 'left' }); break;
    case 'st': if (c.room) { const o = { t: 'st', id: c.id }; for (const k of ['p', 'f', 'u', 'g', 'th', 'hp', 'fl', 'gr', 'w', 'x', 'h']) if (m[k] !== undefined) o[k] = m[k]; toRoom(c.room, o, c); } break;
    case 'chat': if (c.room) { const msg = clean(m.m, 200); if (msg) { const o = { t: 'chat', id: c.id, name: c.name, m: msg, ts: Date.now() }; toRoom(c.room, o); } } break;
    case 'voice': if (c.room && typeof m.d === 'string' && m.d.length < 30000) toRoom(c.room, { t: 'voice', id: c.id, d: m.d }, c); break;
    case 'env': if (c.room && c.room.host === c) { c.room.env = { hour: +m.hour || 0, weather: clean(m.weather, 10) }; toRoom(c.room, { t: 'env', env: c.room.env }, c); } break;
    case 'find': {
      const q = clean(m.q, 16).toLowerCase(); const out = [];
      if (q) { const online = new Set([...clients.values()].map(x => x.id)); for (const id in users) { if (id === c.id) continue; if (id === q || users[id].name.toLowerCase().includes(q)) { out.push({ id, name: users[id].name, online: online.has(id) }); if (out.length >= 12) break; } } }
      send(c, { t: 'found', list: out }); break; }
    case 'pres': {
      const want = Array.isArray(m.ids) ? m.ids.slice(0, 100).map(x => clean(x, 12)) : [];
      const on = new Set([...clients.values()].map(x => x.id)); send(c, { t: 'pres', on: want.filter(x => on.has(x)) }); break; }
  }
}
server.listen(PORT, () => console.log('PlaneLyss server aktif di port ' + PORT));
