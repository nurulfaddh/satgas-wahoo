/* Satgas Wahoo: serves the game page and passes live positions and chat between friends in the same room.
   No packages needed. Nothing is saved: when everybody leaves a room, it is gone. */
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), zlib = require('zlib');
const PORT = process.env.PORT || 3000, MAX_PEOPLE = 24, MAX_ROOMS = 300, MAX_MSG = 16384;
const page = fs.readFileSync(path.join(__dirname, 'index.html')), packed = zlib.gzipSync(page), tag = '"' + crypto.createHash('sha1').update(page).digest('hex') + '"';
const rooms = new Map(); // code -> Map(id -> person)

const server = http.createServer((q, r) => {
  const p = (q.url || '/').split('?')[0];
  if (p === '/health') { r.writeHead(200, { 'content-type': 'text/plain' }); return r.end('ok'); }
  if (p === '/robots.txt') { r.writeHead(200, { 'content-type': 'text/plain' }); return r.end('User-agent: *\nDisallow: /'); }
  if (p !== '/' && p !== '/index.html') { r.writeHead(404, { 'content-type': 'text/plain' }); return r.end('Not found'); }
  if (q.headers['if-none-match'] === tag) { r.writeHead(304); return r.end(); }
  const gz = /\bgzip\b/.test(q.headers['accept-encoding'] || '');
  r.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache', etag: tag, vary: 'accept-encoding', 'x-robots-tag': 'noindex', 'referrer-policy': 'no-referrer', 'x-content-type-options': 'nosniff', ...(gz ? { 'content-encoding': 'gzip' } : {}) });
  r.end(q.method === 'HEAD' ? undefined : gz ? packed : page);
});

/* ---- a small WebSocket server ---- */
function frame(op, data) {
  const b = Buffer.isBuffer(data) ? data : Buffer.from(data), n = b.length;
  const h = n < 126 ? Buffer.from([128 | op, n]) : n < 65536 ? Buffer.from([128 | op, 126, n >> 8, n & 255]) : (() => { const x = Buffer.alloc(10); x[0] = 128 | op; x[1] = 127; x.writeUInt32BE(n, 6); return x; })();
  return Buffer.concat([h, b]);
}
server.on('upgrade', (q, s) => {
  const no = c => { s.end('HTTP/1.1 ' + c + '\r\nConnection: close\r\n\r\n'); };
  s.on('error', () => s.destroy());
  let u; try { u = new URL(q.url, 'http://x'); } catch (e) { return no('400 Bad Request'); }
  const code = (u.searchParams.get('room') || '').toUpperCase(), secret = u.searchParams.get('key') || '', key = q.headers['sec-websocket-key'];
  if (u.pathname !== '/live' || !key || !/^[A-Z0-9]{4,12}$/.test(code) || !/^[a-z0-9]{16,40}$/.test(secret)) return no('400 Bad Request');
  let host = ''; try { host = new URL(q.headers.origin).host; } catch (e) {}
  if (host !== q.headers.host) return no('403 Forbidden');
  let room = rooms.get(code);
  if (!room) { if (rooms.size >= MAX_ROOMS) return no('503 Service Unavailable'); rooms.set(code, room = new Map()); }
  const id = crypto.createHash('sha256').update(secret).digest('hex').slice(0, 16), old = room.get(id);
  if (!old && room.size >= MAX_PEOPLE) return no('503 Service Unavailable');
  s.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64') + '\r\n\r\n');
  s.setNoDelay(true); s.setTimeout(0);
  const me = { id, s, state: {}, patch: null, alive: true, left: 60, gone: false };
  if (old) { old.gone = true; old.s.destroy(); }
  room.set(id, me);
  s.write(frame(1, JSON.stringify({ me: id, a: [...room.values()].filter(o => o !== me).map(o => [o.id, o.state]) })));
  const bye = () => { if (me.gone) return; me.gone = true; if (room.get(id) === me) { room.delete(id); const f = frame(1, JSON.stringify({ a: [[id, null]] })); for (const o of room.values()) o.s.write(f); if (!room.size && rooms.get(code) === room) rooms.delete(code); } s.destroy(); };
  s.on('close', bye); s.on('error', bye); s.on('end', bye);
  let buf = Buffer.alloc(0), parts = [], size = 0;
  s.on('data', d => {
    buf = buf.length ? Buffer.concat([buf, d]) : d;
    while (buf.length >= 2) {
      const fin = buf[0] & 128, op = buf[0] & 15; let n = buf[1] & 127, at = 2;
      if (!(buf[1] & 128)) return bye();
      if (n === 126) { if (buf.length < 4) return; n = buf.readUInt16BE(2); at = 4; } else if (n === 127) return bye();
      if (n + size > MAX_MSG) return bye();
      if (buf.length < at + 4 + n) return;
      const mask = buf.subarray(at, at + 4), body = Buffer.from(buf.subarray(at + 4, at + 4 + n)); for (let i = 0; i < n; i++) body[i] ^= mask[i & 3];
      buf = buf.subarray(at + 4 + n); me.alive = true;
      if (op === 8) { s.write(frame(8, body.subarray(0, 2))); return bye(); }
      if (op === 9) { s.write(frame(10, body)); continue; }
      if (op === 10) continue;
      parts.push(body); size += n; if (!fin) continue;
      const text = Buffer.concat(parts).toString(); parts = []; size = 0;
      if (--me.left < 0) continue; // too many messages this second
      let m; try { m = JSON.parse(text); } catch (e) { continue; }
      if (!m || typeof m !== 'object' || Array.isArray(m)) continue;
      const next = { ...me.state }; for (const k of Object.keys(m).slice(0, 60)) { if (!/^[a-z][a-z0-9]{0,11}$/i.test(k)) continue; if (m[k] === null) delete next[k]; else next[k] = m[k]; (me.patch ||= {})[k] = m[k]; }
      if (JSON.stringify(next).length > 8192) { me.patch = null; continue; }
      me.state = next;
    }
  });
});
/* everything that changed goes out together, about 14 times a second */
setInterval(() => { for (const room of rooms.values()) { const ch = []; for (const o of room.values()) if (o.patch) { ch.push([o.id, o.patch]); o.patch = null; } if (!ch.length) continue; let all; for (const o of room.values()) { const rest = ch.filter(c => c[0] !== o.id); if (!rest.length || o.s.writableLength > 262144) continue; o.s.write(rest.length === ch.length ? (all ||= frame(1, JSON.stringify({ a: ch }))) : frame(1, JSON.stringify({ a: rest }))); } } }, 70);
setInterval(() => { for (const room of rooms.values()) for (const o of room.values()) o.left = 60; }, 1000);
setInterval(() => { for (const room of rooms.values()) for (const o of [...room.values()]) { if (!o.alive) { o.s.destroy(); continue; } o.alive = false; o.s.write(frame(9, '')); } }, 20000);
server.listen(PORT, '0.0.0.0', () => console.log('Satgas Wahoo is running on port ' + PORT));
