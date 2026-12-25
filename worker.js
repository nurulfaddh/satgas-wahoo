/* Satgas Wahoo on Cloudflare Workers: serves the game page and passes live positions and chat between friends in the same room.
   Nothing is saved: when everybody leaves a room, it is gone. */
import page from './index.html';
const MAX_PEOPLE = 24, MAX_MSG = 16384;

export default {
  async fetch(q, env) {
    const u = new URL(q.url);
    if (u.pathname === '/live') {
      const code = (u.searchParams.get('room') || '').toUpperCase(), secret = u.searchParams.get('key') || '';
      if ((q.headers.get('Upgrade') || '').toLowerCase() !== 'websocket' || !/^[A-Z0-9]{4,12}$/.test(code) || !/^[a-z0-9]{16,40}$/.test(secret)) return new Response('Bad request', { status: 400 });
      let host = ''; try { host = new URL(q.headers.get('Origin')).host; } catch (e) {}
      if (host !== u.host) return new Response('Forbidden', { status: 403 });
      return env.ROOM.get(env.ROOM.idFromName(code)).fetch(q);
    }
    if (u.pathname === '/robots.txt') return new Response('User-agent: *\nDisallow: /');
    if (u.pathname !== '/' && u.pathname !== '/index.html') return new Response('Not found', { status: 404 });
    return new Response(page, { headers: { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache', 'x-robots-tag': 'noindex', 'referrer-policy': 'no-referrer', 'x-content-type-options': 'nosniff' } });
  }
};

/* one of these exists for each room code */
export class Room {
  constructor() { this.people = new Map(); this.timer = null; }
  async fetch(q) {
    const secret = new URL(q.url).searchParams.get('key');
    const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(secret));
    const id = [...new Uint8Array(hash)].slice(0, 8).map(b => b.toString(16).padStart(2, '0')).join('');
    const old = this.people.get(id);
    if (!old && this.people.size >= MAX_PEOPLE) return new Response('Room is full', { status: 503 });
    const [client, s] = Object.values(new WebSocketPair());
    s.accept();
    const me = { id, s, state: {}, patch: null, seen: Date.now(), sec: 0, n: 0, gone: false };
    if (old) { old.gone = true; try { old.s.close(1000); } catch (e) {} }
    this.people.set(id, me);
    s.addEventListener('message', e => this.hear(me, e.data));
    s.addEventListener('close', () => this.bye(me));
    s.addEventListener('error', () => this.bye(me));
    this.say(me, JSON.stringify({ me: id, a: [...this.people.values()].filter(o => o !== me).map(o => [o.id, o.state]) }));
    return new Response(null, { status: 101, webSocket: client });
  }
  say(o, text) { try { o.s.send(text); } catch (e) { this.bye(o); } }
  bye(me) {
    if (me.gone) return; me.gone = true;
    try { me.s.close(1000); } catch (e) {}
    if (this.people.get(me.id) !== me) return;
    this.people.delete(me.id);
    const t = JSON.stringify({ a: [[me.id, null]] });
    for (const o of [...this.people.values()]) this.say(o, t);
  }
  hear(me, text) {
    if (me.gone) return;
    if (typeof text !== 'string' || text.length > MAX_MSG) return this.bye(me);
    const now = Date.now(), sec = Math.floor(now / 1000); me.seen = now;
    if (me.sec !== sec) { me.sec = sec; me.n = 0; }
    if (++me.n > 60) return; // too many messages this second
    let m; try { m = JSON.parse(text); } catch (e) { return; }
    if (!m || typeof m !== 'object' || Array.isArray(m)) return;
    const next = { ...me.state }, patch = { ...me.patch };
    for (const k of Object.keys(m).slice(0, 60)) {
      if (!/^[a-z][a-z0-9]{0,11}$/i.test(k)) continue;
      if (m[k] === null) delete next[k]; else next[k] = m[k];
      patch[k] = m[k];
    }
    if (JSON.stringify(next).length > 8192) return;
    me.state = next; me.patch = patch;
    /* everything that changed goes out together, about 14 times a second */
    if (!this.timer) this.timer = setTimeout(() => this.share(), 70);
  }
  share() {
    this.timer = null;
    const now = Date.now(), ch = [];
    for (const o of [...this.people.values()]) { if (now - o.seen > 90000) this.bye(o); else if (o.patch) { ch.push([o.id, o.patch]); o.patch = null; } }
    let all;
    for (const o of [...this.people.values()]) {
      const rest = ch.filter(c => c[0] !== o.id);
      if (rest.length) this.say(o, rest.length === ch.length ? (all ||= JSON.stringify({ a: ch })) : JSON.stringify({ a: rest }));
    }
  }
}
