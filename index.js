const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const FILE = process.env.DATA_FILE || './data.json';
const AUDIO_DIR = process.env.AUDIO_DIR || './audio';
fs.mkdirSync(AUDIO_DIR, { recursive: true });

let db = { users: {}, messages: [] };
try { db = JSON.parse(fs.readFileSync(FILE, 'utf8')); } catch (e) {}
let dirty = false;
setInterval(() => {
  if (dirty) { fs.writeFileSync(FILE, JSON.stringify(db)); dirty = false; }
}, 2000);

const hash = (pw, salt) => crypto.scryptSync(pw, salt, 32).toString('hex');
const ID_RE = /^[a-zA-Z0-9-]{8,64}$/;
const audioPath = id => path.join(AUDIO_DIR, id);

const server = http.createServer((req, res) => { res.end('ok'); });
const wss = new WebSocketServer({ server, maxPayload: 3 * 1024 * 1024 });

const sockets = new Map(); // username -> Set<ws>
const send = (ws, o) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); };
const sendTo = (name, o) => (sockets.get(name) || new Set()).forEach(ws => send(ws, o));
const broadcast = o => sockets.forEach(set => set.forEach(ws => send(ws, o)));
const isOnline = name => (sockets.get(name) || new Set()).size > 0;

// ---- calls ----
const calls = new Map(); // name -> { peer, ws, state: 'ringing'|'active', timer }
function endCall(name, reason) {
  const c = calls.get(name);
  if (!c) return;
  const peer = c.peer;
  const pc = calls.get(peer);
  clearTimeout(c.timer);
  if (pc) clearTimeout(pc.timer);
  calls.delete(name);
  if (pc && pc.peer === name) calls.delete(peer);
  sendTo(peer, { type: 'call_end', reason });
}

wss.on('connection', ws => {
  let me = null;
  const attempts = { n: 0 };

  ws.on('message', (raw, isBinary) => {
    // binary = live call audio, forwarded to the other side
    if (isBinary) {
      if (!me) return;
      const c = calls.get(me);
      if (!c || c.state !== 'active') return;
      const pc = calls.get(c.peer);
      if (pc && pc.ws && pc.ws.readyState === 1) pc.ws.send(raw, { binary: true });
      return;
    }

    let m;
    try { m = JSON.parse(raw.toString()); } catch (e) { return; }

    if (!me) {
      if (m.type !== 'auth') return;
      if (++attempts.n > 5) return ws.close();
      const u = String(m.username || '').trim();
      const p = String(m.password || '');
      if (!/^[a-zA-Z0-9_]{3,20}$/.test(u))
        return send(ws, { type: 'auth_error', message: 'Имя: 3–20 символов, латиница, цифры, _' });
      if (p.length < 6)
        return send(ws, { type: 'auth_error', message: 'Пароль минимум 6 символов' });
      const rec = db.users[u];
      let isNew = false;
      if (!rec) {
        const salt = crypto.randomBytes(16).toString('hex');
        db.users[u] = { salt, hash: hash(p, salt) };
        dirty = true; isNew = true;
      } else {
        const a = Buffer.from(hash(p, rec.salt), 'hex');
        const b = Buffer.from(rec.hash, 'hex');
        if (a.length !== b.length || !crypto.timingSafeEqual(a, b))
          return send(ws, { type: 'auth_error', message: 'Неверный пароль' });
      }
      me = u;
      const wasOnline = isOnline(me);
      if (!sockets.has(me)) sockets.set(me, new Set());
      sockets.get(me).add(ws);
      send(ws, { type: 'auth_ok' });
      if (!wasOnline || isNew) broadcast({ type: 'presence', user: me, online: true });
      return;
    }

    switch (m.type) {
      case 'sync':
        send(ws, { type: 'history', messages: db.messages.filter(x => x.from === me || x.to === me) });
        send(ws, { type: 'users', users: Object.keys(db.users).map(name => ({ name, online: isOnline(name) })) });
        break;

      case 'send': {
        const to = String(m.to || '');
        const id = String(m.id || '');
        if (!db.users[to] || to === me || !ID_RE.test(id)) return;
        if (db.messages.some(x => x.id === id)) return;
        const kind = m.kind === 'voice' ? 'voice' : 'text';
        let text = '', dur = 0;
        if (kind === 'text') {
          text = String(m.text || '').slice(0, 4000);
          if (!text.trim()) return;
        } else {
          const a = String(m.audio || '');
          if (!a || a.length > 1500000 || !/^[A-Za-z0-9+/=]+$/.test(a)) return;
          dur = Math.min(Math.max(parseInt(m.dur) || 0, 0), 130000);
          fs.writeFileSync(audioPath(id), a);
        }
        const msg = { id, from: me, to, text, ts: Date.now(), kind, dur };
        db.messages.push(msg);
        if (db.messages.length > 100000) {
          const old = db.messages.shift();
          if (old.kind === 'voice') { try { fs.unlinkSync(audioPath(old.id)); } catch (e) {} }
        }
        dirty = true;
        const out = Object.assign({ type: 'message' }, msg);
        sendTo(me, out);
        sendTo(to, out);
        break;
      }

      case 'delete': {
        const id = String(m.id || '');
        const i = db.messages.findIndex(x => x.id === id && x.from === me);
        if (i < 0) return;
        const msg = db.messages.splice(i, 1)[0];
        dirty = true;
        if (msg.kind === 'voice') { try { fs.unlinkSync(audioPath(id)); } catch (e) {} }
        sendTo(msg.from, { type: 'deleted', id });
        sendTo(msg.to, { type: 'deleted', id });
        break;
      }

      case 'get_audio': {
        const id = String(m.id || '');
        if (!ID_RE.test(id)) return;
        const msg = db.messages.find(x => x.id === id && x.kind === 'voice' && (x.from === me || x.to === me));
        if (!msg || !fs.existsSync(audioPath(id))) return send(ws, { type: 'audio_missing', id });
        send(ws, { type: 'audio', id, data: fs.readFileSync(audioPath(id), 'utf8') });
        break;
      }

      case 'typing':
        sendTo(String(m.to || ''), { type: 'typing', from: me });
        break;

      case 'call': {
        const to = String(m.to || '');
        if (!db.users[to] || to === me || calls.has(me)) return;
        if (!isOnline(to)) return send(ws, { type: 'call_end', reason: 'offline' });
        if (calls.has(to)) return send(ws, { type: 'call_end', reason: 'busy' });
        const caller = me;
        const timer = setTimeout(() => {
          endCall(caller, 'timeout');
          sendTo(caller, { type: 'call_end', reason: 'timeout' });
        }, 30000);
        calls.set(me, { peer: to, ws, state: 'ringing', timer });
        calls.set(to, { peer: me, ws: null, state: 'ringing', timer });
        sendTo(to, { type: 'call_incoming', from: me });
        break;
      }

      case 'call_accept': {
        const c = calls.get(me);
        if (!c || c.state !== 'ringing' || c.ws) return;
        const pc = calls.get(c.peer);
        if (!pc) return;
        clearTimeout(c.timer);
        c.state = 'active'; pc.state = 'active';
        c.ws = ws;
        (sockets.get(me) || new Set()).forEach(s => { if (s !== ws) send(s, { type: 'call_end', reason: 'other' }); });
        send(pc.ws, { type: 'call_accepted' });
        break;
      }

      case 'call_end': {
        const c = calls.get(me);
        if (!c) return;
        const rejecting = c.state === 'ringing' && !c.ws;
        endCall(me, rejecting ? 'rejected' : 'ended');
        break;
      }
    }
  });

  ws.on('close', () => {
    if (!me) return;
    const c = calls.get(me);
    if (c && c.ws === ws) endCall(me, 'ended');
    const set = sockets.get(me);
    if (set) {
      set.delete(ws);
      if (set.size === 0) {
        sockets.delete(me);
        broadcast({ type: 'presence', user: me, online: false });
      }
    }
  });
  ws.on('error', () => {});
});

server.listen(PORT, () => console.log('Messenger server on :' + PORT));
