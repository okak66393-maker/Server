const http = require('http');
const fs = require('fs');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const FILE = process.env.DATA_FILE || './data.json';

let db = { users: {}, messages: [] };
try { db = JSON.parse(fs.readFileSync(FILE, 'utf8')); } catch (e) {}
let dirty = false;
setInterval(() => {
  if (dirty) { fs.writeFileSync(FILE, JSON.stringify(db)); dirty = false; }
}, 2000);

const hash = (pw, salt) => crypto.scryptSync(pw, salt, 32).toString('hex');

const server = http.createServer((req, res) => { res.end('ok'); });
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });

const sockets = new Map();
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const sendTo = (name, o) => (sockets.get(name) || new Set()).forEach(ws => send(ws, o));
const broadcast = o => sockets.forEach(set => set.forEach(ws => send(ws, o)));
const isOnline = name => (sockets.get(name) || new Set()).size > 0;

wss.on('connection', ws => {
  let me = null;
  const attempts = { n: 0 };

  ws.on('message', raw => {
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

    if (m.type === 'sync') {
      send(ws, {
        type: 'history',
        messages: db.messages.filter(x => x.from === me || x.to === me)
      });
      send(ws, {
        type: 'users',
        users: Object.keys(db.users).map(name => ({ name, online: isOnline(name) }))
      });
    } else if (m.type === 'send') {
      const to = String(m.to || '');
      const text = String(m.text || '').slice(0, 4000);
      if (!db.users[to] || to === me || !text.trim()) return;
      const msg = {
        id: String(m.id || crypto.randomUUID()).slice(0, 64),
        from: me, to, text, ts: Date.now()
      };
      db.messages.push(msg);
      if (db.messages.length > 100000) db.messages.shift();
      dirty = true;
      const out = Object.assign({ type: 'message' }, msg);
      sendTo(me, out);
      sendTo(to, out);
    } else if (m.type === 'typing') {
      sendTo(String(m.to || ''), { type: 'typing', from: me });
    }
  });

  ws.on('close', () => {
    if (!me) return;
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
