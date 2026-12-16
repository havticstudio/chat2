const express = require('express');
const app = express();
const http = require('http').createServer(app);
const io = require('socket.io')(http, { maxHttpBufferSize: 8e6 });
app.use(express.static(__dirname + '/public'));

let waiting = null;
const reports = new Map(); // ip -> { by:Set, until }
const ipOf = s => s.handshake.headers['cf-connecting-ip'] ||
  (s.handshake.headers['x-forwarded-for'] || '').split(',')[0].trim() || s.handshake.address;
const count = () => io.emit('online', io.engine.clientsCount);

function leave(s) {
  if (waiting === s) waiting = null;
  const p = s.partner;
  if (p) { s.partner = p.partner = null; p.emit('left'); }
}
function find(s) {
  leave(s);
  if (waiting && waiting.connected) {
    const p = waiting; waiting = null;
    s.partner = p; p.partner = s;
    s.emit('matched'); p.emit('matched');
  } else { waiting = s; s.emit('waiting'); }
}

io.on('connection', s => {
  const ip = ipOf(s);
  if ((reports.get(ip)?.until || 0) > Date.now()) { s.emit('banned'); return s.disconnect(); }
  count();
  let hits = [];
  const allowed = () => {
    const now = Date.now();
    hits = hits.filter(t => now - t < 10000);
    hits.push(now);
    return hits.length <= 15;
  };
  s.on('find', () => find(s));
  s.on('stop', () => leave(s));
  s.on('text', t => {
    if (s.partner && typeof t === 'string' && allowed()) s.partner.emit('text', t.slice(0, 2000));
  });
  s.on('media', m => {
    if (!s.partner || !allowed() || !Buffer.isBuffer(m?.data)) return;
    const type = String(m.type);
    if (!/^(image\/(jpeg|png|gif|webp)|video\/|audio\/)/.test(type)) return;
    s.partner.emit('media', { type, data: m.data }); // relayed, never saved
  });
  s.on('report', () => {
    const p = s.partner;
    if (!p) return;
    const key = ipOf(p), r = reports.get(key) || { by: new Set(), until: 0 };
    r.by.add(ip);
    console.log('REPORT', new Date().toISOString(), key, 'by', ip);
    leave(s);
    if (r.by.size >= 3) { r.until = Date.now() + 864e5; p.emit('banned'); p.disconnect(); }
    reports.set(key, r);
  });
  s.on('disconnect', () => { leave(s); count(); });
});
http.listen(process.env.PORT || 3000, () => console.log('Running on port ' + (process.env.PORT || 3000)));
