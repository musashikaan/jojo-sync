// JoJo Sync - oda sunucusu
const http = require('http');
const { WebSocketServer } = require('ws');

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('JoJo Sync sunucusu calisiyor');
});

// Cikartmalar icin 2 MB yeter; daha buyuk mesajlar reddedilir
const wss = new WebSocketServer({ server, maxPayload: 2 * 1024 * 1024 });
const rooms = new Map();

function broadcast(sender, msg) {
  const set = rooms.get(sender.room);
  if (!set) return;
  const data = JSON.stringify(msg);
  for (const c of set) if (c !== sender && c.readyState === 1) c.send(data);
}

function leave(ws) {
  if (!ws.room) return;
  const set = rooms.get(ws.room);
  if (set) {
    set.delete(ws);
    // Ayni kisi yeniden baglandiysa "ayrildi" deme
    const stillHere = [...set].some((c) => c.clientId === ws.clientId);
    if (!ws.replaced && !stillHere) broadcast(ws, { type: 'peer-left', from: ws.name });
    if (set.size === 0) rooms.delete(ws.room);
  }
  ws.room = null;
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => (ws.isAlive = true));

  ws.on('message', (raw) => {
    ws.isAlive = true;
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m.type !== 'string') return;

    // Uygulama ici canli tutma mesaji: kimseye iletilmez
    if (m.type === 'ping') return;

    if (m.type === 'join') {
      leave(ws);
      ws.room = String(m.room || '').trim().toLowerCase().slice(0, 32);
      ws.name = String(m.from || 'biri').slice(0, 20);
      ws.clientId = String(m.id || ws.name).slice(0, 64);
      if (!ws.room) return;
      if (!rooms.has(ws.room)) rooms.set(ws.room, new Set());
      const set = rooms.get(ws.room);

      // Ayni cihazin kopmus eski baglantisini sessizce kapat
      for (const c of set) {
        if (c.clientId === ws.clientId) {
          c.replaced = true;
          set.delete(c);
          try { c.terminate(); } catch {}
        }
      }

      set.add(ws);
      ws.send(JSON.stringify({ type: 'joined', count: set.size }));
      broadcast(ws, { type: 'peer-joined', from: ws.name });
      return;
    }

    if (!ws.room) return;
    m.from = ws.name;
    broadcast(ws, m);
  });

  ws.on('close', () => leave(ws));
  ws.on('error', () => {});
});

// Kopan baglantilari temizle
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

const PORT = process.env.PORT || 8080;
server.listen(PORT, () => console.log('JoJo Sync port ' + PORT));
