// سيرفر أونلاين حقيقي (Relay) للعبة — WebSocket بسيط بدون قاعدة بيانات خارجية.
//
// الفكرة: كل جهاز (Host أو Guest) بيفتح اتصال WebSocket واحد ثابت مع هاد السيرفر
// ويضل مفتوح طول المباراة. السيرفر بس "يوصل" الرسائل بين الاثنين (Host <-> Guest)
// فوراً لحظة ما توصله (Push حقيقي)، بدون أي Polling ولا تأخير 0.12 ثانية متل قبل.
// هاد بيقلل اللاق بشكل كبير جداً مقارنة بـ Firebase REST polling.
//
// ما في تخزين دائم (كل شي بالذاكرة RAM) — إذا السيرفر أعاد التشغيل، الغرف الحالية
// بتضيع (متوقع لسيرفر Relay بسيط، مش قاعدة بيانات).
//
// التشغيل محلياً: npm install && node server.js
// (بيسمع على PORT من متغير البيئة، أو 8080 افتراضياً)

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;

// --- HTTP بسيط بس لل health check (لازم لمعظم منصات الاستضافة المجانية) ---
const httpServer = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Football2D relay server is running.\n');
});

const wss = new WebSocketServer({ server: httpServer });

// code -> { host: ws|null, guest: ws|null, lastActivity: number }
const rooms = new Map();
// ws بانتظار خصم عشوائي (Quick Match) — واحد بس بأي لحظة
let quickWaiting = null;

function makeCode() {
  let code;
  do {
    code = String(Math.floor(1000 + Math.random() * 9000));
  } while (rooms.has(code));
  return code;
}

function send(ws, obj) {
  if (ws && ws.readyState === ws.OPEN) {
    try { ws.send(JSON.stringify(obj)); } catch (e) { /* ignore */ }
  }
}

function peerOf(ws) {
  const room = rooms.get(ws.roomCode);
  if (!room) return null;
  return ws.role === 'host' ? room.guest : room.host;
}

function cleanupConnection(ws, notifyPeer = true) {
  const code = ws.roomCode;
  if (!code) return;
  const room = rooms.get(code);
  if (room) {
    if (notifyPeer) send(peerOf(ws), { type: 'peer_left' });
    rooms.delete(code);
  }
  if (quickWaiting === ws) quickWaiting = null;
  ws.roomCode = null;
  ws.role = null;
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (e) { return; }
    if (!msg || typeof msg.type !== 'string') return;

    switch (msg.type) {
      case 'host': {
        cleanupConnection(ws, false);
        const code = makeCode();
        rooms.set(code, { host: ws, guest: null, lastActivity: Date.now() });
        ws.roomCode = code;
        ws.role = 'host';
        send(ws, { type: 'room_created', code });
        break;
      }

      case 'join': {
        const code = String(msg.code || '').trim();
        const room = rooms.get(code);
        if (!room) {
          send(ws, { type: 'join_result', success: false, message: 'ما في غرفة بهاد الرمز' });
          return;
        }
        if (room.guest) {
          send(ws, { type: 'join_result', success: false, message: 'الغرفة معبأة (فيها لاعبين اثنين)' });
          return;
        }
        room.guest = ws;
        room.lastActivity = Date.now();
        ws.roomCode = code;
        ws.role = 'guest';
        send(ws, { type: 'join_result', success: true, code });
        send(room.host, { type: 'guest_joined' });
        break;
      }

      case 'quick_match': {
        if (quickWaiting && quickWaiting.readyState === quickWaiting.OPEN && quickWaiting !== ws) {
          const hostWs = quickWaiting;
          quickWaiting = null;
          const code = makeCode();
          rooms.set(code, { host: hostWs, guest: ws, lastActivity: Date.now() });
          hostWs.roomCode = code;
          hostWs.role = 'host';
          ws.roomCode = code;
          ws.role = 'guest';
          send(hostWs, { type: 'room_created', code });
          send(hostWs, { type: 'guest_joined' });
          send(ws, { type: 'join_result', success: true, code });
        } else {
          quickWaiting = ws;
        }
        break;
      }

      case 'cancel_quick_match': {
        if (quickWaiting === ws) quickWaiting = null;
        cleanupConnection(ws, false);
        break;
      }

      case 'leave': {
        cleanupConnection(ws, true);
        break;
      }

      case 'host_state':
      case 'guest_input': {
        const room = rooms.get(ws.roomCode);
        if (!room) return;
        room.lastActivity = Date.now();
        send(peerOf(ws), { type: msg.type, data: msg.data });
        break;
      }

      // دردشة داخل المباراة: بس نمرّر النص للطرف التاني بنفس الغرفة (بدون تخزين).
      case 'chat': {
        const room = rooms.get(ws.roomCode);
        if (!room) return;
        room.lastActivity = Date.now();
        const text = String(msg.text || '').slice(0, 200); // حد أقصى لطول الرسالة منعاً لإساءة الاستخدام
        if (!text.trim()) return;
        send(peerOf(ws), { type: 'chat', from: ws.role, text });
        break;
      }

      default:
        break;
    }
  });

  ws.on('close', () => cleanupConnection(ws, true));
  ws.on('error', () => cleanupConnection(ws, true));
});

// --- ping/pong دوري حتى نكتشف الاتصالات الميتة ونسكّرها ---
const HEARTBEAT_MS = 20000;
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      cleanupConnection(ws, true);
      return ws.terminate();
    }
    ws.isAlive = false;
    ws.ping();
  });
}, HEARTBEAT_MS);

// --- تنظيف الغرف القديمة اللي ما فيها أي نشاط (تسرّب ذاكرة لو تراكمت) ---
const ROOM_STALE_MS = 30 * 60 * 1000; // 30 دقيقة بدون أي رسالة
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms.entries()) {
    if (now - room.lastActivity > ROOM_STALE_MS) {
      send(room.host, { type: 'peer_left' });
      send(room.guest, { type: 'peer_left' });
      rooms.delete(code);
    }
  }
}, 5 * 60 * 1000);

httpServer.listen(PORT, () => {
  console.log(`Football2D relay server listening on port ${PORT}`);
});

// --- منع النوم (Keep-Alive): استضافات مجانية متل Render بتنيّم السيرفر بعد
// ~15 دقيقة بدون طلبات وارده، وبعدين الاتصال التالي بياخد 30-60 ثانية "يصحى"
// (هاد أكبر سبب لحسّ اللاق المفاجئ عند أول اتصال). هون منبعت لحالنا طلب HTTP
// كل ~10 دقايق حتى نضل "نشيطين" بنظر الاستضافة. RENDER_EXTERNAL_URL بتنحط
// تلقائياً من Render نفسه بمتغيرات البيئة، فما في داعي نحطها يدوياً.
const SELF_URL = process.env.RENDER_EXTERNAL_URL || '';
if (SELF_URL) {
  setInterval(() => {
    http.get(SELF_URL, (res) => { res.resume(); }).on('error', () => { /* تجاهل */ });
  }, 10 * 60 * 1000);
}
