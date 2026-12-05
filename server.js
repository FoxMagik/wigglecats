const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = parseInt(process.env.PORT || '8080', 10);
const HOST = process.env.HOST || '0.0.0.0';
const HTML_PATH = path.join(__dirname, 'wigglecats.html');

// Room state (in memory while server is running)
// roomName -> { clients: Set, players: Map, cats: Map, builds: Array, chat: Array }
const rooms = new Map();

function sanitizeRoom(raw) {
    const cleaned = String(raw || 'default-meadow')
        .trim()
        .toLowerCase()
        .replace(/[^a-z0-9-_]/g, '-')
        .slice(0, 48);
    return cleaned || 'default-meadow';
}

function getRoom(roomName) {
    if (!rooms.has(roomName)) {
        rooms.set(roomName, {
            clients: new Set(),
            players: new Map(),
            cats: new Map(),
            builds: [],
            chat: []
        });
    }
    return rooms.get(roomName);
}

function safeSend(ws, payloadStr) {
    if (ws.readyState === WebSocket.OPEN) {
        ws.send(payloadStr);
    }
}

function broadcast(room, msgObj, excludeWs = null) {
    const raw = JSON.stringify(msgObj);
    for (const client of room.clients) {
        if (client !== excludeWs) {
            safeSend(client, raw);
        }
    }
}

function playersObject(room) {
    const obj = {};
    for (const [uid, data] of room.players.entries()) {
        obj[uid] = data;
    }
    return obj;
}

function leaveCurrentRoom(ws) {
    if (!ws.roomName) return;
    const room = rooms.get(ws.roomName);
    ws.roomName = null;
    if (!room) return;

    room.clients.delete(ws);
    if (room.players.delete(ws.uid)) {
        broadcast(room, { type: 'players', players: playersObject(room) });
    }
}

// --- HTTP SERVER ---
const server = http.createServer((req, res) => {
    const urlPath = (req.url || '/').split('?')[0];

    if (urlPath === '/' || urlPath === '/wigglecats.html' || urlPath === '/index.html') {
        fs.readFile(HTML_PATH, (err, content) => {
            if (err) {
                res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
                res.end('Failed to load wigglecats.html');
                return;
            }
            res.writeHead(200, {
                'Content-Type': 'text/html; charset=utf-8',
                'Cache-Control': 'no-cache'
            });
            res.end(content);
        });
        return;
    }

    if (urlPath === '/favicon.ico') {
        res.writeHead(204);
        res.end();
        return;
    }

    if (urlPath === '/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
        return;
    }

    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Not found');
});

// --- WEBSOCKET MULTIPLAYER SERVER ---
const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws) => {
    ws.uid = 'p_' + crypto.randomUUID().slice(0, 12);
    ws.roomName = null;
    ws.isAlive = true;

    ws.on('pong', () => {
        ws.isAlive = true;
    });

    safeSend(ws, JSON.stringify({ type: 'welcome', uid: ws.uid }));

    ws.on('message', (rawBuf) => {
        let msg;
        try {
            msg = JSON.parse(rawBuf.toString());
        } catch {
            return;
        }
        if (!msg || typeof msg !== 'object') return;

        if (msg.type === 'join') {
            leaveCurrentRoom(ws);
            const roomName = sanitizeRoom(msg.room);
            const room = getRoom(roomName);
            ws.roomName = roomName;
            room.clients.add(ws);

            const playerName = String(msg.name || 'Friend').trim().slice(0, 32) || 'Friend';
            room.players.set(ws.uid, {
                uid: ws.uid,
                name: playerName,
                x: Number(msg.x) || 0,
                z: Number(msg.z) || 10,
                rotY: Number(msg.rotY) || 0,
                isMoving: false
            });

            // Send full room snapshot to the joining player
            safeSend(ws, JSON.stringify({
                type: 'room_state',
                room: roomName,
                players: playersObject(room),
                cats: Array.from(room.cats.values()),
                builds: room.builds,
                chat: room.chat
            }));

            // Notify everyone else in the room
            broadcast(room, { type: 'players', players: playersObject(room) }, ws);
            return;
        }

        if (!ws.roomName) return;
        const room = rooms.get(ws.roomName);
        if (!room) return;

        if (msg.type === 'player_sync' && msg.data) {
            const d = msg.data;
            const prev = room.players.get(ws.uid) || {};
            room.players.set(ws.uid, {
                uid: ws.uid,
                name: String(d.name || prev.name || 'Friend').trim().slice(0, 32) || 'Friend',
                x: Number.isFinite(d.x) ? d.x : (prev.x || 0),
                z: Number.isFinite(d.z) ? d.z : (prev.z || 10),
                rotY: Number.isFinite(d.rotY) ? d.rotY : (prev.rotY || 0),
                isMoving: !!d.isMoving
            });
            broadcast(room, { type: 'players', players: playersObject(room) }, ws);
        } else if (msg.type === 'publish_cat' && msg.cat && msg.cat.id) {
            const cat = {
                ...msg.cat,
                id: String(msg.cat.id).slice(0, 64),
                name: String(msg.cat.name || 'Wiggly').trim().slice(0, 32) || 'Wiggly'
            };
            room.cats.set(cat.id, cat);
            broadcast(room, { type: 'cats', cats: Array.from(room.cats.values()) });
        } else if (msg.type === 'publish_build' && msg.build) {
            const b = msg.build;
            if (b.type !== 'tree' && b.type !== 'house' && b.type !== 'piece') return;
            const entry = {
                id: 'b_' + crypto.randomUUID().slice(0, 12),
                type: b.type,
                x: Number(b.x) || 0,
                z: Number(b.z) || 0
            };
            if (b.type === 'house') {
                entry.wallColor = String(b.wallColor || '#cbd5e1').slice(0, 20);
                entry.roofColor = String(b.roofColor || '#e11d48').slice(0, 20);
                entry.scale = Math.max(0.5, Math.min(3, Number(b.scale) || 1));
            } else if (b.type === 'piece') {
                const allowedPieces = ['tile', 'wall', 'window', 'roof'];
                if (!allowedPieces.includes(b.pieceType)) return;
                entry.pieceType = b.pieceType;
                entry.rotIndex = ((parseInt(b.rotIndex, 10) || 0) % 4 + 4) % 4;
                entry.colorHex = String(b.colorHex || '#e2e8f0').slice(0, 20);
            }
            room.builds.push(entry);
            broadcast(room, { type: 'builds', builds: room.builds });
        } else if (msg.type === 'publish_chat') {
            const text = String(msg.text || '').trim().slice(0, 500);
            if (!text) return;
            const sender = String(msg.sender || 'Player').trim().slice(0, 32) || 'Player';
            room.chat.push({
                id: 'm_' + crypto.randomUUID().slice(0, 12),
                sender,
                text,
                uid: ws.uid,
                ts: Date.now()
            });
            if (room.chat.length > 100) {
                room.chat.splice(0, room.chat.length - 100);
            }
            broadcast(room, { type: 'chat', messages: room.chat });
        }
    });

    ws.on('close', () => {
        leaveCurrentRoom(ws);
    });

    ws.on('error', () => {
        leaveCurrentRoom(ws);
    });
});

// Prune dead connections every 20s
const heartbeat = setInterval(() => {
    for (const ws of wss.clients) {
        if (!ws.isAlive) {
            ws.terminate();
            continue;
        }
        ws.isAlive = false;
        ws.ping();
    }
}, 20000);

wss.on('close', () => clearInterval(heartbeat));

server.listen(PORT, HOST, () => {
    console.log(`Wigglecats multiplayer server listening on ${HOST}:${PORT}`);
    console.log(`  Local:     http://localhost:${PORT}/`);
    const nets = os.networkInterfaces();
    for (const [name, addrs] of Object.entries(nets)) {
        for (const addr of addrs || []) {
            if (addr.family === 'IPv4' && !addr.internal) {
                const label = name.includes('tailscale') ? 'Tailscale' : `LAN (${name})`;
                console.log(`  ${label.padEnd(10)} http://${addr.address}:${PORT}/`);
            }
        }
    }
});
