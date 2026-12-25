const http = require('http');
const crypto = require('crypto');
const { URL } = require('url');

const PORT = process.env.PORT || 3000;
const WS_MAGIC = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

// rooms: Map<roomId, { cams: Map<camKey, CamClient>, viewers: Set<ViewerClient> }>
const rooms = new Map();

function getRoom(roomId) {
  let r = rooms.get(roomId);
  if (!r) {
    r = { cams: new Map(), viewers: new Set() };
    rooms.set(roomId, r);
  }
  return r;
}

function encodeWsFrame(opcode, payloadBuf) {
  const len = payloadBuf.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x80 | opcode;
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeUInt32BE(0, 2);
    header.writeUInt32BE(len, 6);
  }
  return Buffer.concat([header, payloadBuf]);
}

function sendText(socket, text) {
  if (!socket || socket.destroyed || !socket.writable) return;
  try {
    socket.write(encodeWsFrame(0x1, Buffer.from(text, 'utf8')));
  } catch (_) {}
}

function sendBinary(socket, buf) {
  if (!socket || socket.destroyed || !socket.writable) return;
  try {
    socket.write(encodeWsFrame(0x2, buf));
  } catch (_) {}
}

function broadcastRoomCams(roomId) {
  const room = rooms.get(roomId);
  if (!room) return;
  const items = [];
  for (const [key, cam] of room.cams.entries()) {
    const safeName = (cam.name || 'Camera').replace(/[|;:]/g, ' ');
    items.push(`${key}:${safeName}:${cam.bat}:${cam.qual != null ? cam.qual : -1}:${cam.autoq != null ? cam.autoq : 1}`);
  }
  const msg = 'CAMS|' + items.join(';');
  for (const v of room.viewers) {
    sendText(v.socket, msg);
  }
}

function updateCamViewerFlags(roomId) {
  const room = rooms.get(roomId);
  if (!room) return;
  for (const [key, cam] of room.cams.entries()) {
    let count = 0;
    for (const v of room.viewers) {
      if (v.targetCam === key) count++;
    }
    if (cam.viewerCount !== count) {
      cam.viewerCount = count;
      sendText(cam.socket, 'VIEWERS|' + count);
    }
  }
}

function cleanupRoom(roomId) {
  const room = rooms.get(roomId);
  if (room && room.cams.size === 0 && room.viewers.size === 0) {
    rooms.delete(roomId);
  }
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end(`WifiCam Relay OK - rooms: ${rooms.size}\n`);
});

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) {
    socket.destroy();
    return;
  }

  const accept = crypto
    .createHash('sha1')
    .update(key + WS_MAGIC)
    .digest('base64');

  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );
  socket.setNoDelay(true);

  const parsed = new URL(req.url || '/', 'http://localhost');
  const role = parsed.searchParams.get('role') || 'viewer';
  const roomId = (parsed.searchParams.get('room') || 'wificam').trim() || 'wificam';
  const name = (parsed.searchParams.get('name') || 'Camera').trim() || 'Camera';
  const bat = parseInt(parsed.searchParams.get('bat') || '-1', 10);
  const qual = parseInt(parsed.searchParams.get('qual') || '-1', 10);
  const autoq = parsed.searchParams.get('autoq') === '0' ? 0 : 1;

  const room = getRoom(roomId);
  let camKey = null;
  let viewerObj = null;

  if (role === 'cam') {
    camKey = name.replace(/[^a-zA-Z0-9_-]/g, '_') + '_' + crypto.randomBytes(2).toString('hex');
    const camObj = { socket, name, bat: isNaN(bat) ? -1 : bat, qual: isNaN(qual) ? -1 : qual, autoq, viewerCount: 0 };
    room.cams.set(camKey, camObj);
    broadcastRoomCams(roomId);
    updateCamViewerFlags(roomId);
  } else {
    viewerObj = { socket, targetCam: null };
    room.viewers.add(viewerObj);
    broadcastRoomCams(roomId);
  }

  let rxBuf = Buffer.alloc(0);
  let lastSeenMs = Date.now();
  let fragOpcode = -1;
  let fragChunks = [];
  let fragLen = 0;

  function handleWsMessage(opcode, payload) {
    if (opcode === 0x8) {
      socket.end();
      return;
    }
    if (opcode === 0x9) {
      try { socket.write(encodeWsFrame(0xA, payload)); } catch (_) {}
      return;
    }
    if (opcode === 0xA) return;

    if (role === 'cam') {
      const cam = room.cams.get(camKey);
      if (!cam) return;
      if (opcode === 0x2) {
        for (const v of room.viewers) {
          if (v.targetCam === camKey) {
            sendBinary(v.socket, payload);
          }
        }
      } else if (opcode === 0x1) {
        const text = payload.toString('utf8');
        if (text.startsWith('INFO|')) {
          const parts = text.split('|');
          if (parts.length >= 3) {
            cam.name = parts[1] || cam.name;
            const b = parseInt(parts[2], 10);
            if (!isNaN(b)) cam.bat = b;
            if (parts.length >= 4) {
              const q = parseInt(parts[3], 10);
              if (!isNaN(q) && q > 0 && q <= 100) cam.qual = q;
            }
            if (parts.length >= 5) {
              cam.autoq = parts[4].trim() === '0' ? 0 : 1;
            }
            broadcastRoomCams(roomId);
          }
        }
      }
    } else if (viewerObj && opcode === 0x1) {
      const text = payload.toString('utf8');
      if (text.startsWith('WATCH|')) {
        viewerObj.targetCam = text.slice(6).trim() || null;
        updateCamViewerFlags(roomId);
      } else if (text === 'UNWATCH') {
        viewerObj.targetCam = null;
        updateCamViewerFlags(roomId);
      } else if (text.startsWith('CMD|')) {
        const parts = text.split('|');
        if (parts.length >= 3) {
          const targetCam = room.cams.get(parts[1]);
          if (targetCam) {
            sendText(targetCam.socket, 'CMD|' + parts.slice(2).join('|'));
          }
        }
      }
    }
  }

  socket.on('data', (chunk) => {
    lastSeenMs = Date.now();
    rxBuf = Buffer.concat([rxBuf, chunk]);
    while (rxBuf.length >= 2) {
      const b0 = rxBuf[0];
      const b1 = rxBuf[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0F;
      const masked = (b1 & 0x80) !== 0;
      let payloadLen = b1 & 0x7F;
      let offset = 2;

      if (payloadLen === 126) {
        if (rxBuf.length < 4) return;
        payloadLen = rxBuf.readUInt16BE(2);
        offset = 4;
      } else if (payloadLen === 127) {
        if (rxBuf.length < 10) return;
        const hi = rxBuf.readUInt32BE(2);
        const lo = rxBuf.readUInt32BE(6);
        payloadLen = hi * 4294967296 + lo;
        offset = 10;
      }

      if (payloadLen > 4 * 1024 * 1024) {
        socket.destroy();
        return;
      }

      const maskLen = masked ? 4 : 0;
      if (rxBuf.length < offset + maskLen + payloadLen) return;

      let payload = rxBuf.subarray(offset + maskLen, offset + maskLen + payloadLen);
      if (masked) {
        const mask = rxBuf.subarray(offset, offset + 4);
        const unmasked = Buffer.allocUnsafe(payloadLen);
        for (let i = 0; i < payloadLen; i++) {
          unmasked[i] = payload[i] ^ mask[i & 3];
        }
        payload = unmasked;
      }

      rxBuf = rxBuf.subarray(offset + maskLen + payloadLen);

      // Control frames (Close/Ping/Pong) may be interleaved inside fragmented messages
      if (opcode >= 0x8) {
        handleWsMessage(opcode, payload);
      } else if (opcode === 0x0) {
        // Continuation frame: append until FIN=1
        if (fragOpcode !== -1) {
          fragLen += payload.length;
          if (fragLen > 4 * 1024 * 1024) {
            socket.destroy();
            return;
          }
          fragChunks.push(payload);
          if (fin) {
            const fullPayload = fragChunks.length === 1 ? fragChunks[0] : Buffer.concat(fragChunks);
            const fullOp = fragOpcode;
            fragOpcode = -1;
            fragChunks = [];
            fragLen = 0;
            handleWsMessage(fullOp, fullPayload);
          }
        }
      } else if (!fin) {
        // Start of a fragmented data message
        fragOpcode = opcode;
        fragChunks = [payload];
        fragLen = payload.length;
      } else {
        // Complete single-frame data message
        handleWsMessage(opcode, payload);
      }
    }
  });

  const pingTimer = setInterval(() => {
    if (socket.destroyed || !socket.writable) {
      try { socket.destroy(); } catch (_) {}
      return;
    }
    if (Date.now() - lastSeenMs > 25000) {
      try { socket.destroy(); } catch (_) {}
      return;
    }
    try { socket.write(encodeWsFrame(0x9, Buffer.alloc(0))); } catch (_) {
      try { socket.destroy(); } catch (_) {}
    }
  }, 10000);

  function onClosed() {
    clearInterval(pingTimer);
    if (role === 'cam' && camKey) {
      room.cams.delete(camKey);
      broadcastRoomCams(roomId);
    } else if (viewerObj) {
      room.viewers.delete(viewerObj);
      updateCamViewerFlags(roomId);
    }
    cleanupRoom(roomId);
  }

  socket.on('close', onClosed);
  socket.on('error', () => {
    try { socket.destroy(); } catch (_) {}
  });
});

server.listen(PORT, () => {
  console.log(`WifiCam Relay listening on port ${PORT}`);
});
