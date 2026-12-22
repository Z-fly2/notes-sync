// notes-sync — 极简 VLESS-over-WebSocket 中转入口（单线路个人版，基于 free-home-line 的 relay-entry 思路精简）
//
// 数据流：客户端 --VLESS/WS/TLS--> 本服务 --TLS+HTTP CONNECT--> URnetwork HTTPS 代理(家宽出口) --> 目标站
//
// 线路配置两种给法（二选一）：
//   1) 环境变量 LINES_JSON：{"lines":{"us":{"uuid":"...","path":"/ws-us","ur_host":"<token>.<host>","ur_port":7143}}}
//   2) 环境变量 CONFIG_URL：返回同结构 JSON 的 https 地址（启动时拉一次）
// 上游出口旋转后：改 LINES_JSON / CONFIG_URL 再重启服务即可（Render 上保存环境变量会自动重启）。
const http = require('http');
const https = require('https');
const tls = require('tls');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const LINES_JSON = process.env.LINES_JSON || '';
const CONFIG_URL = process.env.CONFIG_URL || '';
const DIAL_TIMEOUT_MS = Number(process.env.DIAL_TIMEOUT_MS) || 45000;
const DIAL_ATTEMPTS = Number(process.env.DIAL_ATTEMPTS) || 3;
const DIAL_STAGGER_MS = Number(process.env.DIAL_STAGGER_MS) || 700;
// 实测：某些云主机出口网关对「TLS 握手后立刻发 CONNECT」会回 404，
// 建连后稍等片刻再发 CONNECT 即可稳定成功（原版 relay-entry 用 warm pool 达到同样效果）。
// 正常网络可设 DIAL_WARM_DELAY_MS=0 去掉这段延迟。
const DIAL_WARM_DELAY_MS = process.env.DIAL_WARM_DELAY_MS === undefined ? 800 : Number(process.env.DIAL_WARM_DELAY_MS);

let LINES = {}; // path -> {id, uuidBuf, ur_host, ur_port}

function uuidBytes(u) {
  const hex = String(u || '').replace(/-/g, '');
  if (!/^[0-9a-f]{32}$/i.test(hex)) return null;
  return Buffer.from(hex, 'hex');
}

function applyLines(cfg) {
  const next = {};
  for (const [id, l] of Object.entries((cfg && cfg.lines) || {})) {
    const ub = uuidBytes(l.uuid);
    if (ub && l.path && l.ur_host && l.ur_port) {
      next[l.path] = { id, uuidBuf: ub, ur_host: l.ur_host, ur_port: Number(l.ur_port) };
    }
  }
  if (Object.keys(next).length) {
    LINES = next;
    console.log('lines loaded:', Object.keys(next).join(','));
  } else {
    console.error('no usable lines in config');
  }
}

function loadConfigFromUrl(url, hops) {
  const left = hops === undefined ? 3 : hops;
  https.get(url, { headers: { 'User-Agent': 'notes-sync' } }, (res) => {
    const code = res.statusCode || 0;
    if (code >= 300 && code < 400 && res.headers.location && left > 0) {
      res.resume();
      return loadConfigFromUrl(new URL(res.headers.location, url).href, left - 1);
    }
    let body = '';
    res.on('data', (d) => { body += d; if (body.length > 1024 * 1024) res.destroy(); });
    res.on('end', () => {
      if (code !== 200) return console.error('config fetch status', code);
      try { applyLines(JSON.parse(body)); } catch (e) { console.error('config parse error:', e.message); }
    });
  }).on('error', (e) => console.error('config fetch error:', e.message));
}

if (LINES_JSON) {
  try { applyLines(JSON.parse(LINES_JSON)); } catch (e) { console.error('LINES_JSON parse error:', e.message); }
} else if (CONFIG_URL) {
  loadConfigFromUrl(CONFIG_URL);
} else {
  console.error('set LINES_JSON or CONFIG_URL');
}

// 伪装页：根路径 200，平台健康检查也走这里
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end('<!doctype html><title>Notes</title><h1>Notes</h1><p>Personal notes service. Nothing to see here.</p>');
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  let pathname;
  try { pathname = new URL(req.url, 'http://x').pathname; } catch { socket.destroy(); return; }
  const line = LINES[pathname];
  if (!line) { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, (ws) => onConnection(ws, line));
});

// 心跳：25 秒 ping 一次，防 PaaS/中间设备掐空闲连接
const heartbeat = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  });
}, 25000);
wss.on('close', () => clearInterval(heartbeat));

// ---- 单次拨号：TLS 连上游代理 -> 发 HTTP CONNECT -> 等 200 ----
function dialOnce(line, host, port, cb) {
  const sock = tls.connect({ host: line.ur_host, port: line.ur_port, servername: line.ur_host, autoSelectFamily: true }, () => {
    setTimeout(() => {
      if (!done) sock.write(`CONNECT ${host}:${port} HTTP/1.1\r\nHost: ${host}:${port}\r\nProxy-Connection: keep-alive\r\n\r\n`);
    }, DIAL_WARM_DELAY_MS);
  });
  let done = false;
  let resp = Buffer.alloc(0);
  const fail = (kind) => { if (done) return; done = true; sock.destroy(); cb({ kind }); };
  sock.on('data', (d) => {
    if (done) return;
    resp = Buffer.concat([resp, d]);
    const i = resp.indexOf('\r\n\r\n');
    if (i === -1) { if (resp.length > 8192) fail('badresp'); return; }
    const head = resp.subarray(0, i).toString('latin1');
    if (!/^HTTP\/1\.[01] 200/.test(head)) return fail('refused');
    done = true;
    sock.removeAllListeners('data');
    sock.setTimeout(0);
    cb(null, sock, resp.subarray(i + 4));
  });
  sock.on('error', () => fail('error'));
  sock.on('close', () => fail('close'));
  sock.setTimeout(DIAL_TIMEOUT_MS, () => fail('timeout'));
  return () => { if (done) return; done = true; sock.destroy(); };
}

// ---- 对冲拨号：并发错峰 3 次，哪个先 CONNECT 200 用哪个 ----
function dial(line, host, port, cb) {
  let launched = 0, settled = 0, finished = false, reachable = false, lastKind = 'timeout', hedge = null;
  const cancels = [];
  const finish = (err, sock, rest) => {
    if (finished) return;
    finished = true;
    if (hedge) clearTimeout(hedge);
    for (const c of cancels) c();
    cb(err, sock, rest);
  };
  const launch = () => {
    if (finished || launched >= DIAL_ATTEMPTS) return;
    launched += 1;
    const cancel = dialOnce(line, host, port, (err, sock, rest) => {
      settled += 1;
      if (finished) { if (sock) sock.destroy(); return; }
      if (!err) return finish(null, sock, rest);
      if (err.kind === 'refused') reachable = true; else lastKind = err.kind;
      if (settled >= DIAL_ATTEMPTS) finish({ kind: reachable ? 'refused' : lastKind });
      else if (launched < DIAL_ATTEMPTS) launch();
    });
    cancels.push(cancel);
    if (launched < DIAL_ATTEMPTS) {
      if (hedge) clearTimeout(hedge);
      hedge = setTimeout(launch, DIAL_STAGGER_MS);
    }
  };
  launch();
}

// ---- 每条 WebSocket 连接：解析 VLESS 头 -> 拨号 -> 双向转发 ----
function onConnection(ws, line) {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  let buf = Buffer.alloc(0);
  let headerDone = false;
  let remote = null;
  let resumeTimer = null;

  const closeAll = () => { try { ws.close(); } catch {} if (remote) remote.destroy(); };

  ws.on('message', (data) => {
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (headerDone) {
      if (remote && !remote.destroyed && remote.writable) remote.write(chunk);
      return;
    }
    buf = Buffer.concat([buf, chunk]);
    if (buf.length > 65536) return closeAll();
    if (buf.length < 18) return;
    if (buf[0] !== 0) return closeAll();
    if (!buf.subarray(1, 17).equals(line.uuidBuf)) return closeAll();
    const addonLen = buf[17];
    const base = 18 + addonLen;
    if (buf.length < base + 4) return;
    const cmd = buf[base];
    if (cmd !== 1) return closeAll(); // 只转 TCP
    const port = buf.readUInt16BE(base + 1);
    const addrType = buf[base + 3];
    let host, headerEnd;
    if (addrType === 1) {
      if (buf.length < base + 8) return;
      host = [...buf.subarray(base + 4, base + 8)].join('.');
      headerEnd = base + 8;
    } else if (addrType === 2) {
      if (buf.length < base + 5) return;
      const len = buf[base + 4];
      if (buf.length < base + 5 + len) return;
      host = buf.subarray(base + 5, base + 5 + len).toString('utf8');
      headerEnd = base + 5 + len;
    } else if (addrType === 3) {
      if (buf.length < base + 20) return;
      const parts = [];
      for (let i = 0; i < 8; i++) parts.push(buf.readUInt16BE(base + 4 + i * 2).toString(16));
      host = parts.join(':');
      headerEnd = base + 20;
    } else return closeAll();

    headerDone = true;
    const rest = buf.subarray(headerEnd);
    console.log('vless conn', line.id, '->', host + ':' + port);
    dial(line, host, port, (err, sock, proxyRest) => {
      if (err) { console.log('dial failed', line.id, err.kind); return closeAll(); }
      console.log('dial ok', line.id);
      remote = sock;
      ws.send(Buffer.from([0, 0])); // VLESS 应答头：版本 0 + 附加长度 0
      if (proxyRest && proxyRest.length && ws.readyState === ws.OPEN) ws.send(proxyRest);
      if (rest.length) remote.write(rest);
      remote.on('data', (d) => {
        if (ws.readyState !== ws.OPEN) return;
        ws.send(d);
        if (ws.bufferedAmount > 1024 * 1024) {
          remote.pause();
          if (!resumeTimer) {
            resumeTimer = setInterval(() => {
              if (ws.readyState !== ws.OPEN || ws.bufferedAmount < 256 * 1024) {
                clearInterval(resumeTimer); resumeTimer = null;
                if (remote && !remote.destroyed) remote.resume();
              }
            }, 200);
          }
        }
      });
      remote.on('error', closeAll);
      remote.on('close', () => { try { ws.close(); } catch {} });
    });
  });

  ws.on('close', () => { if (resumeTimer) clearInterval(resumeTimer); if (remote) remote.destroy(); });
  ws.on('error', closeAll);
}

server.listen(PORT, '0.0.0.0', () => console.log('listening on', PORT));