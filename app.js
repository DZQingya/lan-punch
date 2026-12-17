'use strict';

/* ================================================================ 配置 */

const BROKER = 'wss://broker.emqx.io:8084/mqtt';
const ICE = [
  { urls: 'stun:stun.miwifi.com:3478' },
  { urls: 'stun:stun.chat.bilibili.com:3478' },
  { urls: 'stun:stun.hitv.com:3478' },
  { urls: 'stun:stun.cloudflare.com:3478' },
];

// TURN 中继：双方都是对称 NAT 时唯一的出路，否则只能靠 MQTT 中继（实测公共 broker 丢包 80%+）。
// 有账号时在页面 URL 后面加 ?turn=域名&turnUser=用户名&turnPass=密码 即可，配置会存进 localStorage。
(function loadTurn() {
  const q = new URLSearchParams(location.search);
  const url = q.get('turn');
  if (url) {
    localStorage.setItem(
      'lanpunch_turn',
      JSON.stringify({ urls: `turn:${url}`, username: q.get('turnUser') || '', credential: q.get('turnPass') || '' })
    );
  }
  let cfg = null;
  try {
    cfg = JSON.parse(localStorage.getItem('lanpunch_turn') || 'null');
  } catch {
    /* 忽略 */
  }
  if (cfg && cfg.urls) {
    ICE.push(cfg);
    // TURN 通常同时支持 TCP 和 UDP，各加一个提高成功率
    ICE.push({ ...cfg, urls: cfg.urls.replace('?transport=tcp', '') + '?transport=tcp' });
  }
})();

// 默认兜底：evan-brass 的公开免费 TURN（不需要注册）。不稳定时可在 URL 上用 ?turn= 覆盖。
if (!ICE.some((s) => String(s.urls).startsWith('turn'))) {
  const TURN = { urls: 'turn:turn.evan-brass.net:3478', username: 'user', credential: 'password' };
  ICE.push(TURN);
  ICE.push({ ...TURN, urls: 'turn:turn.evan-brass.net:3478?transport=tcp' });
  ICE.push({ ...TURN, urls: 'turns:turn.evan-brass.net:443?transport=tcp' });
}

const MODES = {
  latency: { chunk: 16 * 1024, highWater: 128 * 1024, hint: '小块立即发，交互响应优先' },
  // SCTP 单消息上限 65536，减去 9 字节协议头
  throughput: { chunk: 65504, highWater: 8 * 1024 * 1024, hint: '大块灌满通道，吞吐优先' },
};

/* ================================================================ 工具 */

const $ = (s, r = document) => r.querySelector(s);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function fmtBytes(n) {
  if (!Number.isFinite(n)) return '--';
  const u = ['B', 'KB', 'MB', 'GB'];
  let v = n;
  let i = 0;
  while (v >= 1024 && i < u.length - 1) {
    v /= 1024;
    i += 1;
  }
  return (i === 0 || v >= 100 ? v.toFixed(0) : v.toFixed(1)) + ' ' + u[i];
}

function fmtDur(s) {
  if (!Number.isFinite(s) || s < 0) return '--';
  if (s < 60) return Math.ceil(s) + ' 秒';
  const m = Math.floor(s / 60);
  if (m < 60) return `${m} 分 ${Math.round(s % 60)} 秒`;
  return `${Math.floor(m / 60)} 时 ${m % 60} 分`;
}

function toast(msg, err) {
  const el = document.createElement('div');
  el.className = 'toast' + (err ? ' err' : '');
  el.textContent = msg;
  $('#toasts').appendChild(el);
  setTimeout(() => {
    el.style.transition = 'opacity .25s';
    el.style.opacity = '0';
    setTimeout(() => el.remove(), 260);
  }, err ? 4000 : 2400);
}

/* ================================================================ 状态 */

const state = {
  room: '',
  topic: '',
  client: null,
  pc: null,
  dc: null,
  files: [],
  mode: 'throughput',
  connType: '',
  bytesThisSec: 0,
  lastTick: performance.now(),
  speed: 0,
  activeTransfers: new Map(),
  transferSeq: 0,
  pendingIce: [], // answer 落地前收到的候选先攒着，否则 iOS 会直接抛异常丢候选
  // 传输层：p2p = WebRTC 直连/中继；mqtt = 走 broker 中继（P2P 彻底打不通时的兜底）
  transport: 'p2p',
  relayTopic: '',
  relayActive: false,
  transportMode: 'auto', // auto = 先 P2P 失败切中继；p2p = 只用直连；mqtt = 强制中继
};

const outTransfers = new Map(); // 下载中（电脑→手机）
const inTransfers = new Map(); // 上传中（手机→电脑）

/* ================================================================ 连接 */

function randId() {
  return Math.random().toString(16).slice(2, 10);
}

function publish(obj) {
  if (!state.client) return;
  state.client.publish(state.topic, JSON.stringify({ from: 'phone', room: state.room, ...obj }), { qos: 0 });
}

function setDot(cls, text) {
  $('#dot').className = 'dot ' + cls;
  $('#sub').textContent = text;
}

async function connect() {
  const room = ($('#room').value || '').trim().toUpperCase();
  if (room.length < 4) {
    toast('房间码至少 4 位', true);
    return;
  }
  state.room = room;
  // ?r= 是程序赋值不会触发 change 事件，所以在这里也存一次，
  // 否则从主屏（start_url 不带 r）启动时房间号是空的
  localStorage.setItem('lanpunch_room', room);
  state.topic = `lanpunch/v2/${room}/signal`;
  state.relayTopic = `lanpunch/v2/${room}/relay`;
  state.transport = 'p2p';
  state.relayActive = false;
  $('#connectBtn').disabled = true;
  $('#connectBtn').textContent = '连接中…';
  setDot('wait', '正在连接信令…');

  try {
    await connectMqtt();
    if (state.transportMode === 'mqtt') {
      // 强制中继：跳过 WebRTC，直接订阅 relay topic
      fallbackToRelay('手动选择中继模式');
    } else {
      await startPeer();
    }
  } catch (e) {
    toast('连接失败: ' + e.message, true);
    try {
      state.client?.end(true);
    } catch {
      /* 忽略 */
    }
    state.client = null;
    $('#connectBtn').disabled = false;
    $('#connectBtn').textContent = '连接';
    setDot('bad', '连接失败');
  }
}

function connectMqtt() {
  return new Promise((resolve, reject) => {
    // 重连时先关掉旧信令连接：它还订阅着同一个 topic，回调却指向新的 state.pc，
    // 会让同一份 answer/候选被处理两遍
    if (state.client) {
      try {
        state.client.end(true);
      } catch {
        /* 忽略 */
      }
      state.client = null;
    }
    const client = mqtt.connect(BROKER, {
      clientId: `lanpunch_ph_${randId()}`,
      connectTimeout: 12000,
      reconnectPeriod: 0,
      clean: true,
    });
    state.client = client;

    const timer = setTimeout(() => reject(new Error('信令服务器连接超时（公共 MQTT 可能被墙）')), 15000);

    client.on('connect', () => {
      clearTimeout(timer);
      client.subscribe(state.topic, { qos: 0 }, () => resolve());
    });
    client.on('error', (e) => {
      clearTimeout(timer);
      reject(e);
    });
    client.on('message', onMqttMessage);
  });
}

/** 信令 topic 和 中继 topic 共用一条 MQTT 连接，按 topic 分流 */
function onMqttMessage(topic, payload) {
  if (topic === state.relayTopic) {
    if (!state.relayActive) return;
    // 二进制帧（首字节不是 '{'）走 onBinary，JSON 控制消息走 onControl
    if (payload.length && payload[0] !== 0x7b) {
      const ab = payload.buffer.slice(payload.byteOffset, payload.byteOffset + payload.byteLength);
      onBinary(ab);
    } else {
      onControl(payload.toString());
    }
    return;
  }
  onSignal(topic, payload);
}

/** P2P 打不通时切到 MQTT 中继：订阅 relay topic 并通知电脑端 */
function fallbackToRelay(reason) {
  if (state.transport === 'mqtt' || !state.client) return;
  state.transport = 'mqtt';
  state.relayActive = true;
  state.client.subscribe(state.relayTopic, { qos: 0 });
  publish({ t: 'relay', op: 'start' });
  setDot('wait', '中继模式 · ' + (reason || 'P2P 打不通'));
  $('#connBadge').textContent = 'MQTT 中继';
  $('#connBadge').className = 'badge relay';
  state.connType = 'relay';
  // 中继是可靠的，直接显示主面板
  $('#connectPanel').hidden = true;
  $('#mainPanel').hidden = false;
  sendCtrl({ t: 'list' });
}

async function startPeer() {
  if (state.pc) {
    try {
      state.pc.close();
    } catch {
      /* 忽略 */
    }
  }
  state.pendingIce.length = 0;
  const pc = new RTCPeerConnection({ iceServers: ICE });
  state.pc = pc;

  pc.onicecandidate = (e) => {
    if (e.candidate && e.candidate.candidate) publish({ t: 'ice', c: e.candidate.toJSON() });
  };
  pc.onconnectionstatechange = () => {
    if (state.pc !== pc) return;
    const s = pc.connectionState;
    if (s === 'connected') {
      checkConnType();
    } else if (s === 'failed') {
      if (state.transportMode === 'p2p') {
        showReconnect('连接失败（直连模式，可切中继重试）');
      } else {
        fallbackToRelay('对称 NAT，P2P 打不通');
      }
    } else if (s === 'disconnected') {
      setDot('wait', '连接中断，试图恢复…');
    }
  };

  const dc = pc.createDataChannel('data', { ordered: true });
  state.dc = dc;
  setupChannel(dc);

  const offer = await pc.createOffer();
  await pc.setLocalDescription(offer);
  publish({ t: 'offer', sdp: pc.localDescription.sdp });
  setDot('wait', '已发起连接，等待电脑端…');
}

function onSignal(_topic, payload) {
  let msg;
  try {
    msg = JSON.parse(payload.toString());
  } catch {
    return;
  }
  if (msg.from === 'phone') return;

  (async () => {
    try {
      if (msg.t === 'answer') {
        if (!state.pc) return;
        await state.pc.setRemoteDescription({ type: 'answer', sdp: msg.sdp });
        await flushPendingIce();
      } else if (msg.t === 'ice') {
        if (!state.pc) return;
        // 电脑端的候选常比 answer 先到（同一 MQTT 连接上先发候选后发 answer），
        // 此时 remoteDescription 还是 null，addIceCandidate 会抛错并丢掉候选。
        if (!state.pc.remoteDescription) {
          state.pendingIce.push(msg.c);
          return;
        }
        await state.pc.addIceCandidate(msg.c);
      } else if (msg.t === 'online') {
        // 电脑端在线，可以发 offer 了（重复发一次无妨）
      }
    } catch (e) {
      console.warn('信令处理失败', e);
    }
  })();
}

async function flushPendingIce() {
  const list = state.pendingIce.splice(0);
  for (const c of list) {
    try {
      await state.pc.addIceCandidate(c);
    } catch (e) {
      console.warn('候选丢弃', e);
    }
  }
}

/** 连不上/断开时把界面还回可重连状态，否则 iOS 切后台回来只能刷新页面 */
function showReconnect(reason) {
  setDot('bad', reason);
  $('#mainPanel').hidden = true;
  $('#connectPanel').hidden = false;
  const btn = $('#connectBtn');
  btn.disabled = false;
  btn.textContent = '重新连接';
  $('#connBadge').textContent = '已断开';
  $('#connBadge').className = 'badge';
  // 断线时远程桌面覆盖层必须收掉，否则用户看到的是定格黑屏 + 被盖住的重连面板
  if (rd.active) {
    rd.active = false;
    if (rd.ctx) rd.ctx.clearRect(0, 0, rd.canvas.width, rd.canvas.height);
  }
  rdFrames.clear();
  $('#rdOverlay').hidden = true;
  outTransfers.clear();
  inTransfers.clear();
  updateProgressUI();
}

async function checkConnType() {
  try {
    const stats = await state.pc.getStats();
    let pair = null;
    const cands = new Map();
    stats.forEach((r) => {
      if (r.type === 'local-candidate' || r.type === 'remote-candidate') cands.set(r.id, r);
      if (r.type === 'candidate-pair' && r.state === 'succeeded') pair = r;
    });
    let type = '直连';
    if (pair) {
      const local = cands.get(pair.localCandidateId);
      if (local && local.candidateType === 'relay') type = '中继';
    }
    state.connType = type;
    $('#connBadge').textContent = type === '中继' ? '中继连接' : 'P2P 直连';
    $('#connBadge').className = 'badge ' + (type === '中继' ? 'relay' : 'ok');
  } catch {
    $('#connBadge').textContent = '已连接';
  }
}

/* ================================================================ 数据通道 */

function setupChannel(dc) {
  dc.binaryType = 'arraybuffer';

  dc.onopen = () => {
    setDot('ok', '已连接');
    $('#connectPanel').hidden = true;
    $('#mainPanel').hidden = false;
    sendCtrl({ t: 'list' });
  };
  dc.onclose = () => {
    if (state.dc !== dc) return; // 旧通道的关闭事件，重连后不用管
    // iOS 切后台再回来 WebRTC 必断，这里把界面还回可重连状态，否则只能刷新页面
    showReconnect('连接已断开，请重新连接');
  };
  dc.onerror = (e) => {
    console.warn('dc error', e);
  };
  dc.onmessage = (e) => {
    if (typeof e.data === 'string') {
      onControl(e.data);
    } else {
      onBinary(e.data);
    }
  };
}

function sendCtrl(obj) {
  if (state.transport === 'mqtt') {
    if (state.client && state.relayActive) {
      try {
        state.client.publish(state.relayTopic, JSON.stringify(obj), { qos: 0 });
      } catch {
        /* 忽略 */
      }
    }
    return;
  }
  if (!state.dc || state.dc.readyState !== 'open') return;
  try {
    state.dc.send(JSON.stringify(obj));
  } catch {
    /* 忽略 */
  }
}

async function sendBinary(buf, highWater) {
  if (state.transport === 'mqtt') {
    if (!state.client || !state.relayActive) throw new Error('中继通道已关闭');
    const bytes = buf instanceof ArrayBuffer ? new Uint8Array(buf) : buf;
    // MQTT 没有背压，靠 sleep 控制发送节奏，避免把 broker 打爆
    while (state.client && state.relayActive && state.relayBacklog > 64) await sleep(6);
    state.relayBacklog = (state.relayBacklog || 0) + 1;
    try {
      state.client.publish(state.relayTopic, bytes, { qos: 0 });
    } finally {
      setTimeout(() => (state.relayBacklog = Math.max(0, (state.relayBacklog || 1) - 1)), 40);
    }
    return;
  }
  while (state.dc && state.dc.readyState === 'open' && state.dc.bufferedAmount > highWater) {
    await sleep(4);
  }
  if (!state.dc || state.dc.readyState !== 'open') throw new Error('通道已关闭');
  state.dc.send(buf);
}

function onControl(raw) {
  let msg;
  try {
    msg = JSON.parse(raw);
  } catch {
    return;
  }

  if (msg.t === 'files') {
    state.files = msg.list || [];
    renderFiles();
    return;
  }
  if (msg.t === 'ready') {
    return;
  }
  if (msg.t === 'start') {
    // 电脑开始发文件
    const t = outTransfers.get(msg.id);
    if (t) {
      t.size = msg.size;
      t.startedAt = performance.now();
      t.lastAt = t.startedAt;
      t.status = 'running';
      updateProgressUI();
    }
    return;
  }
  if (msg.t === 'done') {
    finishDownload(msg.id);
    return;
  }
  if (msg.t === 'accept') {
    const file = inTransfers.get(msg.id);
    if (file) {
      file.serverName = msg.name;
      file.status = 'running';
      file.lastAt = performance.now();
      sendFileData(msg.id, file.file).catch((e) => toast('上传失败: ' + e.message, true));
    }
    return;
  }
  if (msg.t === 'saved') {
    const t = inTransfers.get(msg.id);
    if (t) {
      inTransfers.delete(msg.id);
      toast(`「${msg.name}」已存到电脑`);
      sendCtrl({ t: 'list' });
    }
    return;
  }
  if (msg.t === 'error') {
    toast(msg.message || '电脑端报错', true);
    outTransfers.delete(msg.id);
    inTransfers.delete(msg.id);
    updateProgressUI();
    return;
  }
  if (msg.t === 'rd-started') {
    rd.screenW = msg.screenW || 0;
    rd.screenH = msg.screenH || 0;
    $('#rdStat').textContent = `${msg.screenW}×${msg.screenH} · 连接中…`;
    return;
  }
  if (msg.t === 'rd-ping') {
    // 回 pong，让电脑端知道手机还活着（拔网时它会 6 秒超时自停）
    sendCtrl({ t: 'rd', op: 'pong' });
    return;
  }
  if (msg.t === 'rd-stopped') {
    // 刚发起 start 时 PC 会先停掉旧会话并发一条 rd-stopped，
    // 那不是"结束"，别把刚进来的画面关掉（切清晰度/重进都会触发）
    if (Date.now() - rd.startAt < 1200) return;
    if (rd.active) {
      rd.active = false;
      $('#rdOverlay').hidden = true;
      toast('电脑端已停止远程桌面');
    }
    return;
  }
}

function onBinary(data) {
  const view = new DataView(data);
  if (view.byteLength < 1) return;
  const type = view.getUint8(0);
  if (type === 2) {
    onRdFrame(data);
    return;
  }
  if (view.byteLength < 9) return;
  if (type !== 1) return;
  const id = view.getUint32(1);
  const payload = new Uint8Array(data, 9);

  const t = outTransfers.get(id);
  if (!t) return;
  t.chunks.push(payload);
  t.received += payload.length;
  state.bytesThisSec += payload.length;
  t.status = 'running';
  t.lastAt = performance.now();
}

/* ================================================================ 下载（电脑 → 手机） */
/* ================================================================ 远程桌面 */

const rd = {
  active: false,
  screenW: 0,
  screenH: 0,
  canvas: null,
  ctx: null,
  frames: 0,
  t0: 0,
  pending: false,
  dropped: 0,
  padMode: true, // 触摸板模式（false = 直接点屏幕）
  zoom: 1,
  panX: 0,
  panY: 0,
  startAt: 0,
};

/** 正在拼接的帧：frameId -> { parts, got } */
const rdFrames = new Map();

function onRdFrame(buf) {
  if (!rd.active || !rd.ctx) return;
  const view = new DataView(buf);
  if (view.byteLength < 15) return;

  const frameId = view.getUint32(1);
  const idx = view.getUint8(5);
  const total = view.getUint8(6) || 1;
  const sw = view.getUint32(7);
  const sh = view.getUint32(11);
  if (sw) rd.screenW = sw;
  if (sh) rd.screenH = sh;

  // SCTP 单消息上限 65536，电脑端把一帧切成多块发，这里按 frameId 拼回去
  let f = rdFrames.get(frameId);
  if (!f) {
    f = { parts: new Array(total).fill(null), got: 0, t: Date.now() };
    rdFrames.set(frameId, f);
    // 丢掉已经不可能拼完的旧半成品（丢块/断线留下的），否则会慢慢泄漏
    const now = Date.now();
    for (const [id, pf] of rdFrames) {
      if (id !== frameId && now - pf.t > 500) rdFrames.delete(id);
    }
  }
  if (idx >= f.parts.length || f.parts[idx]) return;
  f.parts[idx] = new Uint8Array(buf.slice(15));
  f.got += 1;

  if (f.got === f.parts.length) {
    rdFrames.clear(); // 拼完就清空，旧的半成品一并丢掉
    const jpg = new Uint8Array(f.parts.reduce((n, c) => n + c.length, 0));
    let off = 0;
    for (const c of f.parts) {
      jpg.set(c, off);
      off += c.length;
    }
    renderRdFrame(jpg);
  }

  // 半截帧最多留 6 个，防止丢块时无限堆积
  if (rdFrames.size > 6) rdFrames.delete(rdFrames.keys().next().value);
}

function renderRdFrame(jpg) {
  // 上一帧还没解码完就直接丢，宁可掉帧也不要延迟堆积
  if (rd.pending) {
    rd.dropped += 1;
    return;
  }
  rd.pending = true;
  createImageBitmap(new Blob([jpg], { type: 'image/jpeg' }))
    .then((bmp) => {
      const c = rd.canvas;
      if (c.width !== bmp.width || c.height !== bmp.height) {
        c.width = bmp.width;
        c.height = bmp.height;
      }
      rd.ctx.drawImage(bmp, 0, 0);
      bmp.close();
      rd.frames += 1;
      const secs = (performance.now() - rd.t0) / 1000;
      if (secs > 1.5) {
        $('#rdStat').textContent = `${Math.round(rd.frames / secs)} fps · ${rd.screenW}×${rd.screenH}`;
      }
    })
    .catch(() => {})
    .finally(() => {
      rd.pending = false;
    });
}

function rdNorm(clientX, clientY) {
  const r = rd.canvas.getBoundingClientRect();
  return {
    x: Math.max(0, Math.min(1, (clientX - r.left) / r.width)),
    y: Math.max(0, Math.min(1, (clientY - r.top) / r.height)),
  };
}

function rdInput(obj) {
  if (!rd.active) return;
  sendCtrl({ t: 'rd', op: 'input', ...obj });
}

function rdStart() {
  if (!state.dc || state.dc.readyState !== 'open') {
    toast('先连上电脑', true);
    return;
  }
  rd.canvas = $('#rdCanvas');
  rd.ctx = rd.canvas.getContext('2d', { alpha: false });
  rd.active = true;
  rd.frames = 0;
  rd.dropped = 0;
  rd.t0 = performance.now();
  rd.startAt = Date.now();
  $('#rdOverlay').hidden = false;
  $('#rdStat').textContent = '正在启动…';
  rd.zoom = 1;
  rd.panX = 0;
  rd.panY = 0;
  applyRdZoom();
  $('#rdPad').textContent = rd.padMode ? '触摸板' : '直接点';
  $('#rdPad').classList.toggle('on', rd.padMode);
  // 尝试全屏（iOS Safari 不支持 requestFullscreen，静默忽略；用户可手动横屏）
  try {
    document.documentElement.requestFullscreen?.();
  } catch {
    /* 忽略 */
  }
  const w = Number($('#rdQuality').value) || 960;
  sendCtrl({ t: 'rd', op: 'start', fps: (w >= 1280 ? 20 : 22), q: 62, w });
}

function rdStop() {
  if (!rd.active) return;
  rd.active = false;
  sendCtrl({ t: 'rd', op: 'stop' });
  $('#rdOverlay').hidden = true;
  if (rd.ctx) rd.ctx.clearRect(0, 0, rd.canvas.width, rd.canvas.height);
  if (rd.frames) {
    const secs = (performance.now() - rd.t0) / 1000;
    toast(`远程桌面已退出 · ${Math.round(rd.frames / Math.max(secs, 0.1))} fps`);
  }
}

function rdBindTouch() {
  const c = $('#rdCanvas');
  let down = null;
  let longTimer = null;
  let lastX = 0;
  let lastY = 0;
  let pinch = null;

  const dist = (t) => Math.hypot(t[0].clientX - t[1].clientX, t[0].clientY - t[1].clientY);

  c.addEventListener('pointerdown', (e) => {
    e.preventDefault();
    down = { x: e.clientX, y: e.clientY, t: Date.now() };
    lastX = e.clientX;
    lastY = e.clientY;
    clearTimeout(longTimer);
    if (rd.padMode) {
      // 触摸板模式：长按 = 右键
      longTimer = setTimeout(() => {
        if (!down) return;
        rdInput({ kind: 'rclick' });
        down = null;
        if (navigator.vibrate) navigator.vibrate(15);
      }, 550);
    }
  });

  c.addEventListener('pointermove', (e) => {
    if (!down) return;
    if (rd.zoom > 1.05) {
      // 放大状态：单指拖动 = 平移画面（否则只能看中间一块）
      rd.panX += e.clientX - lastX;
      rd.panY += e.clientY - lastY;
      // 限制平移范围，别把画面整个拖出舞台
      const stage = c.parentElement;
      if (stage) {
        const maxX = Math.max(0, (c.clientWidth * rd.zoom - stage.clientWidth) / 2);
        const maxY = Math.max(0, (c.clientHeight * rd.zoom - stage.clientHeight) / 2);
        rd.panX = Math.max(-maxX, Math.min(maxX, rd.panX));
        rd.panY = Math.max(-maxY, Math.min(maxY, rd.panY));
      }
      lastX = e.clientX;
      lastY = e.clientY;
      applyRdZoom();
      return;
    }
    if (rd.padMode) {
      // 触摸板：手指拖动 = 光标相对移动
      const dx = e.clientX - lastX;
      const dy = e.clientY - lastY;
      if (Math.abs(dx) + Math.abs(dy) >= 2) {
        rdInput({ kind: 'relmove', dx, dy });
        lastX = e.clientX;
        lastY = e.clientY;
        if (Math.hypot(e.clientX - down.x, e.clientY - down.y) > 10) clearTimeout(longTimer);
      }
    }
  });

  c.addEventListener('pointerup', (e) => {
    clearTimeout(longTimer);
    if (!down) return;
    const moved = Math.hypot(e.clientX - down.x, e.clientY - down.y);
    const held = Date.now() - down.t;
    if (moved < 10 && held < 450) {
      if (rd.padMode) rdInput({ kind: 'click' });
      else rdInput({ kind: 'click', ...rdNorm(e.clientX, e.clientY) });
    }
    down = null;
  });

  c.addEventListener('pointercancel', () => {
    clearTimeout(longTimer);
    down = null;
  });

  // 双指捏合缩放（本地视图，不改变电脑分辨率）
  c.addEventListener(
    'touchstart',
    (e) => {
      if (e.touches.length === 2) {
        pinch = { d: dist(e.touches), zoom: rd.zoom };
        down = null;
        clearTimeout(longTimer);
      }
    },
    { passive: true }
  );
  c.addEventListener(
    'touchmove',
    (e) => {
      if (e.touches.length === 2 && pinch) {
        e.preventDefault();
        rd.zoom = Math.max(0.6, Math.min(4, pinch.zoom * (dist(e.touches) / pinch.d)));
        applyRdZoom();
      }
    },
    { passive: false }
  );
  c.addEventListener('touchend', (e) => {
    if (e.touches.length < 2) pinch = null;
  });

  // 鼠标滚轮（桌面浏览器）
  c.addEventListener(
    'wheel',
    (e) => {
      e.preventDefault();
      rdInput({ kind: 'wheel', ...rdNorm(e.clientX, e.clientY), delta: -e.deltaY });
    },
    { passive: false }
  );
}

function applyRdZoom() {
  const c = $('#rdCanvas');
  if (!c) return;
  c.style.transform = `translate(${rd.panX}px, ${rd.panY}px) scale(${rd.zoom})`;
  const btn = $('#rdFit');
  if (btn) btn.textContent = Math.round(rd.zoom * 100) + '%';
}

/* ================================================================ 下载（电脑 → 手机） */

function startDownload(name) {
  const id = (++state.transferSeq) >>> 0;
  const rec = {
    id,
    name,
    chunks: [],
    received: 0,
    size: 0,
    status: 'waiting',
    startedAt: performance.now(),
    lastAt: performance.now(),
  };
  outTransfers.set(id, rec);
  sendCtrl({ t: 'get', id, name, mode: state.mode });
  updateProgressUI();
  toast('开始下载…');
}

function finishDownload(id) {
  const t = outTransfers.get(id);
  if (!t) return;
  outTransfers.delete(id);
  const secs = (performance.now() - t.startedAt) / 1000;
  const blob = new Blob(t.chunks, { type: 'application/octet-stream' });
  t.chunks = null;
  if (t.size && blob.size !== t.size) {
    // 少收/多收都不能当成功保存，否则用户拿到的是一份静默损坏的文件
    toast(`「${t.name}」大小不一致：收到 ${fmtBytes(blob.size)}，应为 ${fmtBytes(t.size)}`, true);
    updateProgressUI();
    return;
  }
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = t.name;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 30000);
  toast(`「${t.name}」已下载，${(blob.size / 1048576 / Math.max(secs, 0.001)).toFixed(1)} MB/s`);
  updateProgressUI();
}

/* ================================================================ 上传（手机 → 电脑） */

function startUpload(file) {
  const id = (++state.transferSeq) >>> 0;
  const now = performance.now();
  inTransfers.set(id, {
    id,
    file,
    name: file.name,
    size: file.size,
    sent: 0,
    status: 'waiting',
    createdAt: now,
    lastAt: now,
  });
  sendCtrl({ t: 'put', id, name: file.name, size: file.size, mode: state.mode });
  updateProgressUI();
}

async function sendFileData(id, file) {
  const mode = MODES[state.mode];
  const rec = inTransfers.get(id);
  const chan = state.dc; // 绑定本次上传的通道，重连后旧循环不能往新通道灌旧 id
  let offset = 0;
  let seq = 0;
  const header = new Uint8Array(9);
  const view = new DataView(header.buffer);
  view.setUint8(0, 1);
  view.setUint32(1, id);
  const startedAt = performance.now();

  try {
    while (offset < file.size) {
      if (state.dc !== chan) throw new Error('连接已切换，上传中止');
      const end = Math.min(file.size, offset + mode.chunk);
      const buf = await file.slice(offset, end).arrayBuffer();
      const packet = new Uint8Array(9 + buf.byteLength);
      view.setUint32(5, seq); // 先改 header 再拷进包，否则包里带的是上一块的序号
      packet.set(header, 0);
      packet.set(new Uint8Array(buf), 9);
      await sendBinary(packet, mode.highWater);
      offset += buf.byteLength;
      seq += 1;
      if (rec) {
        rec.sent = offset;
        rec.lastAt = performance.now();
      }
      state.bytesThisSec += buf.byteLength;
    }
    sendCtrl({ t: 'put-end', id });
    const secs = (performance.now() - startedAt) / 1000;
    toast(`「${file.name}」已发送，${(file.size / 1048576 / Math.max(secs, 0.001)).toFixed(1)} MB/s`);
  } catch (e) {
    toast('发送中断: ' + e.message, true);
    inTransfers.delete(id);
    // 不告诉电脑端的话，它那边会一直挂着半截文件和打开的句柄
    sendCtrl({ t: 'abort', id });
  }
}

/* ================================================================ 渲染 */

function renderFiles() {
  const ul = $('#fileList');
  ul.textContent = '';
  const files = state.files || [];
  $('#emptyFiles').hidden = files.length > 0;
  $('#emptyFiles').textContent = files.length ? '' : '电脑上没有文件';

  for (const f of files) {
    const li = document.createElement('li');
    li.className = 'f-item';

    const icon = document.createElement('span');
    icon.className = 'f-icon';
    const ext = f.name.includes('.') ? f.name.split('.').pop().slice(0, 3).toUpperCase() : 'FILE';
    icon.textContent = ext;

    const body = document.createElement('div');
    body.className = 'f-body';
    const nm = document.createElement('div');
    nm.className = 'f-name';
    nm.textContent = f.name;
    const mt = document.createElement('div');
    mt.className = 'f-meta';
    mt.textContent = fmtBytes(f.size);
    body.append(nm, mt);

    const btn = document.createElement('button');
    btn.className = 'dl';
    btn.textContent = '下载';
    btn.addEventListener('click', () => startDownload(f.name));

    li.append(icon, body, btn);
    ul.appendChild(li);
  }
}

function updateProgressUI() {
  const wrap = $('#transferInfo');
  const items = [];
  for (const t of outTransfers.values()) items.push(t);
  for (const t of inTransfers.values()) items.push(t);

  if (!items.length) {
    wrap.textContent = '';
    return;
  }
  const t = items[items.length - 1];
  const done = t.status === 'running' ? t.received || t.sent || 0 : 0;
  const total = t.size || 0;
  const pct = total ? Math.min(100, (done / total) * 100) : 0;
  wrap.textContent = `${t.name.slice(0, 18)} ${pct.toFixed(0)}%`;
}

/* 速度统计 */
setInterval(() => {
  const now = performance.now();
  const dt = (now - state.lastTick) / 1000;
  if (dt > 0) {
    state.speed = state.bytesThisSec / dt;
    state.bytesThisSec = 0;
    state.lastTick = now;
  }
  $('#speedNow').textContent = state.dc && state.dc.readyState === 'open'
    ? `${fmtBytes(state.speed)}/s`
    : '—';
  sweepTransfers(now);
  updateProgressUI();
}, 500);

/**
 * 传输看门狗：电脑端中途挂掉/断线时，transfer 记录和已收的 chunk 会一直挂在内存里
 * （iOS 上就是内存泄漏），这里超时就丢掉并提示。
 */
function sweepTransfers(now) {
  const IDLE_MS = 25000;
  for (const [id, t] of outTransfers) {
    if (now - t.lastAt > IDLE_MS) {
      outTransfers.delete(id);
      t.chunks = null;
      toast(`「${t.name}」下载超时，已中止`, true);
    }
  }
  for (const [id, t] of inTransfers) {
    if (now - t.lastAt > IDLE_MS) {
      inTransfers.delete(id);
      sendCtrl({ t: 'abort', id });
      toast(`「${t.name}」上传超时，已中止`, true);
    }
  }
}

/* ================================================================ 交互 */

$('#connectBtn').addEventListener('click', connect);

// 手动选择连接方式
$('#transportSeg').addEventListener('click', (e) => {
  const btn = e.target.closest('button[data-tp]');
  if (!btn) return;
  [...$('#transportSeg').children].forEach((b) => b.classList.toggle('active', b === btn));
  state.transportMode = btn.dataset.tp;
  const hints = {
    auto: '自动：先直连，打不通自动切中继',
    p2p: '直连：只走 WebRTC，打不通就报错',
    mqtt: '中继：经 MQTT 服务器转发，稳但慢',
  };
  $('#transportHint').textContent = hints[state.transportMode];
  // 已连上时切换要重建连接，否则模式只在下次生效
  if (state.client) {
    toast('已切换，正在重连…');
    connect();
  }
});
$('#room').addEventListener('keydown', (e) => {
  if (e.key === 'Enter') connect();
});

$('#modeSeg').addEventListener('click', (e) => {
  const btn = e.target.closest('button[data-mode]');
  if (!btn) return;
  const mode = btn.dataset.mode;
  state.mode = mode;
  [...$('#modeSeg').children].forEach((b) => b.classList.toggle('active', b === btn));
  $('#modeHint').textContent = MODES[mode].hint;
  toast(mode === 'latency' ? '已切到延迟优先' : '已切到速度优先');
});

$('#refreshBtn').addEventListener('click', () => {
  sendCtrl({ t: 'list' });
  toast('已刷新');
});

$('#uploadBtn').addEventListener('click', () => $('#picker').click());
$('#picker').addEventListener('change', () => {
  const files = Array.from($('#picker').files || []);
  $('#picker').value = '';
  if (!files.length) return;
  for (const f of files) startUpload(f);
});

/* 从 URL 读房间码 */
const qs = new URLSearchParams(location.search);
const r = qs.get('r') || qs.get('room');
if (r) {
  $('#room').value = r.toUpperCase();
  setTimeout(connect, 300);
}
const saved = localStorage.getItem('lanpunch_room');
if (saved && !r) $('#room').value = saved;
$('#room').addEventListener('change', () => {
  localStorage.setItem('lanpunch_room', $('#room').value.trim().toUpperCase());
});

/* 轮询文件列表（电脑端可能新增文件） */
setInterval(() => {
  if (state.dc && state.dc.readyState === 'open' && document.visibilityState === 'visible') {
    sendCtrl({ t: 'list' });
  }
}, 15000);

/* ---------------- 远程桌面绑定 ---------------- */

rdBindTouch();

$('#rdBtn').addEventListener('click', rdStart);
$('#rdClose').addEventListener('click', rdStop);

$('#rdPad').addEventListener('click', () => {
  rd.padMode = !rd.padMode;
  $('#rdPad').textContent = rd.padMode ? '触摸板' : '直接点';
  $('#rdPad').classList.toggle('on', rd.padMode);
});

$('#rdLMB').addEventListener('click', () => rdInput({ kind: 'click' }));
$('#rdRMB').addEventListener('click', () => rdInput({ kind: 'rclick' }));
$('#rdFit').addEventListener('click', () => {
  rd.zoom = 1;
  rd.panX = 0;
  rd.panY = 0;
  applyRdZoom();
});
$('#rdQuality').addEventListener('change', () => {
  if (!rd.active) return;
  // 这里也会先收到 PC 的 rd-stopped，必须把 startAt 一起刷新生效，
  // 否则 1.2 秒守卫用的是上次 rdStart 的时间，旧会话已跑几秒 → 守卫失效 → 覆盖层被关
  rd.startAt = Date.now();
  sendCtrl({ t: 'rd', op: 'stop' });
  const w = Number($('#rdQuality').value) || 960;
  setTimeout(() => sendCtrl({ t: 'rd', op: 'start', fps: (w >= 1280 ? 20 : 22), q: 62, w }), 120);
});

document.addEventListener('visibilitychange', () => {
  if (document.hidden && rd.active) rdStop();
});

// 关页面/切走时主动告别，否则电脑端要等 ICE 判定失败（约 26 秒）才清理
window.addEventListener('pagehide', () => {
  try {
    if (state.dc && state.dc.readyState === 'open') {
      state.dc.send(JSON.stringify({ t: 'bye' }));
    }
  } catch {
    /* 忽略 */
  }
  try {
    publish({ t: 'bye' }); // DataChannel 可能来不及 flush，MQTT 再补一次
  } catch {
    /* 忽略 */
  }
});

// PWA：注册 Service Worker（断网时用缓存兜底，不影响 WebRTC 信令）
if ('serviceWorker' in navigator) {
  navigator.serviceWorker.register('./sw.js').catch(() => {});
}
