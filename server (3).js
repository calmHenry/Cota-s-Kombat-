'use strict';
/* =====================================================================
   COTA'S KOMBAT — SERVIDOR ONLINE (HTTP + WebSocket)
   ---------------------------------------------------------------------
   Responsabilidades do servidor:
   - salas (criar / entrar por código / lista de salas públicas)
   - fila de partidas (clássico, ranqueado por pontuação, treino)
   - torneio de 4 jogadores (2 semifinais + final)
   - papéis (anfitrião "h" / convidado "g"), tokens de sessão e validação
     de quem pode enviar cada tipo de mensagem
   - repasse em tempo real: inputs do convidado -> anfitrião,
     estado da luta (vida, rounds, posições) anfitrião -> convidado
   - resultado da partida (broadcast), W.O., desconexão e reconexão
   - serve o próprio jogo (public/index.html) e /health para o Render
   ===================================================================== */
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

/* ---------- configuração (variáveis de ambiente) ---------- */
const PORT = Number(process.env.PORT) || 3000;
const GRACE = Number(process.env.RECONNECT_GRACE_MS) || 40000;      // tempo para reconectar
const WAIT_ROOM_TTL = Number(process.env.ROOM_WAIT_TTL_MS) || 15 * 60 * 1000; // sala vazia expira
const MAX_ROOMS = Number(process.env.MAX_ROOMS) || 2000;
const MAX_CONN = Number(process.env.MAX_CONNECTIONS) || 3000;
const MAX_PER_IP = Number(process.env.MAX_CONN_PER_IP) || 40;
const MSG_PER_SEC = Number(process.env.MAX_MSG_PER_SEC) || 400;
const ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim().replace(/\/$/, '')).filter(Boolean);
const PUBLIC_WS_URL = (process.env.PUBLIC_WS_URL || '').trim();     // opcional: força o endereço enviado ao jogo
const PUBLIC_DIR = path.join(__dirname, 'public');

const log = (...a) => console.log(new Date().toISOString(), ...a);

/* ---------- utilidades ---------- */
const J = JSON.stringify;
const ALPH = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const genCode = () => { let s = ''; for (let i = 0; i < 5; i++) s += ALPH[crypto.randomInt(ALPH.length)]; return s; };
const token = () => crypto.randomBytes(12).toString('hex');
const other = r => (r === 'h' ? 'g' : 'h');
const clean = (s, d) => String(s == null ? d : s).replace(/[<>&"'`\\]/g, '').replace(/\s+/g, ' ').trim().slice(0, 14) || d;
const rating = v => { v = Number(v); return Number.isFinite(v) ? Math.max(0, Math.min(5000, Math.round(v))) : 1000; };
const int = (v, a, b) => { v = Math.trunc(Number(v)); return Number.isFinite(v) ? Math.min(b, Math.max(a, v)) : a; };
const skin = v => (/^[a-z0-9_]{1,8}$/i.test(String(v || '')) ? String(v) : '');
const act = v => (/^[a-z0-9_]{1,10}$/i.test(String(v || '')) ? String(v) : '');
const shuffle = a => { for (let i = a.length - 1; i > 0; i--) { const j = crypto.randomInt(i + 1);[a[i], a[j]] = [a[j], a[i]]; } return a; };

function tx(c, o) {
  try {
    const ws = c && c.ws;
    if (ws && ws.readyState === 1) { ws.send(typeof o === 'string' ? o : J(o)); return true; }
  } catch (e) { /* conexão caindo */ }
  return false;
}
const err = (c, m) => tx(c, { k: 'err', m });

/* ---------- HTTP: jogo, /health, /stats, /config.js ---------- */
const MIME = {
  '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8', '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg',
  '.gif': 'image/gif', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.webp': 'image/webp',
  '.mp3': 'audio/mpeg', '.ogg': 'audio/ogg', '.wav': 'audio/wav', '.mp4': 'video/mp4', '.webm': 'video/webm',
  '.woff': 'font/woff', '.woff2': 'font/woff2', '.txt': 'text/plain; charset=utf-8'
};
const COMPRESSIBLE = new Set(['.html', '.js', '.css', '.json', '.svg', '.txt']);
const fileCache = new Map();

function cors(req, res) {
  const o = req.headers.origin;
  if (!ORIGINS.length) res.setHeader('Access-Control-Allow-Origin', '*');
  else if (o && ORIGINS.includes(o)) { res.setHeader('Access-Control-Allow-Origin', o); res.setHeader('Vary', 'Origin'); }
}

function serveStatic(req, res, pathname) {
  let rel;
  try { rel = decodeURIComponent(pathname); } catch (e) { res.writeHead(400); return res.end(); }
  if (rel === '/') rel = '/index.html';
  const f = path.normalize(path.join(PUBLIC_DIR, rel));
  if (!f.startsWith(PUBLIC_DIR + path.sep)) { res.writeHead(403); return res.end(); }
  fs.stat(f, (e, st) => {
    if (e || !st.isFile()) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      return res.end('Arquivo nao encontrado: ' + rel);
    }
    const ext = path.extname(f).toLowerCase();
    const etag = '"' + st.size + '-' + Math.floor(st.mtimeMs) + '"';
    const headers = {
      'Content-Type': MIME[ext] || 'application/octet-stream', ETag: etag,
      'Cache-Control': ext === '.html' ? 'no-cache' : 'public, max-age=3600'
    };
    if (req.headers['if-none-match'] === etag) { res.writeHead(304, headers); return res.end(); }
    const wantsGzip = /\bgzip\b/.test(req.headers['accept-encoding'] || '') && COMPRESSIBLE.has(ext);
    if (req.method === 'HEAD') { res.writeHead(200, headers); return res.end(); }
    const send = ent => {
      if (wantsGzip) { headers['Content-Encoding'] = 'gzip'; headers.Vary = 'Accept-Encoding'; headers['Content-Length'] = ent.gz.length; res.writeHead(200, headers); res.end(ent.gz); }
      else { headers['Content-Length'] = ent.buf.length; res.writeHead(200, headers); res.end(ent.buf); }
    };
    const c = fileCache.get(f);
    if (c && c.etag === etag) return send(c);
    fs.readFile(f, (e2, buf) => {
      if (e2) { res.writeHead(500); return res.end(); }
      const ent = { etag, buf, gz: COMPRESSIBLE.has(ext) ? zlib.gzipSync(buf, { level: 6 }) : null };
      if (buf.length < 40 * 1024 * 1024) fileCache.set(f, ent);
      send(ent);
    });
  });
}

const server = http.createServer((req, res) => {
  let u;
  try { u = new URL(req.url, 'http://x'); } catch (e) { res.writeHead(400); return res.end(); }
  cors(req, res);
  if (req.method === 'OPTIONS') { res.writeHead(204, { 'Access-Control-Allow-Methods': 'GET,HEAD,OPTIONS' }); return res.end(); }
  if (req.method !== 'GET' && req.method !== 'HEAD') { res.writeHead(405); return res.end(); }
  const p = u.pathname;
  if (p === '/favicon.ico') { res.writeHead(204); return res.end(); }
  if (p === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8', 'Cache-Control': 'no-store' }); return res.end('cota-ws ok'); }
  if (p === '/stats') {
    res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    return res.end(J({ online: conns.size, rooms: rooms.size, queue: { c: Q.c.length, r: Q.r.length, x: Q.x.length, t: lobby.length }, uptime: Math.round(process.uptime()) }));
  }
  if (p === '/config.js') {
    // Informa ao jogo o endereço do servidor (o mesmo domínio que está servindo a página).
    let url = PUBLIC_WS_URL;
    if (!url) {
      const proto = String(req.headers['x-forwarded-proto'] || '').split(',')[0].trim() === 'https' || req.socket.encrypted ? 'wss' : 'ws';
      url = proto + '://' + (req.headers['x-forwarded-host'] || req.headers.host || 'localhost:' + PORT);
    }
    res.writeHead(200, { 'Content-Type': 'text/javascript; charset=utf-8', 'Cache-Control': 'no-store' });
    return res.end('window.COTA_SERVER_URL=' + J(url) + ';');
  }
  serveStatic(req, res, p);
});

/* ---------- estado ---------- */
const conns = new Set();
const ipCount = new Map();
const rooms = new Map();                 // código -> sala
const Q = { c: [], r: [], x: [] };       // filas por modo
const lobby = [];                        // lobby do torneio

/* sala: { code, mode:'f'|'c'|'r'|'x'|'t', pub, phase:'wait'|'live'|'over', h, g, started, ... }
   slot: { c:conexão|null, tok, name, r, ent, timer } */
function newRoom(mode, pub, extra) {
  let code; do { code = genCode(); } while (rooms.has(code));
  const R = Object.assign({ code, mode, pub: !!pub, phase: 'wait', h: null, g: null, made: Date.now(), touch: Date.now(), started: false, startMsg: null, startOk: false, lastChar: null, done: false }, extra || {});
  rooms.set(code, R);
  return R;
}
function seat(R, role, c, name, r, ent) {
  const s = { c, tok: token(), name, r, ent: ent || null, timer: null };
  R[role] = s;
  if (c) { c.room = R; c.role = role; }
  return s;
}
function closeRoom(R) {
  if (!rooms.delete(R.code)) return;
  for (const role of ['h', 'g']) {
    const s = R[role];
    if (!s) continue;
    clearTimeout(s.timer);
    if (s.c && s.c.room === R) { s.c.room = null; s.c.role = null; }
  }
}
function setOver(R) {
  R.phase = 'over';
  for (const role of ['h', 'g']) { const s = R[role]; if (s) { clearTimeout(s.timer); if (!s.c) startGrace(R, role); } }
}
function maybeDrop(R) {
  if ((!R.h || !R.h.c) && (!R.g || !R.g.c)) closeRoom(R);
}

/* ---------- desconexão / reconexão ---------- */
function startGrace(R, role) {
  const s = R[role];
  if (!s) return;
  clearTimeout(s.timer);
  if (R.phase === 'wait') { s.timer = setTimeout(() => closeRoom(R), GRACE + 20000); return; }
  if (R.phase === 'over') {
    if (R.T) s.timer = setTimeout(() => { const e = s.ent; if (e && e.status === 'wait' && !e.conn) tEntGone(R.T, e); }, GRACE);
    else s.timer = setTimeout(() => maybeDrop(R), 5000);
    return;
  }
  const p = R[other(role)];
  if (p && p.c) tx(p.c, { k: 'drop' });
  s.timer = setTimeout(() => forfeit(R, role), GRACE);
}
function forfeit(R, role) {
  if (!rooms.has(R.code) || R.phase !== 'live') return;
  const w = other(role);
  if (R.T) { setOver(R); tResult(R, w, true); return; }
  tx(R[w] && R[w].c, { k: 'left' });
  closeRoom(R);
}
function leave(c) {
  qRemove(c); lobbyRemove(c);
  const R = c.room;
  if (!R) return;
  const role = c.role, s = R[role];
  c.room = null; c.role = null;
  if (!s || s.c !== c) return;
  s.c = null;
  if (R.phase === 'wait') closeRoom(R);
  else if (R.phase === 'live') forfeit(R, role);
  else {
    clearTimeout(s.timer);
    if (R.T) { const e = s.ent; if (e) { if (e.conn === c) e.conn = null; if (e.status === 'wait') tEntGone(R.T, e); } }
    else maybeDrop(R);
  }
}
function onClose(c) {
  if (!conns.delete(c)) return;
  const n = (ipCount.get(c.ip) || 1) - 1;
  if (n <= 0) ipCount.delete(c.ip); else ipCount.set(c.ip, n);
  qRemove(c); lobbyRemove(c);
  const R = c.room;
  if (R) {
    const s = R[c.role];
    if (s && s.c === c) { s.c = null; if (s.ent && s.ent.conn === c) s.ent.conn = null; startGrace(R, c.role); }
  } else if (c.ent && c.ent.conn === c) c.ent.conn = null;
}
function rejoin(c, m) {
  const R = rooms.get(String(m.room || '').toUpperCase().slice(0, 8));
  if (!R) return err(c, 'SALA ENCERRADA');
  const role = m.role === 'g' ? 'g' : 'h', s = R[role];
  if (!s || typeof m.tok !== 'string' || s.tok !== m.tok) return err(c, 'SESSÃO INVÁLIDA');
  if (s.c && s.c !== c) { const o = s.c; s.c = null; o.room = null; o.role = null; try { o.ws.close(4000, 'replaced'); } catch (e) { /* */ } }
  clearTimeout(s.timer);
  if (c.room && c.room !== R) leave(c);
  s.c = c; c.room = R; c.role = role; c.name = s.name; c.r = s.r; R.touch = Date.now();
  tx(c, { k: 'rejoined' });
  const p = R[other(role)];
  if (R.phase === 'live') {
    if (p && p.c) tx(p.c, { k: 'back' });
    if (role === 'g') {
      if (R.lastChar && R.h) tx(R.h.c, R.lastChar);
      if (R.started && !R.startOk && R.startMsg) R.startOk = tx(c, R.startMsg);
    }
  }
  const e = s.ent;
  if (e) {
    e.conn = c; c.ent = e; clearTimeout(e.timer);
    const msg = e.pend || (e.last && e.last.k === 'match' && e.R && !e.R.started ? e.last : null);
    if (msg) {
      e.pend = null; tx(c, msg);
      if (msg.k === 'match' && e.R && e.R.phase === 'live') {
        const s2 = e.R[e.role];
        if (s2) { clearTimeout(s2.timer); s2.c = c; c.room = e.R; c.role = e.role; const p2 = e.R[other(e.role)]; if (p2 && p2.c) tx(p2.c, { k: 'back' }); }
      }
    }
  }
}

/* ---------- salas de amigos ---------- */
function prep(c, m) { c.name = clean(m.name, 'JOGADOR'); c.r = rating(m.r); }
function create(c, m) {
  prep(c, m); qRemove(c); lobbyRemove(c); if (c.room) leave(c);
  if (rooms.size >= MAX_ROOMS) return err(c, 'SERVIDOR CHEIO. TENTE DE NOVO EM INSTANTES');
  const R = newRoom('f', !!m.pub);
  seat(R, 'h', c, c.name, c.r);
  tx(c, { k: 'created', room: R.code, tok: R.h.tok });
  log('sala criada', R.code, R.pub ? '(pública)' : '(privada)');
}
function join(c, m) {
  prep(c, m);
  const code = String(m.room || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8);
  const R = rooms.get(code);
  if (!R || R.mode !== 'f' || R.phase === 'over') return err(c, 'SALA NÃO ENCONTRADA');
  if (R.g || R.phase !== 'wait') return err(c, 'SALA CHEIA');
  if (R.h && R.h.c === c) return err(c, 'VOCÊ NÃO PODE ENTRAR NA PRÓPRIA SALA');
  if (!R.h || !R.h.c) return err(c, 'O ANFITRIÃO ESTÁ SEM CONEXÃO. TENTE DE NOVO');
  qRemove(c); lobbyRemove(c); if (c.room) leave(c);
  R.phase = 'live'; R.touch = Date.now();
  const sg = seat(R, 'g', c, c.name, c.r);
  tx(c, { k: 'joined', room: R.code, tok: sg.tok });
  tx(R.h.c, { k: 'peer' });
  tx(R.h.c, { k: 'info', opp: c.name, or: c.r });
  tx(c, { k: 'info', opp: R.h.name, or: R.h.r });
  log('jogador entrou na sala', R.code);
}
function listRooms(c) {
  const now = Date.now(), out = [];
  for (const R of rooms.values()) {
    if (R.mode === 'f' && R.pub && R.phase === 'wait' && R.h && R.h.c) out.push({ room: R.code, name: R.h.name, r: R.h.r, age: Math.floor((now - R.made) / 1000) });
  }
  out.sort((a, b) => a.age - b.age);
  tx(c, { k: 'rooms', rooms: out.slice(0, 30) });
}

/* ---------- fila (clássico / ranqueado / treino) ---------- */
function qRemove(c) {
  if (!c.qm) return;
  const m = c.qm, q = Q[m], i = q.indexOf(c);
  if (i >= 0) q.splice(i, 1);
  c.qm = '';
  q.forEach(x => tx(x, { k: 'q', n: q.length }));
}
const rWin = p => 100 + ((Date.now() - p.qt) / 1000) * 10;      // janela de pontuação cresce com a espera
function pickPair(q, mode) {
  if (q.length < 2) return null;
  if (mode !== 'r') return [0, 1];
  let best = null, bd = 1e9;
  for (let i = 0; i < q.length; i++) for (let j = i + 1; j < q.length; j++) {
    const d = Math.abs(q[i].r - q[j].r);
    if (d <= Math.max(rWin(q[i]), rWin(q[j])) && d < bd) { bd = d; best = [i, j]; }
  }
  return best;
}
function pair(mode) {
  const q = Q[mode];
  for (; ;) {
    const p = pickPair(q, mode);
    if (!p) break;
    const b = q.splice(p[1], 1)[0], a = q.splice(p[0], 1)[0];
    a.qm = b.qm = '';
    makeMatch(mode, a, b);
  }
}
function makeMatch(mode, a, b) {
  const R = newRoom(mode, false);
  R.phase = 'live';
  const sh = seat(R, 'h', a, a.name, a.r), sg = seat(R, 'g', b, b.name, b.r);
  tx(a, { k: 'match', room: R.code, tok: sh.tok, role: 'h', mode, opp: b.name, or: b.r });
  tx(b, { k: 'match', room: R.code, tok: sg.tok, role: 'g', mode, opp: a.name, or: a.r });
  log('partida', mode, R.code, a.name, 'vs', b.name);
}
function qAdd(c, m) {
  const mode = ['c', 'r', 'x'].includes(m.m) ? m.m : 'c';
  prep(c, m); qRemove(c); lobbyRemove(c); if (c.room) leave(c);
  c.qm = mode; c.qt = Date.now();
  Q[mode].push(c);
  pair(mode);
  if (c.qm) Q[mode].forEach(x => tx(x, { k: 'q', n: Q[mode].length }));
}
setInterval(() => pair('r'), 2000).unref();

/* ---------- torneio (4 jogadores) ---------- */
function lobbyRemove(c) {
  const i = lobby.indexOf(c);
  if (i < 0) return;
  lobby.splice(i, 1);
  lobby.forEach(x => tx(x, { k: 'tn', st: 'lobby', n: lobby.length }));
}
function tqAdd(c, m) {
  prep(c, m); qRemove(c); if (c.room) leave(c);
  if (!lobby.includes(c)) lobby.push(c);
  lobby.forEach(x => tx(x, { k: 'tn', st: 'lobby', n: lobby.length }));
  if (lobby.length >= 4) startTournament();
}
function tsend(e, msg) { e.last = msg; if (tx(e.conn, msg)) e.pend = null; else e.pend = msg; }
function tMatch(T, a, b, stage, idx) {
  const R = newRoom('t', false, { T, stage, idx });
  R.phase = 'live'; T.rooms.push(R);
  const sh = seat(R, 'h', a.conn, a.name, a.r, a), sg = seat(R, 'g', b.conn, b.name, b.r, b);
  a.R = R; a.role = 'h'; b.R = R; b.role = 'g'; a.status = b.status = 'play';
  tsend(a, { k: 'match', room: R.code, tok: sh.tok, role: 'h', mode: 't', opp: b.name, or: b.r, stage });
  tsend(b, { k: 'match', room: R.code, tok: sg.tok, role: 'g', mode: 't', opp: a.name, or: a.r, stage });
  if (!a.conn) startGrace(R, 'h');
  if (!b.conn) startGrace(R, 'g');
  return R;
}
function startTournament() {
  const four = shuffle(lobby.splice(0, 4));
  const T = { id: token(), ents: [], res: [null, null], final: null, done: false, rooms: [] };
  T.ents = four.map(c => { const e = { conn: c, name: c.name, r: c.r, status: 'play', pend: null, last: null, timer: null, R: null, role: '', gone: false }; c.ent = e; return e; });
  tMatch(T, T.ents[0], T.ents[1], 'SEMIFINAL', 0);
  tMatch(T, T.ents[2], T.ents[3], 'SEMIFINAL', 1);
  log('torneio iniciado');
}
function tEntGone(T, e) { e.gone = true; clearTimeout(e.timer); }
function tResult(R, w, wo) {
  if (R.done) return;
  R.done = true;
  const T = R.T, win = R[w].ent, lose = R[other(w)].ent;
  if (R.stage === 'SEMIFINAL') {
    lose.status = 'out'; win.status = 'wait'; T.res[R.idx] = win;
    tsend(lose, { k: 'tn', st: 'out', stage: 'SEMIFINAL' });
    if (T.res[0] && T.res[1]) tAdvance(T); else tsend(win, { k: 'tn', st: 'wait', w: wo ? 1 : 0 });
  } else {
    lose.status = 'out'; win.status = 'champ';
    tsend(lose, { k: 'tn', st: 'out', stage: 'FINAL' });
    tsend(win, { k: 'tn', st: 'champ', w: wo ? 1 : 0 });
    endTournament(T);
  }
}
function tAdvance(T) {
  if (T.final || T.done) return;
  const [a, b] = T.res;
  if (!a || !b) return;
  if (a.gone && b.gone) return endTournament(T);
  if (a.gone || b.gone) {
    const win = a.gone ? b : a;
    win.status = 'champ'; tsend(win, { k: 'tn', st: 'champ', w: 1 });
    return endTournament(T);
  }
  T.final = tMatch(T, a, b, 'FINAL', 0);
}
function endTournament(T) {
  T.done = true;
  setTimeout(() => T.rooms.forEach(closeRoom), 60000).unref();
}

/* ---------- mensagens ---------- */
function onMsg(c, raw, isBinary) {
  if (isBinary) return;
  const now = Date.now();
  if (now - c.sec >= 1000) { c.sec = now; c.cnt = 0; }
  if (++c.cnt > MSG_PER_SEC) { log('flood, desconectando', c.ip); try { c.ws.terminate(); } catch (e) { /* */ } return; }
  const text = raw.toString();
  let m;
  try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || typeof m.k !== 'string') return;
  const R = c.room;
  switch (m.k) {
    case 'ping': tx(c, { k: 'pong' }); break;
    case 'create': create(c, m); break;
    case 'join': join(c, m); break;
    case 'list': listRooms(c); break;
    case 'q': qAdd(c, m); break;
    case 'tq': tqAdd(c, m); break;
    case 'rejoin': rejoin(c, m); break;
    case 'bye': leave(c); break;

    /* convidado -> anfitrião */
    case 'char':
      if (R && c.role === 'g' && R.phase === 'live' && R.h) {
        R.lastChar = { k: 'char', c: int(m.c, 0, 40), s: skin(m.s), rd: m.rd ? 1 : 0 };
        tx(R.h.c, R.lastChar);
      }
      break;
    case 'i':
      if (R && c.role === 'g' && R.phase === 'live' && R.started && R.h && m.v && typeof m.v === 'object') {
        const v = m.v;
        tx(R.h.c, { k: 'i', v: { l: +!!v.l, r: +!!v.r, u: +!!v.u, d: +!!v.d, b: +!!v.b } });
      }
      break;
    case 'a':
      if (R && c.role === 'g' && R.phase === 'live' && R.started && R.h) tx(R.h.c, { k: 'a', a: act(m.a) });
      break;

    /* anfitrião -> convidado */
    case 'start':
      if (R && c.role === 'h' && R.phase === 'live' && R.g && !R.started) {
        R.started = true;
        R.startMsg = { k: 'start', h: int(m.h, 0, 40), hs: skin(m.hs), g: int(m.g, 0, 40), gs: skin(m.gs) };
        R.startOk = tx(R.g.c, R.startMsg);
        R.touch = now;
      }
      break;
    case 's':
      if (R && c.role === 'h' && R.phase === 'live' && R.started && R.g && R.g.c) {
        if (text.length < 8192) R.g.c.ws.readyState === 1 && R.g.c.ws.send(text);
      }
      break;
    case 'over':
      if (R && c.role === 'h' && R.phase === 'live' && R.started) {
        const w = m.w ? 1 : 0;
        setOver(R);
        tx(R.g && R.g.c, { k: 'over', w });
        log('fim de partida', R.code, w ? 'convidado venceu' : 'anfitrião venceu');
        if (R.T) tResult(R, w ? 'g' : 'h', false);
        else if (R.h && !R.h.c && R.g && !R.g.c) closeRoom(R);
      }
      break;
    default: break;
  }
}

/* ---------- WebSocket ---------- */
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024, perMessageDeflate: false });
wss.on('connection', (ws, req) => {
  const origin = req.headers.origin;
  if (ORIGINS.length && origin && !ORIGINS.includes(origin)) { ws.close(1008, 'origin'); return; }
  const ip = (String(req.headers['x-forwarded-for'] || '').split(',')[0] || req.socket.remoteAddress || '').trim();
  const n = ipCount.get(ip) || 0;
  if (n >= MAX_PER_IP || conns.size >= MAX_CONN) { try { ws.send(J({ k: 'err', m: 'SERVIDOR CHEIO' })); } catch (e) { /* */ } ws.close(1013, 'busy'); return; }
  ipCount.set(ip, n + 1);
  const c = { ws, ip, name: 'JOGADOR', r: 1000, room: null, role: null, ent: null, qm: '', qt: 0, cnt: 0, sec: 0 };
  conns.add(c);
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', (d, bin) => { ws.isAlive = true; try { onMsg(c, d, bin); } catch (e) { log('erro msg', e && e.stack); } });
  ws.on('close', () => onClose(c));
  ws.on('error', () => { /* o evento close trata */ });
});

/* detecta conexões mortas (celular que perdeu o sinal) e mantém o proxy do Render ativo */
setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) { /* */ }
  }
}, 25000).unref();

/* limpeza de salas esquecidas */
setInterval(() => {
  const now = Date.now();
  for (const R of rooms.values()) {
    const online = (R.h && R.h.c) || (R.g && R.g.c);
    if (R.phase === 'wait' && now - R.touch > WAIT_ROOM_TTL) { tx(R.h && R.h.c, { k: 'err', m: 'SALA EXPIRADA' }); closeRoom(R); }
    else if (!online && now - R.touch > GRACE * 3 && !(R.T && !R.T.done)) closeRoom(R);
    else if (now - R.made > 3 * 3600 * 1000) closeRoom(R);
  }
}, 30000).unref();

/* ---------- ciclo de vida ---------- */
server.listen(PORT, '0.0.0.0', () => log(`Cota's Kombat server na porta ${PORT}`));
function shutdown(sig) {
  log('encerrando por', sig);
  for (const ws of wss.clients) { try { ws.close(1012, 'restart'); } catch (e) { /* */ } }
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 2500).unref();
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('uncaughtException', e => log('uncaughtException', e && e.stack));
process.on('unhandledRejection', e => log('unhandledRejection', e));
