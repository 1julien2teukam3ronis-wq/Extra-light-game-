// Coin Duel for Cloudflare: a Worker + one Durable Object that runs the whole game over WebSockets.
// Same rules as the Node version. Players, friends, coins and penalties are saved in Durable Object storage.

export default {
  fetch(req, env) {
    try { return route(req, env); } catch (e) { return new Response('Worker error: ' + (e && e.stack || e), { status: 500 }); } // shows the real error instead of 1101
  },
};

function route(req, env) {
    const p = new URL(req.url).pathname;
    if (p === '/ws') {
      if (!env.GAME) return new Response('Durable Object binding GAME (class Game) is missing. Add it in Settings > Bindings.', { status: 500 });
      return env.GAME.get(env.GAME.idFromName('main')).fetch(req); // one object runs the game
    }
    if (p === '/api/orders' || p === '/api/approve' || p === '/api/initiate-payment' || p === '/api/campay-webhook') {
      if (!env.GAME) return new Response('Missing GAME binding', { status: 500 });
      return env.GAME.get(env.GAME.idFromName('main')).fetch(req);
    }
    if (p === '/admin') {
      const k = new URL(req.url).searchParams.get('key') || '';
      if (!env.ADMIN_KEY || k !== env.ADMIN_KEY) return new Response('Forbidden', { status: 403 });
      return new Response(ADMIN, { headers: { 'content-type': 'text/html;charset=utf-8', 'cache-control': 'no-store' } });
    }
    if (p === '/' || p === '/index.html') return new Response(HTML.replace('</body>', () => '<style>' + EXTRA_CSS + '</style><script>' + EXTRA_JS + '</script><script>' + EXTRA_JS2 + '</script></body>'), { headers: { 'content-type': 'text/html;charset=utf-8', 'cache-control': 'no-cache' } });
    return new Response('Not found', { status: 404 });
}

export class Game {
  constructor(ctx, env) {
    ctx.blockConcurrencyWhile(async () => { this.game = createGame(ctx.storage, await ctx.storage.get('db'), env); });
  }
  fetch(req) {
    if (new URL(req.url).pathname.startsWith('/api/')) return this.game.api(req);
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('Expected WebSocket', { status: 426 });
    const [client, server] = Object.values(new WebSocketPair());
    server.accept(); this.game.connect(server);
    return new Response(null, { status: 101, webSocket: client });
  }
}

function createGame(storage, saved, env) {
  let db = { users: {} };
  try { if (saved) db = JSON.parse(saved); } catch (e) {}
  db.users = Object.assign(Object.create(null), db.users); db.orders = db.orders || []; db.txn = db.txn || {}; Object.keys(db.users).forEach(k => { const u = db.users[k]; if (!Array.isArray(u.avatars)) u.avatars = ['default']; if (!u.avatar) u.avatar = 'default'; }); // safe against names like 'constructor'
  let q = Promise.resolve(); // saves run one after another, so an older copy can never overwrite a newer one
  const save = () => { const txt = JSON.stringify(db); q = q.then(() => storage.put('db', txt)).catch(() => {}); };
  const enc = new TextEncoder(), fails = new Map();
  const sha = async (t) => [...new Uint8Array(await crypto.subtle.digest('SHA-256', enc.encode(t)))].map(b => b.toString(16).padStart(2, '0')).join('');
  const sockets = new Map(); let conn;
  const io = { to(id) { const t = { emit(ev, d) { const x = sockets.get(id); if (x) x.emit(ev, d); return t; } }; return t; } };

  // Tiny adapter so the game code below can keep using socket-style on/emit.
  function connect(ws) {
    const s = { id: crypto.randomUUID(), h: Object.create(null), on(ev, cb) { s.h[ev] = cb; },
      emit(ev, d) { try { ws.send(JSON.stringify([ev, d])); } catch (e) {} },
      disconnect() { try { ws.close(1000, 'bye'); } catch (e) {} drop(); } };
    let gone = false, win = 0, cnt = 0;
    const drop = () => { if (gone) return; gone = true; sockets.delete(s.id); if (s.h.disconnect) s.h.disconnect(); };
    sockets.set(s.id, s); conn(s);
    ws.addEventListener('message', (e) => {
      if (typeof e.data !== 'string' || e.data.length > 2000) return;
      const now = Date.now(); if (now - win > 1000) { win = now; cnt = 0; } if (++cnt > 80) return; // max 80 messages per second
      try { const [ev, d] = JSON.parse(e.data); if (ev !== 'disconnect' && s.h[ev]) { const r = s.h[ev](d); if (r && r.catch) r.catch(() => {}); } } catch (err) {}
    });
    ws.addEventListener('close', drop); ws.addEventListener('error', drop);
  }

const online = new Map(), names = new Map(), party = new Map(), matches = new Map(), inMatch = new Map();
const ARENA = 10, SPEED = 6, TICK = 1 / 30;
const ROUND_SEC = 180, WIN_ROUNDS = 4, HP = 50, DMG = 10, SHIELD_HP = 30, SHIELDS = 2, BAN_MIN = 120, BAN_UP_TO_ROUND = 3, R = 0.6, BSPEED = 200, COOL = 0.35;
const SPAWN = [[-8, 0], [8, 0]];
// Wall layouts [centerX, centerZ, width, depth]: one per round, then they repeat. Each has a wall between the players.
const LAYOUTS = [[[0,0,1,10]], [[-3,-3,1,8],[3,3,1,8]], [[0,0,1,14],[-4,3,2,2],[4,-3,2,2]], [[0,0,2,6],[-4,-5,2,2],[4,5,2,2],[-4,5,2,2],[4,-5,2,2]], [[-4,0,1,6],[4,0,1,6],[0,-5,6,1],[0,5,6,1]]];
const rand = () => (Math.random() * 2 - 1) * (ARENA - 1), clamp = (v, m) => Math.max(-m, Math.min(m, v));
const G = 22, JUMP = 8, BR_MIN = 2, BR_MAX = 3, BR_HP = 100, DAY = 864e5, MONTH = 30 * DAY, brq = [];
let brTimer = null;
const AVATARS = ['default', 'girl', 'cop', 'ninja', 'robot', 'wizard'], AV_COST = 5;
const PAY = { orange: '+237 6XX XXX XXX', mtn: '+237 6XX XXX XXX' };
// <== PUT YOUR ORANGE MONEY / MTN NUMBER ON THIS LINE
const PACKS = [[5, '0.20'], [10, '0.50'], [20, '1.00'], [40, '2.00']];
const PLANE_ALT = 120, PLANE_SPD = 40, SHIELD_MAX = 4, SHIELD_EVERY = 20;
const inWater = (m, q) => m.water.some(([cx, cz, w, d]) => Math.abs(q.x - cx) < w / 2 && Math.abs(q.z - cz) < d / 2);
const zone = (m) => 30 + 680 * Math.max(m.t, 0) / 300;
const rng = (s) => () => (s = (s * 1664525 + 1013904223) >>> 0) / 4294967296;
function genMap(id) { // 0 = lake, 1 = river. Obstacle = [x, z, w, d, height]; houses h=4, trees h=7. veh = [type, x, z, angle] (0 car, 1 bicycle, 2 motorbike)
  const r = rng(id ? 777 : 4242), water = id ? [[0, 0, 1000, 120]] : [[-150, 120, 360, 300]], obs = [], veh = [];
  const wet = (x, z, pad) => water.some(([cx, cz, w, d]) => Math.abs(x - cx) < w / 2 + pad && Math.abs(z - cz) < d / 2 + pad);
  for (let i = 0; i < 40; i++) { const x = (r() - .5) * 940, z = (r() - .5) * 940; if (!wet(x, z, 12)) obs.push([x, z, 8 + r() * 6, 8 + r() * 6, 4]); }
  for (let i = 0; i < 260; i++) { const x = (r() - .5) * 980, z = (r() - .5) * 980; if (!wet(x, z, 3)) obs.push([x, z, 1.2, 1.2, 7]); }
  for (let i = 0; i < 15; i++) { const x = (r() - .5) * 940, z = (r() - .5) * 940; if (!wet(x, z, 8)) veh.push([i % 3, x, z, r() * 6.28]); } // a few of each type, never in water
  return { size: 500, water, obs, veh };
}
const MAPS = [genMap(0), genMap(1)];

function move(m, p, A) { // walk + gravity + crouch + collisions (used by duel step and BR)
  const q = m.pos[p], d = m.dir[p]; m.cool[p] -= TICK;
  let vy = (m.vy[p] || 0) - G * TICK, y = Math.max(0, (m.y[p] || 0) + vy * TICK); if (!y) vy = 0; m.y[p] = y; m.vy[p] = vy;
  const vm = m.veh && m.veh[p] != null ? [2.6, 1.6, 2.2][m.vehs[m.veh[p]].t] : 1; // driving: car/bike/motorbike speed multiplier
  const sp = SPEED * vm * (m.cr[p] ? .5 : 1) * (m.br && inWater(m, q) ? .5 : 1);
  q.x += d.x * sp * TICK; q.z += d.z * sp * TICK;
  for (const [cx, cz, w, dp, hh = 3.4] of m.walls.concat(m.shields.filter(h => h.o !== p).map(h => [h.x, h.z, 2.4, 2.4, 1.4]))) {
    if (y > hh - .2) continue; // jumped over it
    const nx = Math.max(cx - w / 2, Math.min(q.x, cx + w / 2)), nz = Math.max(cz - dp / 2, Math.min(q.z, cz + dp / 2));
    const dx = q.x - nx, dz = q.z - nz, dist = Math.hypot(dx, dz);
    if (dist < R) { if (dist > 1e-6) { q.x = nx + dx / dist * R; q.z = nz + dz / dist * R; } else q.x += (q.x < cx ? -1 : 1) * (w / 2 + R); }
  }
  q.x = clamp(q.x, A - R); q.z = clamp(q.z, A - R);
}
function bullets(m, A) { // 3D bullets: height + pitch, hitbox 1.8 standing / 1.1 crouched
  m.fx = [];
  m.bullets = m.bullets.filter(b => {
    const x0 = b.x, z0 = b.z, n = Math.ceil(BSPEED * TICK / .4); let alive = true;
    for (let i = 0; i < n && alive; i++) {
      const s = BSPEED * TICK / n; b.x += b.dx * s; b.z += b.dz * s; b.y += b.dy * s;
      if (b.y < 0 || Math.abs(b.x) > A || Math.abs(b.z) > A || m.walls.some(([cx, cz, w, d, hh = 3.4]) => b.y < hh && Math.abs(b.x - cx) < w / 2 && Math.abs(b.z - cz) < d / 2)) { alive = false; continue; }
      const h = m.shields.find(h => h.o !== b.o && b.y < 1.4 && Math.abs(b.x - h.x) < 1.2 && Math.abs(b.z - h.z) < 1.2);
      if (h) { h.hp -= DMG; alive = false; continue; }
      const e = m.players.find(x => x !== b.o && m.hp[x] > 0 && Math.hypot(b.x - m.pos[x].x, b.z - m.pos[x].z) < R && b.y >= (m.y[x] || 0) && b.y <= (m.y[x] || 0) + (m.cr[x] ? 1.1 : 1.8));
      if (e) { m.hp[e] -= DMG; if (m.kills && m.hp[e] <= 0) m.kills[b.o]++; send(m, 'hit', { p: e }); alive = false; }
    }
    m.fx.push([x0, z0, b.x, b.z]); return alive;
  });
}

// ---- Battle Royale ----
function spawn(m) {
  for (let i = 0; ; i++) {
    const x = (Math.random() - .5) * 900, z = (Math.random() - .5) * 900;
    if (!inWater(m, { x, z }) && !m.walls.some(([cx, cz, w, d]) => Math.abs(x - cx) < w / 2 + 2 && Math.abs(z - cz) < d / 2 + 2) && Object.values(m.pos).every(p => Math.hypot(p.x - x, p.z - z) > 250 - i)) return { x, z };
  }
}
function planeInit(m) { // plane flies from one edge to the opposite edge
  const E = 500, a = (Math.random() - .5) * 600, b = (Math.random() - .5) * 600, sd = Math.random() * 4 | 0;
  const s0 = [[-E, a], [E, a], [a, -E], [a, E]][sd], s1 = [[E, b], [-E, b], [b, E], [b, -E]][sd];
  const L = Math.hypot(s1[0] - s0[0], s1[1] - s0[1]);
  m.plX = s0[0]; m.plZ = s0[1]; m.plDX = (s1[0] - s0[0]) / L * PLANE_SPD; m.plDZ = (s1[1] - s0[1]) / L * PLANE_SPD; m.planeT = L / PLANE_SPD;
}
function brShield(m) { // blue wall that blocks everybody (o:null): on a landed player, else a random spot
  const g = m.players.filter(p => m.pp[p] === 'g'), q = g.length ? m.pos[g[Math.random() * g.length | 0]] : spawn(m);
  m.shields.push({ id: ++m.sid, o: null, x: q.x, z: q.z, hp: SHIELD_HP });
}
function air(m, p) { // 'f' = freefall, 'c' = parachute open; both are steerable with the movement stick
  const f = m.pp[p] === 'f', q = m.pos[p], d = m.dir[p];
  let vy = f ? Math.max((m.vy[p] || 0) - G * TICK, -52) : -6.5, y = m.y[p] + vy * TICK; // terminal velocity in freefall, slow canopy descent
  if (f && y <= 45) { m.pp[p] = 'c'; vy = -6.5; } // canopy opens at 45m
  if (y <= 0) { y = 0; vy = 0; m.pp[p] = 'g'; }
  m.y[p] = y; m.vy[p] = vy;
  const drift = f ? 24 : 9; // horizontal steer speed m/s: fast in freefall, gentle under canopy
  q.x = clamp(q.x + d.x * drift * TICK, 500 - R); q.z = clamp(q.z + d.z * drift * TICK, 500 - R);
}
function brStart() {
  clearTimeout(brTimer); brTimer = null;
  const ps = brq.splice(0, BR_MAX).filter(n => !inMatch.has(n)); if (ps.length < BR_MIN) { brq.push(...ps); return; }
  const k = Math.random() < .5 ? 0 : 1, mp = MAPS[k];
  const m = { id: Math.random().toString(36).slice(2), br: true, players: ps, map: k, walls: mp.obs, water: mp.water, shields: [], sid: 0, bullets: [], fx: [], live: false, freeze: 5, t: 300, pos: {}, face: {}, dir: {}, hp: {}, cool: {}, y: {}, vy: {}, cr: {}, pitch: {}, kills: {}, left: {}, lives: {}, pp: {}, veh: {}, phase: 'plane', shieldT: SHIELD_EVERY };
  planeInit(m);
  m.vehs = (mp.veh || []).map(([t, x, z, a], i) => ({ id: i, t, x, z, a, driver: null })); // parked vehicles
  ps.forEach(p => { m.pos[p] = { x: m.plX, z: m.plZ }; m.face[p] = { x: 0, z: 1 }; m.dir[p] = { x: 0, z: 0 }; m.hp[p] = BR_HP; m.cool[p] = 0; m.kills[p] = 0; m.y[p] = PLANE_ALT; m.pp[p] = 'p'; m.lives[p] = 1; inMatch.set(p, m.id); });
  brShield(m); matches.set(m.id, m);
  send(m, 'br_start', { players: ps, colors: Object.fromEntries(ps.map(p => [p, db.users[p].color])), avs: avMap(ps), map: mp, pos: m.pos });
  run();
}
function brStartOld() {
  clearTimeout(brTimer); brTimer = null;
  const ps = brq.splice(0, BR_MAX).filter(n => !inMatch.has(n)); if (ps.length < BR_MIN) { brq.push(...ps); return; }
  const k = Math.random() < .5 ? 0 : 1, mp = MAPS[k];
  const m = { id: Math.random().toString(36).slice(2), br: true, players: ps, map: k, walls: mp.obs, water: mp.water, shields: [], bullets: [], fx: [], live: false, freeze: 3, t: 300, pos: {}, face: {}, dir: {}, hp: {}, cool: {}, y: {}, vy: {}, cr: {}, pitch: {}, kills: {}, left: {} };
  ps.forEach(p => { m.pos[p] = spawn(m); m.face[p] = { x: 0, z: 1 }; m.dir[p] = { x: 0, z: 0 }; m.hp[p] = BR_HP; m.cool[p] = 0; m.kills[p] = 0; m.y[p] = 0; inMatch.set(p, m.id); });
  matches.set(m.id, m);
  send(m, 'br_start', { players: ps, colors: Object.fromEntries(ps.map(p => [p, db.users[p].color])), map: mp, pos: m.pos });
  run();
}
function out(m, p, why) {
  if (m.veh && m.veh[p] != null) { const v = m.vehs && m.vehs[m.veh[p]]; if (v) v.driver = null; m.veh[p] = null; } // free the vehicle
  m.players = m.players.filter(x => x !== p); inMatch.delete(p);
  if (online.has(p)) io.to(online.get(p)).emit('match_end', { winner: null, reason: why + ' Place #' + (m.players.length + 1), score: m.kills });
  push(p);
}
function brCheck(m) {
  for (const p of [...m.players]) if (m.hp[p] <= 0) {
    if (m.veh && m.veh[p] != null) { const v = m.vehs && m.vehs[m.veh[p]]; if (v) v.driver = null; m.veh[p] = null; } // leave the vehicle behind
    if (m.lives[p] > 0) { // second life: fall from the sky, parachute opens at y 40
      m.lives[p]--; m.hp[p] = BR_HP; m.pos[p] = spawn(m); m.y[p] = 100; m.vy[p] = 0; m.pp[p] = 'f'; m.cr[p] = false; m.dir[p] = { x: 0, z: 0 };
      if (online.has(p)) io.to(online.get(p)).emit('toast', 'Second life!');
    } else out(m, p, 'Eliminated.');
  }
  if (m.players.length < 2) {
    const w = m.players[0];
    if (w) {
      inMatch.delete(w); db.users[w].diamonds = (db.users[w].diamonds || 0) + 1; save();
      if (online.has(w)) { io.to(online.get(w)).emit('match_end', { winner: w, reason: 'Last one standing', score: m.kills }); io.to(online.get(w)).emit('diamond_gain', { n: 1 }); }
      push(w);
    }
    matches.delete(m.id);
  }
}
function brCheckOld(m) {
  for (const p of [...m.players]) if (m.hp[p] <= 0) out(m, p, 'Eliminated.');
  if (m.players.length < 2) {
    const w = m.players[0];
    if (w) { inMatch.delete(w); if (online.has(w)) io.to(online.get(w)).emit('match_end', { winner: w, reason: 'Last one standing', score: m.kills }); push(w); }
    matches.delete(m.id);
  }
}
function brStep(m) {
  m.t -= TICK; const zr = zone(m);
  if (m.phase === 'plane') {
    m.plX += m.plDX * TICK; m.plZ += m.plDZ * TICK;
    if ((m.planeT -= TICK) <= 0) { m.phase = 'play'; m.players.forEach(p => { if (m.pp[p] === 'p') m.pp[p] = 'f'; }); } // auto-eject
  }
  for (const p of m.players) {
    const a = m.pp[p], q = m.pos[p];
    if (a === 'p') { q.x = m.plX; q.z = m.plZ; m.y[p] = PLANE_ALT; m.vy[p] = 0; continue; } // hp frozen in the plane
    if (a !== 'g') { air(m, p); continue; }
    move(m, p, 500); if (Math.hypot(q.x, q.z) > zr) m.hp[p] -= 6 * TICK;
  }
  for (const p of m.players) if (m.veh[p] != null && m.pp[p] === 'g') { const v = m.vehs[m.veh[p]]; v.x = m.pos[p].x; v.z = m.pos[p].z; v.a = Math.atan2(m.face[p].x, m.face[p].z); } // vehicle follows its driver
  bullets(m, 500);
  m.shields = m.shields.filter(h => h.hp > 0);
  if ((m.shieldT -= TICK) <= 0) { m.shieldT = SHIELD_EVERY; if (m.shields.length < SHIELD_MAX) brShield(m); }
}
function brStepOld(m) {
  m.t -= TICK; const zr = zone(m);
  for (const p of m.players) { move(m, p, 500); const q = m.pos[p]; if (Math.hypot(q.x, q.z) > zr) m.hp[p] -= 6 * TICK; }
  bullets(m, 500);
}
function tickBR(m) {
  if (m.freeze > 0 && (m.freeze -= TICK) <= 0) m.live = true;
  if (m.live) brStep(m);
  brCheck(m); if (!matches.has(m.id)) return;
  send(m, 'brstate', { t: Math.ceil(m.t), z: Math.round(zone(m)), ph: m.phase, pl: [+m.plX.toFixed(1), +m.plZ.toFixed(1), +Math.atan2(m.plDX, m.plDZ).toFixed(2)],
    s: m.shields.map(h => [h.o, h.x, h.z, h.hp, h.id]), b: m.fx,
    v: m.vehs.map(v => [v.t, +v.x.toFixed(1), +v.z.toFixed(1), +v.a.toFixed(2), v.driver]),
    p: m.players.map(p => ({ n: p, x: m.pos[p].x, y: m.y[p], z: m.pos[p].z, c: m.cr[p] ? 1 : 0, ch: m.pp[p] === 'c' ? 1 : 0, pp: m.pp[p], fx: m.face[p].x, fz: m.face[p].z, hp: Math.ceil(m.hp[p]), k: m.kills[p] })) });
  m.fx = [];
}
function tickBROld(m) {
  if (m.freeze > 0 && (m.freeze -= TICK) <= 0) m.live = true;
  if (m.live) brStep(m);
  brCheck(m); if (!matches.has(m.id)) return;
  send(m, 'brstate', { t: Math.ceil(m.t), z: Math.round(zone(m)), b: m.fx, p: m.players.map(p => ({ n: p, x: m.pos[p].x, y: m.y[p], z: m.pos[p].z, c: m.cr[p] ? 1 : 0, fx: m.face[p].x, fz: m.face[p].z, hp: Math.ceil(m.hp[p]), k: m.kills[p] })) });
  m.fx = [];
}

const avOf = (n) => (db.users[n] && db.users[n].avatar) || 'default';
const avMap = (ns) => Object.fromEntries(ns.filter(Boolean).map(x => [x, avOf(x)]));
function push(n) { // send a player's lobby view
  const id = online.get(n), u = db.users[n]; if (!id || !u) return;
  const p = party.get(n); if (!p) return;
  io.to(id).emit('lobby', {
    me: n, avatars: u.avatars || ['default'], avatar: u.avatar || 'default', avs: avMap([p.leader, p.guest]), requests: u.requests, coins: u.coins || 0, diamonds: u.diamonds || 0, color: u.color || 'yellow', claimIn: Math.max(0, (u.lastClaim || 0) + 864e5 - Date.now()), colors: Object.fromEntries([p.leader, p.guest].filter(Boolean).map(x => [x, (db.users[x] || {}).color || 'yellow'])), party: { leader: p.leader, guest: p.guest },
    friends: u.friends.map(f => ({ name: f, online: online.has(f),
      busy: inMatch.has(f) || !!(party.get(f) && party.get(f).guest) })),
  });
}
function accept(n, from) {
  const u = db.users[n], v = db.users[from];
  if (!u || !v || !u.requests.includes(from)) return;
  u.requests = u.requests.filter(x => x !== from);
  if (!u.friends.includes(from)) u.friends.push(from);
  if (!v.friends.includes(n)) v.friends.push(n);
  save(); push(n); push(from);
}
function solo(n) { party.set(n, { leader: n, guest: null }); }
function leave(n) {
  const p = party.get(n); if (!p || !p.guest || inMatch.has(n)) return;
  const other = p.leader === n ? p.guest : p.leader;
  solo(n); solo(other); push(n); push(other);
}

conn = (s) => {
  const me = () => names.get(s.id);

  s.on('login', async (raw) => {
    if (me()) return;
    const d = raw && typeof raw === 'object' ? raw : { name: raw };
    let n = String(d.name || '').trim().replace(/\s+/g, ' '); const pw = String(d.pw || '');
    if (!/^[\p{L}\p{N}][\p{L}\p{N}_ -]{2,15}$/u.test(n)) return s.emit('login_error', 'Name: 3-16 letters, numbers, spaces, - or _ (start with a letter or number)');
    if (pw.length < 4 || pw.length > 40) return s.emit('login_error', 'Password: at least 4 characters');
    n = Object.keys(db.users).find(k => k.toLowerCase() === n.toLowerCase()) || n; // one account per name, any letter case
    const f = fails.get(n); if (f && f.until > Date.now()) return s.emit('login_error', 'Too many wrong tries. Wait one minute.');
    const salt = (db.users[n] && db.users[n].salt) || crypto.randomUUID(), h = await sha(salt + ':' + pw);
    const cur = db.users[n]; // read again after the await; everything below runs without waiting
    if (cur && cur.hash && cur.hash !== h) {
      const x = fails.get(n) || { c: 0, until: 0 }; if (++x.c >= 5) { x.c = 0; x.until = Date.now() + 60000; } fails.set(n, x);
      return s.emit('login_error', 'Wrong password');
    }
    if (online.has(n)) return s.emit('login_error', 'That name is online right now');
    if (me()) return;
    fails.delete(n);
    const u0 = db.users[n] = Object.assign({ friends: [], requests: [], coins: 0, diamonds: 0, lastClaim: 0, banUntil: 0, color: 'yellow', avatars: ['default'], avatar: 'default' }, cur);
    if (!u0.hash) { u0.salt = salt; u0.hash = h; } // new account (or an old one with no password yet): this password is now set
    save();
    if (u0.banUntil > Date.now()) return s.emit('login_error', 'Penalty: you can play again in ' + Math.ceil((u0.banUntil - Date.now()) / 60000) + ' min');
    online.set(n, s.id); names.set(s.id, n); solo(n);
    push(n); u0.friends.forEach(push);
  });

  s.on('search', (q) => {
    const n = me(); if (!n) return;
    q = String(q || '').toLowerCase().slice(0, 16); const u = db.users[n];
    s.emit('results', q ? Object.keys(db.users).filter(x => x !== n && !u.friends.includes(x) && x.toLowerCase().includes(q)).slice(0, 8) : []);
  });

  s.on('add', (t) => {
    const n = me(); if (!n) return; const u = db.users[n], v = db.users[t];
    if (!v || t === n || u.friends.includes(t) || v.requests.includes(n)) return;
    if (u.requests.includes(t)) return accept(n, t);
    v.requests.push(n); save(); push(t); s.emit('toast', 'Friend request sent to ' + t);
  });
  s.on('accept', (from) => { const n = me(); if (n) accept(n, String(from)); });
  s.on('decline', (from) => { const n = me(); if (!n) return; const u = db.users[n]; u.requests = u.requests.filter(x => x !== from); save(); push(n); });

  s.on('invite', (t) => {
    const n = me(), p = party.get(n);
    if (!n || p.leader !== n || p.guest || !db.users[n].friends.includes(t) || !online.has(t) || inMatch.has(t) || party.get(t).guest) return;
    io.to(online.get(t)).emit('invited', n); s.emit('toast', 'Invite sent to ' + t);
  });
  s.on('join', (from) => {
    const n = me(), p = party.get(from); if (!n || !p) return;
    if (p.leader !== from || p.guest || inMatch.has(from) || inMatch.has(n) || party.get(n).guest || !db.users[n].friends.includes(from)) return;
    party.set(n, p); p.guest = n; push(n); push(from);
  });
  s.on('leave', () => leave(me()));

  // Only the party leader can start the battle.
  const mine = () => matches.get(inMatch.get(me()));
  s.on('start', () => {
    const n = me(), p = party.get(n);
    if (!n || p.leader !== n || !p.guest || inMatch.has(n)) return;
    const g = p.guest, m = { id: Math.random().toString(36).slice(2), players: [n, g], round: 0, score: { [n]: 0, [g]: 0 } };
    matches.set(m.id, m); inMatch.set(n, m.id); inMatch.set(g, m.id);
    send(m, 'match_start', { players: [n, g], colors: { [n]: db.users[n].color, [g]: db.users[g].color }, avs: avMap([n, g]) });
    newRound(m); run();
  });
  s.on('input', (d) => { // movement direction only; the server decides the real position
    const n = me(), m = mine(); if (!m || !d) return;
    let x = +d.x || 0, z = +d.z || 0; const l = Math.hypot(x, z); if (l > 1) { x /= l; z /= l; }
    m.dir[n] = { x, z };
  });
  s.on('fire', () => {
    const n = me(), m = mine(); if (!m || !m.live || m.cool[n] > 0 || m.hp[n] <= 0 || (m.br && m.pp[n] === 'p')) return;
    m.cool[n] = COOL; const q = m.pos[n], f = m.face[n], pt = (m.pitch || {})[n] || 0;
    m.bullets.push({ o: n, x: q.x + f.x * .9, z: q.z + f.z * .9, y: (m.y[n] || 0) + (m.cr[n] ? .8 : 1.4), dx: f.x, dz: f.z, dy: Math.tan(pt) });
    send(m, 'shot', { o: n });
  });
  s.on('aim', (a) => { // {y: yaw, p: pitch} (a bare number still works)
    const n = me(), m = mine(); if (!m || a == null) return;
    const y = +(typeof a === 'object' ? a.y : a), p = typeof a === 'object' ? +a.p || 0 : 0; if (!isFinite(y)) return;
    m.face[n] = { x: Math.sin(y), z: Math.cos(y) }; (m.pitch || (m.pitch = {}))[n] = clamp(p, 1);
  });
  s.on('jump', () => {
    const n = me(), m = mine(); if (!m || !m.live) return;
    if (m.br && m.pp[n] === 'p') { m.pp[n] = 'f'; m.vy[n] = 0; return; } // leave the plane
    if (m.cr[n] || (m.y[n] || 0) > 0) return; m.vy[n] = JUMP;
  });
  s.on('crouch', (on) => { const n = me(), m = mine(); if (!m || !m.cr) return; m.cr[n] = !!on; });
  s.on('veh', () => { // enter / exit the nearest parked vehicle (BR only)
    const n = me(), m = mine(); if (!m || !m.br) return;
    if (m.pp[n] !== 'g') return s.emit('toast', 'Land first');
    if (m.veh[n] != null) { const v = m.vehs[m.veh[n]]; v.driver = null; m.veh[n] = null; return s.emit('toast', 'Exited vehicle'); }
    let best = -1, bd = 5; // must be within 5m
    m.vehs.forEach((v, i) => { if (v.driver) return; const d = Math.hypot(v.x - m.pos[n].x, v.z - m.pos[n].z); if (d < bd) { bd = d; best = i; } });
    if (best < 0) return s.emit('toast', 'No vehicle nearby');
    const v = m.vehs[best]; v.driver = n; m.veh[n] = best; v.a = Math.atan2(m.face[n].x, m.face[n].z);
  });

  s.on('br_join', (pay) => {
    const n = me(), u = n && db.users[n]; if (!n || inMatch.has(n) || brq.includes(n)) return;
    if (party.get(n).guest) return s.emit('toast', 'Leave your party first');
    const now = Date.now();
    if (now >= Math.max(u.brPass || 0, u.brDay || 0)) { // no active access: charge
      if (pay === 'diamond') { if ((u.diamonds || 0) < 5) return s.emit('toast', 'Need 5 💎'); u.diamonds -= 5; u.brPass = now + MONTH; }
      else if (pay === 'gold') { if ((u.coins || 0) < 2) return s.emit('toast', 'Need 2 🪙'); u.coins -= 2; u.brDay = now + DAY; }
      else return s.emit('br_fee');
      save(); push(n);
    }
    brq.push(n); s.emit('br_q', 1); s.emit('toast', 'Searching ' + brq.length + '/' + BR_MAX);
    if (brq.length >= BR_MAX) brStart(); else if (brq.length >= BR_MIN && !brTimer) brTimer = setTimeout(brStart, 10000);
  });
  s.on('br_cancel', () => { const i = brq.indexOf(me()); if (i >= 0) brq.splice(i, 1); s.emit('br_q', 0); });

  s.on('shield', () => { // small wall around you: 2 per round, breaks after 30 damage
    const n = me(), m = mine(); if (!m || !m.live || m.br) return;
    if (m.left[n] < 1) return s.emit('toast', 'No shields left this round');
    const q = m.pos[n], e = m.pos[m.players.find(x => x !== n)];
    if (Math.hypot(q.x - e.x, q.z - e.z) < 2.8) return s.emit('toast', 'Enemy too close');
    m.left[n]--; m.shields.push({ id: ++m.sid, o: n, x: q.x, z: q.z, hp: SHIELD_HP });
  });
  s.on('quit', () => { const m = mine(), n = me(); if (!m) return; quitter(m, n); if (db.users[n].banUntil > Date.now()) s.disconnect(true); });
  s.on('claim', () => {
    const n = me(); if (!n) return; const u = db.users[n];
    if (Date.now() - (u.lastClaim || 0) < 864e5) return;
    u.coins = (u.coins || 0) + 2; u.lastClaim = Date.now(); save(); push(n); s.emit('toast', '+2 🪙 claimed!');
  });
  s.on('color', (c) => {
    const n = me(); if (!n || !['green', 'blue', 'yellow', 'red'].includes(c)) return;
    db.users[n].color = c; save(); const p = party.get(n); [p.leader, p.guest].filter(Boolean).forEach(push);
  });
  s.on('players', (q) => { // everyone who has ever logged in, online first
    const n = me(); if (!n) return; q = String(q || '').toLowerCase().slice(0, 16); const u = db.users[n];
    s.emit('players', Object.keys(db.users).filter(x => x !== n && x.toLowerCase().includes(q))
      .sort((a, b) => online.has(b) - online.has(a)).slice(0, 40)
      .map(x => ({ name: x, online: online.has(x), friend: u.friends.includes(x) })));
  });
  s.on('buy_avatar', (id) => {
    const n = me(); if (!n) return; const u = db.users[n]; id = String(id);
    if (!AVATARS.includes(id) || u.avatars.includes(id)) return s.emit('toast', 'Not available');
    if ((u.diamonds || 0) < AV_COST) return s.emit('toast', 'Need 5 💎');
    u.diamonds -= AV_COST; u.avatars.push(id); save(); push(n); s.emit('toast', 'Avatar unlocked!');
  });
  s.on('set_avatar', (id) => {
    const n = me(); if (!n) return; const u = db.users[n]; id = String(id);
    if (!u.avatars.includes(id)) return s.emit('toast', 'Not owned');
    u.avatar = id; save(); const p = party.get(n);
    [...new Set([n, p.leader, p.guest].filter(Boolean))].forEach(push); s.emit('toast', 'Avatar set');
  });
  s.on('pay_info', () => s.emit('pay_info', { numbers: PAY, packs: PACKS }));
  s.on('order_create', (d) => {
    const n = me(); if (!n || !d) return; const bad = (t) => s.emit('order_error', t);
    const pack = +d.pack, method = String(d.method), txn = String(d.txn || '').trim().toUpperCase(), sender = String(d.sender || '').trim().slice(0, 30);
    if (!PACKS.some(x => x[0] === pack)) return bad('Invalid pack');
    if (!['orange', 'mtn'].includes(method)) return bad('Invalid payment method');
    if (!/^[A-Z0-9._-]{4,30}$/.test(txn)) return bad('Transaction ID: 4-30 letters or numbers');
    if (db.txn[txn]) return bad('This transaction ID was already used');
    if (db.orders.filter(o => o.name === n && o.status === 'pending').length >= 5) return bad('Too many pending orders');
    db.orders.push({ id: Date.now().toString(36) + Math.random().toString(36).slice(2, 6), name: n, pack, method, txn, sender, at: Date.now(), status: 'pending' });
    db.txn[txn] = n; save(); s.emit('order_ok'); push(n);
  });
  s.on('order_list', (d) => {
    if (!env.ADMIN_KEY || !d || d.key !== env.ADMIN_KEY) return s.emit('order_error', 'Not allowed');
    s.emit('orders', db.orders.slice(-200).reverse());
  });

  s.on('disconnect', () => {
    const n = me(); if (!n) return;
    { const i = brq.indexOf(n); if (i >= 0) brq.splice(i, 1); }
    const m = mine();
    if (m) {
      if (m.veh && m.veh[n] != null) { const v = m.vehs && m.vehs[m.veh[n]]; if (v) v.driver = null; m.veh[n] = null; } // free vehicle on disconnect
      quitter(m, n, true);
    }
    const p = party.get(n); let o = null;
    if (p && p.guest) { o = p.leader === n ? p.guest : p.leader; solo(o); }
    online.delete(n); names.delete(s.id); party.delete(n);
    if (o) push(o); ((db.users[n] && db.users[n].friends) || []).forEach(push);
  });
};

const send = (m, ev, d) => m.players.forEach(p => online.has(p) && io.to(online.get(p)).emit(ev, d));
async function api(req) {
  const u = new URL(req.url), k = u.searchParams.get('key') || '';
  // <== CAMPAY ROUTES (must stay above the ADMIN_KEY check)
  if (u.pathname === '/api/initiate-payment' && req.method === 'POST') return initPay(req);
  if (u.pathname === '/api/campay-webhook') return campayHook(req);
  if (!env.ADMIN_KEY || k !== env.ADMIN_KEY) return new Response('Forbidden', { status: 403 });
  if (u.pathname === '/api/orders' && req.method === 'GET') return Response.json(db.orders.slice(-200).reverse());
  if (u.pathname === '/api/approve' && req.method === 'POST') {
    const o = db.orders.find(x => x.id === u.searchParams.get('id'));
    if (!o || o.status !== 'pending') return new Response('Not pending', { status: 409 });
    const ok = !u.searchParams.get('r'); o.status = ok ? 'approved' : 'rejected';
    if (ok) grantDiamonds(o.name, o.pack); else save();
    if (online.has(o.name)) io.to(online.get(o.name)).emit('toast', ok ? '+' + o.pack + ' 💎 added!' : 'Order rejected');
    return new Response('ok');
  }
  return new Response('Not found', { status: 404 });
}
// Call ONLY after a payment provider confirms a payment (webhook). Never from the client.
function grantDiamonds(name, n) { const u = db.users[name]; if (u) { u.diamonds = (u.diamonds || 0) + n; save(); push(name); } }

// ===== CamPay =====
const CP = () => (env.CAMPAY_BASE || 'https://www.campay.net/api').replace(/\/$/, ''); // demo: https://demo.campay.net/api
const XAF_PER_USD = 600; // <== adjust: PACKS prices are USD, CamPay charges XAF
const packXaf = (pack) => { const x = PACKS.find(p => p[0] === pack); return x ? Math.round(+x[1] * XAF_PER_USD) : 0; };
let cpTok = null, cpExp = 0;
async function cpToken() {
  if (cpTok && Date.now() < cpExp) return cpTok;
  const r = await fetch(CP() + '/token/', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ username: env.CAMPAY_USER, password: env.CAMPAY_PASS }) });
  const j = await r.json().catch(() => ({}));
  if (!r.ok || !j.token) throw new Error('CamPay token failed');
  cpTok = j.token; cpExp = Date.now() + Math.max(60, (+j.expires_in || 300) - 60) * 1000; return cpTok;
}
async function initPay(req) {
  const J = (o, st = 200) => Response.json(o, { status: st });
  if (!env.CAMPAY_USER || !env.CAMPAY_PASS) return J({ error: 'Payments not configured' }, 500);
  let d; try { d = await req.json(); } catch (e) { return J({ error: 'Bad request' }, 400); }
  const name = String(d.username || ''), pack = +d.pack, xaf = packXaf(pack);
  if (!db.users[name]) return J({ error: 'Unknown player' }, 404);
  if (!xaf) return J({ error: 'Invalid pack' }, 400);
  try {
    const tok = await cpToken(), origin = new URL(req.url).origin;
    const r = await fetch(CP() + '/get_payment_link/', { method: 'POST', headers: { 'content-type': 'application/json', Authorization: 'Token ' + tok },
      body: JSON.stringify({ amount: String(xaf), currency: 'XAF', description: pack + ' diamonds for ' + name, external_reference: name + ':' + pack, redirect_url: origin + '/?paid=1', failure_redirect_url: origin + '/?paid=0' }) });
    const j = await r.json().catch(() => ({}));
    if (!r.ok || !j.link) { cpTok = null; return J({ error: 'CamPay refused the request' }, 502); }
    return J({ pay_url: j.link, reference: j.reference });
  } catch (e) { return J({ error: 'Payment service error' }, 502); }
}
async function jwtOk(tok, key) { // CamPay's signature is an HS256 JWT signed with the webhook key
  const p = String(tok || '').split('.'); if (p.length !== 3 || !key) return false;
  const b64 = (s) => Uint8Array.from(atob(s.replace(/-/g, '+').replace(/_/g, '/').padEnd(Math.ceil(s.length / 4) * 4, '=')), c => c.charCodeAt(0));
  try {
    if (JSON.parse(new TextDecoder().decode(b64(p[0]))).alg !== 'HS256') return false;
    const k = await crypto.subtle.importKey('raw', enc.encode(key), { name: 'HMAC', hash: 'SHA-256' }, false, ['verify']);
    return await crypto.subtle.verify('HMAC', k, b64(p[2]), enc.encode(p[0] + '.' + p[1]));
  } catch (e) { return false; }
}
async function campayHook(req) {
  const P = Object.fromEntries(new URL(req.url).searchParams);
  if (req.method === 'POST') { try { Object.assign(P, (req.headers.get('content-type') || '').includes('json') ? await req.json() : Object.fromEntries(await req.formData())); } catch (e) {} }
  if (!(await jwtOk(P.signature, env.CAMPAY_WEBHOOK_KEY))) return new Response('Bad signature', { status: 403 });
  const ref = String(P.reference || '');
  if (P.status !== 'SUCCESSFUL' || !ref) return new Response('ignored');
  if (db.txn[ref]) return new Response('duplicate');
  db.txn[ref] = 1; // lock first, so two webhooks can't both pay out
  let t; try { t = await (await fetch(CP() + '/transaction/' + encodeURIComponent(ref) + '/', { headers: { Authorization: 'Token ' + await cpToken() } })).json(); }
  catch (e) { delete db.txn[ref]; return new Response('verify failed', { status: 502 }); }
  const x = String(t.external_reference || P.external_reference || ''), i = x.lastIndexOf(':'), name = x.slice(0, i), pack = +x.slice(i + 1);
  if (t.status !== 'SUCCESSFUL' || !db.users[name] || !packXaf(pack) || Math.round(+t.amount) !== packXaf(pack)) { delete db.txn[ref]; return new Response('rejected'); }
  db.txn[ref] = name;
  db.orders.push({ id: Date.now().toString(36) + Math.random().toString(36).slice(2, 6), name, pack, method: 'campay', txn: ref, sender: String(P.operator || ''), at: Date.now(), status: 'approved' });
  grantDiamonds(name, pack); // saves + pushes to the player
  if (online.has(name)) io.to(online.get(name)).emit('toast', '+' + pack + ' 💎 added!');
  return new Response('ok');
}

function newRound(m) { // when the score is tied at 4 or more, the next round is sudden death: next point wins
  m.round++; m.sudden = m.score[m.players[0]] === m.score[m.players[1]] && m.score[m.players[0]] >= WIN_ROUNDS; m.walls = LAYOUTS[(m.round - 1) % LAYOUTS.length]; m.live = false; m.freeze = 5; m.pause = 0; m.t = ROUND_SEC;
  m.pos = {}; m.face = {}; m.dir = {}; m.hp = {}; m.left = {}; m.cool = {}; m.bullets = []; m.shields = []; m.sid = 0; m.fx = [];
  m.y = {}; m.vy = {}; m.cr = {}; m.pitch = {};
  m.players.forEach((p, i) => {
    m.pos[p] = { x: SPAWN[i][0], z: SPAWN[i][1] }; m.face[p] = { x: i ? -1 : 1, z: 0 };
    m.dir[p] = { x: 0, z: 0 }; m.hp[p] = HP; m.left[p] = SHIELDS; m.cool[p] = 0;
  });
  send(m, 'round_start', { round: m.round, score: m.score, walls: m.walls, sudden: m.sudden });
}
function endRound(m, winners) {
  if (m.sudden && winners.length > 1) winners = [winners[Math.random() < .5 ? 0 : 1]]; // sudden death: exactly one point winner
  m.live = false; winners.forEach(w => m.score[w]++);
  const [a, b] = m.players, sa = m.score[a], sb = m.score[b];
  send(m, 'round_end', { winners, score: m.score, round: m.round });
  if ((sa >= WIN_ROUNDS || sb >= WIN_ROUNDS) && sa !== sb) {
    m.over = true; setTimeout(() => matches.has(m.id) && finish(m, sa > sb ? a : b, 'Match won'), 2500);
  } else m.pause = 3;
}
function finish(m, winner, reason) {
  m.players.forEach(p => { inMatch.delete(p); if (online.has(p)) io.to(online.get(p)).emit('match_end', { winner, reason, score: m.score }); });
  matches.delete(m.id); m.players.forEach(push);
}
function quitter(m, n, drop) { // leaving during rounds 1-3 = 120 minute penalty
  if (m.br) { m.lives[n] = 0; m.hp[n] = 0; return; }
  if (!m.over && m.round <= BAN_UP_TO_ROUND) {
    db.users[n].banUntil = Date.now() + BAN_MIN * 60000; save();
    if (!drop && online.has(n)) io.to(online.get(n)).emit('banned', BAN_MIN);
  }
  m.over = true; finish(m, m.players.find(x => x !== n), n + ' left the match');
}
function step(m) {
  m.t -= TICK;
  for (const p of m.players) {
    move(m, p, ARENA);
  }
  bullets(m, ARENA);
  m.shields = m.shields.filter(h => h.hp > 0);
  const alive = m.players.filter(p => m.hp[p] > 0);
  if (alive.length < 2) endRound(m, alive.length ? alive : m.players);
  else if (m.t <= 0) { const [a, b] = m.players; endRound(m, m.sudden ? (m.hp[a] === m.hp[b] ? m.players : [m.hp[a] > m.hp[b] ? a : b]) : m.players); } // time up: +1 each (sudden death: higher HP wins)
}

const tick = () => {
  for (const m of [...matches.values()]) {
    try {
      if (m.br) { tickBR(m); m.errs = 0; continue; }
      if (m.pause > 0) { if ((m.pause -= TICK) <= 0) newRound(m); continue; }
      if (m.freeze > 0 && (m.freeze -= TICK) <= 0) m.live = true;
      if (m.live) step(m);
      if (matches.has(m.id)) send(m, 'state', {
        p: m.players.map(p => ({ n: p, x: m.pos[p].x, z: m.pos[p].z, fx: m.face[p].x, fz: m.face[p].z, hp: m.hp[p], sl: m.left[p], y: m.y[p] || 0, c: m.cr[p] ? 1 : 0 })),
        b: m.fx || [], s: m.shields.map(h => [h.o, h.x, h.z, h.hp, h.id]), t: Math.ceil(m.t),
      });
      m.fx = [];
      m.errs = 0;
    } catch (e) {
      console.error('Tick error:', e && e.stack || e);
      m.errs = (m.errs || 0) + 1;
      if (m.errs >= 20) { // the same match keeps failing: end it so players are not stuck
        for (const p of m.players) { inMatch.delete(p); if (online.has(p)) io.to(online.get(p)).emit('match_end', { winner: null, reason: 'Match error', score: m.score || m.kills || {} }); push(p); }
        matches.delete(m.id);
      }
    }
  }
};
let timer = null; // the game loop only runs while a match is being played
const run = () => { if (!timer) timer = setInterval(() => { tick(); if (!matches.size) { clearInterval(timer); timer = null; } }, TICK * 1000); };

return { connect, api };
}

// The game page (index.html) is stored here, so the whole game is only one file.
const ADMIN = `<!DOCTYPE html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Orders</title>
<style>body{margin:0;padding:12px;background:#081226;color:#fff;font-family:system-ui,sans-serif}table{width:100%;border-collapse:collapse;font-size:.85rem}th,td{border:1px solid #ff9d1c;padding:5px;text-align:left}th{background:#12294d}button{background:#ff9d1c;color:#201000;font-weight:700;border:0;border-radius:6px;padding:5px 9px;margin:2px}button.no{background:#c93b3b;color:#fff}.w{overflow-x:auto}</style></head><body>
<h2>Coin Duel orders</h2><div class="w"><table id="t"></table></div>
<script>
const K=new URLSearchParams(location.search).get('key')||'';
const cell=(r,t)=>{const c=r.insertCell();c.textContent=t;return c;};
async function load(){const r=await fetch('/api/orders?key='+encodeURIComponent(K)),t=document.getElementById('t');t.innerHTML='';
 if(!r.ok){t.textContent='Denied';return;}
 const h=t.insertRow();['Player','Pack','Method','Txn','Sender','Date','Status',''].forEach(x=>{const c=document.createElement('th');c.textContent=x;h.appendChild(c);});
 (await r.json()).forEach(o=>{const w=t.insertRow();cell(w,o.name);cell(w,o.pack+' 💎');cell(w,o.method);cell(w,o.txn);cell(w,o.sender);cell(w,new Date(o.at).toLocaleString());cell(w,o.status);
  const c=w.insertCell();
  if(o.status==='pending')[['Approve',''],['Reject','&r=1']].forEach(([l,x])=>{const b=document.createElement('button');b.textContent=l;if(x)b.className='no';
   b.onclick=async()=>{b.disabled=true;await fetch('/api/approve?id='+o.id+'&key='+encodeURIComponent(K)+x,{method:'POST'});load();};c.appendChild(b);});});}
load();setInterval(load,15000);
</script></body></html>`;

const HTML = "<!DOCTYPE html>\n<html lang=\"en\"><head>\n<meta charset=\"utf-8\">\n<meta name=\"viewport\" content=\"width=device-width,initial-scale=1,viewport-fit=cover\">\n<title>Coin Duel</title>\n<style>\n:root{--navy:#081226;--orange:#ff9d1c;--text:#fff}\n*{box-sizing:border-box}[hidden]{display:none!important}\nhtml,body{margin:0;height:100%;overflow:hidden;background:#6fbaff;color:var(--text);font-family:system-ui,sans-serif}\ncanvas{position:fixed;inset:0;width:100%;height:100%}\nbutton,input{font:inherit;border:0;border-radius:6px}\nbutton{background:var(--orange);color:#201000;font-weight:700;padding:5px 9px}\ninput{background:#0b1b36;color:#fff;padding:9px;width:100%}\n#login{position:fixed;inset:0;background:var(--navy);display:flex;flex-direction:column;justify-content:center;gap:10px;padding:28px;max-width:420px;margin:auto}\n#login h1{margin:0;font-size:2.2rem}#err{color:var(--orange);margin:0}#go{padding:12px}\n.panel{position:fixed;background:rgba(8,18,38,.8);border:1px solid var(--orange);border-radius:8px;padding:8px}\n#me{top:10px;left:10px;font-weight:700}\n#sbtn{position:fixed;top:10px;right:10px;width:38px;height:38px;font-size:1.1rem;padding:0}\n#search{top:56px;right:10px;width:min(220px,60vw)}\n#side{right:10px;top:50%;transform:translateY(-50%);width:min(220px,50vw);max-height:46vh;overflow:auto}\n.tabs{display:flex;gap:6px;margin-bottom:6px}.tabs b{flex:1;text-align:center;padding:5px;border-radius:5px;background:#12294d;font-size:.8rem}\n.tabs b.on{background:var(--orange);color:#201000}\n.row{display:flex;align-items:center;gap:6px;padding:5px 0;font-size:.85rem}.row span{flex:1;overflow:hidden;text-overflow:ellipsis}\n.row i{width:9px;height:9px;border-radius:50%;background:#667}.row i.on{background:#3ddc6b}\n.row button{padding:3px 8px;font-size:.75rem}\n#start{position:fixed;right:12px;bottom:calc(14px + env(safe-area-inset-bottom));width:128px;height:44px;font-size:1rem;background:linear-gradient(#ffd23a,#ff8a00)}\n#start:disabled{filter:grayscale(.8);opacity:.7}\n#leave{position:fixed;left:12px;bottom:calc(14px + env(safe-area-inset-bottom));background:#c93b3b;color:#fff}\n#toast{position:fixed;top:12px;left:50%;transform:translateX(-50%);background:var(--navy);padding:6px 12px;border-radius:6px;font-size:.85rem;max-width:60vw;text-align:center}\n#hud{position:fixed;top:0;left:0;right:0;padding:14px;text-align:center;font-size:1.2rem;font-weight:700}\n#pad{position:fixed;bottom:calc(24px + env(safe-area-inset-bottom));left:50%;transform:translateX(-50%);display:grid;grid-template-columns:repeat(3,64px);gap:6px}\n#pad button{height:64px;font-size:1.4rem;touch-action:none}\n\nbody{-webkit-user-select:none;user-select:none;-webkit-touch-callout:none;-webkit-tap-highlight-color:transparent}\ninput{-webkit-user-select:text;user-select:text}button:disabled{opacity:.55}\n#cur{top:56px;left:10px;display:flex;flex-wrap:wrap;gap:6px;align-items:center;max-width:62vw;font-size:.8rem}\n#cur button{padding:3px 8px;font-size:.75rem}\n#gear{position:fixed;top:10px;right:56px;width:38px;height:38px;font-size:1.1rem;padding:0}\n.modal{top:50%;left:50%;transform:translate(-50%,-50%);width:min(320px,90vw);max-height:80vh;overflow:auto;z-index:5}\n.modal h3{margin:0 0 6px}.modal label{display:block;font-size:.8rem;margin:8px 0 2px}.modal>button{margin-top:8px}\ninput[type=range]{padding:0;background:none}.cols{display:flex;gap:6px}.cols button{flex:1;padding:8px 0}\n#mini{position:fixed;top:10px;left:10px;right:auto;bottom:auto;width:96px;height:96px;border:1px solid var(--orange);border-radius:6px;background:rgba(8,18,38,.7)}\n#hud{left:116px;right:52px;padding:10px 0 0;font-size:.9rem;line-height:1.4;white-space:pre;text-shadow:0 1px 3px #000}\n#quit{position:fixed;top:10px;right:10px;width:34px;height:34px;padding:0;background:#c93b3b;color:#fff}\n#joy{position:fixed;left:18px;bottom:calc(24px + env(safe-area-inset-bottom));border-radius:50%;background:rgba(255,255,255,.18);border:2px solid rgba(255,255,255,.45);touch-action:none}\n#knob{position:absolute;left:50%;top:50%;width:42%;height:42%;margin:-21% 0 0 -21%;border-radius:50%;background:var(--orange)}\n#fire,#shd{position:fixed;border-radius:50%;padding:0;font-size:1.3rem;touch-action:none}\n#fire{right:20px;bottom:calc(40px + env(safe-area-inset-bottom));background:#e0443a}\n#shd{right:26px;width:48px;height:48px;background:#3fa7ff}\n#banner{position:fixed;top:30%;left:0;right:0;text-align:center;font-size:1.7rem;font-weight:800;text-shadow:0 2px 6px #000;pointer-events:none}\n#result{text-align:center}\n\n#look{position:fixed;top:0;bottom:0;right:0;width:55%;touch-action:none}\n#xh{position:fixed;left:50%;top:50%;width:26px;height:26px;margin:-13px 0 0 -13px;border:2px solid rgba(255,255,255,.85);border-radius:50%;pointer-events:none}\n#xh:after{content:\"\";position:absolute;left:50%;top:50%;width:4px;height:4px;margin:-2px 0 0 -2px;border-radius:50%;background:#ff3b30}\n#rot{position:fixed;inset:0;z-index:4;background:rgba(8,18,38,.94);display:flex;align-items:center;justify-content:center;text-align:center;font-size:1.3rem;font-weight:700;padding:30px}\n#hud{pointer-events:none}\n</style></head><body>\n<canvas id=\"c\"></canvas>\n<div id=\"login\"><h1>Coin Duel</h1><input id=\"name\" placeholder=\"Choose a username\" maxlength=\"16\" autocomplete=\"off\"><input id=\"pw\" type=\"password\" placeholder=\"Password (min 4). New name = new account\" maxlength=\"40\" autocomplete=\"off\"><button id=\"go\">Enter</button><p id=\"err\"></p></div>\n<div id=\"ui\" hidden>\n  <div id=\"me\" class=\"panel\"></div>\n  <div id=\"cur\" class=\"panel\"><span id=\"coins\">🪙 0</span><span id=\"dia\">💎 0</span><button id=\"plus\">+</button><button id=\"claim\">Claim 2🪙</button></div>\n  <button id=\"gear\">⚙️</button>\n  <div id=\"set\" class=\"panel modal\" hidden><h3>Settings</h3>\n    <label>Control size</label><input id=\"szc\" type=\"range\" min=\"90\" max=\"200\">\n    <label>Shoot button size</label><input id=\"szf\" type=\"range\" min=\"50\" max=\"120\">\n    <label>Avatar color</label><div class=\"cols\" id=\"cols\"></div>\n    <label>Players (online or offline)</label><input id=\"pq\" placeholder=\"Search all players\" maxlength=\"16\"><div id=\"pl\"></div>\n    <button id='avbtn'>Avatars 🧍</button><button id=\"closeSet\">Close</button></div>\n  <div id=\"shop\" class=\"panel modal\" hidden><h3>Diamonds 💎</h3><div id=\"packs\"></div>\n    <p style=\"font-size:.75rem\">Visa, virtual card and PayPal: not connected yet.</p><button id=\"closeShop\">Close</button></div><div id='avshop' class='panel modal' hidden><h3>Avatars 🧍</h3><div id='avgrid'></div><button id='closeAv'>Close</button></div><div id='pay' class='panel modal' hidden><h3>Pay <span id='payPack'></span></h3><p id='payAmt'></p><div class='pm'><b>Orange Money</b><span id='payO'></span></div><div class='pm'><b>MTN MoMo</b><span id='payM'></span></div><label>I paid with</label><div class='cols'><button id='mO' class='mt on'>Orange</button><button id='mM' class='mt'>MTN</button></div><label>Transaction ID</label><input id='txn' maxlength='30' autocomplete='off'><label>Sender name</label><input id='snd' maxlength='30' autocomplete='off'><p id='payErr'></p><p id='payWait' hidden>⏳ Waiting for approval</p><button id='paySend'>Send</button><button id='payBack'>Back</button></div>\n  <button id=\"sbtn\">&#128269;</button>\n  <div id=\"search\" class=\"panel\" hidden><input id=\"q\" placeholder=\"Find a player\" maxlength=\"16\"><div id=\"res\"></div></div>\n  <div id=\"side\" class=\"panel\"><div class=\"tabs\"><b id=\"t1\" class=\"on\">Friends</b><b id=\"t2\">Requests</b></div><div id=\"list\"></div></div>\n  <button id=\"start\">START</button><button id=\"leave\" hidden>Leave</button>\n</div>\n<div id=\"battle\" hidden>\n  <div id=\"look\"></div><canvas id=\"mini\" width=\"96\" height=\"96\"></canvas><div id=\"hud\"></div><div id=\"xh\"></div><button id=\"quit\">✕</button>\n  <div id=\"joy\"><div id=\"knob\"></div></div><button id=\"fire\">🔫</button><button id=\"shd\">🛡<b id=\"sl\">2</b></button>\n  <div id=\"banner\" hidden></div>\n</div>\n<div id=\"rot\" hidden>📱 ↻<br>Turn your phone sideways to play</div>\n<div id=\"result\" class=\"panel modal\" hidden><h3 id=\"rt\"></h3><p id=\"rs\"></p><button id=\"exit\">Exit</button></div>\n<div id='count' hidden></div><div id=\"toast\" hidden></div>\n<script>\n// Socket-style connection over a plain WebSocket (used by Cloudflare). Reconnects automatically.\nfunction io(){const h={},q=[];let ws;\n  const s={on(e,f){(h[e]=h[e]||[]).push(f);},emit(e,d){const m=JSON.stringify([e,d]);if(ws&&ws.readyState===1)ws.send(m);else q.push(m);}};\n  const fire=(e,d)=>(h[e]||[]).forEach(f=>f(d));\n  (function open(){ws=new WebSocket((location.protocol==='https:'?'wss://':'ws://')+location.host+'/ws');\n    ws.onopen=()=>{q.splice(0).forEach(m=>ws.send(m));fire('connect');};\n    ws.onmessage=e=>{try{const[a,b]=JSON.parse(e.data);fire(a,b);}catch(x){console.error(x);}};\n    ws.onclose=()=>{fire('disconnect');setTimeout(open,2000);};})();\n  setInterval(()=>{if(ws&&ws.readyState===1)ws.send('[\"ping\"]');},25000); // keeps the connection alive\n  return s;}\n</script>\n<script src=\"https://cdnjs.cloudflare.com/ajax/libs/three.js/r128/three.min.js\"></script>\n<script>\nif(typeof THREE==='undefined'){document.getElementById('err').textContent='The 3D engine could not load. Check your internet and reload the page.';throw new Error('THREE missing');}\nconst $=id=>document.getElementById(id), socket=io();\nlet D=null, mode='login', tab=1, invites=[], figs={}, units={}, first=true, tt;\nsocket.on('connect',()=>{if(!first)location.reload();first=false;$('err').textContent='';});\nsocket.on('disconnect',()=>{if(mode==='login')$('err').textContent='Cannot reach the game server. Retrying...';});\nconst toast=t=>{const e=$('toast');e.textContent=t;e.hidden=false;clearTimeout(tt);tt=setTimeout(()=>e.hidden=true,2800);};\n\n// ---- 3D scene: one scene, a lobby group and an arena group ----\nconst R=new THREE.WebGLRenderer({canvas:$('c'),antialias:true}),S=new THREE.Scene(),C=new THREE.PerspectiveCamera(50,1,.1,100);\nS.add(new THREE.AmbientLight(0xffffff,.7));const L=new THREE.DirectionalLight(0xffffff,.8);L.position.set(4,8,6);S.add(L);\nconst lobby=new THREE.Group(),arena=new THREE.Group();S.add(lobby,arena);\nconst box=(w,h,d,c,x,y,z,g)=>{const m=new THREE.Mesh(new THREE.BoxGeometry(w,h,d),new THREE.MeshStandardMaterial({color:c}));m.position.set(x,y,z);g.add(m);return m;};\nbox(14,.2,10,0xb9a98f,0,-.1,0,lobby);\n[[-5,2.4,0x3a86c8],[-2.4,3.4,0xd9694a],[.4,2.8,0x3aa6a0],[3.2,3.8,0xe0a23a],[6,2.6,0x3a86c8]].forEach(([x,h,c])=>box(2.2,h,2,c,x,h/2,-6,lobby));\nbox(22,.2,22,0x1d3556,0,-.1,0,arena);\nconst coin=new THREE.Mesh(new THREE.CylinderGeometry(.6,.6,.2,24),new THREE.MeshStandardMaterial({color:0xf2b632}));arena.add(coin);\nfunction person(color){const g=new THREE.Group();\n  box(.8,.9,.4,color,0,1.35,0,g);box(.5,.5,.5,0xf1c9a5,0,2.05,0,g);box(.54,.2,.54,0x222222,0,2.35,0,g);\n  box(.3,.9,.3,0x3b4a6b,-.2,.45,0,g);box(.3,.9,.3,0x3b4a6b,.2,.45,0,g);\n  box(.22,.8,.22,color,-.55,1.35,0,g);box(.22,.8,.22,color,.55,1.35,0,g);return g;}\nfunction tag(t){const c=document.createElement('canvas');c.width=256;c.height=64;const x=c.getContext('2d');\n  x.fillStyle='rgba(8,18,38,.85)';x.fillRect(0,0,256,64);x.fillStyle='#fff';x.font='bold 30px sans-serif';x.textAlign='center';x.fillText(t,128,43);\n  const s=new THREE.Sprite(new THREE.SpriteMaterial({map:new THREE.CanvasTexture(c)}));s.scale.set(1.6,.4,1);s.position.y=2.85;return s;}\nfunction setFigs(p){Object.values(figs).forEach(f=>lobby.remove(f));figs={};\n  const list=[[D.me,-1.1,COL[D.color]||COL.yellow]];const other=p.leader===D.me?p.guest:p.leader;if(other)list.push([other,.9,COL[(D.colors||{})[other]]||0xe05a9a]);\n  list.forEach(([n,x,c])=>{const g=person(c,(D.avs||{})[n]);g.add(tag((p.leader===n?'\\u2605 ':'')+n));g.position.x=x;lobby.add(g);figs[n]=g;});}\nfunction setMode(m){mode=m;const b=m==='battle';\n  $('login').hidden=m!=='login';$('ui').hidden=m!=='lobby';$('battle').hidden=!b;lobby.visible=!b;arena.visible=b;\n  S.background=new THREE.Color(b?0x9fd3f5:0x6fbaff);S.fog=b?new THREE.Fog(0x9fd3f5,30,75):null;\n  if(b){fitCam();}else{C.fov=50;C.updateProjectionMatrix();C.position.set(0,1.8,6.5);C.lookAt(0,1.3,0);}}\nfunction resize(){R.setSize(innerWidth,innerHeight);C.aspect=innerWidth/innerHeight;C.updateProjectionMatrix();if(mode==='battle')fitCam();chkRot();}\naddEventListener('resize',resize);resize();setMode('login');\n(function loop(t){requestAnimationFrame(loop);const k=t/1000;\n  Object.values(figs).forEach((f,i)=>{f.rotation.y=Math.sin(k+i)*.15;f.position.y=Math.sin(k*2+i)*.04;});\n  coin.rotation.y=k*3;if(typeof onFrame==='function')onFrame();R.render(S,C);})(0);\n\n// ---- Lobby UI ----\nfunction row(txt,btns,dot){const r=document.createElement('div');r.className='row';\n  if(dot!==undefined){const d=document.createElement('i');d.className=dot?'on':'';r.appendChild(d);}\n  const s=document.createElement('span');s.textContent=txt;r.appendChild(s);\n  btns.forEach(([l,f])=>{const b=document.createElement('button');b.textContent=l;b.onclick=f;r.appendChild(b);});return r;}\nfunction render(){if(!D)return;const p=D.party,lead=p.leader===D.me;\n  $('me').textContent=D.me;$('coins').textContent='🪙 '+D.coins;$('dia').textContent='💎 '+D.diamonds;claimAt=Date.now()+D.claimIn;tickClaim();$('t2').textContent='Requests'+(D.requests.length+invites.length?' ('+(D.requests.length+invites.length)+')':'');\n  $('t1').className=tab===1?'on':'';$('t2').className=tab===2?'on':'';\n  const list=$('list');list.innerHTML='';\n  if(tab===1){\n    if(!D.friends.length)list.textContent='No friends yet. Tap the search button to add one.';\n    [...D.friends].sort((a,b)=>b.online-a.online).forEach(f=>list.appendChild(row(f.name,\n      f.online&&!f.busy&&lead&&!p.guest?[['Invite',()=>socket.emit('invite',f.name)]]:[],f.online)));\n  }else{\n    if(!D.requests.length&&!invites.length)list.textContent='Nothing new.';\n    invites.forEach(n=>list.appendChild(row(n+' invited you',[['Join',()=>{socket.emit('join',n);invites=invites.filter(x=>x!==n);}]])));\n    D.requests.forEach(n=>list.appendChild(row(n,[['\\u2713',()=>socket.emit('accept',n)],['\\u2715',()=>socket.emit('decline',n)]])));\n  }\n  const st=$('start');st.disabled=!(lead&&p.guest);st.textContent=!lead?'LEADER STARTS':p.guest?'START':'INVITE FIRST';\n  $('leave').hidden=!p.guest;setFigs(p);}\n$('t1').onclick=()=>{tab=1;render();};$('t2').onclick=()=>{tab=2;render();};\n$('sbtn').onclick=()=>{$('search').hidden=!$('search').hidden;$('q').focus();};\n$('q').oninput=()=>socket.emit('search',$('q').value);\n$('start').onclick=()=>socket.emit('start');$('leave').onclick=()=>socket.emit('leave');\n$('go').onclick=()=>socket.emit('login',{name:$('name').value,pw:$('pw').value});\n$('name').onkeydown=$('pw').onkeydown=e=>{if(e.key==='Enter')$('go').click();};\n\nsocket.on('login_error',t=>$('err').textContent=t);\nsocket.on('lobby',d=>{D=d;if(mode==='login')setMode('lobby');if(mode==='lobby')render();});\nsocket.on('results',list=>{const r=$('res');r.innerHTML='';\n  if(!list.length)r.textContent=$('q').value?'No player found.':'';\n  list.forEach(n=>r.appendChild(row(n,[['Add',e=>{socket.emit('add',n);e.target.parentNode.remove();}]])));});\nsocket.on('toast',toast);\nsocket.on('invited',n=>{if(!invites.includes(n))invites.push(n);toast(n+' invited you. Open Requests to join.');render();});\n\n// ---- Settings, shop, sound ----\nconst COL={green:0x2fbf5a,blue:0x3fa7ff,yellow:0xf2c230,red:0xe0443a};\nlet cfg={c:130,f:65},AC,claimAt=0,over=false,W=[],bl=[],shm={},SC={},RD=1,nearT=0,bt,fi=null,lastBeep=0,jid=null,dir={x:0,z:0},tsend=0;\ntry{Object.assign(cfg,JSON.parse(localStorage.getItem('cdcfg')||'{}'));}catch(e){}\nconst beep=(f,d,v)=>{try{AC=AC||new(window.AudioContext||window.webkitAudioContext)();if(AC.state==='suspended')AC.resume();const o=AC.createOscillator(),g=AC.createGain();o.frequency.value=f;g.gain.value=v;o.connect(g);g.connect(AC.destination);o.start();o.stop(AC.currentTime+d);}catch(e){}};\n$('go').addEventListener('click',()=>beep(200,.01,0));\naddEventListener('contextmenu',e=>e.preventDefault());\naddEventListener('selectstart',e=>{if(e.target.tagName!=='INPUT')e.preventDefault();});\nfunction applyCfg(){const J=$('joy'),F=$('fire');J.style.width=J.style.height=cfg.c+'px';F.style.width=F.style.height=cfg.f+'px';\n  $('shd').style.bottom='calc('+(52+cfg.f)+'px + env(safe-area-inset-bottom))';try{localStorage.setItem('cdcfg',JSON.stringify(cfg));}catch(e){}}\n$('szc').value=cfg.c;$('szf').value=cfg.f;\n$('szc').oninput=()=>{cfg.c=+$('szc').value;applyCfg();};$('szf').oninput=()=>{cfg.f=+$('szf').value;applyCfg();};applyCfg();\nObject.keys(COL).forEach(k=>{const b=document.createElement('button');b.textContent=k;b.style.background='#'+COL[k].toString(16).padStart(6,'0');b.onclick=()=>socket.emit('color',k);$('cols').appendChild(b);});\n$('gear').onclick=()=>{$('set').hidden=false;socket.emit('players','');};\n$('closeSet').onclick=()=>$('set').hidden=true;\n$('pq').onfocus=$('pq').oninput=()=>socket.emit('players',$('pq').value);\nsocket.on('players',list=>{const r=$('pl');r.innerHTML='';if(!list.length)r.textContent='No player found.';\n  list.forEach(p=>r.appendChild(row(p.name,p.friend?[]:[['Add',e=>{socket.emit('add',p.name);e.target.remove();}]],p.online)));});\nfunction tickClaim(){const ms=claimAt-Date.now(),b=$('claim');b.disabled=ms>0;b.textContent=ms>0?'\\u23F3 '+new Date(ms).toISOString().substr(11,8):'Claim 2\\u{1FA99}';}\nsetInterval(tickClaim,1000);$('claim').onclick=()=>socket.emit('claim');\n$('plus').onclick=()=>$('shop').hidden=false;$('closeShop').onclick=()=>$('shop').hidden=true;\n[[5,'0.20'],[10,'0.50'],[20,'1.00'],[40,'2.00']].forEach(([n,p])=>$('packs').appendChild(row(n+' \\u{1F48E} \\u2014 $'+p,[['Buy',()=>socket.emit('buy',n)]])));\n\n// ---- Battle: third-person camera, drag the right side to turn, landscape ----\narena.remove(coin);\nconst cv=d=>{const c=document.createElement('canvas');c.width=c.height=128;d(c.getContext('2d'));return c;};\nconst brickC=cv(x=>{x.fillStyle='#8f4a32';x.fillRect(0,0,128,128);x.strokeStyle='#d9c3a5';x.lineWidth=4;\n  for(let r=0;r<4;r++){const y=r*32;x.beginPath();x.moveTo(0,y);x.lineTo(128,y);x.stroke();for(let k=r%2?0:32;k<160;k+=64){x.beginPath();x.moveTo(k,y);x.lineTo(k,y+32);x.stroke();}}});\nconst tileC=cv(x=>{x.fillStyle='#9aa0a8';x.fillRect(0,0,128,128);x.strokeStyle='#7d838c';x.lineWidth=4;x.strokeRect(0,0,128,128);});\nconst tex=(c,rx,ry)=>{const t=new THREE.CanvasTexture(c);t.wrapS=t.wrapT=THREE.RepeatWrapping;t.repeat.set(rx,ry);return t;};\nconst wall=(w,d,x,z,g,col)=>{const m=new THREE.Mesh(new THREE.BoxGeometry(w,3.4,d),new THREE.MeshStandardMaterial({map:tex(brickC,Math.max(w,d)/2.5,1.4),color:col||0xffffff}));m.position.set(x,1.7,z);g.add(m);};\nconst floor=new THREE.Mesh(new THREE.PlaneGeometry(22,22),new THREE.MeshStandardMaterial({map:tex(tileC,11,11)}));floor.rotation.x=-Math.PI/2;floor.position.y=.02;arena.add(floor);\n[[0,-10.5,22,1],[0,10.5,22,1],[-10.5,0,1,22],[10.5,0,1,22]].forEach(([x,z,w,d])=>wall(w,d,x,z,arena,0x9aa3b5));\nconst wallG=new THREE.Group();arena.add(wallG);\nconst fighter=(c,a)=>{const g=person(c,a);box(.18,.18,.8,0x222222,.55,1.3,.5,g);g.scale.setScalar(.8);return g;};\nconst ring=()=>{const g=new THREE.Group();[[0,-1.1,2.4,.3],[0,1.1,2.4,.3],[-1.1,0,.3,2.4],[1.1,0,.3,2.4]].forEach(([x,z,w,d])=>box(w,1.4,d,0x7fd1ff,x,.7,z,g));return g;};\nconst fmt=t=>Math.floor(Math.max(t,0)/60)+':'+String(Math.max(t,0)%60).padStart(2,'0');\nconst banner=(t,ms)=>{const b=$('banner');b.textContent=t;b.hidden=false;clearTimeout(bt);bt=setTimeout(()=>b.hidden=true,ms);};\nfunction fitCam(){C.fov=65;C.far=400;C.updateProjectionMatrix();}\nfunction chkRot(){$('rot').hidden=!(mode==='battle'&&innerHeight>innerWidth);}\nfunction wantLandscape(on){try{if(on){const e=document.documentElement;(e.requestFullscreen?e.requestFullscreen():Promise.reject()).then(()=>screen.orientation&&screen.orientation.lock&&screen.orientation.lock('landscape')).catch(()=>{});}\n  else{if(document.fullscreenElement)document.exitFullscreen().catch(()=>{});if(screen.orientation&&screen.orientation.unlock)screen.orientation.unlock();}}catch(e){}}\nlet yaw=0,needYaw=true,tgt={},tracers=[],stick={x:0,y:0},tSync=0,tSyncT,lid=null,lx=0;\nconst TG=new THREE.BoxGeometry(.07,.07,1),TM=new THREE.MeshBasicMaterial({color:0xffe9a0});\nconst inWall=(x,z)=>Math.abs(x)>9.7||Math.abs(z)>9.7||W.some(([cx,cz,w,d])=>Math.abs(x-cx)<w/2+.35&&Math.abs(z-cz)<d/2+.35);\nfunction camUpdate(p){const fx=Math.sin(yaw),fz=Math.cos(yaw),ox=-fx*4.2-fz*.8,oz=-fz*4.2+fx*.8;let k=1;\n  while(k>.15&&inWall(p.x+ox*k,p.z+oz*k))k-=.1;           // never put the camera inside a wall\n  C.position.set(p.x+ox*k,1.5+1.2*k,p.z+oz*k);C.lookAt(p.x+fx*16,1.2,p.z+fz*16);}\nfunction onFrame(){if(mode!=='battle'||!D||!units[D.me])return;\n  for(const p in units){const t=tgt[p],u=units[p];if(t){u.position.x+=(t.x-u.position.x)*.45;u.position.z+=(t.z-u.position.z)*.45;}}\n  units[D.me].rotation.y=yaw;camUpdate(units[D.me].position);\n  tracers=tracers.filter(t=>{if(--t.life>0)return true;arena.remove(t.m);return false;});}\nfunction gunshot(v){try{AC=AC||new(window.AudioContext||window.webkitAudioContext)();if(AC.state==='suspended')AC.resume();\n  const t=AC.currentTime,n=AC.sampleRate*.35|0,buf=AC.createBuffer(1,n,AC.sampleRate),d=buf.getChannelData(0);\n  for(let i=0;i<n;i++)d[i]=(Math.random()*2-1)*Math.pow(1-i/n,3);                      // sharp crack that dies away\n  const s=AC.createBufferSource(),f=AC.createBiquadFilter(),g=AC.createGain();s.buffer=buf;f.type='lowpass';f.frequency.setValueAtTime(5000,t);f.frequency.exponentialRampToValueAtTime(400,t+.25);\n  g.gain.value=v;s.connect(f);f.connect(g);g.connect(AC.destination);s.start(t);\n  const o=AC.createOscillator(),g2=AC.createGain();o.frequency.setValueAtTime(160,t);o.frequency.exponentialRampToValueAtTime(40,t+.15);   // low thump\n  g2.gain.setValueAtTime(v*.9,t);g2.gain.exponentialRampToValueAtTime(.001,t+.18);o.connect(g2);g2.connect(AC.destination);o.start(t);o.stop(t+.2);}catch(e){}}\nfunction sendMove(){const u=-stick.y,s=stick.x;socket.emit('input',{x:u*Math.sin(yaw)-s*Math.cos(yaw),z:u*Math.cos(yaw)+s*Math.sin(yaw)});}  // stick is relative to the camera\nfunction sync(force){const n=Date.now();if(!force&&n-tSync<40){clearTimeout(tSyncT);tSyncT=setTimeout(()=>sync(true),50);return;}\n  clearTimeout(tSyncT);tSync=n;socket.emit('aim',yaw);sendMove();}\n\nsocket.on('match_start',({players,colors,avs})=>{Object.values(units).forEach(u=>arena.remove(u));units={};tgt={};\n  players.forEach(p=>{const g=fighter(COL[colors[p]]||COL.yellow,(avs||{})[p]);g.add(tag(p));arena.add(g);units[p]=g;});\n  over=false;['result','search','set','shop'].forEach(i=>$(i).hidden=true);setMode('battle');wantLandscape(true);chkRot();});\nsocket.on('round_start',d=>{W=d.walls;SC=d.score;RD=d.round;wallG.clear();W.forEach(([x,z,w,dd])=>wall(w,dd,x,z,wallG));\n  Object.values(shm).forEach(g=>arena.remove(g));shm={};tracers.forEach(t=>arena.remove(t.m));tracers=[];needYaw=true;\n  banner('Round '+d.round+(d.sudden?' \\u2014 SUDDEN DEATH: next point wins':' \\u2014 get ready'),2300);});\nsocket.on('round_end',d=>{SC=d.score;banner(d.winners.length>1?'Draw: +1 point each':d.winners[0]===D.me?'You won the round!':d.winners[0]+' won the round',2500);});\nsocket.on('shot',({o})=>{if(o===D.me){gunshot(.5);return;}const a=units[o],b=units[D.me],d=a&&b?Math.hypot(a.position.x-b.position.x,a.position.z-b.position.z):10;gunshot(Math.max(.1,Math.min(.45,1.2-d/18)));});\nsocket.on('hit',({p})=>{if(p===D.me)beep(110,.18,.25);else beep(1100,.05,.12);});\nsocket.on('state',s=>{const me=s.p.find(q=>q.n===D.me),en=s.p.find(q=>q.n!==D.me);if(!me||!en||!units[me.n])return;\n  if(needYaw){yaw=Math.atan2(me.fx,me.fz);s.p.forEach(q=>units[q.n].position.set(q.x,0,q.z));needYaw=false;sync(true);}\n  s.p.forEach(q=>{tgt[q.n]={x:q.x,z:q.z};if(q.n!==me.n)units[q.n].rotation.y=Math.atan2(q.fx,q.fz);});\n  (s.b||[]).forEach(([x0,z0,x1,z1])=>{const len=Math.hypot(x1-x0,z1-z0);if(len<.01)return;const m=new THREE.Mesh(TG,TM);m.scale.z=len;m.position.set((x0+x1)/2,1.25,(z0+z1)/2);m.rotation.y=Math.atan2(x1-x0,z1-z0);arena.add(m);tracers.push({m,life:4});});\n  const seen={};s.s.forEach(h=>{const k=h[4];seen[k]=1;\n    if(!shm[k]){shm[k]=ring();shm[k].position.set(h[1],0,h[2]);arena.add(shm[k]);}\n    shm[k].children.forEach(c=>c.material.color.setHex(h[3]>20?0x7fd1ff:h[3]>10?0xffc04a:0xff5a4a));});\n  Object.keys(shm).forEach(k=>{if(!seen[k]){arena.remove(shm[k]);delete shm[k];}});\n  $('hud').textContent=D.me+' '+(SC[D.me]||0)+' : '+(SC[en.n]||0)+' '+en.n+'\\nRound '+RD+'  \\u23F1 '+fmt(s.t)+'\\n\\u2764 '+me.hp+'  vs  \\u2764 '+en.hp;\n  $('sl').textContent=me.sl;\n  const cx=$('mini').getContext('2d'),k2=96/22;cx.clearRect(0,0,96,96);cx.fillStyle='#b5532f';\n  W.forEach(([x,z,w,d])=>cx.fillRect((x-w/2+11)*k2,(z-d/2+11)*k2,w*k2,d*k2));\n  [[en,'#ff3b30'],[me,'#ffd60a']].forEach(([q,col])=>{cx.fillStyle=col;cx.beginPath();cx.arc((q.x+11)*k2,(q.z+11)*k2,4,0,7);cx.fill();});\n  cx.strokeStyle='#ffd60a';cx.lineWidth=2;cx.beginPath();cx.moveTo((me.x+11)*k2,(me.z+11)*k2);cx.lineTo((me.x+11)*k2+Math.sin(yaw)*11,(me.z+11)*k2+Math.cos(yaw)*11);cx.stroke();\n  if(Math.hypot(me.x-en.x,me.z-en.z)<3&&Date.now()>nearT){nearT=Date.now()+5000;beep(300,.25,.12);banner('Enemy heard me!',1200);try{speechSynthesis.speak(new SpeechSynthesisUtterance('Enemy heard me'));}catch(e){}}\n});\nsocket.on('match_end',({winner,reason,score})=>{score=score||{};over=true;fireOff();const o=Object.keys(score).find(k=>k!==D.me);\n  $('rt').textContent=winner===D.me?'\\u{1F3C6} Victory!':'\\u{1F480} Defeat';$('rs').textContent=reason+' ('+(score[D.me]||0)+' : '+(score[o]||0)+')';$('result').hidden=false;});\n$('exit').onclick=()=>{$('result').hidden=true;setMode('lobby');wantLandscape(false);chkRot();render();};\nsocket.on('banned',m=>{alert('You left the match. Penalty: '+m+' minutes without playing.');location.reload();});\n$('quit').onclick=()=>{if(!over&&confirm('Quit the match? Leaving during rounds 1-3 gives a 120 minute penalty.'))socket.emit('quit');};\n\n// ---- Controls: joystick (left), camera drag (right side), fire and shield ----\nconst joy=$('joy'),knob=$('knob'),look=$('look');\nfunction jset(e){const r=joy.getBoundingClientRect(),h=r.width/2;let x=(e.clientX-r.left-h)/h,y=(e.clientY-r.top-h)/h;const l=Math.hypot(x,y);if(l>1){x/=l;y/=l;}if(l<.12){x=0;y=0;}\n  stick={x,y};knob.style.transform='translate('+x*h*.5+'px,'+y*h*.5+'px)';sync();}\njoy.addEventListener('pointerdown',e=>{e.preventDefault();jid=e.pointerId;joy.setPointerCapture(jid);jset(e);});\njoy.addEventListener('pointermove',e=>{if(e.pointerId===jid)jset(e);});\nconst jend=e=>{if(e.pointerId!==jid)return;jid=null;stick={x:0,y:0};knob.style.transform='';sync(true);};\njoy.addEventListener('pointerup',jend);joy.addEventListener('pointercancel',jend);\nlook.addEventListener('pointerdown',e=>{e.preventDefault();lid=e.pointerId;lx=e.clientX;look.setPointerCapture(lid);});\nlook.addEventListener('pointermove',e=>{if(e.pointerId!==lid)return;yaw-=(e.clientX-lx)*.008;lx=e.clientX;sync();});\nconst lend=e=>{if(e.pointerId!==lid)return;lid=null;sync(true);};\nlook.addEventListener('pointerup',lend);look.addEventListener('pointercancel',lend);\nconst go=()=>{if(!over)socket.emit('fire');};\nconst fireOn=e=>{e.preventDefault();if(fi)return;go();fi=setInterval(go,120);};\nfunction fireOff(){clearInterval(fi);fi=null;}\n$('fire').addEventListener('pointerdown',fireOn);\n['pointerup','pointercancel','pointerleave'].forEach(t=>$('fire').addEventListener(t,fireOff));\n$('shd').addEventListener('pointerdown',e=>{e.preventDefault();if(!over)socket.emit('shield');});\n</script></body></html>\n";

const EXTRA_JS2 = String.raw`
// ===== avatars =====
const AVI={default:'🧍',girl:'👧',cop:'👮',ninja:'🥷',robot:'🤖',wizard:'🧙'};
const _p0=person;
person=function(color,av){
  if(!av||av==='default'||!AVI[av])return _p0(color);
  const g=new THREE.Group(),rb=av==='robot',gl=av==='girl';
  const sk={girl:0xffd8b5,robot:0xb8c4d0,ninja:0x111111}[av]||0xf1c9a5;
  const lg={girl:color,cop:0x1b2a4a,ninja:0x222222,robot:0x6b7a8a,wizard:0x3a2a6b}[av];
  const ac=rb?0x8a97a6:color,ax=rb?.65:.55;
  box(rb?1:gl?.7:.8,.9,rb?.5:.4,ac,0,1.35,0,g);box(rb?.6:.5,.5,.5,sk,0,2.05,0,g);
  if(av==='wizard')box(.9,.7,.5,lg,0,.5,0,g);else{box(.3,.9,.3,lg,-.2,.45,0,g);box(.3,.9,.3,lg,.2,.45,0,g);}
  box(.22,.8,.22,ac,-ax,1.35,0,g);box(.22,.8,.22,ac,ax,1.35,0,g);
  if(gl){box(.56,.18,.56,0x9a4a2a,0,2.36,0,g);box(.56,.6,.16,0x9a4a2a,0,2,-.3,g);box(.2,.5,.2,0x9a4a2a,0,1.55,-.36,g);}
  if(av==='cop'){box(.62,.14,.62,0x14213d,0,2.38,0,g);box(.5,.05,.3,0x0b1320,0,2.3,.4,g);box(.12,.12,.02,0xffd83d,.2,1.5,.21,g);}
  if(av==='ninja'){box(.46,.1,.02,0xf1c9a5,0,2.08,.26,g);box(.54,.1,.54,0xe0443a,0,2.25,0,g);}
  if(rb){box(.3,.3,.04,color,0,1.4,.27,g);box(.1,.08,.02,0x3ddcff,-.14,2.1,.26,g);box(.1,.08,.02,0x3ddcff,.14,2.1,.26,g);box(.06,.3,.06,0x6b7a8a,0,2.45,0,g);box(.12,.12,.12,0xff3b30,0,2.65,0,g);}
  if(av==='wizard'){const h=new THREE.Mesh(new THREE.ConeGeometry(.42,.9,6),new THREE.MeshStandardMaterial({color:0x3a2a6b}));h.position.set(0,2.8,0);g.add(h);
    box(.85,.06,.85,0x3a2a6b,0,2.33,0,g);box(.4,.3,.1,0xeeeeee,0,1.85,.27,g);}
  return g;};
function renderAv(){const g=$('avgrid');g.innerHTML='';if(!D)return;
  Object.keys(AVI).forEach(id=>{const own=(D.avatars||['default']).includes(id),cur=D.avatar===id,c=document.createElement('div');
    c.className='avc'+(cur?' cur':'');c.innerHTML='<div class="ic">'+AVI[id]+'</div><div>'+id+'</div>';
    const b=document.createElement('button');b.textContent=cur?'In use':own?'Use':'Buy 5💎';b.disabled=cur;
    b.onclick=()=>socket.emit(own?'set_avatar':'buy_avatar',id);c.appendChild(b);g.appendChild(c);});}
$('avbtn').onclick=()=>{$('set').hidden=true;$('avshop').hidden=false;renderAv();};
$('closeAv').onclick=()=>$('avshop').hidden=true;

// ===== manual payment =====
let PI=null,pk=null,pm='orange',waitDia=null;
const buildPacks=l=>{const k=$('packs');k.innerHTML='';l.forEach(([n,p])=>k.appendChild(row(n+' 💎 — $'+p,[['Buy',()=>pickPack(n,p)]])));};
buildPacks([[5,'0.20'],[10,'0.50'],[20,'1.00'],[40,'2.00']]);
$('plus').onclick=()=>{socket.emit('pay_info');$('shop').hidden=false;};
socket.on('pay_info',d=>{PI=d;buildPacks(d.packs);});
const setM=m=>{pm=m;$('mO').classList.toggle('on',m==='orange');$('mM').classList.toggle('on',m==='mtn');};
$('mO').onclick=()=>setM('orange');$('mM').onclick=()=>setM('mtn');
function pickPack(n,p){pk=n;$('payPack').textContent=n+' 💎';$('payAmt').textContent='Amount: $'+p;
  $('payO').textContent=PI?PI.numbers.orange:'';$('payM').textContent=PI?PI.numbers.mtn:'';
  $('txn').value='';$('payErr').textContent='';$('payWait').hidden=true;$('paySend').disabled=false;$('shop').hidden=true;$('pay').hidden=false;}
$('paySend').onclick=async()=>{ // CamPay: get a payment link, then go there
  $('payErr').textContent='';$('paySend').disabled=true;
  try{const r=await fetch('/api/initiate-payment',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({username:D.me,pack:pk})}),j=await r.json();
    if(!r.ok||!j.pay_url)throw new Error(j.error||'Payment failed');
    location.href=j.pay_url;
  }catch(e){$('payErr').textContent=e.message;$('paySend').disabled=false;}};
$('payBack').onclick=()=>{$('pay').hidden=true;$('shop').hidden=false;};
socket.on('order_ok',()=>{$('payErr').textContent='';$('payWait').hidden=false;$('paySend').disabled=true;waitDia=D?D.diamonds:null;});
socket.on('order_error',t=>{$('payErr').textContent=t;$('payWait').hidden=true;$('paySend').disabled=false;});

// ===== 5 second countdown =====
let ci=null,cdOn=false;
function startCount(){clearInterval(ci);let n=5;cdOn=true;const e=$('count');e.hidden=false;e.textContent=n;
  ci=setInterval(()=>{n--;if(n>0){e.textContent=n;return;}clearInterval(ci);e.textContent='GO!';cdOn=false;setTimeout(()=>{if(!cdOn)e.hidden=true;},400);},1000);}
socket.on('match_start',startCount);socket.on('round_start',startCount);socket.on('br_start',startCount);
['fire','shd'].forEach(i=>$(i).addEventListener('pointerdown',e=>{if(cdOn)e.stopImmediatePropagation();},true));

// ===== BR: blue walls, plane, canopy =====
let plane=null,PLT=null,PH='plane',myPP='g',inP=false;
function shieldSync(list,par){const seen={};list.forEach(h=>{const k=h[4];seen[k]=1;
    if(!shm[k]){shm[k]=ring();shm[k].position.set(h[1],0,h[2]);par.add(shm[k]);}
    shm[k].children.forEach(c=>c.material.color.setHex(h[3]>20?0x7fd1ff:h[3]>10?0xffc04a:0xff5a4a));});
  Object.keys(shm).forEach(k=>{if(!seen[k]){par.remove(shm[k]);delete shm[k];}});}
function mkPlane(){const p=new THREE.Group();
  box(3,3,16,0x9aa0a8,0,0,0,p);box(18,.5,3.5,0x858c94,0,-.2,1,p);box(7,.5,2.5,0x858c94,0,.4,-7,p);box(.5,3.5,2.5,0x858c94,0,2,-7,p);
  p.position.y=120;return p;}
function resetAir(){inP=false;myPP='g';$('jmp').classList.remove('plane');$('jmp').textContent='⬆';}
socket.on('br_start',({players,pos})=>{resetAir();shm={};PLT=null;PH='plane';plane=mkPlane();
  const q=pos[players[0]]||{x:0,z:0};plane.position.set(q.x,120,q.z);brG.add(plane);['avshop','pay'].forEach(i=>$(i).hidden=true);});
socket.on('match_start',()=>['avshop','pay'].forEach(i=>$(i).hidden=true));
socket.on('brstate',s=>{if(!BR||!D||!s||!s.p)return;const me=s.p.find(q=>q.n===D.me);
  PH=s.ph;PLT=s.pl;shieldSync(s.s,brG);
  s.p.forEach(q=>{const u=units[q.n];if(!u)return;u.visible=q.pp!=='p'&&!DRIVERS[q.n];
    if(q.ch&&!u.userData.can){const g=new THREE.Group();
      const dome=new THREE.Mesh(new THREE.ConeGeometry(2,1.3,12),new THREE.MeshStandardMaterial({color:0xff8a1f,side:THREE.DoubleSide}));dome.rotation.x=Math.PI;dome.position.y=4.2;g.add(dome);
      const cap=new THREE.Mesh(new THREE.CylinderGeometry(.18,.18,.7,8),new THREE.MeshStandardMaterial({color:0xe8e8e8}));cap.position.y=3.4;g.add(cap);
      const lm=new THREE.MeshBasicMaterial({color:0x333333});
      [[-.85,-.85],[.85,-.85],[-.85,.85],[.85,.85]].forEach(([x,z])=>{const l=new THREE.Mesh(new THREE.BoxGeometry(.04,1.7,.04),lm);l.position.set(x*.8,2.5,z*.8);l.rotation.z=-x*.3;l.rotation.x=z*.3;g.add(l);});
      u.add(g);u.userData.can=g;}
    else if(!q.ch&&u.userData.can){u.remove(u.userData.can);u.userData.can=null;}});
  if(me){myPP=me.pp;const ip=me.pp==='p';if(ip!==inP){inP=ip;$('jmp').classList.toggle('plane',ip);$('jmp').textContent=ip?'JUMP ✈️':'⬆';}}});
socket.on('match_end',()=>{clearInterval(ci);cdOn=false;$('count').hidden=true;resetAir();});
const _of=onFrame;
onFrame=function(){_of();if(mode!=='battle'||!BR||!plane||!D||!units[D.me])return;
  plane.visible=PH==='plane';
  if(PLT){plane.position.x+=(PLT[0]-plane.position.x)*.5;plane.position.z+=(PLT[1]-plane.position.z)*.5;plane.rotation.y=PLT[2];}
  if(myPP==='p'){const a=PLT?PLT[2]:0;C.position.set(plane.position.x-Math.sin(a)*30,134,plane.position.z-Math.cos(a)*30);C.lookAt(plane.position.x,120,plane.position.z);}};

// ===== winner diamond animation =====
let gainN=0;
function playGain(){const d=$('dia'),r=d.getBoundingClientRect(),e=document.createElement('div');e.className='dg';e.textContent='💎';
  e.style.left=(r.left+r.width/2-12)+'px';e.style.top=r.top+'px';document.body.appendChild(e);setTimeout(()=>e.remove(),1250);
  d.classList.add('flash');setTimeout(()=>d.classList.remove('flash'),1300);}
socket.on('diamond_gain',()=>{gainN=1;if(mode==='lobby')render();});

// ===== one render wrapper for avatars / payment / gain =====
const _r4=render;render=function(){_r4();
  if(!$('avshop').hidden)renderAv();
  if(waitDia!==null&&D&&D.diamonds>waitDia){waitDia=null;$('pay').hidden=true;}
  if(gainN&&mode==='lobby'){gainN=0;setTimeout(playGain,150);}};
`;

// ===== Client add-ons injected into the page (modes, jump/crouch, pitch camera, Battle Royale) =====
const EXTRA_CSS = `
#modes{position:fixed;left:50%;bottom:calc(14px + env(safe-area-inset-bottom));transform:translateX(-50%);display:flex;gap:6px}
#modes button{background:#12294d;color:#fff;border:1px solid var(--orange);padding:9px 12px}
#modes button.on{background:var(--orange);color:#201000}
/* --- modern circular touch buttons: joystick on the left, actions bottom-right --- */
.ab{position:fixed;width:58px;height:58px;border-radius:50%;padding:0;font-size:1.35rem;touch-action:none;user-select:none;-webkit-user-select:none;
  background:radial-gradient(circle at 35% 28%,rgba(255,255,255,.3),rgba(18,41,77,.92) 62%);
  color:#fff;border:2px solid var(--orange);
  box-shadow:0 5px 12px rgba(0,0,0,.5),inset 0 1px 4px rgba(255,255,255,.28)}
.ab:active,.ab.on{background:radial-gradient(circle at 35% 28%,#ffe7ae,var(--orange) 68%);color:#201000;transform:scale(.93)}
#fire{right:20px;bottom:calc(40px + env(safe-area-inset-bottom));
  background:radial-gradient(circle at 35% 28%,#ff9d8f,#c62f25 68%);border-color:#ffb9b2;
  box-shadow:0 5px 14px rgba(224,68,58,.55),inset 0 1px 4px rgba(255,255,255,.3)}
#shd{right:26px;width:48px;height:48px}
#jmp{right:calc(20px + var(--f,65px) + 14px);bottom:calc(40px + env(safe-area-inset-bottom));width:62px;height:62px}
#crc{right:calc(20px + var(--f,65px) + 14px);bottom:calc(40px + 76px + env(safe-area-inset-bottom))}
#veh{right:calc(20px + (var(--f,65px) + 14px)*2);bottom:calc(40px + env(safe-area-inset-bottom));border-color:#3ddc6b}
#avgrid{display:grid;grid-template-columns:repeat(3,1fr);gap:6px}
.avc{background:#12294d;border:1px solid #2a4a7a;border-radius:8px;padding:6px 3px;text-align:center;font-size:.7rem}
.avc.cur{border-color:var(--orange)}.avc .ic{font-size:1.9rem;line-height:1.2}
.avc button{width:100%;margin-top:4px;padding:5px 2px;font-size:.7rem}.avc button:disabled{background:#3a4a66;color:#fff}
.pm{display:flex;justify-content:space-between;gap:8px;font-size:.8rem;padding:4px 0;border-bottom:1px solid #12294d}
.mt{background:#12294d;color:#fff}.mt.on{background:var(--orange);color:#201000}
#payErr{color:#ff6b5a;font-size:.8rem;margin:4px 0}#payWait{color:var(--orange);font-weight:700;margin:4px 0}
#packs .row button{min-width:64px}
#count{position:fixed;inset:0;z-index:7;display:flex;align-items:center;justify-content:center;font-size:22vw;font-weight:900;color:#fff;text-shadow:0 4px 14px #000;pointer-events:none}
#jmp.plane{width:170px;height:62px;border-radius:31px;font-size:1.15rem;right:auto;left:50%;transform:translateX(-50%);bottom:calc(30px + env(safe-area-inset-bottom));background:linear-gradient(#ffd23a,#ff8a00);color:#201000;border-color:#fff}
.dg{position:fixed;z-index:8;pointer-events:none;font-size:1.6rem;animation:dgup 1.2s ease-out forwards}
@keyframes dgup{from{transform:translateY(0);opacity:1}to{transform:translateY(-60px);opacity:0}}
@keyframes dgflash{0%,100%{transform:scale(1);color:#fff}50%{transform:scale(1.5);color:#ffd23a}}
#dia.flash{display:inline-block;animation:dgflash .6s 2}`;

const EXTRA_JS = String.raw`
let pitch=0,crch=false,BR=false,OB=[],MS=9.7,MP=null,lm='duel',queued=false,ly=0,zoneM=null;
let vehM={},DRIVERS={}; // vehicles: meshes by id + player names currently driving
const brG=new THREE.Group();brG.visible=false;S.add(brG);

// ---- Lobby mode buttons + fee dialog + touch buttons (joystick left, actions bottom-right) ----
$('ui').insertAdjacentHTML('beforeend','<div id="modes"><button id="m1" class="on">1v1 Friends</button><button id="m2">Battle Royale</button></div><div id="fee" class="panel modal" hidden style="z-index:6"><h3>Battle Royale entry</h3><p style="font-size:.85rem">Pay once per day, or get a monthly pass.</p><div class="cols"><button id="payg">2 🪙 / day</button><button id="payd">5 💎 / month</button></div><button id="payx">Cancel</button></div>');
$('battle').insertAdjacentHTML('beforeend','<button id="jmp" class="ab" title="Jump">⬆</button><button id="crc" class="ab" title="Crouch">⬇</button><button id="veh" class="ab" title="Vehicle" hidden>🚗</button>');
function applyMode(){const b=lm==='br',s=$('start');$('m1').className=b?'':'on';$('m2').className=b?'on':'';$('side').hidden=b;
  if(b){$('leave').hidden=true;s.disabled=false;s.textContent=queued?'CANCEL':'PLAY FFA';}}
const _r=render;render=function(){_r();applyMode();};
const _sm=setMode;setMode=function(m){_sm(m);const b=m==='battle'&&BR;brG.visible=b;
  if(b){arena.visible=false;S.background=new THREE.Color(0x8ec9ee);S.fog=new THREE.Fog(0xaad9f2,110,430);}}; // sky color + fog hides the map edge
$('m1').onclick=()=>{lm='duel';render();};$('m2').onclick=()=>{lm='br';render();};
$('start').onclick=()=>{if(lm!=='br')return socket.emit('start');socket.emit(queued?'br_cancel':'br_join');};
socket.on('br_q',v=>{queued=!!v;applyMode();});socket.on('br_fee',()=>$('fee').hidden=false);
$('payg').onclick=()=>{$('fee').hidden=true;socket.emit('br_join','gold');};
$('payd').onclick=()=>{$('fee').hidden=true;socket.emit('br_join','diamond');};
$('payx').onclick=()=>$('fee').hidden=true;

// ---- Touch buttons: jump / crouch / vehicle (fire + shield keep their existing handlers) ----
const setF=()=>document.body.style.setProperty('--f',($('szf').value||65)+'px'); // lets the layout track the fire-button size setting
setF();$('szf').addEventListener('input',setF);
$('jmp').addEventListener('pointerdown',e=>{e.preventDefault();if(!cdOn)socket.emit('jump');}); // also ejects from the plane (server handles pp 'p')
$('crc').addEventListener('pointerdown',e=>{e.preventDefault();if(cdOn)return;crch=!crch;$('crc').classList.toggle('on',crch);socket.emit('crouch',crch);});
$('veh').addEventListener('pointerdown',e=>{e.preventDefault();if(!cdOn)socket.emit('veh');});
const rst=()=>{pitch=0;crch=false;$('crc').classList.remove('on');};
socket.on('round_start',rst);
socket.on('match_start',()=>{BR=false;MS=9.7;rst();setMode('battle');});
look.addEventListener('pointerdown',e=>{ly=e.clientY;});
look.addEventListener('pointermove',e=>{if(e.pointerId!==lid)return;pitch=Math.max(-.5,Math.min(.9,pitch-(e.clientY-ly)*.006));ly=e.clientY;sync();});
function sync(force){const n=Date.now();if(!force&&n-tSync<40){clearTimeout(tSyncT);tSyncT=setTimeout(()=>sync(true),50);return;}
  clearTimeout(tSyncT);tSync=n;socket.emit('aim',{y:yaw,p:pitch});sendMove();}
socket.on('state',s=>s.p.forEach(q=>{const t=tgt[q.n];if(t){t.y=q.y;t.c=q.c;}}));

// ---- Full-body third-person camera (orbit + right shoulder offset, pitch aware) ----
const cw=(x,y,z)=>y<.2||Math.abs(x)>MS||Math.abs(z)>MS||(BR?OB:W).some(([cx,cz,w,d,h=3.4])=>y<h&&Math.abs(x-cx)<w/2+.3&&Math.abs(z-cz)<d/2+.3);
function camUpdate(p){const cp=Math.cos(pitch),fx=Math.sin(yaw)*cp,fy=Math.sin(pitch),fz=Math.cos(yaw)*cp,rx=-Math.cos(yaw),rz=Math.sin(yaw),hy=p.y+(crch?1:1.6);
  let k=1,x,y,z;for(;;){x=p.x-fx*5.5*k+rx*k;y=hy-fy*5.5*k+.5*k;z=p.z-fz*5.5*k+rz*k;if(k<=.2||!cw(x,y,z))break;k-=.1;}
  C.position.set(x,y,z);C.lookAt(x+fx*30,y+fy*30,z+fz*30);}
function onFrame(){if(mode!=='battle'||!D||!units[D.me])return;
  for(const p in units){const t=tgt[p],u=units[p];if(t){u.position.x+=(t.x-u.position.x)*.45;u.position.z+=(t.z-u.position.z)*.45;u.position.y+=((t.y||0)-u.position.y)*.4;u.scale.y=.8*(t.c?.6:1);}}
  units[D.me].rotation.y=yaw;camUpdate(units[D.me].position);
  tracers=tracers.filter(t=>{if(--t.life>0)return true;t.m.parent&&t.m.parent.remove(t.m);return false;});}

// ---- Vehicle models: car (t=0), bicycle (t=1), motorbike (t=2) ----
function mkVeh(t){const g=new THREE.Group();
  if(t===0){box(2,.7,4.2,0xd23c3c,0,.75,0,g);box(1.8,.6,2,0xaad8f0,0,1.35,-.2,g); // body + cabin
    const wg=new THREE.CylinderGeometry(.45,.45,.4,10),wm=new THREE.MeshStandardMaterial({color:0x1c1c1c});
    [[-1,-1.4],[1,-1.4],[-1,1.4],[1,1.4]].forEach(([x,z])=>{const w=new THREE.Mesh(wg,wm);w.rotation.z=Math.PI/2;w.position.set(x,.45,z);g.add(w);});}
  else if(t===1){const wg=new THREE.CylinderGeometry(.55,.55,.1,10),wm=new THREE.MeshStandardMaterial({color:0x222222}); // wheels
    [-.95,.95].forEach(z=>{const w=new THREE.Mesh(wg,wm);w.rotation.z=Math.PI/2;w.position.set(0,.55,z);g.add(w);});
    box(.08,1,1.6,0x3fa7ff,0,.9,0,g);box(.7,.08,.08,0x222222,0,1.42,-.9,g);box(.08,.4,.08,0x222222,0,1.2,.8,g);}
  else{const wg=new THREE.CylinderGeometry(.5,.5,.28,10),wm=new THREE.MeshStandardMaterial({color:0x222222});
    [-1,1].forEach(z=>{const w=new THREE.Mesh(wg,wm);w.rotation.z=Math.PI/2;w.position.set(0,.5,z);g.add(w);});
    box(.5,.5,2.1,0xe07b1f,0,.85,0,g);box(.6,.5,.7,0x2b2b2b,0,1.15,.35,g); // tank + seat
    box(.06,.5,.06,0x9aa0a8,-.3,1.35,-.75,g);box(.06,.5,.06,0x9aa0a8,.3,1.35,-.75,g);} // handlebar
  return g;}
function vehSync(list){DRIVERS={};const seen={};
  list.forEach((v,i)=>{seen[i]=1;if(v[4])DRIVERS[v[4]]=1;
    if(!vehM[i]){vehM[i]=mkVeh(v[0]);brG.add(vehM[i]);}
    vehM[i].position.x+=(v[1]-vehM[i].position.x)*.4;vehM[i].position.z+=(v[2]-vehM[i].position.z)*.4;vehM[i].rotation.y=v[3];});
  Object.keys(vehM).forEach(i=>{if(!seen[i]){brG.remove(vehM[i]);delete vehM[i];}});}

// ---- Battle Royale scene: sun + sky, grass, ocean, trees, houses ----
function inst(geo,col,a){const m=new THREE.InstancedMesh(geo,new THREE.MeshStandardMaterial({color:col}),a.length),d=new THREE.Object3D();
  a.forEach(([x,y,z,sx,sy,sz],i)=>{d.position.set(x,y,z);d.scale.set(sx,sy,sz);d.updateMatrix();m.setMatrixAt(i,d.matrix);});m.frustumCulled=false;brG.add(m);}
socket.on('br_start',({players,colors,map,pos,avs})=>{
  Object.values(units).forEach(u=>u.parent&&u.parent.remove(u));units={};tgt={};
  while(brG.children.length)brG.remove(brG.children[0]);
  BR=true;OB=map.obs;MS=map.size-.5;MP=map;queued=false;yaw=0;rst();vehM={};DRIVERS={};$('veh').hidden=true;
  const sun=new THREE.DirectionalLight(0xfff3d6,1);sun.position.set(150,200,80);brG.add(sun); // warm sun for depth
  brG.add(new THREE.HemisphereLight(0xcfe8ff,0x3e6b35,.35)); // sky/ground bounce
  const g=new THREE.Mesh(new THREE.PlaneGeometry(1000,1000),new THREE.MeshStandardMaterial({color:0x4f9a44}));g.rotation.x=-Math.PI/2;brG.add(g); // grass
  const pgeo=new THREE.CircleGeometry(1,20),pmat=new THREE.MeshStandardMaterial({color:0x46883a}); // darker grass patches
  for(let i=0;i<26;i++){const p=new THREE.Mesh(pgeo,pmat);p.rotation.x=-Math.PI/2;p.scale.setScalar(6+Math.random()*14);p.position.set((Math.random()-.5)*940,.015,(Math.random()-.5)*940);brG.add(p);}
  map.water.forEach(([x,z,w,d])=>{const m=new THREE.Mesh(new THREE.PlaneGeometry(w,d),new THREE.MeshStandardMaterial({color:0x1e6fd9,transparent:true,opacity:.92}));m.rotation.x=-Math.PI/2;m.position.set(x,.05,z);brG.add(m);}); // ocean
  const B=new THREE.BoxGeometry(1,1,1),CN=new THREE.ConeGeometry(1,1,6),H=map.obs.filter(o=>o[4]===4),T=map.obs.filter(o=>o[4]===7);
  inst(B,0xe0c9a0,H.map(([x,z,w,d])=>[x,2,z,w,4,d])); // house walls
  inst(CN,0xc4553a,H.map(([x,z,w,d])=>[x,5,z,Math.max(w,d)*.8,2,Math.max(w,d)*.8])); // roofs
  inst(B,0x6b4a2b,T.map(([x,z])=>[x,1.5,z,.6,3,.6])); // trunks
  inst(CN,0x2e7d32,T.map(([x,z])=>[x,4.6,z,2.6,4,2.6])); // lower foliage
  inst(CN,0x43a047,T.map(([x,z])=>[x,7.1,z,1.7,2.6,1.7])); // top foliage
  (map.veh||[]).forEach((v,i)=>{const m=mkVeh(v[0]);m.position.set(v[1],0,v[2]);m.rotation.y=v[3];brG.add(m);vehM[i]=m;}); // parked vehicles
  zoneM=new THREE.Mesh(new THREE.CylinderGeometry(1,1,60,48,1,true),new THREE.MeshBasicMaterial({color:0x3fa7ff,transparent:true,opacity:.25,side:THREE.DoubleSide}));zoneM.position.y=30;brG.add(zoneM);
  players.forEach(p=>{if(!pos[p])return;const f=fighter(COL[colors[p]]||COL.yellow,(avs||{})[p]);f.add(tag(p));f.position.set(pos[p].x,120,pos[p].z);brG.add(f);units[p]=f;});
  over=false;['result','search','set','shop','fee'].forEach(i=>$(i).hidden=true);
  setMode('battle');wantLandscape(true);chkRot();sync(true);});
socket.on('brstate',s=>{if(!D||!MP||!s||!s.p)return;const me=s.p.find(q=>q.n===D.me);if(!me)return;
  Object.keys(units).forEach(n=>{if(!s.p.some(q=>q.n===n)){brG.remove(units[n]);delete units[n];}});
  s.p.forEach(q=>{if(!units[q.n])return;tgt[q.n]={x:q.x,y:q.y,z:q.z,c:q.c};if(q.n!==D.me)units[q.n].rotation.y=Math.atan2(q.fx,q.fz);});
  vehSync(s.v||[]);
  let meV=null;(s.v||[]).forEach((v,i)=>{if(v[4]===D.me)meV=i;});
  const nearV=meV!=null||(me.pp==='g'&&(s.v||[]).some(v=>v[4]!==D.me&&Math.hypot(v[1]-me.x,v[2]-me.z)<4.5));
  const vb=$('veh');vb.hidden=!nearV;vb.textContent=meV!=null?'🚶':'🚗';vb.classList.toggle('on',meV!=null); // DRIVE / EXIT
  (s.b||[]).forEach(([x0,z0,x1,z1])=>{const len=Math.hypot(x1-x0,z1-z0);if(len<.01)return;const m=new THREE.Mesh(TG,TM);m.scale.z=len;m.position.set((x0+x1)/2,1.4,(z0+z1)/2);m.rotation.y=Math.atan2(x1-x0,z1-z0);brG.add(m);tracers.push({m,life:4});});
  if(zoneM)zoneM.scale.set(s.z,1,s.z);
  $('hud').textContent='Alive '+s.p.length+'   ⏱ '+fmt(s.t)+'\n❤ '+me.hp+'   Kills '+me.k;
  const cx=$('mini').getContext('2d'),k=96/1000;cx.clearRect(0,0,96,96);cx.fillStyle='#1e6fd9';
  MP.water.forEach(([x,z,w,d])=>cx.fillRect((x-w/2+500)*k,(z-d/2+500)*k,w*k,d*k));
  cx.strokeStyle='#3fa7ff';cx.beginPath();cx.arc(48,48,s.z*k,0,7);cx.stroke();
  s.p.forEach(q=>{if(q.n!==me.n&&Math.hypot(q.x-me.x,q.z-me.z)>120)return;cx.fillStyle=q.n===me.n?'#ffd60a':'#ff3b30';cx.beginPath();cx.arc((q.x+500)*k,(q.z+500)*k,3,0,7);cx.fill();});
  cx.fillStyle='#fff';(s.v||[]).forEach(v=>cx.fillRect((v[1]+500)*k-2,(v[2]+500)*k-2,4,4)); // vehicles on the minimap
});`;
