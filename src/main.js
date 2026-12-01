import { Cluster, makeNodeIds } from './cluster.js';
import { LEADER, CANDIDATE, FOLLOWER, MSG } from './raft.js';
import { makeRng } from './rng.js';

const canvas = document.getElementById('stage');
const ctx = canvas.getContext('2d');
const $ = (id) => document.getElementById(id);

const NODE_RADIUS = 34;
const COLORS = {
  leader: '#f0b429',
  candidate: '#6aa9ff',
  follower: '#6b7688',
  vote: '#b58cff',
  append: '#4fd1c5',
  cut: '#ff6b6b',
  ink: '#e8eef8',
  dim: '#79859a',
};

const state = {
  cluster: null,
  playing: true,
  speed: 8, // ticks per second
  accumulator: 0,
  lastFrame: 0,
  seed: 7,
  layout: [],
  chaos: 0,
  chaosRng: makeRng(99),
};

function newCluster(seed = state.seed) {
  state.cluster = new Cluster({ size: 5, seed });
  state.cluster.run(90);
  state.accumulator = 0;
  state.layout = [];
  render();
}

// ---------------------------------------------------------------- geometry

function layout() {
  const w = canvas.width;
  const h = canvas.height;
  const cx = w / 2;
  const cy = h / 2 + 6;
  const radius = Math.min(w, h) * 0.34;
  const nodes = [...state.cluster.nodes.values()];
  state.layout = nodes.map((node, index) => {
    const angle = -Math.PI / 2 + (index * Math.PI * 2) / nodes.length;
    return {
      node,
      x: cx + Math.cos(angle) * radius,
      y: cy + Math.sin(angle) * radius,
      angle,
    };
  });
}

function positionOf(id) {
  return state.layout.find((item) => item.node.id === id);
}

function curve(a, b, bend = 26) {
  const midX = (a.x + b.x) / 2;
  const midY = (a.y + b.y) / 2;
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const len = Math.hypot(dx, dy) || 1;
  return { cx: midX - (dy / len) * bend, cy: midY + (dx / len) * bend };
}

function pointOnCurve(a, b, control, t) {
  const inv = 1 - t;
  return {
    x: inv * inv * a.x + 2 * inv * t * control.cx + t * t * b.x,
    y: inv * inv * a.y + 2 * inv * t * control.cy + t * t * b.y,
  };
}

// ---------------------------------------------------------------- rendering

function render() {
  layout();
  const { width, height } = canvas;
  ctx.clearRect(0, 0, width, height);
  const cluster = state.cluster;
  const renderNow = cluster.now + state.accumulator * state.speed;

  drawLinks(cluster);
  drawMessages(cluster, renderNow);
  for (const item of state.layout) drawNode(item, cluster);
  drawPanel(cluster);
}

function drawLinks(cluster) {
  for (let i = 0; i < state.layout.length; i += 1) {
    for (let j = i + 1; j < state.layout.length; j += 1) {
      const a = state.layout[i];
      const b = state.layout[j];
      const cut = cluster.network.isCut(a.node.id, b.node.id);
      const control = curve(a, b);
      ctx.save();
      ctx.beginPath();
      ctx.moveTo(a.x, a.y);
      ctx.quadraticCurveTo(control.cx, control.cy, b.x, b.y);
      if (cut) {
        ctx.setLineDash([6, 7]);
        ctx.strokeStyle = 'rgba(255,107,107,0.5)';
        ctx.lineWidth = 1.6;
      } else {
        ctx.strokeStyle = 'rgba(120,140,170,0.16)';
        ctx.lineWidth = 1.2;
      }
      ctx.stroke();
      if (cut) {
        ctx.setLineDash([]);
        ctx.fillStyle = 'rgba(255,107,107,0.75)';
        ctx.font = '12px ui-monospace, Menlo, monospace';
        ctx.textAlign = 'center';
        ctx.fillText('✕', control.cx, control.cy + 4);
      }
      ctx.restore();
    }
  }
}

function drawMessages(cluster, renderNow) {
  for (const item of cluster.network.queue) {
    const a = positionOf(item.message.from);
    const b = positionOf(item.message.to);
    if (!a || !b) continue;
    const span = Math.max(1, item.at - item.sentAt);
    const t = Math.max(0, Math.min(1, (renderNow - item.sentAt) / span));
    const control = curve(a, b);
    const point = pointOnCurve(a, b, control, t);
    const isVote = item.message.type === MSG.VOTE_REQUEST || item.message.type === MSG.VOTE_REPLY;
    const isAppend = item.message.type === MSG.APPEND;
    const hasEntries = isAppend && item.message.entries.length > 0;
    ctx.save();
    ctx.beginPath();
    ctx.arc(point.x, point.y, hasEntries ? 4.4 : 3.2, 0, Math.PI * 2);
    ctx.fillStyle = isVote ? COLORS.vote : hasEntries ? COLORS.append : 'rgba(120,170,220,0.5)';
    ctx.shadowColor = ctx.fillStyle;
    ctx.shadowBlur = hasEntries ? 12 : 6;
    ctx.fill();
    ctx.restore();
  }
}

function drawNode({ node, x, y }, cluster) {
  const alive = node.running;
  const color =
    node.state === LEADER ? COLORS.leader : node.state === CANDIDATE ? COLORS.candidate : COLORS.follower;

  ctx.save();
  if (node.state === LEADER && alive) {
    ctx.beginPath();
    ctx.arc(x, y, NODE_RADIUS + 8, 0, Math.PI * 2);
    ctx.fillStyle = 'rgba(240,180,41,0.10)';
    ctx.fill();
  }

  ctx.beginPath();
  ctx.arc(x, y, NODE_RADIUS, 0, Math.PI * 2);
  ctx.fillStyle = alive ? '#131b27' : '#0c1017';
  ctx.fill();
  ctx.lineWidth = 2.4;
  if (alive) {
    ctx.strokeStyle = color;
  } else {
    ctx.setLineDash([4, 5]);
    ctx.strokeStyle = '#39434f';
  }
  ctx.stroke();
  ctx.setLineDash([]);

  // progress ring: how much of the election timeout has elapsed
  if (alive && node.state !== LEADER) {
    const window = Math.max(1, node.electionWindow ?? 20);
    const fraction = Math.max(0, Math.min(1, 1 - (node.electionDeadline - cluster.now) / window));
    ctx.beginPath();
    ctx.arc(x, y, NODE_RADIUS + 5, -Math.PI / 2, -Math.PI / 2 + fraction * Math.PI * 2);
    ctx.strokeStyle = node.state === CANDIDATE ? 'rgba(181,140,255,0.8)' : 'rgba(106,169,255,0.35)';
    ctx.lineWidth = 2;
    ctx.stroke();
  }

  ctx.textAlign = 'center';
  ctx.fillStyle = alive ? COLORS.ink : '#5c6675';
  ctx.font = '600 15px ui-sans-serif, system-ui, sans-serif';
  ctx.fillText(node.id, x, y + 1);

  ctx.font = '10.5px ui-monospace, Menlo, monospace';
  ctx.fillStyle = alive ? color : '#4d5665';
  const label = alive
    ? node.state === CANDIDATE
      ? `cand ${node.votesGranted.size}/${node.quorum()}`
      : `term ${node.currentTerm}`
    : 'down';
  ctx.fillText(label, x, y + 16);

  // log length as a small bar under the node
  const entries = node.log.length;
  if (entries > 0 && alive) {
    const width = Math.min(72, 11 * entries);
    const committedWidth = Math.min(width, 11 * node.commitIndex);
    ctx.fillStyle = 'rgba(120,140,170,0.22)';
    ctx.fillRect(x - width / 2, y + NODE_RADIUS + 10, width, 4);
    ctx.fillStyle = '#7ee787';
    ctx.fillRect(x - width / 2, y + NODE_RADIUS + 10, committedWidth, 4);
  }
  ctx.restore();
}

function drawPanel(cluster) {
  const leader = cluster.leader();
  $('badge-term').textContent = `term ${Math.max(...[...cluster.nodes.values()].map((n) => n.currentTerm))}`;
  $('badge-leader').textContent = leader ? `leader ${leader.id}` : 'no leader';

  const badge = $('badge-violations');
  const count = cluster.violations.length;
  badge.textContent = `${count} violation${count === 1 ? '' : 's'}`;
  badge.className = count === 0 ? 'badge ok' : 'badge bad';

  const reference = leader ?? [...cluster.nodes.values()].sort((a, b) => b.applied.length - a.applied.length)[0];
  const applied = reference ? reference.applied : [];
  $('commit-count').textContent = String(applied.length);
  const log = $('log');
  const signature = applied.join('\u0000');
  if (log.dataset.signature !== signature) {
    log.dataset.signature = signature;
    log.innerHTML = '';
    applied.slice(-12).forEach((command, index) => {
      const item = document.createElement('li');
      const position = applied.length - Math.min(12, applied.length) + index + 1;
      const strong = document.createElement('b');
      strong.textContent = `#${position}`;
      item.append(strong, document.createTextNode(command));
      log.appendChild(item);
    });
  }

  const events = $('events');
  const recent = cluster.events.slice(-10).reverse();
  events.innerHTML = '';
  for (const event of recent) {
    const item = document.createElement('li');
    const time = document.createElement('span');
    time.className = 't';
    time.textContent = `t${event.at}`;
    item.appendChild(time);
    item.appendChild(document.createTextNode(describe(event)));
    if (event.kind === 'violation') item.className = 'bad';
    else if (event.kind === 'crash' || event.kind === 'cut') item.className = 'warn';
    events.appendChild(item);
  }
}

function describe(event) {
  switch (event.kind) {
    case 'vote_request':
      return `${event.from} asks ${event.to} for a vote (term ${event.term})`;
    case 'replicate':
      return `${event.from} → ${event.to} ${event.count} entr${event.count === 1 ? 'y' : 'ies'}`;
    case 'propose':
      return `${event.node} appends "${event.command}" at #${event.index}`;
    case 'crash':
      return `${event.node} crashed`;
    case 'restart':
      return `${event.node} restarted`;
    case 'cut':
      return `cut ${event.from} ↔ ${event.to}`;
    case 'heal':
      return `healed ${event.from} ↔ ${event.to}`;
    case 'heal_all':
      return 'all links healed';
    case 'election_start':
      return `${event.node} starts an election for term ${event.term}`;
    case 'leader_elected':
      return `${event.node} is leader for term ${event.term}`;
    case 'step_down':
      return `${event.node} steps down (term ${event.term})`;
    case 'commit':
      return `${event.node} committed through #${event.index}`;
    case 'violation':
      return `VIOLATION ${event.kind}`;
    default:
      return event.kind;
  }
}

// ---------------------------------------------------------------- simulation

function frame(timestamp) {
  const cluster = state.cluster;
  if (!state.lastFrame) state.lastFrame = timestamp;
  const dt = Math.min(0.25, (timestamp - state.lastFrame) / 1000);
  state.lastFrame = timestamp;

  if (state.playing) {
    state.accumulator += dt * state.speed;
    if (cluster.now > 0 && cluster.now % 24 === 0 && state.lastPropose !== cluster.now) {
      state.lastPropose = cluster.now;
      if (cluster.leader()) cluster.propose(nextCommand());
    }
    let guard = 0;
    while (state.accumulator >= 1 && guard < 40) {
      cluster.step();
      state.accumulator -= 1;
      guard += 1;
      applyChaos();
    }
  }
  render();
  requestAnimationFrame(frame);
}

const DEMO_COMMANDS = [
  'set user:1 = omer',
  'set user:2 = ada',
  'incr visits',
  'set flag:beta = true',
  'delete user:2',
  'incr visits',
  'set region = cairo',
];
let demoIndex = 0;
function nextCommand() {
  const command = DEMO_COMMANDS[demoIndex % DEMO_COMMANDS.length];
  demoIndex += 1;
  return command;
}

function applyChaos() {
  if (state.chaos <= 0) return;
  state.chaos -= 1;
  if (state.cluster.now % 9 !== 0) return;
  const rng = state.chaosRng;
  const ids = state.cluster.ids;
  const id = ids[Math.floor(rng() * ids.length)];
  const other = ids[Math.floor(rng() * ids.length)];
  const roll = rng();
  if (roll < 0.3) state.cluster.crash(id);
  else if (roll < 0.6) state.cluster.restart(id);
  else if (roll < 0.85 && id !== other) state.cluster.cut(id, other);
  else state.cluster.propose(`chaos-${Math.floor(rng() * 1000)}`);
}

// ---------------------------------------------------------------- interaction

function canvasPoint(event) {
  const rect = canvas.getBoundingClientRect();
  return {
    x: ((event.clientX - rect.left) / rect.width) * canvas.width,
    y: ((event.clientY - rect.top) / rect.height) * canvas.height,
  };
}

canvas.addEventListener('click', (event) => {
  const point = canvasPoint(event);
  const hit = state.layout.find((item) => Math.hypot(item.x - point.x, item.y - point.y) <= NODE_RADIUS + 4);
  if (hit) {
    const node = hit.node;
    if (node.running) state.cluster.crash(node.id);
    else state.cluster.restart(node.id);
    render();
    return;
  }
  // link hit test: distance to the curve's midpoint
  for (let i = 0; i < state.layout.length; i += 1) {
    for (let j = i + 1; j < state.layout.length; j += 1) {
      const a = state.layout[i];
      const b = state.layout[j];
      const control = curve(a, b);
      const mid = pointOnCurve(a, b, control, 0.5);
      if (Math.hypot(mid.x - point.x, mid.y - point.y) < 16) {
        const cut = state.cluster.network.isCut(a.node.id, b.node.id);
        if (cut) state.cluster.heal(a.node.id, b.node.id);
        else state.cluster.cut(a.node.id, b.node.id);
        render();
        return;
      }
    }
  }
});

$('play').addEventListener('click', () => {
  state.playing = !state.playing;
  $('play').textContent = state.playing ? 'Pause' : 'Play';
});

$('step').addEventListener('click', () => {
  state.playing = false;
  $('play').textContent = 'Play';
  state.cluster.step();
  render();
});

$('reset').addEventListener('click', () => {
  state.seed += 1;
  state.chaos = 0;
  newCluster(state.seed);
});

$('speed').addEventListener('input', (event) => {
  state.speed = Number(event.target.value);
  $('speed-out').textContent = `${state.speed}×`;
});

$('propose-form').addEventListener('submit', (event) => {
  event.preventDefault();
  const input = $('command');
  const value = input.value.trim() || `cmd-${state.cluster.now}`;
  state.cluster.propose(value);
  input.value = '';
  render();
});

document.querySelectorAll('[data-scenario]').forEach((button) => {
  button.addEventListener('click', () => {
    const cluster = state.cluster;
    const scenario = button.dataset.scenario;
    if (scenario === 'isolate-leader') {
      const leader = cluster.leader();
      if (leader) cluster.isolate(leader.id);
    } else if (scenario === 'split') {
      cluster.healAll();
      const ids = cluster.ids;
      const sideA = ids.slice(0, 3);
      const sideB = ids.slice(3);
      for (const a of sideA) for (const b of sideB) cluster.cut(a, b);
    } else if (scenario === 'heal') {
      cluster.healAll();
      for (const node of cluster.nodes.values()) if (!node.running) cluster.restart(node.id);
      state.chaos = 0;
    } else if (scenario === 'chaos') {
      state.chaos = 260;
      state.playing = true;
      $('play').textContent = 'Pause';
    }
    render();
  });
});

newCluster();
requestAnimationFrame(frame);
