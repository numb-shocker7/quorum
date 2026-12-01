#!/usr/bin/env node
// Headless chaos runner: replay a seed, inject failures, report what held.
import { Cluster } from '../src/cluster.js';
import { makeRng } from '../src/rng.js';

function parseArgs(argv) {
  const options = { seed: 7, ticks: 800, size: 5, chaos: false, quiet: false };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--seed') options.seed = Number(argv[++i]);
    else if (arg === '--ticks') options.ticks = Number(argv[++i]);
    else if (arg === '--size') options.size = Number(argv[++i]);
    else if (arg === '--chaos') options.chaos = true;
    else if (arg === '--quiet') options.quiet = true;
    else if (arg === '--help' || arg === '-h') {
      console.log(`usage: quorum [--seed N] [--ticks N] [--size N] [--chaos] [--quiet]

  --seed   deterministic seed for timeouts and network jitter (default 7)
  --ticks  how many logical ticks to simulate (default 800)
  --size   cluster size (default 5)
  --chaos  randomly crash, restart, cut and heal nodes while it runs`);
      process.exit(0);
    }
  }
  return options;
}

const options = parseArgs(process.argv.slice(2));
const cluster = new Cluster({ size: options.size, seed: options.seed, dropRate: options.chaos ? 0.06 : 0 });
const rng = makeRng(options.seed * 104729);

cluster.run(Math.floor(options.ticks / 4));
let proposed = 0;
for (let tick = 0; tick < options.ticks; tick += 1) {
  cluster.step();
  if (tick % 40 === 0 && cluster.leader()) {
    cluster.propose(`cmd-${proposed}`);
    proposed += 1;
  }
  if (options.chaos && tick % 13 === 0) {
    const id = cluster.ids[Math.floor(rng() * cluster.ids.length)];
    const other = cluster.ids[Math.floor(rng() * cluster.ids.length)];
    const roll = rng();
    if (roll < 0.3) cluster.crash(id);
    else if (roll < 0.55) cluster.restart(id);
    else if (roll < 0.8 && id !== other) cluster.cut(id, other);
    else cluster.healAll();
  }
}
cluster.healAll();
for (const node of cluster.nodes.values()) if (!node.running) cluster.restart(node.id);
cluster.run(300);

const leader = cluster.leader();
const live = [...cluster.nodes.values()].filter((node) => node.running);
const logs = new Set(live.map((node) => JSON.stringify(node.log.map((entry) => entry.command))));
const applied = new Set(live.map((node) => JSON.stringify(node.applied)));

if (!options.quiet) {
  console.log(`seed ${options.seed}, ${options.size} nodes, ${options.ticks} ticks${options.chaos ? ', chaos on' : ''}`);
  console.log(`leader        ${leader ? `${leader.id} (term ${leader.currentTerm})` : 'none'}`);
  console.log(`proposed      ${proposed} commands`);
  console.log(`committed     ${leader ? leader.commitIndex : 0} entries`);
  console.log(`logs agree    ${logs.size === 1 ? 'yes' : `NO (${logs.size} different logs)`}`);
  console.log(`applied agree ${applied.size === 1 ? 'yes' : `NO (${applied.size} different state machines)`}`);
  console.log(`violations    ${cluster.violations.length === 0 ? 'none' : JSON.stringify(cluster.violations.slice(0, 3))}`);
}

process.exitCode = cluster.violations.length === 0 && logs.size === 1 && applied.size === 1 ? 0 : 1;
