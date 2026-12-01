// The simulation harness: a set of Raft nodes, a network, a logical clock and
// a set of safety checks that run after every step.

import { RaftNode, LEADER, FOLLOWER, CANDIDATE, MSG } from './raft.js';
import { Network } from './network.js';
import { makeRng } from './rng.js';

export function makeNodeIds(size, prefix = 'n') {
  return Array.from({ length: size }, (_, i) => `${prefix}${i + 1}`);
}

export class Cluster {
  constructor(options = {}) {
    this.size = options.size ?? 5;
    this.seed = options.seed ?? 1;
    this.now = 0;
    this.events = [];
    this.violations = [];
    this.leadersByTerm = new Map();

    const ids = options.ids ?? makeNodeIds(this.size);
    this.ids = ids;
    const masterRng = makeRng(this.seed);
    this.network = new Network({
      rng: makeRng(this.seed ^ 0x9e3779b9),
      latencyMin: options.latencyMin ?? 1,
      latencyMax: options.latencyMax ?? 3,
      dropRate: options.dropRate ?? 0,
    });

    this.nodes = new Map();
    for (const id of ids) {
      // A per-node stream keeps a node's timeouts independent of how many
      // messages the network happened to deliver before it.
      const nodeRng = makeRng(Math.floor(masterRng() * 2 ** 31));
      const node = new RaftNode(id, ids, { rng: nodeRng, timing: options.timing });
      node.resetElectionTimer(0);
      this.nodes.set(id, node);
    }
  }

  get leaders() {
    return [...this.nodes.values()].filter((node) => node.state === LEADER);
  }

  leader() {
    return this.leaders[0] ?? null;
  }

  log(kind, detail = {}) {
    const event = { at: this.now, kind, ...detail };
    this.events.push(event);
    return event;
  }

  crash(id) {
    const node = this.nodes.get(id);
    if (!node || !node.running) return;
    node.crash();
    this.log('crash', { node: id });
  }

  restart(id) {
    const node = this.nodes.get(id);
    if (!node || node.running) return;
    node.restart(this.now);
    this.log('restart', { node: id });
  }

  cut(a, b) {
    this.network.cut(a, b);
    this.log('cut', { from: a, to: b });
  }

  heal(a, b) {
    this.network.heal(a, b);
    this.log('heal', { from: a, to: b });
  }

  healAll() {
    this.network.healAll();
    this.log('heal_all', {});
  }

  isolate(id) {
    for (const other of this.ids) {
      if (other !== id) this.cut(id, other);
    }
  }

  propose(command) {
    const leader = this.leader();
    if (!leader) return { accepted: false, reason: 'no leader' };
    const result = leader.propose(command);
    if (result.accepted) {
      this.log('propose', { node: leader.id, command, index: result.index, term: result.term });
    }
    return result;
  }

  step() {
    this.now += 1;
    const before = new Map();
    for (const node of this.nodes.values()) {
      before.set(node.id, { state: node.state, term: node.currentTerm, commit: node.commitIndex });
    }
    for (const node of this.nodes.values()) node.tick(this.now);
    this.drain();
    const due = this.network.due(this.now);
    for (const message of due) {
      const target = this.nodes.get(message.to);
      if (!target || !target.running) continue;
      this.logMessage(message);
      target.receive(message, this.now);
    }
    this.drain();
    this.recordChanges(before);
    this.checkInvariants();
    if (this.events.length > 600) this.events.splice(0, this.events.length - 600);
    return this.now;
  }

  run(ticks) {
    for (let i = 0; i < ticks; i += 1) this.step();
    return this;
  }

  recordChanges(before) {
    for (const node of this.nodes.values()) {
      const prior = before.get(node.id);
      if (!prior) continue;
      if (prior.state !== node.state) {
        if (node.state === CANDIDATE) this.log('election_start', { node: node.id, term: node.currentTerm });
        if (node.state === LEADER) this.log('leader_elected', { node: node.id, term: node.currentTerm });
        if (node.state === FOLLOWER && prior.state === LEADER) this.log('step_down', { node: node.id, term: node.currentTerm });
      }
      if (node.commitIndex > prior.commit) {
        this.log('commit', { node: node.id, index: node.commitIndex, applied: node.applied.length });
      }
    }
  }

  // Move whatever the nodes queued onto the wire.
  drain() {
    for (const node of this.nodes.values()) {
      if (node.outbox.length === 0) continue;
      const queued = node.outbox.splice(0, node.outbox.length);
      for (const message of queued) this.network.send(message, this.now);
    }
  }

  logMessage(message) {
    if (message.type === MSG.VOTE_REQUEST) {
      this.log('vote_request', { from: message.from, to: message.to, term: message.term });
    } else if (message.type === MSG.APPEND && message.entries.length > 0) {
      this.log('replicate', { from: message.from, to: message.to, term: message.term, count: message.entries.length });
    }
  }

  checkInvariants() {
    for (const node of this.nodes.values()) {
      if (node.state === LEADER) {
        const seen = this.leadersByTerm.get(node.currentTerm);
        if (seen && seen !== node.id) {
          this.violation('election_safety', { term: node.currentTerm, leaders: [seen, node.id] });
        } else {
          this.leadersByTerm.set(node.currentTerm, node.id);
        }
      }
    }

    const live = [...this.nodes.values()];
    for (let i = 0; i < live.length; i += 1) {
      for (let j = i + 1; j < live.length; j += 1) {
        this.checkLogMatching(live[i], live[j]);
        this.checkStateMachine(live[i], live[j]);
      }
    }
  }

  // Raft's Log Matching property: if two logs hold an entry with the same index
  // and term, every entry up to that index is identical.
  checkLogMatching(a, b) {
    const limit = Math.min(a.log.length, b.log.length);
    for (let i = 0; i < limit; i += 1) {
      const left = a.log[i];
      const right = b.log[i];
      if (left.term !== right.term) continue;
      if (left.command !== right.command) {
        this.violation('log_matching', { index: i + 1, term: left.term, nodes: [a.id, b.id] });
        return;
      }
      for (let k = 0; k < i; k += 1) {
        if (a.log[k].term !== b.log[k].term || a.log[k].command !== b.log[k].command) {
          this.violation('log_matching_prefix', { index: i + 1, term: left.term, nodes: [a.id, b.id] });
          return;
        }
      }
    }
  }

  // Two nodes may never apply different commands at the same position.
  checkStateMachine(a, b) {
    const limit = Math.min(a.applied.length, b.applied.length);
    for (let i = 0; i < limit; i += 1) {
      if (a.applied[i] !== b.applied[i]) {
        this.violation('state_machine_safety', {
          position: i,
          nodes: [a.id, b.id],
          values: [a.applied[i], b.applied[i]],
        });
        return;
      }
    }
  }

  violation(kind, detail) {
    this.violations.push({ at: this.now, kind, ...detail });
    this.log('violation', { kind, ...detail });
  }

  committedCommands() {
    const leader = this.leader();
    const reference = leader ?? [...this.nodes.values()][0];
    return reference.applied.slice();
  }

  snapshot() {
    return {
      now: this.now,
      nodes: [...this.nodes.values()].map((node) => ({
        id: node.id,
        state: node.state,
        term: node.currentTerm,
        commitIndex: node.commitIndex,
        lastLogIndex: node.lastLogIndex,
        log: node.log.map((entry) => ({ term: entry.term, command: entry.command })),
        applied: node.applied.slice(),
        running: node.running,
        leaderId: node.leaderId,
      })),
      leaders: this.leaders.map((node) => node.id),
      inFlight: this.network.inFlight,
    };
  }
}

export { FOLLOWER, CANDIDATE, LEADER, MSG };
