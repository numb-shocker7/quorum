import test from 'node:test';
import assert from 'node:assert/strict';
import { RaftNode, MSG, LEADER, FOLLOWER, CANDIDATE } from '../src/raft.js';
import { Cluster } from '../src/cluster.js';
import { makeRng } from '../src/rng.js';

function node(id, peers, seed = 1) {
  const n = new RaftNode(id, peers, { rng: makeRng(seed) });
  n.resetElectionTimer(0);
  return n;
}

test('a single-node cluster elects itself immediately', () => {
  const solo = node('n1', ['n1']);
  solo.tick(100);
  assert.equal(solo.state, LEADER);
  assert.equal(solo.currentTerm, 1);
});

test('a candidate needs a quorum, not just its own vote', () => {
  const n = node('n1', ['n1', 'n2', 'n3']);
  n.tick(100);
  assert.equal(n.state, CANDIDATE);
  assert.equal(n.votesGranted.size, 1);
});

test('a vote request from a lower term is refused', () => {
  const follower = node('n2', ['n1', 'n2', 'n3']);
  follower.currentTerm = 5;
  follower.receive({ type: MSG.VOTE_REQUEST, from: 'n1', to: 'n2', term: 3, lastLogIndex: 0, lastLogTerm: 0 }, 1);
  const reply = follower.outbox.at(-1);
  assert.equal(reply.voteGranted, false);
  assert.equal(reply.term, 5);
});

test('a node votes at most once per term', () => {
  const follower = node('n3', ['n1', 'n2', 'n3']);
  follower.currentTerm = 2;
  follower.receive({ type: MSG.VOTE_REQUEST, from: 'n1', to: 'n3', term: 3, lastLogIndex: 0, lastLogTerm: 0 }, 1);
  follower.receive({ type: MSG.VOTE_REQUEST, from: 'n2', to: 'n3', term: 3, lastLogIndex: 0, lastLogTerm: 0 }, 2);
  const replies = follower.outbox.filter((m) => m.type === MSG.VOTE_REPLY);
  assert.deepEqual(replies.map((r) => r.voteGranted), [true, false]);
});

test('a candidate with a stale log is refused', () => {
  const follower = node('n2', ['n1', 'n2']);
  follower.log = [{ term: 3, command: 'a', index: 1 }];
  follower.currentTerm = 3;
  follower.receive({ type: MSG.VOTE_REQUEST, from: 'n1', to: 'n2', term: 4, lastLogIndex: 0, lastLogTerm: 0 }, 1);
  assert.equal(follower.outbox.at(-1).voteGranted, false);
});

test('a higher term in an append turns a candidate back into a follower', () => {
  const n = node('n1', ['n1', 'n2', 'n3']);
  n.tick(100);
  assert.equal(n.state, CANDIDATE);
  n.receive({
    type: MSG.APPEND, from: 'n2', to: 'n1', term: n.currentTerm + 1,
    prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0,
  }, 101);
  assert.equal(n.state, FOLLOWER);
  assert.equal(n.leaderId, 'n2');
});

test('a conflicting entry is truncated and replaced', () => {
  const follower = node('n2', ['n1', 'n2', 'n3']);
  follower.log = [
    { term: 1, command: 'a', index: 1 },
    { term: 1, command: 'b', index: 2 },
  ];
  follower.receive({
    type: MSG.APPEND, from: 'n1', to: 'n2', term: 2,
    prevLogIndex: 1, prevLogTerm: 1,
    entries: [{ term: 2, command: 'c', index: 2 }], leaderCommit: 0,
  }, 5);
  assert.deepEqual(follower.log.map((e) => e.command), ['a', 'c']);
  assert.equal(follower.outbox.at(-1).success, true);
});

test('an append that skips past the end of the log is rejected with a hint', () => {
  const follower = node('n2', ['n1', 'n2']);
  follower.receive({
    type: MSG.APPEND, from: 'n1', to: 'n2', term: 1,
    prevLogIndex: 4, prevLogTerm: 1, entries: [], leaderCommit: 0,
  }, 5);
  const reply = follower.outbox.at(-1);
  assert.equal(reply.success, false);
  assert.equal(reply.conflictIndex, 1);
});

test('committed entries are applied in order exactly once', () => {
  const cluster = new Cluster({ size: 3, seed: 11 });
  cluster.run(120);
  assert.ok(cluster.leader(), 'a leader should exist');
  for (const command of ['a', 'b', 'c']) cluster.propose(command);
  cluster.run(60);
  for (const n of cluster.nodes.values()) assert.deepEqual(n.applied, ['a', 'b', 'c']);
});

test('a proposal on a follower is refused with a redirect', () => {
  const cluster = new Cluster({ size: 5, seed: 3 });
  cluster.run(120);
  const leader = cluster.leader();
  const follower = [...cluster.nodes.values()].find((n) => n !== leader);
  const result = follower.propose('x');
  assert.equal(result.accepted, false);
  assert.match(result.reason, /not leader/);
});

test('a minority partition cannot commit', () => {
  const cluster = new Cluster({ size: 5, seed: 5 });
  cluster.run(120);
  const leader = cluster.leader();
  // Split the cluster: the leader keeps two nodes, the other side has three.
  const others = cluster.ids.filter((id) => id !== leader.id);
  const minority = [leader.id, others[0]];
  const majority = others.slice(1);
  for (const a of minority) for (const b of majority) cluster.cut(a, b);

  const before = leader.commitIndex;
  const result = cluster.propose('blocked');
  cluster.run(80);

  assert.equal(result.accepted, true, 'the leader still accepts writes locally');
  assert.equal(leader.commitIndex, before, 'but it can never commit them');
  assert.ok(!leader.applied.includes('blocked'));
  for (const id of majority) {
    assert.ok(!cluster.nodes.get(id).applied.includes('blocked'));
  }
});

test('the majority side elects a new leader after a partition', () => {
  const cluster = new Cluster({ size: 5, seed: 9 });
  cluster.run(120);
  const oldLeader = cluster.leader();
  cluster.isolate(oldLeader.id);
  cluster.run(200);

  // The isolated leader still believes it leads: it never hears a higher term.
  // What matters is that the reachable majority agrees on exactly one leader.
  const majority = [...cluster.nodes.values()].filter((n) => n.id !== oldLeader.id);
  const majorityLeaders = majority.filter((n) => n.state === LEADER);
  assert.equal(majorityLeaders.length, 1);
  assert.ok(majorityLeaders[0].currentTerm > oldLeader.currentTerm);
  assert.equal(cluster.violations.length, 0);
});

test('a healed partition converges and the old leader steps down', () => {
  const cluster = new Cluster({ size: 5, seed: 13 });
  cluster.run(120);
  const oldLeader = cluster.leader();
  cluster.isolate(oldLeader.id);
  cluster.run(150);
  cluster.propose('during-split');
  cluster.run(20);
  cluster.healAll();
  cluster.run(300);

  assert.equal(cluster.leaders.length, 1, 'exactly one leader after healing');
  const committed = cluster.committedCommands();
  const logs = [...cluster.nodes.values()].map((n) => JSON.stringify(n.log.map((e) => e.command)));
  assert.equal(new Set(logs).size, 1, 'every node ends with the same log');
  assert.ok(committed.length >= 1);
  assert.equal(cluster.violations.length, 0);
});

test('a crashed leader is replaced and committed entries survive', () => {
  const cluster = new Cluster({ size: 5, seed: 21 });
  cluster.run(120);
  cluster.propose('one');
  cluster.run(60);
  const oldLeader = cluster.leader();
  cluster.crash(oldLeader.id);
  cluster.run(250);

  const leader = cluster.leader();
  assert.ok(leader, 'a new leader is elected');
  assert.notEqual(leader.id, oldLeader.id);
  assert.deepEqual(leader.applied, ['one']);

  cluster.restart(oldLeader.id);
  cluster.run(200);
  assert.deepEqual(cluster.nodes.get(oldLeader.id).applied, ['one']);
});

test('a lagging follower catches up entry by entry', () => {
  const cluster = new Cluster({ size: 5, seed: 31 });
  cluster.run(120);
  const leader = cluster.leader();
  const slow = cluster.ids.find((id) => id !== leader.id);
  cluster.isolate(slow);
  for (let i = 0; i < 5; i += 1) cluster.propose(`c${i}`);
  cluster.run(60);
  assert.deepEqual(cluster.nodes.get(slow).applied, [], 'the cut node saw nothing');
  cluster.healAll();
  cluster.run(200);
  const node = cluster.nodes.get(slow);
  assert.deepEqual(node.applied, ['c0', 'c1', 'c2', 'c3', 'c4']);
  assert.equal(cluster.violations.length, 0);
});

test('uncommitted entries from a deposed leader are discarded', () => {
  const cluster = new Cluster({ size: 5, seed: 41 });
  cluster.run(120);
  const oldLeader = cluster.leader();
  cluster.isolate(oldLeader.id);
  // Only the isolated leader accepts these, and it can never commit them.
  for (let i = 0; i < 3; i += 1) cluster.propose(`ghost${i}`);
  cluster.run(120);
  assert.equal(oldLeader.log.length, 3);
  assert.deepEqual(oldLeader.applied, []);

  cluster.healAll();
  cluster.run(200);
  const leader = cluster.leader();
  assert.ok(leader, 'the cluster elects a leader after healing');
  // Trailing uncommitted entries survive until a leader overwrites that slot.
  const result = cluster.propose('real');
  assert.equal(result.accepted, true);
  cluster.run(200);

  const expected = cluster.leader().log.map((entry) => entry.command);
  for (const node of cluster.nodes.values()) {
    assert.deepEqual(node.log.map((entry) => entry.command), expected);
    assert.deepEqual(node.applied, cluster.leader().applied);
    assert.ok(!node.applied.some((command) => command.startsWith('ghost')));
  }
  assert.equal(cluster.violations.length, 0);
});

test('random chaos never breaks election safety, log matching or the state machine', () => {
  for (const seed of [1, 2, 3, 5, 8, 13, 21, 34]) {
    const rng = makeRng(seed * 7919);
    const cluster = new Cluster({ size: 5, seed, dropRate: 0.08 });
    for (let round = 0; round < 40; round += 1) {
      cluster.run(5 + Math.floor(rng() * 25));
      const roll = rng();
      const id = cluster.ids[Math.floor(rng() * cluster.ids.length)];
      const other = cluster.ids[Math.floor(rng() * cluster.ids.length)];
      if (roll < 0.18) cluster.crash(id);
      else if (roll < 0.36) cluster.restart(id);
      else if (roll < 0.55 && id !== other) cluster.cut(id, other);
      else if (roll < 0.7) cluster.healAll();
      else if (roll < 0.9) cluster.propose(`cmd-${seed}-${round}`);
    }
    cluster.healAll();
    cluster.run(400);
    assert.deepEqual(cluster.violations, [], `seed ${seed} produced ${JSON.stringify(cluster.violations[0] ?? null)}`);
    const live = [...cluster.nodes.values()].filter((n) => n.running);
    const logs = live.map((n) => JSON.stringify(n.log.map((e) => e.command)));
    assert.equal(new Set(logs).size, 1, `seed ${seed}: live nodes disagree on the log`);
  }
});
