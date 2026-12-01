// A Raft node as a pure state machine: give it a tick and messages, it gives
// you messages out. It never touches the network or the clock itself, so the
// same code runs in the browser demo and in the deterministic test harness.

export const FOLLOWER = 'follower';
export const CANDIDATE = 'candidate';
export const LEADER = 'leader';

export const MSG = {
  VOTE_REQUEST: 'vote_request',
  VOTE_REPLY: 'vote_reply',
  APPEND: 'append',
  APPEND_REPLY: 'append_reply',
};

// Election timeouts are measured in ticks. A node fires an election when its
// clock passes electionDeadline; the randomised spread is what stops every node
// campaigning at once forever.
export const DEFAULT_TIMING = {
  electionTimeoutMin: 12,
  electionTimeoutMax: 24,
  heartbeatInterval: 4,
};

export class RaftNode {
  constructor(id, peers, options = {}) {
    this.id = id;
    this.peers = peers.filter((peer) => peer !== id);
    this.timing = { ...DEFAULT_TIMING, ...(options.timing ?? {}) };
    this.rng = options.rng ?? (() => 0.5);

    // Persistent state (what a real implementation would fsync).
    this.currentTerm = 0;
    this.votedFor = null;
    this.log = []; // log[i] is Raft index i + 1

    // Volatile state.
    this.state = FOLLOWER;
    this.commitIndex = 0;
    this.lastApplied = 0;
    this.leaderId = null;
    this.electionDeadline = 0;
    this.heartbeatAt = 0;
    this.votesGranted = new Set();
    this.nextIndex = new Map();
    this.matchIndex = new Map();
    this.applied = []; // the state machine: commands applied in order
    this.running = true;
    this.outbox = [];
  }

  // ---- helpers -------------------------------------------------------------

  get lastLogIndex() {
    return this.log.length;
  }

  get lastLogTerm() {
    return this.log.length === 0 ? 0 : this.log[this.log.length - 1].term;
  }

  termAt(index) {
    return index === 0 ? 0 : this.log[index - 1].term;
  }

  entryAt(index) {
    return index === 0 ? null : this.log[index - 1];
  }

  quorum() {
    return Math.floor((this.peers.length + 1) / 2) + 1;
  }

  resetElectionTimer(now) {
    const { electionTimeoutMin, electionTimeoutMax } = this.timing;
    const span = electionTimeoutMax - electionTimeoutMin;
    this.electionDeadline = now + electionTimeoutMin + Math.floor(this.rng() * (span + 1));
    this.electionWindow = this.electionDeadline - now;
  }

  send(message) {
    this.outbox.push(message);
  }

  // A node that crashes and comes back keeps its persistent state but forgets
  // who the leader is, which is exactly the failure mode that makes Raft hard.
  crash() {
    this.running = false;
    this.state = FOLLOWER;
    this.leaderId = null;
    this.votesGranted.clear();
    this.outbox.length = 0;
  }

  restart(now) {
    this.running = true;
    this.state = FOLLOWER;
    this.resetElectionTimer(now);
  }

  // ---- the clock -----------------------------------------------------------

  tick(now) {
    if (!this.running) return;
    if (this.state === LEADER) {
      if (now >= this.heartbeatAt) {
        this.broadcastAppend(now);
        this.heartbeatAt = now + this.timing.heartbeatInterval;
      }
      return;
    }
    if (now >= this.electionDeadline) this.startElection(now);
  }

  startElection(now) {
    this.state = CANDIDATE;
    this.currentTerm += 1;
    this.votedFor = this.id;
    this.leaderId = null;
    this.votesGranted = new Set([this.id]);
    this.resetElectionTimer(now);
    if (this.votesGranted.size >= this.quorum()) {
      this.becomeLeader(now);
      return;
    }
    for (const peer of this.peers) {
      this.send({
        type: MSG.VOTE_REQUEST,
        from: this.id,
        to: peer,
        term: this.currentTerm,
        lastLogIndex: this.lastLogIndex,
        lastLogTerm: this.lastLogTerm,
      });
    }
  }

  becomeLeader(now) {
    this.state = LEADER;
    this.leaderId = this.id;
    for (const peer of this.peers) {
      this.nextIndex.set(peer, this.lastLogIndex + 1);
      this.matchIndex.set(peer, 0);
    }
    this.broadcastAppend(now);
    this.heartbeatAt = now + this.timing.heartbeatInterval;
  }

  becomeFollower(term, now, leaderId = null) {
    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = null;
    }
    if (this.state !== FOLLOWER) this.resetElectionTimer(now);
    this.state = FOLLOWER;
    if (leaderId !== null) this.leaderId = leaderId;
  }

  // ---- client interface ----------------------------------------------------

  propose(command) {
    if (this.state !== LEADER) {
      return { accepted: false, reason: this.leaderId ? `not leader, try ${this.leaderId}` : 'no leader' };
    }
    const entry = { term: this.currentTerm, command, index: this.lastLogIndex + 1 };
    this.log.push(entry);
    this.matchIndex.set(this.id, this.lastLogIndex);
    this.advanceCommit();
    this.broadcastAppend(0);
    return { accepted: true, index: entry.index, term: entry.term };
  }

  // ---- replication ---------------------------------------------------------

  broadcastAppend(now) {
    for (const peer of this.peers) this.sendAppend(peer, now);
  }

  sendAppend(peer, now) {
    const next = this.nextIndex.get(peer) ?? this.lastLogIndex + 1;
    const prevLogIndex = next - 1;
    const entries = this.log.slice(prevLogIndex);
    this.send({
      type: MSG.APPEND,
      from: this.id,
      to: peer,
      term: this.currentTerm,
      prevLogIndex,
      prevLogTerm: this.termAt(prevLogIndex),
      entries: entries.map((entry) => ({ ...entry })),
      leaderCommit: this.commitIndex,
      now,
    });
  }

  advanceCommit() {
    for (let candidate = this.lastLogIndex; candidate > this.commitIndex; candidate -= 1) {
      // Raft only commits entries from the leader's own term by counting
      // replicas; older entries commit indirectly, once a current-term entry
      // above them commits. Skipping that rule is the classic safety bug.
      if (this.termAt(candidate) !== this.currentTerm) continue;
      let replicated = 1;
      for (const peer of this.peers) {
        if ((this.matchIndex.get(peer) ?? 0) >= candidate) replicated += 1;
      }
      if (replicated >= this.quorum()) {
        this.commitIndex = candidate;
        this.applyCommitted();
        return;
      }
    }
  }

  applyCommitted() {
    while (this.lastApplied < this.commitIndex) {
      this.lastApplied += 1;
      const entry = this.entryAt(this.lastApplied);
      if (entry) this.applied.push(entry.command);
    }
  }

  // ---- message handling ----------------------------------------------------

  receive(message, now) {
    if (!this.running) return;
    switch (message.type) {
      case MSG.VOTE_REQUEST:
        this.handleVoteRequest(message, now);
        break;
      case MSG.VOTE_REPLY:
        this.handleVoteReply(message, now);
        break;
      case MSG.APPEND:
        this.handleAppend(message, now);
        break;
      case MSG.APPEND_REPLY:
        this.handleAppendReply(message, now);
        break;
      default:
        throw new Error(`unknown message type ${message.type}`);
    }
  }

  handleVoteRequest(message, now) {
    const reply = (granted) =>
      this.send({
        type: MSG.VOTE_REPLY,
        from: this.id,
        to: message.from,
        term: this.currentTerm,
        voteGranted: granted,
      });

    if (message.term < this.currentTerm) return reply(false);
    if (message.term > this.currentTerm) this.becomeFollower(message.term, now);

    const logIsCurrent =
      message.lastLogTerm > this.lastLogTerm ||
      (message.lastLogTerm === this.lastLogTerm && message.lastLogIndex >= this.lastLogIndex);

    const canVote = this.votedFor === null || this.votedFor === message.from;
    if (canVote && logIsCurrent) {
      this.votedFor = message.from;
      this.resetElectionTimer(now);
      return reply(true);
    }
    return reply(false);
  }

  handleVoteReply(message, now) {
    if (message.term > this.currentTerm) return this.becomeFollower(message.term, now);
    if (this.state !== CANDIDATE || message.term !== this.currentTerm) return;
    if (!message.voteGranted) return;
    this.votesGranted.add(message.from);
    if (this.votesGranted.size >= this.quorum()) this.becomeLeader(now);
  }

  handleAppend(message, now) {
    const reply = (success, extra = {}) =>
      this.send({
        type: MSG.APPEND_REPLY,
        from: this.id,
        to: message.from,
        term: this.currentTerm,
        success,
        matchIndex: message.prevLogIndex + message.entries.length,
        ...extra,
      });

    if (message.term < this.currentTerm) return reply(false);
    if (message.term > this.currentTerm || this.state !== FOLLOWER) {
      this.becomeFollower(message.term, now);
    }
    this.leaderId = message.from;
    this.resetElectionTimer(now);

    if (message.prevLogIndex > this.lastLogIndex) {
      return reply(false, { conflictIndex: this.lastLogIndex + 1 });
    }
    if (message.prevLogIndex > 0 && this.termAt(message.prevLogIndex) !== message.prevLogTerm) {
      // Walk back to the first index of the conflicting term so the leader can
      // skip a whole term per round trip instead of one entry at a time.
      const badTerm = this.termAt(message.prevLogIndex);
      let index = message.prevLogIndex;
      while (index > 1 && this.termAt(index - 1) === badTerm) index -= 1;
      return reply(false, { conflictIndex: index });
    }

    // Truncate any entry that conflicts with what the leader sent. Entries the
    // leader never sent here may be uncommitted leftovers from an old term.
    let insertAt = message.prevLogIndex;
    for (const entry of message.entries) {
      insertAt += 1;
      const existing = this.entryAt(insertAt);
      if (existing && existing.term !== entry.term) {
        this.log = this.log.slice(0, insertAt - 1);
      }
      if (!this.entryAt(insertAt)) this.log.push({ ...entry, index: insertAt });
    }

    if (message.leaderCommit > this.commitIndex) {
      this.commitIndex = Math.min(message.leaderCommit, this.lastLogIndex);
      this.applyCommitted();
    }
    return reply(true);
  }

  handleAppendReply(message, now) {
    if (message.term > this.currentTerm) return this.becomeFollower(message.term, now);
    if (this.state !== LEADER || message.term !== this.currentTerm) return;

    if (message.success) {
      this.matchIndex.set(message.from, Math.max(this.matchIndex.get(message.from) ?? 0, message.matchIndex));
      this.nextIndex.set(message.from, message.matchIndex + 1);
      this.advanceCommit();
      return;
    }

    // Rejected: the follower's log diverges. Step back and retry, using the
    // follower's conflict hint when it gave one.
    const fallback = (this.nextIndex.get(message.from) ?? 1) - 1;
    const hint = message.conflictIndex ?? fallback;
    const next = Math.max(1, Math.min(fallback, hint));
    this.nextIndex.set(message.from, next);
    this.sendAppend(message.from, now);
  }
}
