// A deterministic in-memory network: messages have latency and jitter, links
// can be cut, and delivery order is stable so a seed always replays the same run.

import { randInt } from './rng.js';

export function linkKey(a, b) {
  return a < b ? `${a}|${b}` : `${b}|${a}`;
}

export class Network {
  constructor(options = {}) {
    this.rng = options.rng ?? (() => 0.5);
    this.latencyMin = options.latencyMin ?? 1;
    this.latencyMax = options.latencyMax ?? 3;
    this.dropRate = options.dropRate ?? 0;
    this.blocked = new Set();
    this.queue = [];
    this.sequence = 0;
  }

  cut(a, b) {
    this.blocked.add(linkKey(a, b));
  }

  heal(a, b) {
    this.blocked.delete(linkKey(a, b));
  }

  healAll() {
    this.blocked.clear();
  }

  isCut(a, b) {
    return this.blocked.has(linkKey(a, b));
  }

  send(message, now) {
    const { from, to } = message;
    if (this.isCut(from, to)) return false;
    if (this.dropRate > 0 && this.rng() < this.dropRate) return false;
    const deliverAt = now + randInt(this.rng, this.latencyMin, this.latencyMax);
    this.queue.push({ at: deliverAt, sentAt: now, seq: (this.sequence += 1), message });
    return true;
  }

  due(now) {
    const ready = [];
    const waiting = [];
    for (const item of this.queue) {
      if (item.at <= now) ready.push(item);
      else waiting.push(item);
    }
    this.queue = waiting;
    ready.sort((a, b) => (a.at === b.at ? a.seq - b.seq : a.at - b.at));
    return ready.map((item) => item.message);
  }

  get inFlight() {
    return this.queue.length;
  }
}
