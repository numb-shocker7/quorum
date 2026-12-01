# quorum

Raft consensus you can watch. A five-node cluster elects a leader, replicates a log, and survives the failures you inject into it, while three safety properties are checked after every single tick.

![quorum cluster view](docs/screenshot.png)

No dependencies, no build step, no frameworks. The whole thing is plain ES modules that run in Node and in the browser from the same files.

## Why it exists

Consensus is one of those topics where the prose is clear and the edge cases are not. Reading that a leader "commits an entry once a majority stores it" is easy; watching an isolated leader keep accepting writes it can never commit is what makes the rule stick. quorum is built so every rule in the paper has a visible consequence.

## What is inside

| File | Role |
| --- | --- |
| `src/raft.js` | One node as a pure state machine: `tick()` and `receive(message)` in, messages out. Terms, votes, `nextIndex`/`matchIndex`, conflict truncation, the current-term commit rule. |
| `src/network.js` | Deterministic message bus with latency, jitter, drops and cuttable links. |
| `src/cluster.js` | The simulation: logical clock, failure injection, event log, and the invariant checker. |
| `src/main.js` | Canvas view: nodes, in-flight messages, per-node logs, event feed, click-to-crash. |
| `bin/quorum.js` | Headless chaos runner for CI or a terminal. |
| `test/raft.test.js` | 17 tests, from single-node election to randomised chaos with safety assertions. |

## The properties it checks

After every tick, across every pair of nodes:

- **Election safety**: at most one leader per term.
- **Log matching**: if two logs hold an entry with the same index and term, every entry up to that index is identical.
- **State-machine safety**: no two nodes apply different commands at the same position.

Any break becomes a red violation in the UI and a failing test, so a subtle regression shows up as a red badge instead of a wrong-looking log.

## Run it

```bash
node --test test/*.test.js          # 17 tests
node bin/quorum.js --chaos          # headless chaos run, exits non-zero on any violation
python3 -m http.server 8080         # then open index.html for the visual lab
```

```
$ node bin/quorum.js --seed 3 --ticks 600 --chaos
seed 3, 5 nodes, 600 ticks, chaos on
leader        n4 (term 29)
proposed      5 commands
committed     1 entries
logs agree    yes
applied agree yes
violations    none
```

Every run is reproducible: one seed fixes the election timeouts and the network jitter, so a failing chaos run replays exactly.

## In the browser

Click a node to crash or restart it, click a link to cut or heal it, and use the presets to isolate the leader, split the cluster 3/2, or turn on chaos. The panel shows the committed log, and the event feed narrates elections, replication and commits as they happen.

Things worth watching for:

1. **Isolate the leader.** It keeps accepting proposals, and the commit count stops moving. A majority on the other side elects a new leader in a higher term. Heal the partition and the old leader steps down; its uncommitted entries are overwritten by the new leader.
2. **Crash a follower, keep writing, then restart it.** The leader walks `nextIndex` back using the follower's conflict hint and repairs the log, entry by entry, until they match.
3. **Split 3/2 and propose on both sides.** Only the side with a majority commits, which is exactly why an even split cannot produce two histories.

## Details that are easy to get wrong

- The leader only advances `commitIndex` for entries from its **own term**; older entries commit indirectly. Counting replicas for old-term entries is the classic way to lose committed data.
- Followers reject an `AppendEntries` whose `prevLogTerm` does not match and return a **conflict index**, so the leader can skip a whole term per round trip instead of stepping back one entry at a time.
- A node votes at most once per term, and only for a candidate whose log is at least as up to date as its own.
- A crashed node keeps its persistent state (`currentTerm`, `votedFor`, log) across a restart, which is what stops it voting twice in the same term.

## License

MIT
