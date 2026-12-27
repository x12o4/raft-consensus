# Raft (Java)
 
[![CI](https://github.com/x12o4/raft-project/actions/workflows/ci.yml/badge.svg)](https://github.com/x12o4/raft-project/actions/workflows/ci.yml)
 
A from-scratch implementation of the [Raft consensus algorithm](https://raft.github.io/raft.pdf) in Java 21, built to learn how distributed consensus works. It runs as a small replicated key-value store: three or more nodes talk over TCP, elect a leader, replicate a log, survive crashes and restarts, and serve a command-line client.
 
It is a learning project, not a production system. See [Limitations](#limitations) for what it does not do.
 
## What it does
 
- **Leader election** with randomised election timeouts, `RequestVote`, the log up-to-date check (section 5.4.1) and heartbeats.
- **Log replication** with the `AppendEntries` consistency check, conflict truncation, `nextIndex` / `matchIndex` tracking and the rule that a leader commits only entries from its own term (Figure 8).
- **Persistence and crash recovery:** `currentTerm`, `votedFor` and the log are saved before any reply or send, using atomic file writes. Commit index and applied state are rebuilt by replay.
- **Replicated key-value store** (`SET`, `GET`, `DEL`) applied through a state machine interface.
- **Exactly-once commands:** clients tag each command with an id and sequence number, so a retry after a lost reply returns the saved result instead of applying twice (Raft paper, section 8).
- **Real TCP transport** with a binary wire format, automatic reconnect, and a client that follows leader hints and retries.
- **Deterministic testing:** the core logic runs against a simulated network with message loss, delay, crashes and partitions, with safety invariants checked after every step.
 
## Roadmap
 
- [x] Node state and role transitions (follower, candidate, leader)
- [x] Leader election (`RequestVote`, randomised election timeouts, heartbeats)
- [x] Log replication (`AppendEntries`, commit index, applying entries)
- [x] Persistence (`currentTerm`, `votedFor`, `log`) and crash recovery
- [x] Replicated key-value store with a client
- [x] Real network transport (replacing the in-memory one)
- [x] Fault-injection simulation with invariant checking, and measurements
- [ ] Docker / compose demo
- [ ] Stretch: snapshots / log compaction, linearizable reads, membership changes
 
## Quick start
 
Requires Java 21. The Gradle wrapper is included.
 
```bash
./gradlew build
./gradlew test
```
 
## Docker demo

Runs a three-node cluster in containers, with one named volume per node so each node's term, vote and log survive restarts. Requires Docker with Compose.

The `Dockerfile` is a two-stage build: a JDK image runs `installDist`, and only the result is copied onto a JRE image. `compose.yaml` defines `node-0`, `node-1` and `node-2` on a shared network, where each finds the others by service name (`node-1:7001`), plus a `cli` service for the client, which only runs when asked.

Start the cluster and watch the logs:

```bash
docker compose up --build
```

Each node logs a line when it wins an election. One or two elections in the first second is normal, because the three JVMs do not start at exactly the same moment.

In a second terminal, run the client as a one-off container on the same network:

```bash
NODES=node-0=node-0:7000,node-1=node-1:7001,node-2=node-2:7002

docker compose run --rm cli client --nodes $NODES set x 1     # OK
docker compose run --rm cli client --nodes $NODES get x       # 1
```

### Kill the leader

Find the current leader in the logs (the latest "became leader" line), then kill it, replacing `node-1` with its name:

```bash
docker compose kill node-1
docker compose run --rm cli client --nodes $NODES get x      # still 1, after a short election
docker compose start node-1                                   # the node rejoins with its saved state
docker compose run --rm cli client --nodes $NODES set x 2
```

`kill` sends SIGKILL, so the node gets no chance to shut down cleanly, which makes it a fair crash test.

### Data survives restarts

```bash
docker compose down                                           # removes containers, keeps volumes
docker compose up
docker compose run --rm cli client --nodes $NODES get x      # still 2

docker compose down -v                                        # also deletes the volumes
docker compose up
docker compose run --rm cli client --nodes $NODES get x      # NOT_FOUND
```

A node that rejoins after a restart can briefly disturb the cluster, because it may time out before it has heard from the current leader and start an election with a higher term. The cluster recovers on its own. The standard fix is the Pre-Vote extension, which this implementation does not have.

### Run a three-node cluster
 
Build the launcher script once, then start each node in its own terminal. The `--peers` list names the *other* nodes, not the node itself.
 
```bash
./gradlew installDist
 
app/build/install/app/bin/app server --id node-0 --listen 7000 \
  --peers node-1=127.0.0.1:7001,node-2=127.0.0.1:7002 --data data/node-0
 
app/build/install/app/bin/app server --id node-1 --listen 7001 \
  --peers node-0=127.0.0.1:7000,node-2=127.0.0.1:7002 --data data/node-1
 
app/build/install/app/bin/app server --id node-2 --listen 7002 \
  --peers node-0=127.0.0.1:7000,node-1=127.0.0.1:7001 --data data/node-2
```
 
Each node logs a line when it becomes leader. An optional `--tick-ms` sets the length of one tick (default 10).
 
### Talk to it
 
The client takes the full list of nodes and finds the leader itself, following hints and retrying through elections.
 
```bash
NODES=node-0=127.0.0.1:7000,node-1=127.0.0.1:7001,node-2=127.0.0.1:7002
 
app/build/install/app/bin/app client --nodes $NODES set x 1     # OK
app/build/install/app/bin/app client --nodes $NODES get x       # 1
app/build/install/app/bin/app client --nodes $NODES del x       # OK
```
 
Stop the leader with Ctrl-C and run `get x` again: after an election the value is still there. Restart the stopped node with the same `--data` directory and it rejoins with its saved state.
 
## Architecture
 
```
 client ──TCP──►  InboundServer ──►  RaftServer ──►  EventLoop (one thread)
                                        ▲                 │
                  PeerConnection ◄──────┘                 ▼
                  (one per peer)                      RaftNode
                         ▲                         (all Raft state)
                         │                               │
                    TcpTransport ◄───────────────────────┤
                                                         ▼
                                              Storage  +  StateMachine
```
 
| Package | Contents |
|---|---|
| `core` | `RaftNode` (the algorithm), `StateMachine`, `DeduplicatingStateMachine`, `NotLeaderException` |
| `rpc` | Immutable request and response records, including client messages |
| `storage` | `Storage` interface, `InMemoryStorage`, `FileStorage` |
| `kv` | `KeyValueStore` state machine |
| `transport` | `Transport` interface used by the node |
| `net` | TCP implementation: `Codec`, `EventLoop`, `Ticker`, `PeerConnection`, `InboundServer`, `TcpTransport`, `RaftServer`, `RaftClient` |
| (root) | `Main` (server and client commands), `Addresses` (parses `id=host:port` lists) |
 
## Design notes
 
- **The core knows nothing about the network.** `RaftNode` talks to a `Transport` interface and is driven by `tick()` calls and handler calls. That is what allows the same code to run against a simulated network in tests and against TCP in the real server.
- **One thread owns the node.** In the real server a single `EventLoop` thread runs every state change. Network threads and the ticker only post tasks to it, and sending a message only enqueues it. There are no locks inside `RaftNode`.
- **Persist first, then reply.** A handler changes all persistent values, saves once, then replies or sends. `FileStorage` writes a temporary file, syncs it, then renames it over the real one.
- **Time is counted in ticks.** Election timeouts and heartbeats are tick counts, so the simulator can run thousands of steps instantly and deterministically. The real server turns ticks into time with a scheduled ticker.
- **Replication starts immediately.** When the leader receives a command it sends `AppendEntries` straight away instead of waiting for the next heartbeat (see [Measurements](#measurements)).
- **Wire format:** a 4-byte length prefix, a type byte, then fields written with `DataOutputStream`. Six message types: the four Raft RPCs plus a client request and response. Frames are capped at 16 MiB.
- **Client protocol:** a client sends one tagged command; the server answers `OK`, `NOT_LEADER` (with the leader's id as a hint) or `ERROR`. On a timeout or error the client retries with the same tag, and the deduplicating state machine makes that safe.
 
## Testing
 
The test suite is where most of the effort went.
 
- **Unit tests** cover each rule of Figure 2 in isolation: vote granting, the up-to-date check, the consistency check, conflict truncation, commit advancement, the Figure 8 rule, persistence call sites and the key-value store.
- **Cluster tests** on the in-memory network cover election and failover, replication, catch-up of a lagging follower, repair of conflicting logs, crash and restart with persistent storage, and exactly-once replay.
- **Real TCP tests** (`RealClusterTest`) start three actual servers on loopback ports and check that writes survive killing the leader and that a whole-cluster restart keeps its data.
- **Invariant checker.** After every simulated step it verifies:
  - *election safety:* at most one leader per term;
  - *log matching:* if two logs hold an entry with the same index and term, all earlier entries agree;
  - *committed entries never change:* once an entry is committed at an index, no node ever holds a different entry there;
  - *state machine safety:* the applied commands of any two nodes agree on their common prefix.
- **Randomised simulation.** For each of 200 seeds, a 3-node cluster runs 3000 steps with a random message drop rate (up to 30%) and random delay (up to 5 ticks), while crashes, restarts, disconnections and reconnections are injected at random and commands are proposed to the current leader. Everything random comes from the seed, so a failing seed is named in the test report and can be replayed.
 
Run the real-time tests repeatedly to look for timing problems:
 
```bash
for i in $(seq 1 20); do ./gradlew cleanTest test --tests '*RealClusterTest*' || break; done
```
 
## Measurements
 
Produced by `./gradlew measure` (the `Measure` class). All numbers are **simulated ticks** on the in-memory network, three nodes, 200 seeds per row, election timeout 100 to 199 ticks. A tick is not a millisecond: in the simulator a message is delivered within the same step, so real latency would add network round trips and an fsync.
 
Two changes were made after the first measurement and each was measured separately:
 
- **A:** replicate immediately when the leader receives a command, instead of waiting for the next heartbeat.
- **B:** A plus a shorter heartbeat interval, 50 ticks down to 20.
 
**Commit latency** (median / p99, in ticks, from the leader accepting a command to it being committed and applied):
 
| Message drop | Before | After A | After B |
|---|---|---|---|
| 0% | 30 / 50 | 1 / 1 | 1 / 1 |
| 10% | 32 / 91 | 1 / 50 | 1 / 20 |
| 30% | 39 / 150 | 1 / 100 | 1 / 60 |
 
**Stability under message loss.** Out of about 4000 commit samples per row, how often the cluster was in a bad state at submit time or lost its leader mid-command:
 
| 30% message drop | Before | After A | After B |
|---|---|---|---|
| No single leader at submit time | 1366 | 596 | 27 |
| Leader lost mid-command | 270 | 113 | 4 |
 
With a 50-tick heartbeat and a 100-tick minimum timeout, a single lost heartbeat could start an election against a healthy leader. At 20 ticks a follower has to miss five heartbeats in a row.
 
**Elections** (median / p99, in ticks):
 
| Message drop | Cold start | Re-election after the leader crashes (before) | Re-election (after B) |
|---|---|---|---|
| 0% | 115 / 158 | 126 / 185 | 128 / 193 |
| 10% | 115 / 271 | 132 / 491 | 135 / 407 |
| 30% | 119 / 409 | 174 / 896 | 166 / 728 |
 
At 0% loss, elections finish within about one timeout range (the 100 to 199 tick window plus a message round trip). Across all runs, no election ever failed to finish.
 
**Availability under random faults** (the same crash and disconnect schedule used in the simulation, which is deliberately harsh: a fault hits the leader about once every 150 ticks). A quorum of running, connected nodes existed in 69.2% of steps, which is the ceiling for any implementation. Of those steps, a connected leader was serving in:
 
| Message drop | After A | After B |
|---|---|---|
| 0% | 52.1% | 51.6% |
| 10% | 47.9% | 48.8% |
| 30% | 38.2% | 39.2% |
 
The schedule, not the algorithm, dominates this number, so it is best read as a comparison across drop rates and not as an absolute figure.
 
## Limitations
 
- **No snapshots or log compaction.** The log grows forever, a restarted node replays all of it, and `FileStorage` rewrites the whole state on each change.
- **The deduplication table is not persisted separately.** It is rebuilt when the log is replayed, and would need to go into a snapshot if snapshots were added.
- **No membership changes.** The set of nodes is fixed when the cluster starts.
- **Reads go through the log.** `GET` is a replicated command. That is linearizable but slower than a read-only optimisation would be.
- **`FileStorage` syncs the file but not its directory** after the rename, so a power failure at exactly the wrong moment could in principle lose the rename on some file systems.
- **Commands are limited to about 16,000 characters**, because of the string encoding in the wire format.
- **One outstanding command per client**, because the server remembers only the last sequence number per client.
- **No authentication or encryption** on the network.
 
## References
 
- Ongaro and Ousterhout, [*In Search of an Understandable Consensus Algorithm*](https://raft.github.io/raft.pdf)
- [Raft visualisation](https://raft.github.io/)
- Ongaro, *Consensus: Bridging Theory and Practice* (PhD thesis)
 
## Licence
 
MIT
 