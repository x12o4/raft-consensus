# Raft (Java)

[![CI](https://github.com/x12o4/raft-project/actions/workflows/ci.yml/badge.svg)](https://github.com/x12o4/raft-project/actions/workflows/ci.yml)

A from-scratch implementation of the [Raft consensus algorithm](https://raft.github.io/raft.pdf) in Java, built to learn how distributed consensus works.

> **Status:** early development. Nothing below is claimed as done until its box is ticked.

## Goals

- Implement Raft as described in the extended paper (Figure 2 is the spec).
- Keep the core logic independent of the network, so it can be tested deterministically with simulated message loss, delays and partitions.
- Build a small replicated key-value store on top.

## Roadmap

- [x] Node state and role transitions (follower, candidate, leader)
- [x] Leader election (`RequestVote`, randomised election timeouts, heartbeats)
- [x] Log replication (`AppendEntries`, commit index, applying entries)
- [x] Persistence (`currentTerm`, `votedFor`, `log`) and crash recovery
- [x] Replicated key-value store with a client
- [ ] Real network transport (replacing the in-memory one)
- [ ] Stretch: snapshots / log compaction, linearizable reads, membership changes

## Design notes

- **Transport interface:** nodes talk through an abstraction. The first implementation is in-memory, used for tests.
- **Concurrency:** each node serialises its state changes (single lock or event loop) to avoid races.
- **Crash Recovery** tested in the simulator and with real file storage

## Build and test

Requires Java 21. The Gradle wrapper downloads the required Gradle version automatically.

```bash
./gradlew build
./gradlew test
```

On Windows PowerShell:

```powershell
.\gradlew.bat build
.\gradlew.bat test
```

## References

- Ongaro and Ousterhout, [*In Search of an Understandable Consensus Algorithm*](https://raft.github.io/raft.pdf)
- [Raft visualisation](https://raft.github.io/)
- Ongaro, *Consensus: Bridging Theory and Practice* (PhD thesis)

## Licence

MIT
