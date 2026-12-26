# Raft Consensus in Java

[![CI](https://github.com/x12o4/raft-consensus/actions/workflows/ci.yml/badge.svg)](https://github.com/x12o4/raft-consensus/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A from-scratch implementation of the Raft consensus algorithm in Java. It includes
leader election, log replication, persistent state, a TCP transport, and a
replicated key-value store behind a retrying client.

This is a systems/learning implementation of Raft. It is not hardened for
production use, and its public API and wire format are not stable.

## Features

- **Raft core**: election, terms, vote persistence, randomized election timeouts,
  leader heartbeats, log matching, and majority-based commit advancement.
- **Persistent node state**: `currentTerm`, `votedFor`, and the replicated log
  are written atomically to a versioned binary file.
- **Replicated state machine**: a small `SET`, `GET`, and `DEL` key-value store.
- **Retry and deduplication support**: client commands carry a client ID and
  sequence number so repeated delivery can return the original result.
- **TCP transport**: length-prefixed, framed RPC messages between real peers.
- **Leader discovery**: the client rotates between nodes and follows
  `NOT_LEADER` responses carrying a leader hint.
- **Deterministic testing**: an in-memory transport and network simulator cover
  the consensus core independently of sockets.

## Architecture

```text
                         RaftClient
                             |
                             | TCP / framed RPC
                             v
       +---------------- RaftServer ----------------+
       |  Event loop + ticker                       |
       |  RaftNode                                  |
       |    +-- persistent state (Storage)          |
       |    +-- replicated log                      |
       |    +-- state machine (KeyValueStore)       |
       +-------------------+------------------------+
                           |
                           | Transport
                           v
                    TCP peer nodes
```

The consensus state machine is isolated behind `Transport` and `Storage`
interfaces. Tests use `InMemoryNetwork` and `InMemoryStorage`; the executable
uses `TcpTransport` and `FileStorage`.

| Package | Responsibility |
| --- | --- |
| `core` | Raft state, elections, replication, commit rules, and state-machine application |
| `rpc` | Request and response types |
| `storage` | Persistent term, vote, and log state |
| `transport` | Core Raft network abstraction and test transports |
| `net` | TCP sockets, event loop, client, server, framing, and peer connections |
| `kv` | `SET`, `GET`, and `DEL` state machine |

## Requirements

- JDK 21
- Unix-like shell or Windows PowerShell
- Local TCP ports for each node

The Gradle wrapper uses the pinned Gradle distribution and does not require a
system Gradle installation.

## Build and test

```bash
./gradlew build
./gradlew test
```

On Windows:

```powershell
.\gradlew.bat build
.\gradlew.bat test
```

To build runnable distribution scripts:

```bash
./gradlew :app:installDist
```

The scripts are created at:

- Unix-like systems: `app/build/install/app/bin/app`
- Windows: `app/build/install/app/bin/app.bat`

## Run a local three-node cluster

Open three terminals and start one server in each. All nodes use the same peer
configuration, but `--peers` contains only the other nodes.

**Node 0**

```bash
app/build/install/app/bin/app server \
  --id node-0 \
  --listen 7000 \
  --peers node-1=127.0.0.1:7001,node-2=127.0.0.1:7002 \
  --data data/node-0
```

**Node 1**

```bash
app/build/install/app/bin/app server \
  --id node-1 \
  --listen 7001 \
  --peers node-0=127.0.0.1:7000,node-2=127.0.0.1:7002 \
  --data data/node-1
```

**Node 2**

```bash
app/build/install/app/bin/app server \
  --id node-2 \
  --listen 7002 \
  --peers node-0=127.0.0.1:7000,node-1=127.0.0.1:7001 \
  --data data/node-2
```

`--tick-ms` defaults to `10`. Election timeouts are randomized by the Raft node;
smaller values may cause frequent elections.

From a fourth terminal, send commands through any cluster node:

```bash
app/build/install/app/bin/app client \
  --nodes node-0=127.0.0.1:7000,node-1=127.0.0.1:7001,node-2=127.0.0.1:7002 \
  SET x 1

app/build/install/app/bin/app client \
  --nodes node-0=127.0.0.1:7000,node-1=127.0.0.1:7001,node-2=127.0.0.1:7002 \
  GET x

app/build/install/app/bin/app client \
  --nodes node-0=127.0.0.1:7000,node-1=127.0.0.1:7001,node-2=127.0.0.1:7002 \
  DEL x
```

The expected replies are `OK`, `1`, and `OK`. A missing key is returned as
`NOT_FOUND`.

Stop a server with `Ctrl+C`; the file in `--data` is reloaded when it starts
again.

## Command protocol

| Command | Result |
| --- | --- |
| `SET key value` | `OK`; `ERR usage: SET key value` for invalid usage |
| `GET key` | Stored value or `NOT_FOUND` |
| `DEL key` | `OK`; `ERR usage: DEL key` for invalid usage |

Unknown commands return `ERR unknown command`. Values may contain spaces.
Client requests are capped at 16,000 characters by `ClientRequest`.

## Persistence

`FileStorage` stores node state in a binary file under the server's `--data`
directory. Each save writes to a sibling `.tmp` file, flushes and syncs the file
descriptor, then atomically moves the completed file over the state file.

The format begins with a version number and contains the current term, optional
vote, and all log entries. Persisted state is reloaded on process restart.

## Implementation boundaries

The following features are outside the current implementation:

- snapshots and log compaction;
- dynamic membership configuration and joint consensus;
- linearizable lease-based or read-index reads;
- authentication and TLS;
- a versioned or backward-compatible public network protocol;
- production-grade disk failure, corruption, or recovery handling.

The in-memory and real-cluster tests cover core state transitions, RPC framing,
TCP peers, leader election, replication, deduplication, and restart behavior.
Passing tests are not a replacement for formal fault-model validation.

## Project structure

```text
app/src/main/java/io/github/x12o4/raft/
  Addresses.java
  Main.java
  core/
  kv/
  net/
  rpc/
  storage/
  transport/
app/src/test/java/io/github/x12o4/raft/
```

## References

- [Raft: In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf)
- [Raft visualization](https://raft.github.io/)

## License

MIT. See [LICENSE](LICENSE).
