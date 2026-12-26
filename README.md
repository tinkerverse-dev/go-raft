# go-raft

[![CI](https://github.com/tinkerverse-dev/go-raft/actions/workflows/ci.yml/badge.svg)](https://github.com/tinkerverse-dev/go-raft/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A Raft distributed consensus engine written in pure Go (zero external dependencies) with goroutine-driven leader elections, quorum log replication, Ongaro section 3.5.3 fast conflict backtracking, atomic durable state persistence, and log compaction via `InstallSnapshot`.

## Architecture

```text
                election timeout
   +----------+ ---------------> +-----------+
   | Follower |                  | Candidate |
   +----------+ <--------------- +-----------+
        ^       higher term /         |
        |       valid leader          | majority votes
        |                             v
        |      higher term       +--------+
        +----------------------- | Leader |
                                 +--------+
                                     |
          +--------------------------+--------------------------+
          |                          |                          |
          v                          v                          v
   RequestVote RPC           AppendEntries RPC          InstallSnapshot RPC
   (term + log freshness)    (ConflictTerm/Index        (catch-up for peers
                              fast backtracking)         behind baseIndex)
                                     |
                                     v
                         Storage (Memory / Atomic File)
                         ApplyMsg channel (lock-free delivery)
```

## Package Layout

```text
cmd/goraft/
|-- main.go            # 3-node cluster election and replication smoke CLI
`-- main_test.go       # CLI execution test
pkg/raft/
|-- types.go           # RPC payloads (RequestVote, AppendEntries, InstallSnapshot, LogEntry)
|-- storage.go         # MemoryStorage and atomic temp+fsync+rename FileStorage with validation
|-- transport.go       # Transport interface + partition-capable MemoryNetwork with RPC counter
|-- node.go            # Raft state machine, fast backtracking, compaction, tracked goroutines
|-- storage_test.go    # Persistence round-trip, corruption rejection, and -race tests
|-- transport_test.go  # Asymmetric group Partition(), HealAll(), and RPC counting tests
`-- raft_test.go       # Election, fast backtracking, partition healing, snapshots, crash recovery
```

## Quick Start

```bash
go test -count=1 -race -v ./...
go run ./cmd/goraft
```

Sample CLI output:

```text
Leader=n3 term=1 committed_idx=1 rpcs=6
```

## Design Trade-offs

- **Lock-free apply delivery**: Committed entries and snapshots are drained under `n.mu` and delivered to `applyCh` under a separate `applyMu` with `select` on `stopCh`. This prevents deadlocks if a state machine calls `Snapshot()` or `State()` from its consumer goroutine or stops draining during shutdown.
- **Fast conflict backtracking (Ongaro 3.5.3)**: Rejected `AppendEntries` replies include `ConflictTerm` and `ConflictIndex` so a new leader leaps over conflicting terms in O(terms) RPCs instead of decrementing `nextIndex` one entry at a time.
- **Atomic JSON persistence**: `FileStorage` writes to a temporary file, calls `fsync`, and renames over the target path, then validates sentinel and term invariants on load. Binary WAL compaction is omitted to keep state inspection human-readable.
- **Scope limits**: Dynamic cluster membership changes (joint consensus / single-server changes) and read-index linearizable leases are omitted to keep the core protocol compact.

## License

MIT License. See [LICENSE](LICENSE).
