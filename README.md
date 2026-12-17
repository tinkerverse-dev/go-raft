# go-raft

A Raft distributed consensus engine written in pure Go with goroutine-driven elections, log replication, Ongaro section 5.3 / 3.5.3 fast conflict backtracking, atomic durable state persistence, and log compaction via `InstallSnapshot`.

Each node runs an isolated event loop synchronized via mutexes and channels (`pkg/raft`), verified end to end under `go test -race` across network partitions, leader crash/restarts, divergent log truncation, and snapshot catch-up for lagged peers.

## Architecture

```text
cmd/goraft/
`-- main.go          # 3-node cluster election, replication, and snapshot smoke test
pkg/raft/
|-- types.go         # RPC structs (RequestVote, AppendEntries, InstallSnapshot, LogEntry)
|-- storage.go       # Atomic JSON file storage + in-memory storage implementation
|-- transport.go     # Transport interface + partition-capable in-memory RPC bus
|-- node.go          # Raft state machine, fast backtracking, compaction, and heartbeats
`-- raft_test.go     # Race-tested cluster election, partition, crash, and snapshot suite
```

## Quick Start

```bash
go test -race -v ./...
go run ./cmd/goraft
```

## Scope Boundaries

Cluster membership changes (joint consensus) are omitted so leader election, quorum commitment, fast backtracking, durable persistence, and log compaction remain self-contained.

## License

MIT License. See [LICENSE](LICENSE).
