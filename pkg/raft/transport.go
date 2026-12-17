package raft

import (
	"errors"
	"sync"
)

// ErrPartitioned simulates unreachable peers during a network split.
var ErrPartitioned = errors.New("peer unreachable across network partition")

// Transport abstracts Raft peer-to-peer RPC delivery.
type Transport interface {
	SendRequestVote(target string, args RequestVoteArgs) (RequestVoteReply, error)
	SendAppendEntries(target string, args AppendEntriesArgs) (AppendEntriesReply, error)
	SendInstallSnapshot(target string, args InstallSnapshotArgs) (InstallSnapshotReply, error)
}

// MemoryNetwork routes RPCs directly between registered nodes and supports link partitions.
type MemoryNetwork struct {
	mu           sync.RWMutex
	nodes        map[string]*Node
	disconnected map[string]bool
}

// NewMemoryNetwork initializes a partitionable in-memory RPC bus.
func NewMemoryNetwork() *MemoryNetwork {
	return &MemoryNetwork{
		nodes:        make(map[string]*Node),
		disconnected: make(map[string]bool),
	}
}

// Register attaches a node to the network bus.
func (m *MemoryNetwork) Register(id string, n *Node) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nodes[id] = n
}

// Disconnect isolates id from sending or receiving any RPCs.
func (m *MemoryNetwork) Disconnect(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.disconnected[id] = true
}

// Reconnect restores connectivity for id.
func (m *MemoryNetwork) Reconnect(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.disconnected, id)
}

func (m *MemoryNetwork) resolvePair(from, to string) (*Node, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.disconnected[from] || m.disconnected[to] {
		return nil, ErrPartitioned
	}
	n, ok := m.nodes[to]
	if !ok {
		return nil, ErrPartitioned
	}
	return n, nil
}

// NodeTransport binds a specific sender ID onto a MemoryNetwork.
type NodeTransport struct {
	SelfID  string
	Network *MemoryNetwork
}

func (t NodeTransport) SendRequestVote(target string, args RequestVoteArgs) (RequestVoteReply, error) {
	peer, err := t.Network.resolvePair(t.SelfID, target)
	if err != nil {
		return RequestVoteReply{}, err
	}
	return peer.HandleRequestVote(args), nil
}

func (t NodeTransport) SendAppendEntries(target string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	peer, err := t.Network.resolvePair(t.SelfID, target)
	if err != nil {
		return AppendEntriesReply{}, err
	}
	return peer.HandleAppendEntries(args), nil
}

func (t NodeTransport) SendInstallSnapshot(target string, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	peer, err := t.Network.resolvePair(t.SelfID, target)
	if err != nil {
		return InstallSnapshotReply{}, err
	}
	return peer.HandleInstallSnapshot(args), nil
}
