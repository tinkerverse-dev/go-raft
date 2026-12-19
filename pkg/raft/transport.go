package raft

import (
	"errors"
	"sync"
	"sync/atomic"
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
	blockedLinks map[string]map[string]bool
	rpcCount     atomic.Int64
}

// NewMemoryNetwork initializes a partitionable in-memory RPC bus.
func NewMemoryNetwork() *MemoryNetwork {
	return &MemoryNetwork{
		nodes:        make(map[string]*Node),
		disconnected: make(map[string]bool),
		blockedLinks: make(map[string]map[string]bool),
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
	delete(m.blockedLinks, id)
	for _, peers := range m.blockedLinks {
		delete(peers, id)
	}
}

// Partition blocks all bidirectional RPC traffic between groupA and groupB while
// keeping nodes inside each group connected to each other.
func (m *MemoryNetwork) Partition(groupA, groupB []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, a := range groupA {
		if m.blockedLinks[a] == nil {
			m.blockedLinks[a] = make(map[string]bool)
		}
		for _, b := range groupB {
			m.blockedLinks[a][b] = true
			if m.blockedLinks[b] == nil {
				m.blockedLinks[b] = make(map[string]bool)
			}
			m.blockedLinks[b][a] = true
		}
	}
}

// HealAll clears all node disconnections and group partitions.
func (m *MemoryNetwork) HealAll() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.disconnected = make(map[string]bool)
	m.blockedLinks = make(map[string]map[string]bool)
}

// RPCCount returns the total number of delivered RPCs routed through this network.
func (m *MemoryNetwork) RPCCount() int64 {
	return m.rpcCount.Load()
}

func (m *MemoryNetwork) resolvePair(from, to string) (*Node, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.disconnected[from] || m.disconnected[to] {
		return nil, ErrPartitioned
	}
	if m.blockedLinks[from][to] {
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
	t.Network.rpcCount.Add(1)
	return peer.HandleRequestVote(args), nil
}

func (t NodeTransport) SendAppendEntries(target string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	peer, err := t.Network.resolvePair(t.SelfID, target)
	if err != nil {
		return AppendEntriesReply{}, err
	}
	t.Network.rpcCount.Add(1)
	return peer.HandleAppendEntries(args), nil
}

func (t NodeTransport) SendInstallSnapshot(target string, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	peer, err := t.Network.resolvePair(t.SelfID, target)
	if err != nil {
		return InstallSnapshotReply{}, err
	}
	t.Network.rpcCount.Add(1)
	return peer.HandleInstallSnapshot(args), nil
}
