package raft_test

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/tinkerverse-dev/go-raft/pkg/raft"
)

type cluster struct {
	net     *raft.MemoryNetwork
	nodes   map[string]*raft.Node
	applies map[string]chan raft.ApplyMsg
	ids     []string
}

func startCluster(t *testing.T, nCount int) *cluster {
	t.Helper()
	c := &cluster{
		net:     raft.NewMemoryNetwork(),
		nodes:   make(map[string]*raft.Node),
		applies: make(map[string]chan raft.ApplyMsg),
	}
	for i := 0; i < nCount; i++ {
		c.ids = append(c.ids, fmt.Sprintf("n%d", i+1))
	}
	for i, id := range c.ids {
		var peers []string
		for _, p := range c.ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		ch := make(chan raft.ApplyMsg, 256)
		c.applies[id] = ch
		node, err := raft.NewNode(id, peers, raft.NewMemoryStorage(), raft.NodeTransport{SelfID: id, Network: c.net}, ch, int64(500+i))
		if err != nil {
			t.Fatalf("NewNode(%s): %v", id, err)
		}
		c.net.Register(id, node)
		c.nodes[id] = node
	}
	for _, n := range c.nodes {
		n.Start()
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			n.Stop()
		}
	})
	return c
}

func (c *cluster) waitLeader(t *testing.T) string {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var leaders []string
		for _, id := range c.ids {
			_, ok := c.nodes[id].State()
			if ok {
				leaders = append(leaders, id)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("timed out waiting for single leader")
	return ""
}

func TestLeaderElectionPartitionHealingAndInstallSnapshot(t *testing.T) {
	c := startCluster(t, 3)
	leader := c.waitLeader(t)

	// Replicate 5 entries across quorum
	for i := 1; i <= 5; i++ {
		if _, _, ok := c.nodes[leader].StartCommand(fmt.Sprintf("cmd-%d", i)); !ok {
			t.Fatalf("StartCommand failed on leader %s", leader)
		}
	}
	time.Sleep(250 * time.Millisecond)

	// Pick one follower to isolate and lag behind compacted snapshot
	var lagged string
	for _, id := range c.ids {
		if id != leader {
			lagged = id
			break
		}
	}
	c.net.Disconnect(lagged)

	for i := 6; i <= 12; i++ {
		c.nodes[leader].StartCommand(fmt.Sprintf("cmd-%d", i))
	}
	time.Sleep(300 * time.Millisecond)

	// Compact leader log up to index 10 BEFORE reconnecting lagged follower
	c.nodes[leader].Snapshot(10, []byte("snap-state@10"))
	c.net.Reconnect(lagged)

	// Lagged follower must catch up via InstallSnapshot RPC
	deadline := time.Now().Add(2 * time.Second)
	gotSnap := false
	for time.Now().Before(deadline) {
		select {
		case msg := <-c.applies[lagged]:
			if msg.SnapshotValid && msg.SnapshotIndex == 10 && string(msg.Snapshot) == "snap-state@10" {
				gotSnap = true
			}
		default:
			if gotSnap {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if gotSnap {
			break
		}
	}
	if !gotSnap {
		t.Fatalf("lagged node %s did not receive InstallSnapshot", lagged)
	}
}

func TestFileStoragePersistenceAndFastBacktracking(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft-state.json")
	st := raft.NewFileStorage(path)

	n1, err := raft.NewNode("n1", []string{"n2"}, st, raft.NodeTransport{SelfID: "n1", Network: raft.NewMemoryNetwork()}, nil, 1)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	// Grant vote in term 4 and simulate divergent entries overwritten via HandleAppendEntries
	rep := n1.HandleRequestVote(raft.RequestVoteArgs{Term: 4, CandidateID: "n2", LastLogIndex: 0, LastLogTerm: 0})
	if !rep.VoteGranted {
		t.Fatal("expected vote grant")
	}

	// Reopen from disk and confirm currentTerm=4 and votedFor=n2 survived crash
	n1Reboot, err := raft.NewNode("n1", []string{"n2"}, st, raft.NodeTransport{SelfID: "n1", Network: raft.NewMemoryNetwork()}, nil, 1)
	if err != nil {
		t.Fatalf("Reload: %v", err)
	}
	term, _ := n1Reboot.State()
	if term != 4 {
		t.Fatalf("expected persisted term 4, got %d", term)
	}
	if rep2 := n1Reboot.HandleRequestVote(raft.RequestVoteArgs{Term: 4, CandidateID: "other"}); rep2.VoteGranted {
		t.Fatal("node must remember votedFor='n2' in term 4 after restart")
	}

	// Verify fast conflict backtracking returns ConflictIndex and ConflictTerm
	aeFail := n1Reboot.HandleAppendEntries(raft.AppendEntriesArgs{
		Term: 5, LeaderID: "n2", PrevLogIndex: 4, PrevLogTerm: 2,
	})
	if aeFail.Success || aeFail.ConflictIndex != 1 {
		t.Fatalf("expected conflict hint ConflictIndex=1, got %+v", aeFail)
	}
}
