package raft_test

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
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

func (c *cluster) waitLeader(t *testing.T, activeIDs ...string) string {
	t.Helper()
	if len(activeIDs) == 0 {
		activeIDs = c.ids
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var leaders []string
		for _, id := range activeIDs {
			_, ok := c.nodes[id].State()
			if ok {
				leaders = append(leaders, id)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for single leader among %v", activeIDs)
	return ""
}

func TestSingleNodeInstantQuorum(t *testing.T) {
	c := startCluster(t, 1)
	leader := c.waitLeader(t)
	idx, _, ok := c.nodes[leader].StartCommand("solo-cmd")
	if !ok || idx != 1 {
		t.Fatalf("StartCommand on single-node leader failed: idx=%d ok=%v", idx, ok)
	}
	select {
	case msg := <-c.applies[leader]:
		if !msg.CommandValid || msg.Command != "solo-cmd" || msg.CommandIndex != 1 {
			t.Fatalf("unexpected apply msg: %+v", msg)
		}
	case <-time.After(time.Second):
		t.Fatal("single-node command was not applied")
	}
}

func TestLeaderElectionPartitionHealingAndInstallSnapshot(t *testing.T) {
	c := startCluster(t, 3)
	leader := c.waitLeader(t)

	for i := 1; i <= 5; i++ {
		if _, _, ok := c.nodes[leader].StartCommand(fmt.Sprintf("cmd-%d", i)); !ok {
			t.Fatalf("StartCommand failed on leader %s", leader)
		}
	}
	time.Sleep(250 * time.Millisecond)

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
	commitWait := time.Now().Add(2 * time.Second)
	for time.Now().Before(commitWait) && c.nodes[leader].CommitIndex() < 12 {
		time.Sleep(20 * time.Millisecond)
	}
	if c.nodes[leader].CommitIndex() < 12 {
		t.Fatalf("leader commitIndex did not reach 12, got %d", c.nodes[leader].CommitIndex())
	}

	// Compact leader log up to index 10 BEFORE reconnecting lagged follower
	c.nodes[leader].Snapshot(10, []byte("snap-state@10"))
	c.net.Reconnect(lagged)

	deadline := time.Now().Add(2 * time.Second)
	gotSnap := false
	gotPostSnap := false
	for time.Now().Before(deadline) && (!gotSnap || !gotPostSnap) {
		select {
		case msg := <-c.applies[lagged]:
			if msg.SnapshotValid && msg.SnapshotIndex == 10 && string(msg.Snapshot) == "snap-state@10" {
				gotSnap = true
			}
			if msg.CommandValid && msg.CommandIndex == 12 && msg.Command == "cmd-12" {
				gotPostSnap = true
			}
		default:
			time.Sleep(20 * time.Millisecond)
		}
	}
	if !gotSnap || !gotPostSnap {
		t.Fatalf("lagged node %s catch-up incomplete: gotSnap=%v gotPostSnap=%v", lagged, gotSnap, gotPostSnap)
	}
}

func TestMinorityLeaderStepsDownAfterPartitionHeal(t *testing.T) {
	c := startCluster(t, 3)
	oldLeader := c.waitLeader(t)

	var majority []string
	for _, id := range c.ids {
		if id != oldLeader {
			majority = append(majority, id)
		}
	}

	// Isolate old leader; propose an uncommitted command on minority side
	c.net.Partition([]string{oldLeader}, majority)
	c.nodes[oldLeader].StartCommand("uncommitted-minority")

	// Majority must elect a new leader and commit new entries
	newLeader := c.waitLeader(t, majority...)
	if newLeader == oldLeader {
		t.Fatal("majority elected isolated old leader")
	}
	idx, _, ok := c.nodes[newLeader].StartCommand("committed-majority")
	if !ok {
		t.Fatalf("StartCommand on new leader %s failed", newLeader)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && c.nodes[newLeader].CommitIndex() < idx {
		time.Sleep(20 * time.Millisecond)
	}
	if c.nodes[newLeader].CommitIndex() < idx {
		t.Fatalf("new leader failed to commit index %d", idx)
	}

	// Heal partition; old leader must step down to follower and catch up to majority commit index
	c.net.HealAll()
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, stillLeader := c.nodes[oldLeader].State()
		if !stillLeader && c.nodes[oldLeader].CommitIndex() >= idx {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("old leader %s failed to step down and converge after partition heal", oldLeader)
}

func TestOngaroFastBacktrackingAndElectionRestriction(t *testing.T) {
	// Verify Section 5.4.1 up-to-date log restriction and Section 3.5.3 term-leap conflict hints
	follower, err := raft.NewNode("f", []string{"l"}, raft.NewMemoryStorage(), raft.NodeTransport{SelfID: "f", Network: raft.NewMemoryNetwork()}, nil, 7)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}

	// Populate follower with 20 entries in term 2 and 20 entries in term 3
	var stale []raft.LogEntry
	for i := 1; i <= 20; i++ {
		stale = append(stale, raft.LogEntry{Index: i, Term: 2, Command: fmt.Sprintf("old2-%d", i)})
	}
	for i := 21; i <= 40; i++ {
		stale = append(stale, raft.LogEntry{Index: i, Term: 3, Command: fmt.Sprintf("old3-%d", i)})
	}
	if rep := follower.HandleAppendEntries(raft.AppendEntriesArgs{Term: 3, LeaderID: "old", PrevLogIndex: 0, PrevLogTerm: 0, Entries: stale}); !rep.Success {
		t.Fatalf("seed follower log failed: %+v", rep)
	}

	// Candidate with shorter/older log in term 4 must be denied vote
	if vrep := follower.HandleRequestVote(raft.RequestVoteArgs{Term: 4, CandidateID: "stale-cand", LastLogIndex: 10, LastLogTerm: 3}); vrep.VoteGranted {
		t.Fatal("candidate with shorter log must not receive vote")
	}

	// Leader in term 5 probes at PrevLogIndex=40 with mismatched PrevLogTerm=4:
	// Follower must leap back across ALL 20 entries of term 3 in ONE response!
	aeRep := follower.HandleAppendEntries(raft.AppendEntriesArgs{Term: 5, LeaderID: "new-leader", PrevLogIndex: 40, PrevLogTerm: 4})
	if aeRep.Success || aeRep.ConflictTerm != 3 || aeRep.ConflictIndex != 21 {
		t.Fatalf("expected Ongaro 3.5.3 ConflictTerm=3 ConflictIndex=21, got %+v", aeRep)
	}

	// Stale term RPC must be rejected
	staleRep := follower.HandleAppendEntries(raft.AppendEntriesArgs{Term: 2, LeaderID: "zombie"})
	if staleRep.Success || staleRep.Term != 5 {
		t.Fatalf("expected stale term rejection with Term=5, got %+v", staleRep)
	}
}

func TestFileStoragePersistenceCorruptionAndConcurrentCommands(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft-state.json")
	st := raft.NewFileStorage(path)

	n1, err := raft.NewNode("n1", []string{"n2"}, st, raft.NodeTransport{SelfID: "n1", Network: raft.NewMemoryNetwork()}, nil, 1)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	rep := n1.HandleRequestVote(raft.RequestVoteArgs{Term: 4, CandidateID: "n2", LastLogIndex: 0, LastLogTerm: 0})
	if !rep.VoteGranted {
		t.Fatal("expected vote grant")
	}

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

	// Corrupt state file must return error on NewNode
	if err := os.WriteFile(path, []byte("not-json"), 0o644); err != nil {
		t.Fatalf("write corrupt: %v", err)
	}
	if _, err := raft.NewNode("n1", []string{"n2"}, st, raft.NodeTransport{SelfID: "n1", Network: raft.NewMemoryNetwork()}, nil, 1); err == nil {
		t.Fatal("expected NewNode to fail on corrupt state file")
	}

	// Concurrent StartCommand under -race on a 3-node cluster
	c := startCluster(t, 3)
	leader := c.waitLeader(t)
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				c.nodes[leader].StartCommand(fmt.Sprintf("g%d-%d", id, i))
			}
		}(g)
	}
	wg.Wait()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && c.nodes[leader].CommitIndex() < 20 {
		time.Sleep(25 * time.Millisecond)
	}
	if c.nodes[leader].CommitIndex() < 20 {
		t.Fatalf("expected 20 concurrent commands committed, got %d", c.nodes[leader].CommitIndex())
	}
}

func TestAppendEntriesRule5DoesNotCommitStaleEntriesBeyondLastNew(t *testing.T) {
	ch := make(chan raft.ApplyMsg, 10)
	f, err := raft.NewNode("f", []string{"l"}, raft.NewMemoryStorage(), raft.NodeTransport{SelfID: "f", Network: raft.NewMemoryNetwork()}, ch, 11)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	// Seed follower with [1:t1, 2:t1, 3:t2(uncommitted stale)]
	rep := f.HandleAppendEntries(raft.AppendEntriesArgs{
		Term: 2, LeaderID: "old", PrevLogIndex: 0, PrevLogTerm: 0,
		Entries: []raft.LogEntry{
			{Index: 1, Term: 1, Command: "c1"},
			{Index: 2, Term: 1, Command: "c2"},
			{Index: 3, Term: 2, Command: "stale-old-term"},
		},
	})
	if !rep.Success {
		t.Fatalf("seed failed: %+v", rep)
	}

	// Heartbeat from term 3 leader at PrevLogIndex=2 with LeaderCommit=4 must only commit up to 2
	hb := f.HandleAppendEntries(raft.AppendEntriesArgs{
		Term: 3, LeaderID: "new", PrevLogIndex: 2, PrevLogTerm: 1, Entries: nil, LeaderCommit: 4,
	})
	if !hb.Success {
		t.Fatalf("heartbeat failed: %+v", hb)
	}
	if f.CommitIndex() != 2 {
		t.Fatalf("expected CommitIndex=2 (Raft Rule 5), got %d", f.CommitIndex())
	}
	if len(ch) != 2 {
		t.Fatalf("expected exactly 2 applied commands, got %d", len(ch))
	}
	// Uncommitted Snapshot(3) must be ignored
	f.Snapshot(3, []byte("invalid-uncommitted"))
	if f.LogLength() != 4 {
		t.Fatalf("Snapshot beyond commitIndex must be ignored, logLen=%d", f.LogLength())
	}
}

func TestFiveNodeBackpressuredApplyMonotonicOrderWithLeaderCrashAndSnapshot(t *testing.T) {
	net := raft.NewMemoryNetwork()
	ids := []string{"n1", "n2", "n3", "n4", "n5"}
	nodes := make(map[string]*raft.Node)
	applies := make(map[string]chan raft.ApplyMsg)

	for i, id := range ids {
		var peers []string
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		// Buffer size 1 forces heavy backpressure on applyCh delivery
		ch := make(chan raft.ApplyMsg, 1)
		applies[id] = ch
		n, err := raft.NewNode(id, peers, raft.NewMemoryStorage(), raft.NodeTransport{SelfID: id, Network: net}, ch, int64(900+i))
		if err != nil {
			t.Fatalf("NewNode(%s): %v", id, err)
		}
		net.Register(id, n)
		nodes[id] = n
	}

	// Background consumers checking strictly monotonic applied index on every node
	var orderMu sync.Mutex
	lastIdx := make(map[string]int)
	var orderErr error
	stopConsume := make(chan struct{})
	var cwg sync.WaitGroup
	for _, id := range ids {
		cwg.Add(1)
		go func(nodeID string, ch <-chan raft.ApplyMsg) {
			defer cwg.Done()
			for {
				select {
				case <-stopConsume:
					return
				case msg := <-ch:
					idx := msg.CommandIndex
					if msg.SnapshotValid {
						idx = msg.SnapshotIndex
					}
					orderMu.Lock()
					if idx <= lastIdx[nodeID] && orderErr == nil {
						orderErr = fmt.Errorf("node %s out-of-order apply: %d after %d", nodeID, idx, lastIdx[nodeID])
					}
					lastIdx[nodeID] = idx
					orderMu.Unlock()
					time.Sleep(2 * time.Millisecond) // slow consumer
				}
			}
		}(id, applies[id])
	}

	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
		close(stopConsume)
		cwg.Wait()
	}()

	findLeader := func(active []string) string {
		dl := time.Now().Add(3 * time.Second)
		for time.Now().Before(dl) {
			for _, id := range active {
				if _, ok := nodes[id].State(); ok {
					return id
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		return ""
	}

	l1 := findLeader(ids)
	if l1 == "" {
		t.Fatal("no initial leader in 5-node cluster")
	}
	for i := 1; i <= 8; i++ {
		nodes[l1].StartCommand(fmt.Sprintf("batch1-%d", i))
	}
	dl := time.Now().Add(2 * time.Second)
	for time.Now().Before(dl) && nodes[l1].CommitIndex() < 8 {
		time.Sleep(20 * time.Millisecond)
	}
	nodes[l1].Snapshot(6, []byte("snap-6"))

	// Crash initial leader and isolate one follower, continue on remaining 4
	net.Disconnect(l1)
	var remaining []string
	for _, id := range ids {
		if id != l1 {
			remaining = append(remaining, id)
		}
	}
	l2 := findLeader(remaining)
	if l2 == "" {
		t.Fatal("remaining 4 nodes failed to elect new leader")
	}
	for i := 9; i <= 14; i++ {
		nodes[l2].StartCommand(fmt.Sprintf("batch2-%d", i))
	}
	dl = time.Now().Add(2 * time.Second)
	for time.Now().Before(dl) && nodes[l2].CommitIndex() < 14 {
		time.Sleep(20 * time.Millisecond)
	}
	nodes[l2].Snapshot(12, []byte("snap-12"))

	// Reconnect crashed node so it receives InstallSnapshot + trailing entries under backpressure
	net.Reconnect(l1)
	dl = time.Now().Add(3 * time.Second)
	for time.Now().Before(dl) {
		orderMu.Lock()
		reached := lastIdx[l1] >= 14 && lastIdx[l2] >= 14
		orderMu.Unlock()
		if reached {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	orderMu.Lock()
	errSnap := orderErr
	gotL1 := lastIdx[l1]
	gotL2 := lastIdx[l2]
	orderMu.Unlock()
	if errSnap != nil {
		t.Fatal(errSnap)
	}
	if gotL1 < 14 || gotL2 < 14 {
		t.Fatalf("expected reconnected nodes to apply >= 14 entries, got l1=%d l2=%d", gotL1, gotL2)
	}
}
