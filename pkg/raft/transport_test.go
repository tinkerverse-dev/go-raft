package raft_test

import (
	"errors"
	"testing"

	"github.com/tinkerverse-dev/go-raft/pkg/raft"
)

func TestMemoryNetworkPartitionHealAndRPCCount(t *testing.T) {
	net := raft.NewMemoryNetwork()
	n1, _ := raft.NewNode("n1", []string{"n2", "n3"}, raft.NewMemoryStorage(), raft.NodeTransport{SelfID: "n1", Network: net}, nil, 1)
	n2, _ := raft.NewNode("n2", []string{"n1", "n3"}, raft.NewMemoryStorage(), raft.NodeTransport{SelfID: "n2", Network: net}, nil, 2)
	n3, _ := raft.NewNode("n3", []string{"n1", "n2"}, raft.NewMemoryStorage(), raft.NodeTransport{SelfID: "n3", Network: net}, nil, 3)
	net.Register("n1", n1)
	net.Register("n2", n2)
	net.Register("n3", n3)

	t1 := raft.NodeTransport{SelfID: "n1", Network: net}
	t2 := raft.NodeTransport{SelfID: "n2", Network: net}

	if _, err := t1.SendRequestVote("unknown", raft.RequestVoteArgs{Term: 1, CandidateID: "n1"}); !errors.Is(err, raft.ErrPartitioned) {
		t.Fatalf("expected ErrPartitioned for unknown peer, got %v", err)
	}

	net.Partition([]string{"n1"}, []string{"n2", "n3"})
	if _, err := t1.SendRequestVote("n2", raft.RequestVoteArgs{Term: 1, CandidateID: "n1"}); !errors.Is(err, raft.ErrPartitioned) {
		t.Fatalf("expected partitioned n1->n2 RPC to fail, got %v", err)
	}
	// Inside groupB (n2 -> n3) traffic still succeeds
	rep, err := t2.SendRequestVote("n3", raft.RequestVoteArgs{Term: 1, CandidateID: "n2"})
	if err != nil || !rep.VoteGranted {
		t.Fatalf("expected intra-group n2->n3 vote granted, got rep=%+v err=%v", rep, err)
	}
	if net.RPCCount() != 1 {
		t.Fatalf("expected RPCCount=1, got %d", net.RPCCount())
	}

	net.HealAll()
	if _, err := t1.SendAppendEntries("n2", raft.AppendEntriesArgs{Term: 2, LeaderID: "n1"}); err != nil {
		t.Fatalf("expected n1->n2 RPC to succeed after HealAll, got %v", err)
	}
	if net.RPCCount() != 2 {
		t.Fatalf("expected RPCCount=2, got %d", net.RPCCount())
	}
}
