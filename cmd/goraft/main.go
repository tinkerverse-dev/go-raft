package main

import (
	"fmt"
	"io"
	"os"
	"time"

	"github.com/tinkerverse-dev/go-raft/pkg/raft"
)

func run(stdout, stderr io.Writer) int {
	net := raft.NewMemoryNetwork()
	ids := []string{"n1", "n2", "n3"}
	nodes := make(map[string]*raft.Node)
	applies := make(map[string]chan raft.ApplyMsg)

	for i, id := range ids {
		var peers []string
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		ch := make(chan raft.ApplyMsg, 32)
		applies[id] = ch
		n, err := raft.NewNode(id, peers, raft.NewMemoryStorage(), raft.NodeTransport{SelfID: id, Network: net}, ch, int64(100+i))
		if err != nil {
			fmt.Fprintf(stderr, "init node %s failed: %v\n", id, err)
			return 1
		}
		net.Register(id, n)
		nodes[id] = n
	}
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range ids {
			term, isLeader := nodes[id].State()
			if isLeader {
				idx, _, _ := nodes[id].StartCommand("set x=42")
				waitCommit := time.Now().Add(1 * time.Second)
				for time.Now().Before(waitCommit) && nodes[id].CommitIndex() < idx {
					time.Sleep(20 * time.Millisecond)
				}
				fmt.Fprintf(stdout, "Leader=%s term=%d committed_idx=%d rpcs=%d\n", id, term, nodes[id].CommitIndex(), net.RPCCount())
				return 0
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	fmt.Fprintln(stderr, "No leader elected within timeout")
	return 1
}

func main() {
	os.Exit(run(os.Stdout, os.Stderr))
}
