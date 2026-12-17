package main

import (
	"fmt"
	"time"

	"github.com/tinkerverse-dev/go-raft/pkg/raft"
)

func main() {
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
			panic(err)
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

	time.Sleep(600 * time.Millisecond)
	for _, id := range ids {
		term, isLeader := nodes[id].State()
		if isLeader {
			idx, _, _ := nodes[id].StartCommand("set x=42")
			time.Sleep(250 * time.Millisecond)
			fmt.Printf("Leader=%s term=%d committed_idx=%d\n", id, term, idx)
			return
		}
	}
	fmt.Println("No leader elected within timeout")
}
