package raft

import (
	"math/rand"
	"sync"
	"time"
)

// Node implements a single Raft peer with compaction, persistence, and fast backtracking.
type Node struct {
	mu           sync.Mutex
	applyMu      sync.Mutex
	id           string
	peers        []string
	storage      Storage
	transport    Transport
	applyCh      chan<- ApplyMsg
	currentTerm  int
	votedFor     string
	role         Role
	baseIndex    int
	log          []LogEntry
	snapshotData []byte
	commitIndex  int
	lastApplied  int
	pendingSnap  *ApplyMsg
	nextIndex    map[string]int
	matchIndex   map[string]int

	electionDeadline time.Time
	rng              *rand.Rand
	applyNotify      chan struct{}
	stopCh           chan struct{}
	started          bool
	stopped          bool
	wg               sync.WaitGroup
}

// NewNode creates a Raft node and restores any previously saved PersistentState.
func NewNode(id string, peers []string, storage Storage, transport Transport, applyCh chan<- ApplyMsg, seed int64) (*Node, error) {
	n := &Node{
		id:          id,
		peers:       append([]string(nil), peers...),
		storage:     storage,
		transport:   transport,
		applyCh:     applyCh,
		role:        Follower,
		baseIndex:   0,
		log:         []LogEntry{{Index: 0, Term: 0}},
		nextIndex:   make(map[string]int),
		matchIndex:  make(map[string]int),
		rng:         rand.New(rand.NewSource(seed)),
		applyNotify: make(chan struct{}, 1),
		stopCh:      make(chan struct{}),
	}

	if storage != nil {
		st, err := storage.Load()
		if err == nil && len(st.Log) > 0 {
			n.currentTerm = st.CurrentTerm
			n.votedFor = st.VotedFor
			n.baseIndex = st.BaseIndex
			n.log = append([]LogEntry(nil), st.Log...)
			n.snapshotData = append([]byte(nil), st.SnapshotData...)
			n.commitIndex = st.BaseIndex
			n.lastApplied = st.BaseIndex
		} else if err != nil && err != ErrNoSavedState {
			return nil, err
		}
	}
	n.resetElectionTimerLocked()
	return n, nil
}

// Start launches the node's election, heartbeat, and monotonic apply background loops.
func (n *Node) Start() {
	n.mu.Lock()
	if n.stopped || n.started {
		n.mu.Unlock()
		return
	}
	n.started = true
	n.wg.Add(2)
	n.mu.Unlock()
	go n.runLoop()
	go n.applierLoop()
}

// Stop halts background goroutines cleanly.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	close(n.stopCh)
	n.mu.Unlock()
	n.wg.Wait()
}

func (n *Node) spawnLocked(fn func()) {
	if n.stopped {
		return
	}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		fn()
	}()
}

func (n *Node) triggerApplyLocked() bool {
	if n.applyCh == nil {
		return false
	}
	if n.started {
		select {
		case n.applyNotify <- struct{}{}:
		default:
		}
		return false
	}
	return true
}

func (n *Node) applierLoop() {
	defer n.wg.Done()
	for {
		n.deliverPending()
		select {
		case <-n.stopCh:
			return
		case <-n.applyNotify:
		}
	}
}

func (n *Node) deliverPending() {
	if n.applyCh == nil {
		return
	}
	n.applyMu.Lock()
	defer n.applyMu.Unlock()
	for {
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return
		}
		var msg ApplyMsg
		var hasMsg bool
		if n.pendingSnap != nil && n.pendingSnap.SnapshotIndex > n.lastApplied {
			msg = *n.pendingSnap
			n.pendingSnap = nil
			n.lastApplied = msg.SnapshotIndex
			hasMsg = true
		} else if n.lastApplied < n.commitIndex {
			if n.lastApplied < n.baseIndex {
				n.lastApplied = n.baseIndex
			}
			nextIdx := n.lastApplied + 1
			offset := nextIdx - n.baseIndex
			if offset > 0 && offset < len(n.log) {
				entry := n.log[offset]
				n.lastApplied = nextIdx
				msg = ApplyMsg{
					CommandValid: true,
					Command:      entry.Command,
					CommandIndex: entry.Index,
				}
				hasMsg = true
			}
		}
		n.mu.Unlock()
		if !hasMsg {
			return
		}
		select {
		case n.applyCh <- msg:
		case <-n.stopCh:
			return
		}
	}
}

func (n *Node) resetElectionTimerLocked() {
	timeout := time.Duration(180+n.rng.Intn(140)) * time.Millisecond
	n.electionDeadline = time.Now().Add(timeout)
}

func (n *Node) persistLocked() {
	if n.storage == nil {
		return
	}
	logCopy := make([]LogEntry, len(n.log))
	copy(logCopy, n.log)
	var snapCopy []byte
	if n.snapshotData != nil {
		snapCopy = append([]byte(nil), n.snapshotData...)
	}
	_ = n.storage.Save(PersistentState{
		CurrentTerm:  n.currentTerm,
		VotedFor:     n.votedFor,
		BaseIndex:    n.baseIndex,
		Log:          logCopy,
		SnapshotData: snapCopy,
	})
}

func (n *Node) lastLogIndexLocked() int {
	return n.log[len(n.log)-1].Index
}

func (n *Node) lastLogTermLocked() int {
	return n.log[len(n.log)-1].Term
}

func (n *Node) termAtLocked(idx int) int {
	offset := idx - n.baseIndex
	if offset < 0 || offset >= len(n.log) {
		return -1
	}
	return n.log[offset].Term
}

func (n *Node) becomeFollowerLocked(term int) {
	n.currentTerm = term
	n.role = Follower
	n.votedFor = ""
	n.resetElectionTimerLocked()
	n.persistLocked()
}

// State returns (term, isLeader) for observability in cluster harnesses.
func (n *Node) State() (int, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.role == Leader
}

// CommitIndex returns the node's highest committed log index.
func (n *Node) CommitIndex() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.commitIndex
}

// LogLength returns the number of entries currently held in memory (including sentinel).
func (n *Node) LogLength() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.log)
}

// StartCommand proposes a new log command on the leader, returning (index, term, isLeader).
func (n *Node) StartCommand(command string) (int, int, bool) {
	n.mu.Lock()
	if n.role != Leader || n.stopped {
		term := n.currentTerm
		n.mu.Unlock()
		return -1, term, false
	}
	idx := n.lastLogIndexLocked() + 1
	term := n.currentTerm
	entry := LogEntry{Index: idx, Term: term, Command: command}
	n.log = append(n.log, entry)
	n.persistLocked()
	syncDeliver := false
	if len(n.peers) == 0 {
		n.commitIndex = idx
		syncDeliver = n.triggerApplyLocked()
	} else {
		n.spawnLocked(func() { n.broadcastAppendEntries(term) })
	}
	n.mu.Unlock()

	if syncDeliver {
		n.deliverPending()
	}
	return idx, term, true
}

// Snapshot compacts committed entries up through index and retains a snapshot blob.
func (n *Node) Snapshot(index int, data []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if index <= n.baseIndex || index > n.commitIndex || index > n.lastLogIndexLocked() {
		return
	}
	offset := index - n.baseIndex
	snapTerm := n.log[offset].Term
	tail := append([]LogEntry{{Index: index, Term: snapTerm}}, n.log[offset+1:]...)
	n.baseIndex = index
	n.log = tail
	n.snapshotData = append([]byte(nil), data...)
	if n.lastApplied < index {
		n.lastApplied = index
	}
	n.persistLocked()
}

func (n *Node) runLoop() {
	defer n.wg.Done()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	lastHB := time.Time{}

	for {
		select {
		case <-n.stopCh:
			return
		case now := <-ticker.C:
			n.mu.Lock()
			role := n.role
			term := n.currentTerm
			expired := now.After(n.electionDeadline)
			n.mu.Unlock()

			if role == Leader {
				if now.Sub(lastHB) >= 45*time.Millisecond {
					lastHB = now
					n.broadcastAppendEntries(term)
				}
			} else if expired {
				n.startElection()
			}
		}
	}
}

func (n *Node) startElection() {
	n.mu.Lock()
	if n.stopped || n.role == Leader {
		n.mu.Unlock()
		return
	}
	n.currentTerm++
	n.role = Candidate
	n.votedFor = n.id
	n.resetElectionTimerLocked()
	n.persistLocked()

	term := n.currentTerm
	lastIdx := n.lastLogIndexLocked()
	lastTerm := n.lastLogTermLocked()
	peers := append([]string(nil), n.peers...)

	total := len(peers) + 1
	needed := total/2 + 1
	if 1 >= needed {
		n.mu.Unlock()
		n.winElection(term)
		return
	}

	args := RequestVoteArgs{
		Term:         term,
		CandidateID:  n.id,
		LastLogIndex: lastIdx,
		LastLogTerm:  lastTerm,
	}

	var voteMu sync.Mutex
	votes := 1
	for _, peer := range peers {
		target := peer
		n.spawnLocked(func() {
			reply, err := n.transport.SendRequestVote(target, args)
			if err != nil {
				return
			}
			n.mu.Lock()
			if reply.Term > n.currentTerm {
				n.becomeFollowerLocked(reply.Term)
				n.mu.Unlock()
				return
			}
			stillCandidate := n.role == Candidate && n.currentTerm == term && !n.stopped
			n.mu.Unlock()

			if !stillCandidate || !reply.VoteGranted {
				return
			}
			voteMu.Lock()
			votes++
			won := votes >= needed
			voteMu.Unlock()
			if won {
				n.winElection(term)
			}
		})
	}
	n.mu.Unlock()
}

func (n *Node) winElection(term int) {
	n.mu.Lock()
	if n.role != Candidate || n.currentTerm != term || n.stopped {
		n.mu.Unlock()
		return
	}
	n.role = Leader
	last := n.lastLogIndexLocked()
	for _, p := range n.peers {
		n.nextIndex[p] = last + 1
		n.matchIndex[p] = 0
	}
	n.mu.Unlock()
	n.broadcastAppendEntries(term)
}

func (n *Node) broadcastAppendEntries(term int) {
	n.mu.Lock()
	if n.role != Leader || n.currentTerm != term || n.stopped {
		n.mu.Unlock()
		return
	}
	for _, peer := range n.peers {
		target := peer
		n.spawnLocked(func() { n.syncPeer(target, term) })
	}
	n.mu.Unlock()
}

func (n *Node) syncPeer(peer string, term int) {
	n.mu.Lock()
	if n.role != Leader || n.currentTerm != term || n.stopped {
		n.mu.Unlock()
		return
	}
	nextIdx := n.nextIndex[peer]
	if nextIdx <= n.baseIndex {
		snapArgs := InstallSnapshotArgs{
			Term:              n.currentTerm,
			LeaderID:          n.id,
			LastIncludedIndex: n.baseIndex,
			LastIncludedTerm:  n.log[0].Term,
			Data:              append([]byte(nil), n.snapshotData...),
		}
		n.mu.Unlock()

		reply, err := n.transport.SendInstallSnapshot(peer, snapArgs)
		if err != nil {
			return
		}
		n.mu.Lock()
		syncDeliver := false
		if reply.Term > n.currentTerm {
			n.becomeFollowerLocked(reply.Term)
		} else if n.role == Leader && n.currentTerm == term && snapArgs.LastIncludedIndex > n.matchIndex[peer] {
			n.matchIndex[peer] = snapArgs.LastIncludedIndex
			n.nextIndex[peer] = snapArgs.LastIncludedIndex + 1
			syncDeliver = n.advanceCommitLocked()
		}
		n.mu.Unlock()
		if syncDeliver {
			n.deliverPending()
		}
		return
	}

	entriesOffset := nextIdx - n.baseIndex
	if entriesOffset > len(n.log) {
		entriesOffset = len(n.log)
		nextIdx = n.baseIndex + entriesOffset
	}
	prevIdx := nextIdx - 1
	prevTerm := n.termAtLocked(prevIdx)
	entries := append([]LogEntry(nil), n.log[entriesOffset:]...)
	args := AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.id,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	reply, err := n.transport.SendAppendEntries(peer, args)
	if err != nil {
		return
	}

	n.mu.Lock()
	syncDeliver := false
	if reply.Term > n.currentTerm {
		n.becomeFollowerLocked(reply.Term)
		n.mu.Unlock()
		return
	}
	if n.role != Leader || n.currentTerm != term {
		n.mu.Unlock()
		return
	}

	if reply.Success {
		matched := args.PrevLogIndex + len(args.Entries)
		if matched > n.matchIndex[peer] {
			n.matchIndex[peer] = matched
			n.nextIndex[peer] = matched + 1
			syncDeliver = n.advanceCommitLocked()
		}
		n.mu.Unlock()
		if syncDeliver {
			n.deliverPending()
		}
		return
	}

	// Ongaro 3.5.3 fast conflict backtracking
	if reply.ConflictTerm > 0 {
		foundIdx := -1
		for i := len(n.log) - 1; i >= 1; i-- {
			if n.log[i].Term == reply.ConflictTerm {
				foundIdx = n.log[i].Index
				break
			}
		}
		if foundIdx >= 0 {
			n.nextIndex[peer] = foundIdx + 1
		} else {
			n.nextIndex[peer] = reply.ConflictIndex
		}
	} else if reply.ConflictIndex > 0 {
		n.nextIndex[peer] = reply.ConflictIndex
	} else if n.nextIndex[peer] > 1 {
		n.nextIndex[peer]--
	}
	if n.nextIndex[peer] < 1 {
		n.nextIndex[peer] = 1
	}
	n.mu.Unlock()
}

func (n *Node) advanceCommitLocked() bool {
	last := n.lastLogIndexLocked()
	total := len(n.peers) + 1
	advanced := false
	for idx := n.commitIndex + 1; idx <= last; idx++ {
		if n.termAtLocked(idx) != n.currentTerm {
			continue
		}
		count := 1
		for _, p := range n.peers {
			if n.matchIndex[p] >= idx {
				count++
			}
		}
		if count*2 > total {
			n.commitIndex = idx
			advanced = true
		}
	}
	if advanced {
		return n.triggerApplyLocked()
	}
	return false
}

// HandleRequestVote evaluates candidate freshness and persists any vote decision.
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
	}
	reply := RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	if args.Term < n.currentTerm {
		return reply
	}

	myTerm := n.lastLogTermLocked()
	myIdx := n.lastLogIndexLocked()
	upToDate := args.LastLogTerm > myTerm || (args.LastLogTerm == myTerm && args.LastLogIndex >= myIdx)
	if (n.votedFor == "" || n.votedFor == args.CandidateID) && upToDate {
		n.votedFor = args.CandidateID
		n.resetElectionTimerLocked()
		n.persistLocked()
		reply.VoteGranted = true
	}
	return reply
}

// HandleAppendEntries checks prevLog consistency, computes fast conflict hints, and appends entries.
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
	}
	reply := AppendEntriesReply{Term: n.currentTerm}
	if args.Term < n.currentTerm {
		n.mu.Unlock()
		return reply
	}
	if n.role == Candidate {
		n.role = Follower
	}
	n.resetElectionTimerLocked()

	lastIdx := n.lastLogIndexLocked()
	if args.PrevLogIndex > lastIdx {
		reply.ConflictIndex = lastIdx + 1
		n.mu.Unlock()
		return reply
	}
	if args.PrevLogIndex < n.baseIndex {
		reply.ConflictIndex = n.baseIndex + 1
		n.mu.Unlock()
		return reply
	}

	prevTerm := n.termAtLocked(args.PrevLogIndex)
	if prevTerm != args.PrevLogTerm {
		reply.ConflictTerm = prevTerm
		first := args.PrevLogIndex
		for first > n.baseIndex+1 && n.termAtLocked(first-1) == prevTerm {
			first--
		}
		reply.ConflictIndex = first
		n.mu.Unlock()
		return reply
	}

	changed := false
	for i, entry := range args.Entries {
		idx := entry.Index
		offset := idx - n.baseIndex
		if offset <= 0 {
			continue
		}
		if offset < len(n.log) {
			if n.log[offset].Term != entry.Term {
				n.log = append([]LogEntry(nil), n.log[:offset]...)
				n.log = append(n.log, args.Entries[i:]...)
				changed = true
				break
			}
		} else {
			n.log = append(n.log, args.Entries[i:]...)
			changed = true
			break
		}
	}
	if changed {
		n.persistLocked()
	}

	syncDeliver := false
	if args.LeaderCommit > n.commitIndex {
		// Raft Figure 2 Receiver Rule 5: min(leaderCommit, index of last new entry)
		lastNew := args.PrevLogIndex + len(args.Entries)
		newest := n.lastLogIndexLocked()
		if lastNew < newest {
			newest = lastNew
		}
		if args.LeaderCommit < newest {
			newest = args.LeaderCommit
		}
		if newest > n.commitIndex {
			n.commitIndex = newest
			syncDeliver = n.triggerApplyLocked()
		}
	}
	reply.Success = true
	n.mu.Unlock()

	if syncDeliver {
		n.deliverPending()
	}
	return reply
}

// HandleInstallSnapshot installs a leader snapshot covering entries past local compaction.
func (n *Node) HandleInstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply {
	n.mu.Lock()
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
	}
	reply := InstallSnapshotReply{Term: n.currentTerm}
	if args.Term < n.currentTerm {
		n.mu.Unlock()
		return reply
	}
	if n.role == Candidate {
		n.role = Follower
	}
	n.resetElectionTimerLocked()
	if args.LastIncludedIndex <= n.baseIndex {
		n.mu.Unlock()
		return reply
	}

	var tail []LogEntry
	if args.LastIncludedIndex < n.lastLogIndexLocked() && n.termAtLocked(args.LastIncludedIndex) == args.LastIncludedTerm {
		off := args.LastIncludedIndex - n.baseIndex
		tail = append([]LogEntry{{Index: args.LastIncludedIndex, Term: args.LastIncludedTerm}}, n.log[off+1:]...)
	} else {
		tail = []LogEntry{{Index: args.LastIncludedIndex, Term: args.LastIncludedTerm}}
	}

	n.baseIndex = args.LastIncludedIndex
	n.log = tail
	n.snapshotData = append([]byte(nil), args.Data...)
	if n.commitIndex < args.LastIncludedIndex {
		n.commitIndex = args.LastIncludedIndex
	}
	n.persistLocked()

	syncDeliver := false
	if n.applyCh == nil {
		if n.lastApplied < args.LastIncludedIndex {
			n.lastApplied = args.LastIncludedIndex
		}
	} else {
		n.pendingSnap = &ApplyMsg{
			SnapshotValid: true,
			Snapshot:      append([]byte(nil), args.Data...),
			SnapshotIndex: args.LastIncludedIndex,
			SnapshotTerm:  args.LastIncludedTerm,
		}
		syncDeliver = n.triggerApplyLocked()
	}
	n.mu.Unlock()

	if syncDeliver {
		n.deliverPending()
	}
	return reply
}
