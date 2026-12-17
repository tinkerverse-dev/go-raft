package raft

// Role represents a Raft node's consensus state.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// LogEntry holds a single replicated command entry.
type LogEntry struct {
	Index   int    `json:"index"`
	Term    int    `json:"term"`
	Command string `json:"command"`
}

// PersistentState captures durable Raft fields stored before responding to RPCs.
type PersistentState struct {
	CurrentTerm  int        `json:"current_term"`
	VotedFor     string     `json:"voted_for"`
	BaseIndex    int        `json:"base_index"`
	Log          []LogEntry `json:"log"`
	SnapshotData []byte     `json:"snapshot_data,omitempty"`
}

// RequestVoteArgs carries candidate election details.
type RequestVoteArgs struct {
	Term         int
	CandidateID  string
	LastLogIndex int
	LastLogTerm  int
}

// RequestVoteReply carries voter response.
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntriesArgs carries heartbeat/log replication payload.
type AppendEntriesArgs struct {
	Term         int
	LeaderID     string
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// AppendEntriesReply includes fast conflict backtracking hints (ConflictTerm, ConflictIndex).
type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictTerm  int
	ConflictIndex int
}

// InstallSnapshotArgs sends compacted state to lagged followers.
type InstallSnapshotArgs struct {
	Term              int
	LeaderID          string
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

// InstallSnapshotReply returns the follower's current term.
type InstallSnapshotReply struct {
	Term int
}

// ApplyMsg is emitted on the apply channel once entries or snapshots are committed.
type ApplyMsg struct {
	CommandValid  bool
	Command       string
	CommandIndex  int
	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex int
	SnapshotTerm  int
}
