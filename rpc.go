package main

type RequestVoteArgs struct {
	Term         int64
	CandidateID  string
	LastLogIndex int64
	LastLogTerm  int64
}

type RequestVoteRes struct {
	Term        int64
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int64
	LeaderID     string
	PrevLogIndex int64
	PrevLogTerm  int64
	Entries      []LogEntry
	Members      map[string]string
	LeaderCommit int64
}

type AppendEntriesRes struct {
	Term    int64
	Success bool
}

type JoinClusterArgs struct {
	ID      string
	Address string
}

type JoinClusterRes struct {
	Success bool
	Term    int64
	Members map[string]string
}
