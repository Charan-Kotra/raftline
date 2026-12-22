package raft

import "testing"

// These tests drive one server directly, with no network, to pin down rules
// that random failures only break once in a while.

type noNetwork struct{}

func (noNetwork) Call(int, string, any, any) bool { return false }

// idle returns a server of n that starts no elections, with a log whose
// entries have the given terms.
func idle(t *testing.T, n, currentTerm int, terms ...int) *Raft {
	t.Helper()
	rf := Make(0, n, noNetwork{}, NewPersister(), make(chan ApplyMsg))
	t.Cleanup(rf.Kill)
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.timeout = 1 << 40 // about 18 minutes
	rf.currentTerm = currentTerm
	for i, term := range terms {
		rf.log = append(rf.log, LogEntry{Term: term, Command: i + 1})
	}
	rf.persistState()
	rf.persistLog(1)
	return rf
}

// Figure 8: an entry from an old term is not committed just because a
// majority holds it. It commits together with an entry of the current term.
func TestRuleCommitOnlyCurrentTerm(t *testing.T) {
	rf := idle(t, 5, 4, 1, 2)
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.role = Leader
	rf.nextIndex = []int{3, 3, 3, 3, 3}
	rf.matchIndex = []int{0, 2, 2, 0, 0} // three of five hold index 2, from term 2
	rf.advanceCommit()
	if rf.commitIndex != 0 {
		t.Fatalf("committed index %d from an earlier term by counting copies", rf.commitIndex)
	}
	rf.log = append(rf.log, LogEntry{Term: 4, Command: 3})
	rf.matchIndex = []int{0, 3, 3, 0, 0}
	rf.advanceCommit()
	if rf.commitIndex != 3 {
		t.Fatalf("commitIndex = %d, want 3 once a current-term entry has a majority", rf.commitIndex)
	}
}

// A delayed AppendEntries carrying a prefix of the log must not cut it short.
func TestRuleStaleAppendKeepsLog(t *testing.T) {
	rf := idle(t, 3, 1, 1, 1, 1)
	args := &AppendEntriesArgs{Term: 1, LeaderID: 1, Entries: []LogEntry{{Term: 1, Command: 1}}}
	var reply AppendEntriesReply
	rf.AppendEntries(args, &reply)
	if !reply.Success || len(rf.log) != 4 {
		t.Fatalf("success = %v with %d entries left, want true with 3", reply.Success, len(rf.log)-1)
	}
}

// LeaderCommit can be ahead of what this RPC proves we share with the leader.
func TestRuleCommitOnlyWhatWasMatched(t *testing.T) {
	rf := idle(t, 3, 2, 1, 1, 1) // indexes 2 and 3 may differ from the leader's
	args := &AppendEntriesArgs{Term: 2, LeaderID: 1, PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 3}
	var reply AppendEntriesReply
	rf.AppendEntries(args, &reply)
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.commitIndex != 1 {
		t.Fatalf("commitIndex = %d, want 1", rf.commitIndex)
	}
}

// A server that votes, crashes and restarts must remember its vote.
func TestRuleVoteSurvivesCrash(t *testing.T) {
	rf := idle(t, 3, 1)
	var reply RequestVoteReply
	rf.RequestVote(&RequestVoteArgs{Term: 2, CandidateID: 1}, &reply)
	if !reply.VoteGranted {
		t.Fatal("first vote refused")
	}
	again := Make(0, 3, noNetwork{}, rf.persister.Copy(), make(chan ApplyMsg))
	t.Cleanup(again.Kill)
	reply = RequestVoteReply{}
	again.RequestVote(&RequestVoteArgs{Term: 2, CandidateID: 2}, &reply)
	if reply.VoteGranted {
		t.Fatal("voted for two candidates in term 2")
	}
}

// Votes go only to logs at least as up to date as the voter's.
func TestRuleVoteChecksLog(t *testing.T) {
	cases := []struct {
		lastTerm, lastIndex int
		want                bool
	}{
		{2, 3, true},  // the same
		{2, 4, true},  // longer
		{3, 1, true},  // shorter, but a later term
		{2, 2, false}, // shorter
		{1, 9, false}, // longer, but an earlier term
	}
	for _, c := range cases {
		rf := idle(t, 3, 5, 1, 2, 2)
		var reply RequestVoteReply
		rf.RequestVote(&RequestVoteArgs{Term: 6, CandidateID: 1, LastLogTerm: c.lastTerm, LastLogIndex: c.lastIndex}, &reply)
		if reply.VoteGranted != c.want {
			t.Errorf("vote for a log ending at index %d, term %d = %v, want %v", c.lastIndex, c.lastTerm, reply.VoteGranted, c.want)
		}
	}
}

// After a rejection nextIndex must move back, or the leader would retry forever.
func TestRuleBackUpMovesBack(t *testing.T) {
	rf := idle(t, 3, 5, 1, 1, 2, 2, 4, 4)
	cases := []struct {
		name         string
		prev         int
		conflictTerm int
		conflictIdx  int
		want         int
	}{
		{"follower log too short", 6, -1, 3, 3},
		{"leader has the term", 6, 2, 3, 5},
		{"leader lacks the term", 6, 3, 4, 4},
		{"leader has the term only above prev", 4, 4, 3, 3},
	}
	for _, c := range cases {
		got := rf.backUp(c.prev, &AppendEntriesReply{ConflictTerm: c.conflictTerm, ConflictIndex: c.conflictIdx})
		if got != c.want || got > c.prev {
			t.Errorf("%s: next index %d, want %d", c.name, got, c.want)
		}
	}
}
