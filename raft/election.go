package raft

import "time"

// ticker starts an election whenever the election timer runs out.
func (rf *Raft) ticker() {
	for !rf.killed() {
		rf.mu.Lock()
		if rf.role != Leader && time.Since(rf.lastHeard) >= rf.timeout {
			rf.startElection()
		}
		rf.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
}

// startElection makes this server a candidate in a new term and asks every
// peer for its vote in parallel. Called with rf.mu held.
func (rf *Raft) startElection() {
	rf.role = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.persistState()
	rf.resetElectionTimer()

	args := RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateID:  rf.me,
		LastLogIndex: rf.lastIndex(),
		LastLogTerm:  rf.log[rf.lastIndex()].Term,
	}
	votes := 1 // its own
	if votes >= rf.majority() {
		rf.becomeLeader()
		return
	}
	for peer := 0; peer < rf.n; peer++ {
		if peer == rf.me {
			continue
		}
		go func(peer int) {
			var reply RequestVoteReply
			if !rf.transport.Call(peer, "Raft.RequestVote", &args, &reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			rf.observeTerm(reply.Term)
			// The reply may be old: ignore it unless this election is still on.
			if rf.killed() || rf.role != Candidate || rf.currentTerm != args.Term || !reply.VoteGranted {
				return
			}
			votes++
			if votes >= rf.majority() {
				rf.becomeLeader()
			}
		}(peer)
	}
}

// becomeLeader is called with rf.mu held, once per term won.
func (rf *Raft) becomeLeader() {
	rf.role = Leader
	rf.nextIndex = make([]int, rf.n)
	rf.matchIndex = make([]int, rf.n)
	for i := range rf.nextIndex {
		rf.nextIndex[i] = len(rf.log)
	}
	for peer := 0; peer < rf.n; peer++ {
		if peer != rf.me {
			go rf.heartbeats(peer, rf.currentTerm)
			go rf.replicate(peer, rf.currentTerm)
		}
	}
}

// RequestVote is the receiver side of Figure 2's RequestVote RPC.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.observeTerm(args.Term)
	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return
	}
	if rf.votedFor != -1 && rf.votedFor != args.CandidateID {
		return
	}
	// Section 5.4.1: only vote for a log at least as up to date as ours, so
	// that a new leader always holds every committed entry.
	last := rf.lastIndex()
	lastTerm := rf.log[last].Term
	if args.LastLogTerm < lastTerm || (args.LastLogTerm == lastTerm && args.LastLogIndex < last) {
		return
	}
	rf.votedFor = args.CandidateID
	rf.persistState()
	rf.resetElectionTimer()
	reply.VoteGranted = true
}
