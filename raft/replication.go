package raft

import (
	"sort"
	"time"
)

// Each leader runs two goroutines per follower. replicate sends new entries as
// soon as Start adds them, one RPC at a time, so commands that arrive during an
// RPC travel together in the next one. heartbeats fires every
// HeartbeatInterval on its own goroutine, so a call that hangs on a dead link
// can't stop the leader from being heard once the link recovers.

func (rf *Raft) replicate(peer, term int) {
	for {
		rf.mu.Lock()
		for rf.leading(term) && rf.nextIndex[peer] > rf.lastIndex() {
			rf.sendCond.Wait()
		}
		rf.mu.Unlock()
		if ok := rf.sendEntries(peer, term); !ok {
			// Lost or deposed. Heartbeats retry too, so there's no hurry.
			time.Sleep(HeartbeatInterval)
		}
		rf.mu.Lock()
		stop := !rf.leading(term)
		rf.mu.Unlock()
		if stop {
			return
		}
	}
}

func (rf *Raft) heartbeats(peer, term int) {
	for {
		rf.mu.Lock()
		stop := !rf.leading(term)
		rf.mu.Unlock()
		if stop {
			return
		}
		go rf.sendEntries(peer, term)
		time.Sleep(HeartbeatInterval)
	}
}

// leading reports whether this server is still the leader of term. Called with
// rf.mu held.
func (rf *Raft) leading(term int) bool {
	return rf.role == Leader && rf.currentTerm == term && !rf.killed()
}

// sendEntries sends everything the peer is missing (nothing, for a plain
// heartbeat) and handles the reply. It reports whether a reply arrived.
func (rf *Raft) sendEntries(peer, term int) bool {
	rf.mu.Lock()
	if !rf.leading(term) {
		rf.mu.Unlock()
		return false
	}
	prev := rf.nextIndex[peer] - 1
	args := AppendEntriesArgs{
		Term:         term,
		LeaderID:     rf.me,
		PrevLogIndex: prev,
		PrevLogTerm:  rf.log[prev].Term,
		Entries:      append([]LogEntry(nil), rf.log[prev+1:]...),
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()

	var reply AppendEntriesReply
	if !rf.transport.Call(peer, "Raft.AppendEntries", &args, &reply) {
		return false
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.observeTerm(reply.Term)
	if !rf.leading(term) {
		return true
	}
	if reply.Success {
		// Replies can arrive out of order, so matchIndex must never go back.
		if match := prev + len(args.Entries); match > rf.matchIndex[peer] {
			rf.matchIndex[peer] = match
			rf.nextIndex[peer] = match + 1
			rf.advanceCommit()
		}
		return true
	}
	if rf.nextIndex[peer] == prev+1 { // otherwise a newer reply already moved it
		rf.nextIndex[peer] = max(rf.backUp(prev, &reply), rf.matchIndex[peer]+1)
	}
	return true
}

// backUp picks the next index to try after a follower rejected prev. If the
// leader has entries from the conflicting term, it resumes after the last of
// them; otherwise it skips the follower's whole run of that term. The search
// starts below prev: a match above it would move nextIndex forward and loop.
func (rf *Raft) backUp(prev int, reply *AppendEntriesReply) int {
	if reply.ConflictTerm != -1 {
		for i := prev - 1; i > 0 && rf.log[i].Term >= reply.ConflictTerm; i-- {
			if rf.log[i].Term == reply.ConflictTerm {
				return i + 1
			}
		}
	}
	return max(reply.ConflictIndex, 1)
}

// advanceCommit moves commitIndex to the highest index a majority holds, but
// only if that entry is from the current term. Entries from earlier terms
// commit with it, never by counting copies (section 5.4.2, Figure 8).
// Called with rf.mu held, on the leader.
func (rf *Raft) advanceCommit() {
	held := append([]int(nil), rf.matchIndex...)
	held[rf.me] = rf.lastIndex()
	sort.Ints(held)
	n := held[rf.n-rf.majority()]
	if n > rf.commitIndex && rf.log[n].Term == rf.currentTerm {
		rf.commitIndex = n
		rf.applyCond.Signal()
	}
}

// AppendEntries is the receiver side of Figure 2's AppendEntries RPC.
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.observeTerm(args.Term)
	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return
	}
	rf.role = Follower // a candidate yields to the winner of its own term
	rf.resetElectionTimer()

	// Rule 2: our log must hold the entry just before the new ones.
	if args.PrevLogIndex > rf.lastIndex() {
		reply.ConflictTerm = -1
		reply.ConflictIndex = len(rf.log)
		return
	}
	if t := rf.log[args.PrevLogIndex].Term; t != args.PrevLogTerm {
		first := args.PrevLogIndex
		for rf.log[first-1].Term == t {
			first--
		}
		reply.ConflictTerm = t
		reply.ConflictIndex = first
		return
	}

	// Rules 3 and 4: drop our entries only from the first real conflict on. A
	// delayed RPC may carry a prefix of what we have, and truncating to it
	// would lose entries the leader already counted.
	for k, e := range args.Entries {
		i := args.PrevLogIndex + 1 + k
		if i <= rf.lastIndex() && rf.log[i].Term == e.Term {
			continue
		}
		rf.log = append(rf.log[:i:i], args.Entries[k:]...)
		rf.persistLog(i)
		break
	}

	// Rule 5: only entries this RPC vouches for can be committed.
	if n := min(args.LeaderCommit, args.PrevLogIndex+len(args.Entries)); n > rf.commitIndex {
		rf.commitIndex = n
		rf.applyCond.Signal()
	}
	reply.Success = true
}
