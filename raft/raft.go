// Package raft implements the Raft consensus algorithm from "In Search of an
// Understandable Consensus Algorithm" (Ongaro and Ousterhout, 2014).
//
// A service (the key-value store in ../kv) creates one Raft per server, calls
// Start to propose a command, and reads committed commands from applyCh in
// log order. Raft never interprets commands.
//
// Figure 2 of the paper is the specification. Every rule there is required;
// the comments below say where each one is implemented.
package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// Timing. The test harness expects a new leader within about 5 seconds of a
// failure and allows at most about 10 heartbeats per second per leader.
const (
	HeartbeatInterval  = 100 * time.Millisecond
	ElectionTimeoutMin = 300 * time.Millisecond
	ElectionTimeoutMax = 600 * time.Millisecond
)

// Transport sends one RPC to a peer and reports whether a reply arrived.
// args and reply are pointers to the RPC types in types.go.
type Transport interface {
	Call(to int, method string, args, reply any) bool
}

// Raft is one server's view of the cluster.
type Raft struct {
	mu        sync.Mutex
	me        int // this server's index in [0, n)
	n         int // cluster size
	transport Transport
	persister *Persister
	applyCh   chan<- ApplyMsg
	dead      atomic.Bool
	done      chan struct{} // closed by Kill, so a blocked send on applyCh can give up
	killOnce  sync.Once
	applyCond *sync.Cond // signaled when commitIndex moves past lastApplied
	sendCond  *sync.Cond // signaled when the leader has entries to send, or stops being leader

	// Persistent state (save before replying to any RPC that changed it).
	currentTerm int
	votedFor    int        // -1 when no vote in currentTerm
	log         []LogEntry // log[0] is a placeholder with Term 0

	// Volatile state on all servers.
	role        Role
	commitIndex int
	lastApplied int
	lastHeard   time.Time // last time a valid leader or a granted vote reset the election timer
	timeout     time.Duration

	// Volatile state on leaders (reinitialized after each election).
	nextIndex  []int
	matchIndex []int
}

// Make creates a server and returns at once; long-running work happens on
// goroutines it starts. persister may already hold state from before a crash.
func Make(me, n int, transport Transport, persister *Persister, applyCh chan<- ApplyMsg) *Raft {
	rf := &Raft{
		me:        me,
		n:         n,
		transport: transport,
		persister: persister,
		applyCh:   applyCh,
		votedFor:  -1,
		log:       []LogEntry{{Term: 0}},
		role:      Follower,
		done:      make(chan struct{}),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.sendCond = sync.NewCond(&rf.mu)
	rf.resetElectionTimer()
	rf.readPersist()

	go rf.ticker()
	go rf.applier()
	return rf
}

// GetState returns the current term and whether this server thinks it is the leader.
func (rf *Raft) GetState() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == Leader
}

// Start proposes command for the log. If this server is not the leader it
// returns isLeader=false. Otherwise it appends the entry and returns at once
// with the index the entry will have if it is ever committed. Commitment is
// not guaranteed: the leader may lose its job before replicating it.
func (rf *Raft) Start(command any) (index, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role != Leader || rf.killed() {
		return -1, rf.currentTerm, false
	}
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	rf.persistLog(rf.lastIndex())
	rf.advanceCommit() // commits at once in a cluster of one
	rf.sendCond.Broadcast()
	return rf.lastIndex(), rf.currentTerm, true
}

// Kill stops the server and wakes its goroutines so they can exit.
func (rf *Raft) Kill() {
	rf.killOnce.Do(func() {
		rf.dead.Store(true)
		close(rf.done)
		rf.mu.Lock()
		rf.applyCond.Broadcast()
		rf.sendCond.Broadcast()
		rf.mu.Unlock()
	})
}

func (rf *Raft) killed() bool { return rf.dead.Load() }

// Handle dispatches an incoming RPC. The network calls it on its own goroutine.
func (rf *Raft) Handle(method string, args any) any {
	switch method {
	case "Raft.RequestVote":
		reply := &RequestVoteReply{}
		rf.RequestVote(args.(*RequestVoteArgs), reply)
		return reply
	case "Raft.AppendEntries":
		reply := &AppendEntriesReply{}
		rf.AppendEntries(args.(*AppendEntriesArgs), reply)
		return reply
	}
	panic("raft: unknown method " + method)
}

// The helpers below expect rf.mu to be held.

func (rf *Raft) lastIndex() int { return len(rf.log) - 1 }
func (rf *Raft) majority() int  { return rf.n/2 + 1 }

// resetElectionTimer also picks a new random timeout, so servers that tied in
// one election are unlikely to tie in the next.
func (rf *Raft) resetElectionTimer() {
	rf.lastHeard = time.Now()
	rf.timeout = ElectionTimeoutMin + time.Duration(rand.Int63n(int64(ElectionTimeoutMax-ElectionTimeoutMin)))
}

// observeTerm applies the "All Servers" rule of Figure 2: a higher term always
// wins, and whoever sees it becomes a follower with a fresh vote.
func (rf *Raft) observeTerm(term int) {
	if term <= rf.currentTerm {
		return
	}
	rf.currentTerm = term
	rf.votedFor = -1
	rf.role = Follower
	rf.persistState()
	rf.sendCond.Broadcast() // let the replication goroutines of a deposed leader exit
}

// persistState saves currentTerm and votedFor. It must run before any RPC or
// reply that reveals the change.
func (rf *Raft) persistState() {
	rf.persister.SaveState(encode(rf.currentTerm, rf.votedFor))
}

// persistLog saves the log from index first on. It must run before the new
// entries are sent, acknowledged or counted toward a majority.
func (rf *Raft) persistLog(first int) {
	entries := make([][]byte, 0, len(rf.log)-first)
	for _, e := range rf.log[first:] {
		entries = append(entries, encode(e))
	}
	rf.persister.SaveLog(first, entries)
}

// readPersist restores what the two functions above saved. Starting with half
// the state could vote twice in a term, so a decoding error is fatal.
func (rf *Raft) readPersist() {
	state, log := rf.persister.Read()
	if state != nil {
		decode(state, &rf.currentTerm, &rf.votedFor)
	}
	for _, data := range log {
		var e LogEntry
		decode(data, &e)
		rf.log = append(rf.log, e)
	}
}

func encode(values ...any) []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	for _, v := range values {
		if err := enc.Encode(v); err != nil {
			panic(fmt.Sprintf("raft: cannot encode state: %v", err))
		}
	}
	return buf.Bytes()
}

func decode(data []byte, pointers ...any) {
	dec := gob.NewDecoder(bytes.NewReader(data))
	for _, v := range pointers {
		if err := dec.Decode(v); err != nil {
			panic(fmt.Sprintf("raft: cannot decode saved state: %v", err))
		}
	}
}

// applier sends committed entries on applyCh, in order, without holding the
// lock during the send: the service may be slow, or may be calling Start.
func (rf *Raft) applier() {
	for {
		rf.mu.Lock()
		for rf.lastApplied >= rf.commitIndex && !rf.killed() {
			rf.applyCond.Wait()
		}
		if rf.killed() {
			rf.mu.Unlock()
			return
		}
		first := rf.lastApplied + 1
		entries := append([]LogEntry(nil), rf.log[first:rf.commitIndex+1]...)
		rf.lastApplied = rf.commitIndex
		rf.mu.Unlock()

		for k, e := range entries {
			msg := ApplyMsg{CommandValid: true, Command: e.Command, CommandIndex: first + k, CommandTerm: e.Term}
			select {
			case rf.applyCh <- msg:
			case <-rf.done:
				return
			}
		}
	}
}
