package kv

import (
	"encoding/gob"
	"sync"
	"time"

	"github.com/Charan-Kotra/raftline/raft"
)

const (
	// requestTimeout bounds how long a server holds a request. A leader cut off
	// from the majority would otherwise hold it until the partition heals.
	requestTimeout = time.Second
	// leaderCheck is how often a waiting request checks for lost leadership.
	leaderCheck = 50 * time.Millisecond
)

// Kind is the type of an operation.
type Kind int

const (
	Get Kind = iota
	Put
	Append
)

// Op is what goes in the Raft log. ClerkID and Seq identify the request, so
// that a retry which lands in the log twice is applied once.
type Op struct {
	Kind    Kind
	Key     string
	Value   string
	ClerkID int64
	Seq     int64
}

// Reply answers a request. OK is false when the server isn't the leader or
// couldn't confirm the operation; it may still take effect, so the clerk
// retries with the same Seq.
type Reply struct {
	OK    bool
	Value string // the value read, for Get
}

func init() { gob.Register(Op{}) }

// session is the last request applied for one clerk. A clerk has one request
// in flight at a time, so one entry per clerk is enough.
type session struct {
	seq   int64
	value string
}

// waiter is a request waiting for its log index to be applied.
type waiter struct {
	clerkID, seq int64
	result       chan Reply // buffered, so the apply loop never blocks on it
}

// Server is one replica of the store.
type Server struct {
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	done    chan struct{}
	stop    sync.Once

	mu       sync.Mutex
	data     map[string]string
	sessions map[int64]session // replicated along with data: every server skips the same duplicates
	waiting  map[int]waiter    // log index -> request
}

// StartServer starts replica me of n. After a crash, pass the old persister:
// the data is rebuilt by replaying the log.
func StartServer(me, n int, t raft.Transport, p *raft.Persister) *Server {
	s := &Server{
		applyCh:  make(chan raft.ApplyMsg),
		done:     make(chan struct{}),
		data:     map[string]string{},
		sessions: map[int64]session{},
		waiting:  map[int]waiter{},
	}
	s.rf = raft.Make(me, n, t, p, s.applyCh)
	go s.applyLoop()
	return s
}

// Raft exposes the replica's Raft server, for tests and benchmarks.
func (s *Server) Raft() *raft.Raft { return s.rf }

// Kill stops the server.
func (s *Server) Kill() {
	s.stop.Do(func() {
		close(s.done)
		s.rf.Kill()
	})
}

// Handle dispatches an incoming RPC, for either the store or Raft.
func (s *Server) Handle(method string, args any) any {
	if method == "KV.Do" {
		reply := s.do(*args.(*Op))
		return &reply
	}
	return s.rf.Handle(method, args)
}

// do proposes op and waits until it is applied.
func (s *Server) do(op Op) Reply {
	s.mu.Lock()
	if last, ok := s.sessions[op.ClerkID]; ok && last.seq == op.Seq {
		s.mu.Unlock()
		return Reply{OK: true, Value: last.value} // a retry of something already applied
	}
	// Holding s.mu across Start keeps the apply loop from reaching the index
	// before the waiter is registered.
	index, term, isLeader := s.rf.Start(op)
	if !isLeader {
		s.mu.Unlock()
		return Reply{}
	}
	if old, ok := s.waiting[index]; ok {
		old.result <- Reply{} // its entry was overwritten by a new leader's log
	}
	w := waiter{op.ClerkID, op.Seq, make(chan Reply, 1)}
	s.waiting[index] = w
	s.mu.Unlock()

	timeout := time.NewTimer(requestTimeout)
	defer timeout.Stop()
	check := time.NewTicker(leaderCheck)
	defer check.Stop()
	for {
		select {
		case r := <-w.result:
			return r
		case <-check.C:
			if now, still := s.rf.GetState(); still && now == term {
				continue
			}
		case <-timeout.C:
		case <-s.done:
		}
		s.mu.Lock()
		if s.waiting[index].result == w.result {
			delete(s.waiting, index)
		}
		s.mu.Unlock()
		select {
		case r := <-w.result: // applied while we were giving up
			return r
		default:
			return Reply{}
		}
	}
}

// applyLoop applies committed operations in log order.
func (s *Server) applyLoop() {
	for {
		select {
		case <-s.done:
			return
		case m := <-s.applyCh:
			op := m.Command.(Op)
			s.mu.Lock()
			value := s.apply(op)
			if w, ok := s.waiting[m.CommandIndex]; ok {
				delete(s.waiting, m.CommandIndex)
				// A different operation here means leadership changed and ours was lost.
				mine := w.clerkID == op.ClerkID && w.seq == op.Seq
				if mine {
					w.result <- Reply{OK: true, Value: value}
				} else {
					w.result <- Reply{}
				}
			}
			s.mu.Unlock()
		}
	}
}

// apply runs op unless it is a duplicate, and returns its result. It must
// depend only on the log, so that every replica ends in the same state.
// Called with s.mu held.
func (s *Server) apply(op Op) string {
	last, ok := s.sessions[op.ClerkID]
	if ok && op.Seq <= last.seq {
		return last.value
	}
	var value string
	switch op.Kind {
	case Get:
		value = s.data[op.Key]
	case Put:
		s.data[op.Key] = op.Value
	case Append:
		s.data[op.Key] += op.Value
	}
	s.sessions[op.ClerkID] = session{op.Seq, value}
	return value
}
