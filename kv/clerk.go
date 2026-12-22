package kv

import (
	"math/rand"
	"sync"
	"time"

	"github.com/Charan-Kotra/raftline/raft"
)

// retryPause is how long a clerk waits after every server has turned it down,
// which usually means an election is under way.
const retryPause = 20 * time.Millisecond

// Clerk is one client of the store. Its calls block until they succeed. It is
// safe for concurrent use, but runs one operation at a time.
type Clerk struct {
	mu        sync.Mutex
	transport raft.Transport
	servers   []int
	leader    int // position in servers of the last one that answered
	id        int64
	seq       int64
}

// MakeClerk returns a client of the given servers.
func MakeClerk(servers []int, t raft.Transport) *Clerk {
	return &Clerk{servers: servers, transport: t, id: rand.Int63()}
}

// Get returns the value of key, or "" if it has none.
func (ck *Clerk) Get(key string) string { return ck.do(Get, key, "") }

// Put sets key to value.
func (ck *Clerk) Put(key, value string) { ck.do(Put, key, value) }

// Append adds arg to the end of key's value.
func (ck *Clerk) Append(key, arg string) { ck.do(Append, key, arg) }

func (ck *Clerk) do(kind Kind, key, value string) string {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.seq++
	op := Op{Kind: kind, Key: key, Value: value, ClerkID: ck.id, Seq: ck.seq}
	for tries := 1; ; tries++ {
		var reply Reply
		if ck.transport.Call(ck.servers[ck.leader], "KV.Do", &op, &reply) && reply.OK {
			return reply.Value
		}
		ck.leader = (ck.leader + 1) % len(ck.servers)
		if tries%len(ck.servers) == 0 {
			time.Sleep(retryPause)
		}
	}
}
