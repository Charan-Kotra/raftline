package kv

import (
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Charan-Kotra/raftline/raft"
	"github.com/Charan-Kotra/raftline/simnet"
)

type transport struct {
	net *simnet.Network
	me  int
}

func (tr transport) Call(to int, method string, args, reply any) bool {
	return tr.net.Call(tr.me, to, method, args, reply)
}

// cluster runs n replicas of the store. Servers have ids 0 to n-1 on the
// network and clerks have the ids after that.
type cluster struct {
	t   *testing.T
	n   int
	net *simnet.Network

	mu         sync.Mutex
	servers    []*Server
	persisters []*raft.Persister
	nextClerk  int
}

func newCluster(t *testing.T, n int, reliable bool) *cluster {
	t.Helper()
	c := &cluster{
		t: t, n: n,
		net:        simnet.New(time.Now().UnixNano()),
		servers:    make([]*Server, n),
		persisters: make([]*raft.Persister, n),
		nextClerk:  n,
	}
	c.net.SetReliable(reliable)
	for i := range c.servers {
		c.persisters[i] = raft.NewPersister()
		c.start(i)
	}
	t.Cleanup(func() {
		for i := range c.servers {
			c.crash(i)
		}
	})
	return c
}

func (c *cluster) start(i int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.persisters[i] = c.persisters[i].Copy()
	c.servers[i] = StartServer(i, c.n, transport{c.net, i}, c.persisters[i])
	c.net.Register(i, c.servers[i].Handle)
}

// crash stops server i, keeping only what it had saved.
func (c *cluster) crash(i int) {
	c.net.Remove(i)
	c.mu.Lock()
	s := c.servers[i]
	c.servers[i] = nil
	c.persisters[i] = c.persisters[i].Copy()
	c.mu.Unlock()
	if s != nil {
		s.Kill()
	}
}

func (c *cluster) clerk() *Clerk {
	c.mu.Lock()
	id := c.nextClerk
	c.nextClerk++
	c.mu.Unlock()
	c.net.Register(id, func(string, any) any { panic("clerks serve no RPCs") })
	ids := make([]int, c.n)
	for i := range ids {
		ids[i] = i
	}
	return MakeClerk(ids, transport{c.net, id})
}

// leader waits for a server that believes it leads, among those in ids.
func (c *cluster) leader(ids ...int) int {
	c.t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		best, bestTerm := -1, -1
		for _, i := range ids {
			c.mu.Lock()
			s := c.servers[i]
			c.mu.Unlock()
			if s == nil {
				continue
			}
			if term, lead := s.Raft().GetState(); lead && term > bestTerm {
				best, bestTerm = i, term
			}
		}
		if best != -1 {
			return best
		}
	}
	c.t.Fatal("no leader")
	return -1
}

// within fails the test if f takes longer than d.
func within(t *testing.T, d time.Duration, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { f(); close(done) }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s did not finish within %s", what, d)
	}
}

func TestBasicOperations(t *testing.T) {
	c := newCluster(t, 3, true)
	ck := c.clerk()
	within(t, 10*time.Second, "basic operations", func() {
		if v := ck.Get("missing"); v != "" {
			t.Errorf("Get of a missing key = %q, want empty", v)
		}
		ck.Put("a", "1")
		ck.Append("a", "2")
		ck.Append("new", "x")
		if v := ck.Get("a"); v != "12" {
			t.Errorf("a = %q, want 12", v)
		}
		if v := c.clerk().Get("new"); v != "x" {
			t.Errorf("another clerk read new = %q, want x", v)
		}
		ck.Put("a", "")
		if v := ck.Get("a"); v != "" {
			t.Errorf("a = %q after an empty Put", v)
		}
	})
}

// appendAll has several clerks append numbered tokens to one key, runs chaos
// alongside, then checks each token appears exactly once and in clerk order.
func appendAll(t *testing.T, c *cluster, clerks, each int, limit time.Duration, chaos func(stop <-chan struct{}), heal func()) {
	t.Helper()
	stop, chaosDone := make(chan struct{}), make(chan struct{})
	go func() { chaos(stop); close(chaosDone) }()

	var wg sync.WaitGroup
	for k := 0; k < clerks; k++ {
		wg.Add(1)
		go func(k int, ck *Clerk) {
			defer wg.Done()
			for j := 0; j < each; j++ {
				ck.Append("log", fmt.Sprintf("<%d.%d>", k, j))
			}
		}(k, c.clerk())
	}
	within(t, limit, "appends", wg.Wait)
	close(stop)
	<-chaosDone
	heal()

	var got string
	within(t, 10*time.Second, "final read", func() { got = c.clerk().Get("log") })
	for k := 0; k < clerks; k++ {
		last := -1
		for j := 0; j < each; j++ {
			token := fmt.Sprintf("<%d.%d>", k, j)
			if n := strings.Count(got, token); n != 1 {
				t.Fatalf("append %s appears %d times, want exactly once", token, n)
			}
			at := strings.Index(got, token)
			if at < last {
				t.Fatalf("append %s is out of order", token)
			}
			last = at
		}
	}
}

func calm(<-chan struct{}) {}

func TestConcurrentClerks(t *testing.T) {
	c := newCluster(t, 3, true)
	appendAll(t, c, 10, 30, 30*time.Second, calm, func() {})
}

// Lost replies force retries of appends that already took effect.
func TestExactlyOnceUnreliable(t *testing.T) {
	c := newCluster(t, 5, false)
	appendAll(t, c, 5, 20, 60*time.Second, calm, func() { c.net.SetReliable(true) })
}

func TestExactlyOnceLeaderCrashes(t *testing.T) {
	c := newCluster(t, 5, false)
	all := []int{0, 1, 2, 3, 4}
	var crashes atomic.Int32
	appendAll(t, c, 4, 40, 90*time.Second, func(stop <-chan struct{}) {
		for {
			select {
			case <-stop:
				return
			case <-time.After(700 * time.Millisecond):
				l := c.leader(all...)
				c.crash(l)
				crashes.Add(1)
				time.Sleep(200 * time.Millisecond)
				c.start(l)
			}
		}
	}, func() { c.net.SetReliable(true) })
	if crashes.Load() == 0 {
		t.Fatal("no leader crashed, so the test proved nothing")
	}
}

// A leader cut off from the majority must not answer, even for reads: its
// data may be out of date.
func TestPartitionedLeaderCannotAnswer(t *testing.T) {
	c := newCluster(t, 5, true)
	ck := c.clerk()
	within(t, 10*time.Second, "first write", func() { ck.Put("k", "old") })

	old := c.leader(0, 1, 2, 3, 4)
	c.mu.Lock()
	cutOff := c.servers[old]
	c.mu.Unlock()
	c.net.Connect(old, false)

	// The majority moves on.
	within(t, 10*time.Second, "write in the majority", func() { ck.Put("k", "new") })

	// Ask the old leader directly, as a client on its side would.
	if _, lead := cutOff.Raft().GetState(); !lead {
		t.Fatal("the cut-off server should still believe it leads")
	}
	if r := cutOff.do(Op{Kind: Get, Key: "k", ClerkID: 1, Seq: 1}); r.OK {
		t.Fatalf("the cut-off leader answered a read with %q", r.Value)
	}

	c.net.Connect(old, true)
	within(t, 10*time.Second, "read after healing", func() {
		if v := ck.Get("k"); v != "new" {
			t.Errorf("k = %q after healing, want new", v)
		}
	})
}

func TestNoProgressWithoutMajority(t *testing.T) {
	c := newCluster(t, 3, true)
	ck := c.clerk()
	within(t, 10*time.Second, "first write", func() { ck.Put("k", "1") })
	c.crash(0)
	c.crash(1)

	done := make(chan struct{})
	go func() { ck.Put("k", "2"); close(done) }()
	select {
	case <-done:
		t.Fatal("a write finished with one server of three running")
	case <-time.After(2 * time.Second):
	}
	c.start(0)
	within(t, 10*time.Second, "write after the majority returns", func() { <-done })
}

func TestRestartAll(t *testing.T) {
	c := newCluster(t, 3, true)
	ck := c.clerk()
	within(t, 30*time.Second, "writes and restarts", func() {
		for i := 0; i < 20; i++ {
			ck.Put(fmt.Sprint(i), fmt.Sprint(i*i))
		}
		for i := range c.servers {
			c.crash(i)
		}
		for i := range c.servers {
			c.start(i)
		}
		for i := 0; i < 20; i++ {
			if v := ck.Get(fmt.Sprint(i)); v != fmt.Sprint(i*i) {
				t.Errorf("key %d = %q after restarting every server, want %d", i, v, i*i)
			}
		}
	})
}

// checkLinearizable runs clerks that mix reads and writes on a few keys while
// faults runs, heals the network, and checks that the whole history can be
// explained as if there were one copy of the data.
func checkLinearizable(t *testing.T, c *cluster, faults func()) {
	t.Helper()
	const clerks = 6
	begin := time.Now()
	var mu sync.Mutex
	var history []event
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for k := 0; k < clerks; k++ {
		wg.Add(1)
		go func(k int, ck *Clerk) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(k)))
			for j := 0; ; j++ {
				select {
				case <-stop:
					return
				default:
				}
				e := event{key: fmt.Sprint("key", rng.Intn(3)), arg: fmt.Sprintf("%d.%d ", k, j)}
				e.call = time.Since(begin)
				switch p := rng.Intn(10); {
				case p < 5:
					e.kind, e.out = Get, ck.Get(e.key)
				case p < 8:
					e.kind = Append
					ck.Append(e.key, e.arg)
				default:
					e.kind = Put
					ck.Put(e.key, e.arg)
				}
				e.ret = time.Since(begin)
				mu.Lock()
				history = append(history, e)
				mu.Unlock()
			}
		}(k, c.clerk())
	}

	faults()
	c.net.SetReliable(true)
	c.net.SetReordering(false)
	close(stop)
	within(t, 30*time.Second, "clerks after healing", wg.Wait)

	if len(history) < 30 {
		t.Fatalf("only %d operations finished; too few to mean anything", len(history))
	}
	if key, ok := linearizable(history); !ok {
		t.Fatalf("history of %d operations is not linearizable at %s", len(history), key)
	}
	t.Logf("%d operations, linearizable", len(history))
}

// Messages are dropped and delayed while servers crash, restart and get cut
// off. At most two of the five are missing at once.
func TestLinearizableCrashesAndPartitions(t *testing.T) {
	const n = 5
	c := newCluster(t, n, false)
	checkLinearizable(t, c, func() {
		rng := rand.New(rand.NewSource(time.Now().UnixNano()))
		for round := 0; round < 12; round++ {
			victims := rng.Perm(n)[:2]
			c.crash(victims[0])
			c.net.Connect(victims[1], false)
			time.Sleep(time.Duration(300+rng.Intn(700)) * time.Millisecond)
			c.start(victims[0])
			c.net.Connect(victims[1], true)
			time.Sleep(time.Duration(rng.Intn(500)) * time.Millisecond)
		}
	})
}

// Most replies arrive up to 2.2 s late and out of order. This runs without
// crashes: votes that slow outlast the election timeout, so a cluster that
// also keeps losing its leader would spend the whole test without one.
func TestLinearizableReordering(t *testing.T) {
	c := newCluster(t, 5, false)
	c.net.SetReordering(true)
	checkLinearizable(t, c, func() { time.Sleep(20 * time.Second) })
}

// If leadership changes, another operation can be applied at the index a
// request was waiting for. That request must fail, not be confirmed.
func TestLostEntryIsNotConfirmed(t *testing.T) {
	c := newCluster(t, 1, true)
	s := c.servers[0]
	mine := waiter{clerkID: 1, seq: 1, result: make(chan Reply, 1)}
	other := waiter{clerkID: 2, seq: 1, result: make(chan Reply, 1)}
	s.mu.Lock()
	s.waiting[1], s.waiting[2] = mine, other
	s.mu.Unlock()
	for index := 1; index <= 2; index++ {
		s.applyCh <- raft.ApplyMsg{CommandValid: true, CommandIndex: index, Command: Op{Kind: Put, Key: "k", ClerkID: 2, Seq: int64(index)}}
	}
	for name, w := range map[string]waiter{"another clerk's operation": mine, "a different request": other} {
		if r := <-w.result; r.OK {
			t.Errorf("confirmed a request when %s was applied in its place", name)
		}
	}
}
