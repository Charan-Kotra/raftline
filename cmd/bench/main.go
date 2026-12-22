// Command bench measures failover time and throughput of the key-value store
// on the in-process network. Usage: go run ./cmd/bench [-crashes 200]
//
// There is no real network or disk here, so these numbers describe the
// algorithm and this implementation, not what a deployment would see.
package main

import (
	"flag"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Charan-Kotra/raftline/kv"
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

type cluster struct {
	n          int
	net        *simnet.Network
	servers    []*kv.Server
	persisters []*raft.Persister
	clerks     int
}

func newCluster(n int) *cluster {
	c := &cluster{n: n, net: simnet.New(time.Now().UnixNano()), servers: make([]*kv.Server, n), persisters: make([]*raft.Persister, n)}
	for i := range c.servers {
		c.persisters[i] = raft.NewPersister()
		c.start(i)
	}
	return c
}

func (c *cluster) start(i int) {
	c.servers[i] = kv.StartServer(i, c.n, transport{c.net, i}, c.persisters[i])
	c.net.Register(i, c.servers[i].Handle)
}

func (c *cluster) crash(i int) {
	c.net.Remove(i)
	c.servers[i].Kill()
	c.persisters[i] = c.persisters[i].Copy()
	c.servers[i] = nil
}

func (c *cluster) clerk() *kv.Clerk {
	id := c.n + c.clerks
	c.clerks++
	c.net.Register(id, func(string, any) any { return nil })
	ids := make([]int, c.n)
	for i := range ids {
		ids[i] = i
	}
	return kv.MakeClerk(ids, transport{c.net, id})
}

func (c *cluster) leader() int {
	for ; ; time.Sleep(time.Millisecond) {
		best, bestTerm := -1, -1
		for i, s := range c.servers {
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
}

func percentile(d []time.Duration, p int) time.Duration {
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	return d[min(len(d)*p/100, len(d)-1)].Round(time.Millisecond)
}

func failover(crashes int) {
	c := newCluster(5)
	ck := c.clerk()
	ck.Put("k", "v")
	var elected, served []time.Duration
	for i := 0; i < crashes; i++ {
		old := c.leader()
		// Crash at a random-ish point between heartbeats, not right after one.
		time.Sleep(time.Duration(300+i*37%100) * time.Millisecond)
		t0 := time.Now()
		c.crash(old)
		c.leader()
		elected = append(elected, time.Since(t0))
		ck.Put("k", fmt.Sprint(i))
		served = append(served, time.Since(t0))
		c.start(old)
	}
	fmt.Printf("failover, 5 servers, %d leader crashes\n", crashes)
	for _, r := range []struct {
		name string
		d    []time.Duration
	}{{"new leader elected", elected}, {"next write finished", served}} {
		fmt.Printf("  %-20s p50 %v  p95 %v  max %v\n", r.name, percentile(r.d, 50), percentile(r.d, 95), percentile(r.d, 100))
	}
}

func throughput(n, clients int, d time.Duration) {
	c := newCluster(n)
	c.clerk().Put("warm", "up")
	var ops atomic.Int64
	var wg sync.WaitGroup
	end := time.Now().Add(d)
	for k := 0; k < clients; k++ {
		wg.Add(1)
		go func(k int, ck *kv.Clerk) {
			defer wg.Done()
			for time.Now().Before(end) {
				ck.Put(fmt.Sprint("key", k), "value")
				ops.Add(1)
			}
		}(k, c.clerk())
	}
	wg.Wait()
	rate := float64(ops.Load()) / d.Seconds()
	fmt.Printf("  %d servers, %2d clients  %6.0f writes/s  %.2f ms per write\n", n, clients, rate, 1000*float64(clients)/rate)
	for i := range c.servers {
		c.crash(i)
	}
}

func main() {
	crashes := flag.Int("crashes", 200, "leader crashes to time")
	seconds := flag.Int("seconds", 5, "length of each throughput run")
	flag.Parse()
	fmt.Printf("%s/%s, %d CPUs, %s\n\n", runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version())
	failover(*crashes)
	fmt.Println("\nthroughput, reliable network")
	for _, n := range []int{1, 3, 5} {
		for _, clients := range []int{1, 16} {
			throughput(n, clients, time.Duration(*seconds)*time.Second)
		}
	}
}
