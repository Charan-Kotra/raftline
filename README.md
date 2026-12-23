# raftline

[![ci](https://github.com/Charan-Kotra/raftline/actions/workflows/ci.yml/badge.svg)](https://github.com/Charan-Kotra/raftline/actions/workflows/ci.yml)

A key-value store in Go that keeps working when servers fail. It is built on a from-scratch implementation of the Raft consensus algorithm, using only the standard library. Five servers hold identical copies of the data, and any two can fail without losing a confirmed write.

It runs on a simulated network inside one process, which is how it can be tested against hundreds of failures. It is a learning project, not a database to deploy: see [Limits](#limits).

## Results

Measured with `go run ./cmd/bench` on a MacBook Air (8 cores, arm64, Go 1.27.3), over the simulated network:

| | Result |
|---|---|
| New leader elected after a crash (5 servers, 200 crashes) | **305 ms** median, 590 ms p95, 878 ms max |
| Next write finished after a crash | 359 ms median, 611 ms p95, 936 ms max |
| Writes per second, 3 servers, 16 clients | 20,026 |
| Writes per second, 5 servers, 16 clients | 11,338 |

Most of the failover time is the election timeout, which is random between 300 and 600 ms. There is no real network or disk here, so a real deployment would be slower.

The full test suite, with the race detector on, passed 100 of 100 runs on a 2-CPU Linux machine. The suite has 38 tests: 21 for Raft, 11 for the store and 6 for the simulated network.

## Try it

Needs Go 1.24 or later.

```bash
go test ./...              # everything, about 2 minutes
go test ./kv -v            # just the store
go run ./cmd/bench         # the numbers above
scripts/stress.sh 100      # the suite 100 times, with the race detector
```

## How it works

| Package | What it does |
|---|---|
| [`raft/`](raft) | Leader election, log replication, persistence, fast log repair |
| [`kv/`](kv) | `Get`, `Put` and `Append` on top of Raft, each applied exactly once |
| [`simnet/`](simnet) | In-process network that drops, delays and reorders messages and cuts servers off |
| [`cmd/bench/`](cmd/bench) | Measures failover time and throughput |

A client (a clerk) sends an operation to the leader. The leader adds it to its log and copies it to the others. Once a majority have it, the operation is committed, and every server applies it to its own copy of the data in the same order. If the leader fails, the others notice the missing heartbeats and elect a new one.

Reads go through the log too, so a leader that has been cut off can't return old data.

[docs/design.md](docs/design.md) explains the rules that make this safe and the design choices.

## How it's tested

- **Faults:** leaders crash mid-write, servers restart from saved state, the network splits, 10% of requests and 10% of replies are lost, and replies arrive up to 2.2 seconds late.
- **Raft safety:** a checker watches every server and fails if two ever apply different commands at the same position.
- **Linearizability:** clients read and write while servers fail, and a checker then searches for one order of the operations that explains every result. The checker has its own tests, with histories it must reject.
- **Individual rules:** direct tests for the subtle ones, such as Figure 8 of the paper.
- **Tests of the tests:** the code was broken in 12 ways, one at a time (skipping the saved vote, answering reads without the log, and so on), to check that a test fails each time.

Repeating the suite paid off: a test that failed about once in 20 runs led to a bug in the simulated network, which delivered a server's reply even if it had crashed before sending it. The leader then trusted data the restarted server had never saved.

## Limits

- **No real network or disk.** Servers are goroutines that talk through `simnet`, and "saved" state is kept in memory. Real latency and `fsync` would make every number slower.
- **The log grows forever.** There are no snapshots, so a restarted server replays everything.
- **Fixed membership.** Servers can't be added or removed while running.
- **Slow networks stall it.** If votes take longer than the 300–600 ms election timeout to arrive, elections fail. With crashes and 2-second delays together, the cluster stayed correct but made almost no progress.

## Reference

Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*, 2014.

## License

MIT, see [LICENSE](LICENSE).
