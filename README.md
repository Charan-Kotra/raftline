# raftline

A Raft consensus library and key-value store in Go, being built from the paper. **Raft itself is not implemented yet.** What works today is the simulated network and the test suite that the implementation has to pass.

| Part | State |
|---|---|
| `simnet/`: network that drops, delays and reorders messages and simulates partitions | done, 5 tests |
| `raft/`: test harness and 15 tests for election, replication and persistence | written, skipped until each milestone is implemented |
| `raft/`: leader election, log replication, persistence | not started (`TODO` in [raft.go](raft/raft.go)) |
| `kv/`: key-value store with exactly-once writes | not started |

A green CI run currently means that the network tests pass and the code builds. It says nothing about Raft, because `Milestone = 0` in [milestone.go](raft/milestone.go) skips those tests.

The goal is five servers holding identical copies of the data, where any two can fail and the store keeps serving. See [docs/plan.md](docs/plan.md) for the steps.

## Planned structure

| Package | What it does |
|---|---|
| `raft/` | Raft: leader election, log replication, persistence |
| `simnet/` | An in-process network that drops, delays and reorders messages and simulates partitions, so failures can be tested in seconds |
| `kv/` | The key-value service on top of Raft (Get / Put / Append, duplicate detection, linearizable reads) |

## How it will be tested

Once unlocked, the tests run real clusters of 3 to 7 servers over `simnet` and break them on purpose:

- leaders disconnected mid-term, minorities and majorities partitioned
- servers crashed and restarted from their saved state
- 10% of requests and replies dropped, replies reordered by up to 2 seconds
- the Figure 8 scenario from the paper, where a leader crashes right after appending

While the tests run, a checker records every command each server applies and fails at once if two servers ever apply different commands at the same index or apply out of order.

The tests are gated by milestone (`raft/milestone.go`), so each part is finished and passing before the next starts.

```bash
go test ./... -race            # everything unlocked so far
go test ./raft -run Election   # one group
go test ./raft -count=10       # repeat to shake out rare bugs
```

## Design

[docs/design.md](docs/design.md) covers the state each server keeps, the two RPCs, the rules that make Raft safe, and how the key-value layer gets exactly-once writes.

## Results

None yet. Pass rate over 100 runs, re-election time and throughput will be added here once they are measured on the code in this repo.

## Reference

Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*, 2014.

## License

MIT, see [LICENSE](LICENSE).
