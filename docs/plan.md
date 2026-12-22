# Plan

Ordered by milestone. Each one is finished and passing before the next starts.

## Leader election, milestone 1

- [ ] `ticker`: random election timeout, start an election when it runs out
- [ ] `RequestVote` handler: the term and vote rules
- [ ] Collect votes in parallel; become leader on a majority
- [ ] Heartbeats from the leader every 100 ms
- [ ] Step down whenever a reply or request carries a higher term
- [ ] Set `Milestone = 1`; `go test ./raft -race -count=20` passes

## Log replication, milestone 2

- [ ] `Start` appends to the leader's log
- [ ] `AppendEntries` receiver rules 2–5
- [ ] The vote's up-to-date check (section 5.4.1)
- [ ] Leader advances `commitIndex` (current-term entries only)
- [ ] Applier goroutine sends committed entries on `applyCh` in order
- [ ] Fast backup with `ConflictTerm` / `ConflictIndex`
- [ ] Set `Milestone = 2`; `-count=20` passes

## Persistence, milestone 3

- [ ] `persist` / `readPersist` with gob
- [ ] Call `persist` after every change to term, vote or log
- [ ] Unreliable-network and Figure 8 tests pass
- [ ] Set `Milestone = 3`; `scripts/stress.sh 100` passes 100/100

## Key-value store

- [ ] Clerk with retries and leader tracking
- [ ] Server: Start, wait for the index, detect lost leadership
- [ ] Duplicate table per clerk
- [ ] Tests: basic ops, concurrent clients, partitions, crashes, linearizability check

## Write-up

- [ ] Measure: pass rate over 100 runs, re-election time, ops/sec
- [ ] Fill in the README results with the real numbers
- [ ] One diagram of the RPC flow
- [ ] Pin the repo; add it to the resume

## Stretch, only if ahead

- Snapshots (InstallSnapshot RPC) so the log stops growing
- A real gRPC transport and a 3-process demo on localhost

## Debugging habits

- Run with `-race` every time.
- Hold `rf.mu` while reading or writing any field; never hold it while making an RPC or sending on `applyCh`.
- After every reply, check that the term and role are still what they were when the request was sent; if not, ignore the reply.
- Add a `debug(format, args...)` helper that prints `time server term role message`, switched on by an environment variable.
