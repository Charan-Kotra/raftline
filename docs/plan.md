# Plan

Everything below except the stretch goals is done.

## Leader election

- [x] `ticker`: random election timeout, start an election when it runs out
- [x] `RequestVote` handler: the term and vote rules
- [x] Collect votes in parallel; become leader on a majority
- [x] Heartbeats from the leader every 100 ms
- [x] Step down whenever a reply or request carries a higher term

## Log replication

- [x] `Start` appends to the leader's log
- [x] `AppendEntries` receiver rules 2–5
- [x] The vote's up-to-date check (section 5.4.1)
- [x] Leader advances `commitIndex` (current-term entries only)
- [x] Applier goroutine sends committed entries on `applyCh` in order
- [x] Fast backup with `ConflictTerm` / `ConflictIndex`

## Persistence

- [x] Save and restore the term, vote and log with gob
- [x] Save after every change to term, vote or log
- [x] Unreliable-network and Figure 8 tests pass

## Key-value store

- [x] Clerk with retries and leader tracking
- [x] Server: Start, wait for the index, detect lost leadership
- [x] Duplicate table per clerk
- [x] Tests: basic ops, concurrent clients, partitions, crashes, linearizability check

## Measurement

- [x] Pass rate over 100 runs, failover time, writes per second (in the README)
- [x] Check that the tests catch deliberately broken code

## Stretch goals, not started

- Snapshots (InstallSnapshot RPC) so the log stops growing
- A real network transport, saving to disk, and a 3-process demo
