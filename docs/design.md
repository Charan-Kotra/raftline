# Design

## The problem

One server holding the data is simple but fails with that machine. Several copies survive failures, but only if every copy applies the same writes in the same order, even when messages are lost and machines crash mid-operation. Raft solves this: the servers agree on one ordered log of commands, and each server applies that log to its own copy of the data.

## Roles and terms

Each server is a **follower**, a **candidate** or the **leader**. Time is divided into **terms**, numbered 1, 2, 3, and so on. Each term has at most one leader.

- Followers do nothing on their own; they answer the leader and candidates.
- If a follower hears nothing from a leader for an election timeout (random, 300–600 ms), it becomes a candidate, starts a new term and asks the others for votes.
- A candidate that gets votes from a majority becomes leader and sends heartbeats every 100 ms to keep the others from starting elections.
- Any server that sees a higher term than its own adopts it and becomes a follower. This one rule removes stale leaders.

The timeout is random so that two servers rarely time out together and split the vote.

## State on each server

| Field | Saved to disk? | Meaning |
|---|---|---|
| `currentTerm` | yes | latest term this server has seen |
| `votedFor` | yes | who it voted for in `currentTerm` (-1 if nobody) |
| `log[]` | yes | the commands, each tagged with the term it was created in |
| `commitIndex` | no | highest log index known to be committed |
| `lastApplied` | no | highest index applied to the key-value data |
| `nextIndex[]`, `matchIndex[]` | no, leader only | what the leader believes each follower has |

The three saved fields must be written before the server answers any RPC that changed them. If a server voted and then forgot it after a crash, it could vote twice in one term and allow two leaders.

## The two RPCs

**RequestVote**, sent by candidates. A server grants its vote if the candidate's term is not behind its own, it has not voted for someone else this term, and the candidate's log is at least as up to date as its own (higher last term, or the same last term and an equal or longer log). The last check guarantees a new leader already holds every committed entry.

**AppendEntries**, sent by the leader (with no entries, it is the heartbeat). It carries new entries plus the index and term of the entry just before them. The follower accepts only if its log has a matching entry there; that check, repeated at every step, means two logs that agree at one index agree on everything before it. On a mismatch the follower reports the conflicting term and where it starts, so the leader can skip back a term at a time instead of one entry per round trip.

## When an entry is committed

The leader marks an entry committed once a majority hold it **and** it is from the leader's current term. Entries from earlier terms are committed only indirectly, when a later entry from the current term commits. Without this rule, an entry stored on a majority can still be overwritten (Figure 8 in the paper); `TestPersistFigure8` recreates that case.

Once committed, an entry is sent on `applyCh`, in order, exactly once per server.

## Safety properties the tests check

1. **Election safety:** at most one leader per term.
2. **Log matching:** if two logs hold an entry with the same index and term, they are identical up to that index.
3. **Leader completeness:** a committed entry is in the log of every later leader.
4. **State machine safety:** no two servers apply different commands at the same index.

The test harness checks 4 on every applied message; 1 is checked whenever the tests look for a leader.

## Implementation choices

- **Replication.** Each leader runs one goroutine per follower that sends new entries as soon as they arrive, one RPC at a time. Commands that arrive during an RPC go out together in the next one, so busy periods batch themselves.
- **Separate heartbeats.** Heartbeats have their own goroutines. If one RPC hangs on a dead link, the next heartbeat still goes out and repairs the follower as soon as the link is back.
- **Backing up.** After a rejection, the leader searches for the conflicting term only below the index it just tried. Searching the whole log can move `nextIndex` forward and repeat the same rejection forever.
- **Truncation.** A follower cuts its log only at a real conflict. An old, delayed RPC may carry a prefix of what the follower has, and truncating to it would drop entries the leader has already counted.
- **Saving the log.** Entries are saved one at a time instead of rewriting the whole log on every command. In a 10-second test with six clients, that took the store from about 370 to 2,400 writes per second, and the cost no longer grows with the log.
- **Stale replies.** After each RPC the sender checks that it still has the same role and term, and ignores the reply if not.

## Key-value layer

- **Operations.** `Get(key)`, `Put(key, value)`, `Append(key, arg)`. Every operation, reads included, goes through the Raft log, so a read never misses a write that finished before it started. The cost is that a read is as slow as a write.
- **Clerks.** Clients send each request to the last server that answered and move to the next one after a failure.
- **Waiting for the result.** A server calls `Start(op)`, then waits until that log index is applied. If a different operation appears there, leadership was lost and the clerk retries. It also gives up if it stops being leader, or after one second.
- **Exactly once.** A retry can put the same `Append` in the log twice. Each clerk has a random id and numbers its requests, and every server remembers the last request applied for each clerk and skips repeats. That table is built from the log, so all servers skip the same ones and it survives restarts.

## Out of scope

Snapshots and log compaction, membership changes, and a real network transport and disk. Snapshots would be the next step, because the log grows without bound.
