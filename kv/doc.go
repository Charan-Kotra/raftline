// Package kv is a replicated key-value store built on package raft.
//
// A Server runs beside each Raft server and applies the committed log to a
// map. A Clerk is one client: it finds the leader, retries through failures,
// and returns only when its operation has taken effect exactly once.
//
// Every operation, reads included, goes through the Raft log, which makes the
// store linearizable: a read never misses a write that finished before it.
package kv
