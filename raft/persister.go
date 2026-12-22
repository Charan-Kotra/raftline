package raft

import "sync"

// Persister stands in for a disk. Raft saves its persistent state here and
// reads it back on restart. Tests "crash" a server by keeping its Persister
// and starting a new Raft on a copy of it, so only what was saved survives.
//
// The term and vote are stored apart from the log, and the log one entry at a
// time, so saving a new command costs the same however long the log is.
type Persister struct {
	mu    sync.Mutex
	state []byte   // encoded term and vote
	log   [][]byte // encoded entries; log[0] is index 1
}

func NewPersister() *Persister { return &Persister{} }

// SaveState replaces the stored term and vote, as one atomic disk write.
func (p *Persister) SaveState(state []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = state
}

// SaveLog stores entries from index first on, dropping anything already stored
// there or after, as one atomic disk write.
func (p *Persister) SaveLog(first int, entries [][]byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.log = append(p.log[:first-1], entries...)
}

// Read returns the stored state (nil if nothing was saved) and log.
func (p *Persister) Read() (state []byte, log [][]byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state, append([][]byte(nil), p.log...)
}

// Copy returns an independent Persister holding the same data. Stored byte
// slices are never modified, so the two can share them.
func (p *Persister) Copy() *Persister {
	state, log := p.Read()
	return &Persister{state: state, log: log}
}
