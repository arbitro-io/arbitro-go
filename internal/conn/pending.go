package conn

import (
	"sync"
	"time"
)

// maxPending matches the Rust client: more requests than this in flight mean
// that nobody waits for them.
const maxPending = 100_000

// PendingMap tracks in-flight request/reply correlations by sequence number.
type PendingMap struct {
	mu      sync.Mutex
	entries map[uint64]*waiter
	spare   sync.Pool
}

// waiter is what one request waits on. It is used again for a later one.
type waiter struct {
	reply chan []byte // a nil says that no reply will come
	late  *time.Timer
}

// NewPendingMap creates a new pending correlation map.
func NewPendingMap() *PendingMap {
	return &PendingMap{entries: make(map[uint64]*waiter)}
}

// register adds a pending entry for the given seq. release has to follow.
func (p *PendingMap) register(seq uint64) (*waiter, error) {
	w, _ := p.spare.Get().(*waiter)
	if w == nil {
		w = &waiter{reply: make(chan []byte, 1)}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.entries) >= maxPending {
		p.spare.Put(w)
		return nil, ErrQueueFull
	}
	p.entries[seq] = w
	return w, nil
}

// release forgets the request, answered or not.
func (p *PendingMap) release(seq uint64, w *waiter) {
	p.mu.Lock()
	_, waiting := p.entries[seq]
	delete(p.entries, seq)
	p.mu.Unlock()
	if w.late != nil {
		w.late.Stop()
	}
	if !waiting {
		// Somebody answered it, and the answer must not go to the next one.
		select {
		case <-w.reply:
		default:
		}
	}
	p.spare.Put(w)
}

// Resolve delivers a reply to the pending entry for seq. It says whether
// somebody waited for it.
func (p *PendingMap) Resolve(seq uint64, frame []byte) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	w, ok := p.entries[seq]
	if ok {
		delete(p.entries, seq)
		w.reply <- frame
	}
	return ok
}

// CloseAll resolves all pending entries with nil (connection closed).
func (p *PendingMap) CloseAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for seq, w := range p.entries {
		delete(p.entries, seq)
		w.reply <- nil
	}
}

// Awaits says whether the request with this seq is still unanswered.
func (p *PendingMap) Awaits(seq uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.entries[seq]
	return ok
}

// Len returns the number of in-flight requests.
func (p *PendingMap) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.entries)
}
