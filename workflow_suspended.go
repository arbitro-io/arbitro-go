package arbitro

import (
	"sync"
	"time"
)

const (
	// resumeGrace: an event may outrun the news that its instance waits.
	resumeGrace = time.Second
	// statePatience is the longest silence of the state stream while something
	// it owes is missing.
	statePatience = 10 * time.Second
)

type parkSlot struct {
	seq    uint64
	parked *parked // nil while a handler has it
}

// suspended are the instances that wait for an event or a timeout. They live in
// the state stream. Every worker reads all of it, so whichever gets the event
// knows the instance, and a new worker knows the old ones.
//
// After a reconnect the stream comes again from its start, so every message
// only touches what is older than itself.
type suspended struct {
	closed <-chan struct{} // the client is over

	mu    sync.Mutex
	slots map[string]*parkSlot
	read  uint64        // seq of the last message read
	news  chan struct{} // closed, and another one made, with every change
}

func newSuspended(closed <-chan struct{}) *suspended {
	return &suspended{closed: closed, slots: map[string]*parkSlot{}, news: make(chan struct{})}
}

// changed wakes everybody who waits. The caller holds mu.
func (s *suspended) changed() {
	close(s.news)
	s.news = make(chan struct{})
}

// wasRead says that the message with this seq has been applied.
func (s *suspended) wasRead(seq uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.read = seq
	s.changed()
}

func (s *suspended) park(id string, p *parked) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if slot := s.slots[id]; slot == nil || slot.seq < p.seq {
		s.slots[id] = &parkSlot{seq: p.seq, parked: p}
	}
}

// over ends the wait that which accepts, and returns the seq of its park.
func (s *suspended) over(id string, which func(seq uint64) bool) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	slot := s.slots[id]
	if slot == nil || !which(slot.seq) {
		return 0, false
	}
	delete(s.slots, id)
	return slot.seq, true
}

// claim takes an instance, if it waits and nobody has it. over or release
// follows.
func (s *suspended) claim(id string, which func(*parked) bool) *parked {
	s.mu.Lock()
	defer s.mu.Unlock()
	slot := s.slots[id]
	if slot == nil || slot.parked == nil || !which(slot.parked) {
		return nil
	}
	p := slot.parked
	slot.parked = nil
	return p
}

// release: it goes on waiting, unless its wait has ended meanwhile.
func (s *suspended) release(id string, p *parked) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if slot := s.slots[id]; slot != nil && slot.seq == p.seq {
		slot.parked = p
	}
	s.changed()
}

// claimSoon is claim for an event that may have come too early.
func (s *suspended) claimSoon(id string) *parked {
	late := time.NewTimer(resumeGrace)
	defer late.Stop()
	for {
		_, news := s.now()
		if p := s.claim(id, func(*parked) bool { return true }); p != nil {
			return p
		}
		select {
		case <-news:
		case <-late.C:
			return nil
		case <-s.closed:
			return nil
		}
	}
}

// readUpTo waits until the message with this seq was read.
func (s *suspended) readUpTo(seq uint64) error {
	late := time.NewTimer(statePatience)
	defer late.Stop()
	for {
		read, news := s.now()
		if read >= seq {
			return nil
		}
		select {
		case <-news:
			late.Reset(statePatience)
		case <-late.C:
			return &ArbitroError{Code: ErrCodeTimeout, Message: "the state of the workflow does not come"}
		case <-s.closed:
			return ErrClosed
		}
	}
}

// now is what was read, and the channel that tells the next change.
func (s *suspended) now() (uint64, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.read, s.news
}
