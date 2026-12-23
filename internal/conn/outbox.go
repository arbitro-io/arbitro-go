package conn

import "sync"

type itemKind uint8

const (
	itemControl itemKind = iota // a frame that is never refused
	itemFrame                   // a frame that counts against the capacity
	itemAck
	itemNack
)

// outItem is one thing that has to leave: a frame, or an ack or nack that is
// still to be joined with its neighbours.
type outItem struct {
	frame      []byte
	seq        uint64
	consumerID uint32
	subID      uint32
	delayMs    uint32
	kind       itemKind
}

// ringKeep is the largest ring an empty outbox holds on to.
const ringKeep = 8192

// outbox holds all that must leave, in the order of the calls: an Unsubscribe
// gives back what was not acked before it, so an ack must never leave after it.
// It belongs to the client, so what is in it survives a lost connection.
//
// Acks and nacks are not bounded here: there is at most one for each message
// the application holds.
type outbox struct {
	limit int
	// ready wakes the writer, which parks when the queue is empty.
	ready chan struct{}

	mu     sync.Mutex
	ring   []outItem // its length is a power of two
	head   int
	count  int
	frames int
	parked bool
	closed bool
	room   chan struct{} // closed when a frame fits again; nil: nobody waits
}

func newOutbox(limit int) *outbox {
	return &outbox{limit: limit, ready: make(chan struct{}, 1)}
}

// push never waits. Only an itemFrame gets ErrQueueFull.
func (o *outbox) push(it outItem) error {
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return ErrClosed
	}
	if it.kind == itemFrame && o.frames >= o.limit {
		o.mu.Unlock()
		return ErrQueueFull
	}
	o.add(it)
	parked := o.parked
	o.parked = false
	o.mu.Unlock()
	if parked {
		o.wake()
	}
	return nil
}

func (o *outbox) add(it outItem) {
	if o.count == len(o.ring) {
		bigger := make([]outItem, max(256, 2*len(o.ring)))
		n := copy(bigger, o.ring[o.head:])
		copy(bigger[n:], o.ring[:o.head])
		o.ring, o.head = bigger, 0
	}
	o.ring[(o.head+o.count)&(len(o.ring)-1)] = it
	o.count++
	if it.kind == itemFrame {
		o.frames++
	}
}

func (o *outbox) wake() {
	select {
	case o.ready <- struct{}{}:
	default:
	}
}

// take moves the next ones into batch. After a zero the next push wakes the
// writer.
func (o *outbox) take(batch []outItem) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	n := min(len(batch), o.count)
	for i := range batch[:n] {
		slot := &o.ring[(o.head+i)&(len(o.ring)-1)]
		batch[i], *slot = *slot, outItem{}
		if batch[i].kind == itemFrame {
			o.frames--
		}
	}
	o.head += n
	o.count -= n
	o.parked = n == 0
	if o.count > 0 {
		o.head &= len(o.ring) - 1
	} else if o.head = 0; len(o.ring) > ringKeep {
		o.ring = nil
	}
	o.releaseWaiters(o.frames < o.limit)
	return n
}

func (o *outbox) releaseWaiters(now bool) {
	if now && o.room != nil {
		close(o.room)
		o.room = nil
	}
}

// roomLeft is closed as soon as another frame is worth trying.
func (o *outbox) roomLeft() <-chan struct{} {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.room == nil {
		o.room = make(chan struct{})
	}
	room := o.room
	o.releaseWaiters(o.closed || o.frames < o.limit)
	return room
}

// close puts goodbye behind what is in the queue, which still leaves, and
// refuses what comes from now on.
func (o *outbox) close(goodbye []byte) {
	o.mu.Lock()
	if !o.closed {
		o.closed = true
		o.add(outItem{kind: itemControl, frame: goodbye})
		o.releaseWaiters(true)
	}
	o.mu.Unlock()
	o.wake()
}

// drained says that nothing is left and nothing will come.
func (o *outbox) drained() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.closed && o.count == 0
}

// left counts what never got out, without the frames nobody misses.
func (o *outbox) left() (frames, settled int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for i := range o.count {
		switch o.ring[(o.head+i)&(len(o.ring)-1)].kind {
		case itemFrame:
			frames++
		case itemAck, itemNack:
			settled++
		}
	}
	return frames, settled
}
