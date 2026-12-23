package arbitro

import (
	"bytes"
	"encoding/binary"
	"strconv"
	"strings"
	"sync"
)

// serviceReplies are on their way to the requests that wait for them.
type serviceReplies struct {
	stream uint32
	prefix string // of every reply to this instance; the number follows

	mu      sync.Mutex
	last    uint64
	waiting map[uint64]chan []byte // nil: the service was closed
}

// serviceClosed is ErrClosed for one that is not the whole client.
type serviceClosed struct{}

func (serviceClosed) Error() string        { return "arbitro: service closed" }
func (serviceClosed) Is(target error) bool { return target == ErrClosed }

// expect has a place for one reply. The channel is closed when none will come.
// forget has to follow.
func (r *serviceReplies) expect() (number uint64, reply <-chan []byte, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.waiting == nil {
		return 0, nil, serviceClosed{}
	}
	r.last++
	place := make(chan []byte, 1)
	r.waiting[r.last] = place
	return r.last, place, nil
}

func (r *serviceReplies) forget(number uint64) {
	r.mu.Lock()
	delete(r.waiting, number)
	r.mu.Unlock()
}

// address is where that reply has to be sent: [0xFF][stream id][subject].
func (r *serviceReplies) address(number uint64) []byte {
	to := binary.LittleEndian.AppendUint32([]byte{ReplyToMagic}, r.stream)
	return strconv.AppendUint(append(to, r.prefix...), number, 10)
}

// take hands them out until the subscription ends. Acked even if nobody waits:
// none needs to come again.
func (r *serviceReplies) take(from *Subscription) {
	for m := range from.Messages() {
		r.arrived(m.Subject(), m.Data())
		m.Ack()
	}
	r.close()
}

func (r *serviceReplies) arrived(subject string, reply []byte) {
	number, err := strconv.ParseUint(strings.TrimPrefix(subject, r.prefix), 10, 64)
	if err != nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if place := r.waiting[number]; place != nil {
		delete(r.waiting, number)
		place <- bytes.Clone(reply)
	}
}

// close: nobody waits any longer, and nobody will.
func (r *serviceReplies) close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, place := range r.waiting {
		close(place)
	}
	r.waiting = nil
}
