package arbitro

import (
	"sync"
	"sync/atomic"

	"github.com/arbitro-io/arbitro-go/internal/ackstore"
)

// Subject routing for delivered frames.
//
// The broker sends ONE wire copy per (connection, consumer) and stamps it
// with the subscription id that won the round. Several subscriptions may
// share a consumer, each with its own filter, so the client fans that copy
// out locally to every sibling whose filter matches the subject — and each
// sibling acks its own id, because the broker opens one pending per
// subscription.
//
// Lookup is one map hit keyed by the delivered sub id. The siblings hang off
// the same route as a contiguous slice, so the fan-out is a walk over shared
// memory with no second lookup per sibling.

// route is what a delivered sub id resolves to: the consumer it belongs to
// and every subscription sharing that consumer on this connection.
type route struct {
	consumerID uint32
	fanout     bool
	// idx is this route's own position in subs — the queue-mode target,
	// resolved without searching.
	idx  int
	slot ackstore.SlotRef
	// subs is shared by every sibling route. Rebuilt on register/remove
	// (cold path) so the hot path reads an immutable slice.
	subs []*Subscription
}

// registry maps delivered subscription ids to their routes.
//
// A plain map under an RWMutex rather than sync.Map: the hot path is
// read-only and uncontended (one reader goroutine), while sync.Map pays an
// atomic load per access and boxes every value in an interface.
//
// The reader holds the read lock for a whole frame. So once remove returns,
// nothing is handed to that subscription any more, and its channel can close.
type registry struct {
	mu      sync.RWMutex
	bySub   map[uint32]*route
	byConsu map[uint32][]*Subscription

	// behind is how many subscriptions hold more than their channel does.
	behind atomic.Int64
}

func newRegistry() *registry {
	return &registry{
		bySub:   make(map[uint32]*route),
		byConsu: make(map[uint32][]*Subscription),
	}
}

// register adds a subscription and rebuilds the shared sibling slice for
// its consumer. Cold path — one allocation per subscribe, none per message.
//
// The new slice is a COPY, never an append onto the old one: consumerSubs
// hands the old one out, and it is walked without the lock.
func (r *registry) register(sub *Subscription) {
	r.mu.Lock()
	defer r.mu.Unlock()

	prev := r.byConsu[sub.consumerID]
	siblings := make([]*Subscription, len(prev)+1)
	copy(siblings, prev)
	siblings[len(prev)] = sub

	r.byConsu[sub.consumerID] = siblings
	r.rebuild(sub.consumerID, siblings)
}

// setFanout flips the delivery mode for every subscription of a consumer.
// The broker reports it on the Subscribe reply, after the routes exist.
func (r *registry) setFanout(consumerID uint32, fanout bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, sub := range r.byConsu[consumerID] {
		if rt := r.bySub[sub.id]; rt != nil {
			rt.fanout = fanout
		}
	}
}

// remove drops one subscription. When it was the last of its consumer the
// consumer entry goes too, so nothing outlives its subscriptions.
func (r *registry) remove(subID uint32) {
	r.mu.Lock()
	defer r.mu.Unlock()

	rt, ok := r.bySub[subID]
	if !ok {
		return
	}
	delete(r.bySub, subID)

	// Fresh slice, not `siblings[:0]`: compacting in place would rewrite the
	// array somebody may be walking, and would leave the dropped pointer
	// alive past the new length.
	siblings := r.byConsu[rt.consumerID]
	kept := make([]*Subscription, 0, len(siblings))
	for _, s := range siblings {
		if s.id != subID {
			kept = append(kept, s)
		}
	}
	if len(kept) == 0 {
		delete(r.byConsu, rt.consumerID)
		return
	}
	r.byConsu[rt.consumerID] = kept
	r.rebuild(rt.consumerID, kept)
}

// rebuild re-points every sibling route of a consumer at the current slice.
// Caller holds the write lock.
func (r *registry) rebuild(consumerID uint32, siblings []*Subscription) {
	fanout := false
	if len(siblings) > 0 {
		if rt := r.bySub[siblings[0].id]; rt != nil {
			fanout = rt.fanout
		}
	}
	for i, s := range siblings {
		r.bySub[s.id] = &route{
			consumerID: consumerID,
			fanout:     fanout,
			idx:        i,
			slot:       s.slot,
			subs:       siblings,
		}
	}
}

// lookup resolves a delivered sub id. Caller holds the lock.
func (r *registry) lookup(subID uint32) *route { return r.bySub[subID] }
