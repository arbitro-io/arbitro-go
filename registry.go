package arbitro

import (
	"sync"
	"sync/atomic"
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

// siblings are the subscriptions of one consumer on this connection.
type siblings struct {
	consumerID uint32
	fanout     bool
	subs       []*Subscription
}

// route is what a delivered sub id resolves to: the siblings it is one of, and
// its own position there — the queue-mode target, resolved without searching.
type route struct {
	*siblings
	idx int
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
	byConsu map[uint32]*siblings

	// behind is how many subscriptions hold more than their channel does.
	behind atomic.Int64
}

func newRegistry() *registry {
	return &registry{
		bySub:   make(map[uint32]*route),
		byConsu: make(map[uint32]*siblings),
	}
}

func (r *registry) register(sub *Subscription) {
	r.mu.Lock()
	defer r.mu.Unlock()

	of := r.byConsu[sub.consumerID]
	if of == nil {
		of = &siblings{consumerID: sub.consumerID}
		r.byConsu[sub.consumerID] = of
	}
	r.bySub[sub.id] = &route{siblings: of, idx: len(of.subs)}
	of.subs = append(of.subs, sub)
}

// setFanout flips the delivery mode for every subscription of a consumer.
// The broker reports it on the Subscribe reply, after the routes exist.
func (r *registry) setFanout(consumerID uint32, fanout bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if of := r.byConsu[consumerID]; of != nil {
		of.fanout = fanout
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
	last := len(rt.subs) - 1
	moved := rt.subs[last]
	rt.subs[rt.idx], rt.subs[last] = moved, nil
	rt.siblings.subs = rt.subs[:last]
	r.bySub[moved.id].idx = rt.idx
	delete(r.bySub, subID)
	if last == 0 {
		delete(r.byConsu, rt.consumerID)
	}
}

// lookup resolves a delivered sub id. Caller holds the lock.
func (r *registry) lookup(subID uint32) *route { return r.bySub[subID] }
