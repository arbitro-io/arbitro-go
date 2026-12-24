package arbitro

import (
	"slices"

	"github.com/arbitro-io/arbitro-go/internal/ackstore"
)

// What the registry is asked outside the delivery path.

func (r *registry) len() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.bySub)
}

// hungry says whether somebody has room. The reader goes on while one does.
func (r *registry) hungry() bool {
	behind, all := r.behind.Load(), int64(r.len())
	return all == 0 || behind < all
}

// sub is the subscription with this id, or nil when it is over.
func (r *registry) sub(subID uint32) *Subscription {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if rt := r.lookup(subID); rt != nil {
		return rt.subs[rt.idx]
	}
	return nil
}

// consumerSubs is a copy of the siblings of a consumer.
func (r *registry) consumerSubs(consumerID uint32) []*Subscription {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if of := r.byConsu[consumerID]; of != nil {
		return slices.Clone(of.subs)
	}
	return nil
}

// slot is the dedup handle of the consumer. Siblings share it, so any of them
// covers the whole group.
func (s *siblings) slot() ackstore.SlotRef {
	for _, sub := range s.subs {
		if sub.slot != nil {
			return sub.slot
		}
	}
	return nil
}

func (r *registry) slotOf(consumerID uint32) ackstore.SlotRef {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if of := r.byConsu[consumerID]; of != nil {
		return of.slot()
	}
	return nil
}

// dedupConsumers are the consumers whose acks are remembered, each once: the
// cursor is a fact of the consumer, not of its subscriptions.
func (r *registry) dedupConsumers() []uint32 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []uint32
	for consumerID, of := range r.byConsu {
		if of.slot() != nil {
			out = append(out, consumerID)
		}
	}
	return out
}

// all is a copy, so that what is done to each may change the registry.
func (r *registry) all() []*Subscription {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*Subscription, 0, len(r.bySub))
	for _, of := range r.byConsu {
		out = append(out, of.subs...)
	}
	return out
}
