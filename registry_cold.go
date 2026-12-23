package arbitro

import "github.com/arbitro-io/arbitro-go/internal/ackstore"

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

// consumerSubs returns the siblings of a consumer.
func (r *registry) consumerSubs(consumerID uint32) []*Subscription {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.byConsu[consumerID]
}

// slotOf is the dedup handle of a consumer. Siblings share it, so any of them
// covers the whole group.
func (r *registry) slotOf(consumerID uint32) ackstore.SlotRef {
	for _, sub := range r.consumerSubs(consumerID) {
		if sub.slot != nil {
			return sub.slot
		}
	}
	return nil
}

// dedupConsumers are the consumers whose acks are remembered, each once: the
// cursor is a fact of the consumer, not of its subscriptions.
func (r *registry) dedupConsumers() []uint32 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []uint32
	for consumerID, subs := range r.byConsu {
		for _, sub := range subs {
			if sub.slot != nil {
				out = append(out, consumerID)
				break
			}
		}
	}
	return out
}

// all is a copy, so that what is done to each may change the registry.
func (r *registry) all() []*Subscription {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*Subscription, 0, len(r.bySub))
	for _, subs := range r.byConsu {
		out = append(out, subs...)
	}
	return out
}
