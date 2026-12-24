package arbitro

import "testing"

// The routing registry, without a broker.
//
// The Rust client is the contract: arbitro-client-tokio's
// state/subscriptions.rs. Both cases below are ports of what it already
// guarantees and Go did not.

// TestMatcherAgreesWithRust pins subject matching case by case against
// Matcher::new + subject_matches in the Rust client.
func TestMatcherAgreesWithRust(t *testing.T) {
	cases := []struct {
		filter, subject string
		want            bool
	}{
		{"", "anything", true},
		{">", "a.b.c", true},
		{"orders.created", "orders.created", true},
		{"orders.created", "orders.updated", false},
		{"orders.*", "orders.created", true},
		{"orders.*", "orders.a.b", false},
		{"orders.*", "payments.created", false},
		{"orders.>", "orders.a.b", true},
		// `>` is one or MORE. This is the case Go used to get wrong: it
		// returned true before checking a token was left, so a sibling
		// filtered on `orders.>` collected the bare `orders` too.
		{"orders.>", "orders", false},
		{"a.*.c", "a.b.c", true},
		{"a.*.c", "a.b.d", false},
	}
	for _, c := range cases {
		m := newMatcher([]byte(c.filter))
		if got := m.accepts([]byte(c.subject)); got != c.want {
			t.Errorf("filter %q vs subject %q: got %v, want %v", c.filter, c.subject, got, c.want)
		}
	}
}

// The last sibling takes the place of the one that goes, and is still found.
func TestRemovingOneSubscriptionLeavesTheOthers(t *testing.T) {
	r := newRegistry()
	for id := uint32(1); id <= 4; id++ {
		r.register(&Subscription{id: id, consumerID: 7})
	}
	r.setFanout(7, true)
	held := r.consumerSubs(7)

	r.remove(2)
	r.remove(2)
	if r.lookup(2) != nil {
		t.Error("the removed subscription still resolves")
	}
	for _, id := range []uint32{1, 3, 4} {
		rt := r.lookup(id)
		if rt == nil || rt.subs[rt.idx].id != id || !rt.fanout || len(rt.subs) != 3 {
			t.Errorf("subscription %d resolves to %+v", id, rt)
		}
	}
	for i, sub := range held {
		if sub.id != uint32(i+1) {
			t.Errorf("what consumerSubs gave changed: %d is at %d", sub.id, i)
		}
	}
	for _, id := range []uint32{1, 3, 4} {
		r.remove(id)
	}
	if len(r.bySub) != 0 || len(r.byConsu) != 0 {
		t.Errorf("%d subscriptions and %d consumers left behind", len(r.bySub), len(r.byConsu))
	}
}
