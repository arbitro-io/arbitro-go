package arbitro

import (
	"context"
	"testing"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

func TestARefusedSubscribeIsAnError(t *testing.T) {
	b := newFakeBroker(t)
	c, _ := b.connect()
	b.on(proto.ActionSubscribe, func(s *fakeSession, f fakeFrame) { s.refuse(f, ErrCodeInvalidSubscriptionFilter) })
	_, err := c.Subscribe(context.Background(), "s", ConsumerConfig{Name: "w"})
	if got, _ := code(err); got != ErrCodeInvalidSubscriptionFilter {
		t.Errorf("got %v", err)
	}
	if n := c.Metrics().ActiveSubs; n != 0 {
		t.Errorf("%d subscriptions are left", n)
	}
}

func TestDeletingAConsumerEndsItsSubscriptions(t *testing.T) {
	b := newFakeBroker(t)
	c, _ := b.connect()
	sub, other := mustSubscribe(t, c, "gone"), mustSubscribe(t, c, "stays")
	b.on(proto.ActionGetConsumer, func(s *fakeSession, f fakeFrame) { s.ok(f, uint64(sub.consumerID)) })
	if err := c.DeleteConsumer(context.Background(), "s", "gone"); err != nil {
		t.Fatal(err)
	}
	within(t, "the subscription of the deleted consumer", func() { <-sub.Messages() })
	select {
	case <-other.Messages():
		t.Error("another consumer's subscription ended too")
	default:
	}
}

// Closing used to close a channel the reader could still be writing to, and the
// delivery mode changed under it: run with -race.
func TestSubscriptionsComeAndGoWhileMessagesArrive(t *testing.T) {
	c, s := newFakeBroker(t).connect()
	stays := mustSubscribe(t, c, "w")
	stop := make(chan struct{})
	go func() {
		defer close(stop)
		for range 300 {
			mustSubscribe(t, c, "w").Close()
		}
	}()
	go func() {
		for range stays.Messages() {
		}
	}()
	for id := uint32(1); ; id = id%300 + 1 {
		select {
		case <-stop:
			return
		default:
			s.deliver(&Subscription{id: id, consumerID: stays.consumerID}, uint64(id), nil)
		}
	}
}
