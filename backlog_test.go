package arbitro

import (
	"context"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

func mustSubscribe(t *testing.T, c *Client, name string, opts ...SubscribeOption) *Subscription {
	t.Helper()
	sub, err := c.Subscribe(context.Background(), "s", ConsumerConfig{Name: name, AckPolicy: AckExplicit}, opts...)
	if err != nil {
		t.Fatalf("subscribe %s: %v", name, err)
	}
	return sub
}

// overfill delivers more than one subscription holds.
func overfill(s *fakeSession, sub *Subscription) {
	for seq := uint64(1); seq <= subChanCap+100; seq++ {
		s.deliver(sub, seq, []byte("x"))
	}
}

func recv(t *testing.T, sub *Subscription) *Msg {
	t.Helper()
	select {
	case m, ok := <-sub.Messages():
		if !ok {
			t.Fatal("the subscription ended")
		}
		return m
	case <-time.After(patience):
		t.Fatal("no message came")
		return nil
	}
}

func TestAFullSubscriptionDoesNotStopTheConnection(t *testing.T) {
	c, s := newFakeBroker(t).connect()
	full, other := mustSubscribe(t, c, "full"), mustSubscribe(t, c, "other")
	go func() {
		overfill(s, full)
		s.deliver(other, 1, []byte("for the other one"))
	}()

	if got := string(recv(t, other).Data()); got != "for the other one" {
		t.Fatalf("got %q", got)
	}
	within(t, "a request while a subscription is full", func() {
		if err := c.Publish(context.Background(), "s", "s.x", nil); err != nil {
			t.Errorf("publish: %v", err)
		}
	})
	for seq := uint64(1); seq <= subChanCap+100; seq++ {
		if m := recv(t, full); m.Seq() != seq {
			t.Fatalf("message %d came as %d", seq, m.Seq())
		}
	}
}

// The broker serves the backlog of a stream before the reply to Subscribe.
func TestSubscribeReturnsWithABacklogInFrontOfTheReply(t *testing.T) {
	b := newFakeBroker(t)
	b.on(proto.ActionSubscribe, func(s *fakeSession, f fakeFrame) {
		overfill(s, &Subscription{id: 1, consumerID: uint32(1)})
		s.ok(f, 0)
	})
	c, _ := b.connect()
	within(t, "subscribe", func() {
		if _, err := c.Subscribe(context.Background(), "s", ConsumerConfig{Name: "w"}); err != nil {
			t.Errorf("subscribe: %v", err)
		}
	})
}

func TestTheBrokersPingIsAnswered(t *testing.T) {
	c, s := newFakeBroker(t).connect()
	busy := make(chan struct{})
	defer close(busy)
	sub := mustSubscribe(t, c, "w", WithHandler(func(*Msg) { <-busy }))
	s.deliver(sub, 1, nil)
	s.send(proto.Header{Action: proto.ActionPing, Seq: 77}, nil)
	if f := s.next(t, isAction(proto.ActionPong)); f == nil || f.hdr.Seq != 77 {
		t.Fatalf("got %v, want the Pong for 77", f)
	}
}

func TestAHandlerMayPublishAndWait(t *testing.T) {
	c, s := newFakeBroker(t).connect()
	published := make(chan error, 1)
	sub := mustSubscribe(t, c, "w", WithHandler(func(*Msg) {
		published <- c.Publish(context.Background(), "s", "s.y", nil)
	}))
	s.deliver(sub, 1, nil)
	within(t, "a publish from a handler", func() {
		if err := <-published; err != nil {
			t.Errorf("publish: %v", err)
		}
	})
}

// Nobody takes the messages and nobody waits for a reply: the rest has to
// stay with the broker.
func TestTheReaderStopsWhenNobodyTakesTheMessages(t *testing.T) {
	c, s := newFakeBroker(t).connect()
	sub := mustSubscribe(t, c, "w")
	for seq := uint64(1); seq <= subChanCap; seq++ {
		s.deliver(sub, seq, nil)
	}
	payload := make([]byte, 64<<10)
	_ = s.conn.SetWriteDeadline(time.Now().Add(time.Second))
	for i := 0; i < 1024; i++ {
		if s.deliver(sub, uint64(subChanCap+1+i), payload) != nil {
			return
		}
	}
	t.Fatal("the client took 64 MiB that nobody asked for")
}
