package arbitro

import (
	"context"
	"errors"
	"slices"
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

// What is held is over half the limit, where the client stops reading, and
// under the limit, up to where it reads for a reply.
func TestARequestIsAnsweredWithHalfTheLimitUnread(t *testing.T) {
	c, s := newFakeBroker(t).connect(WithMaxBufferedBytes(4 << 20))
	unread := mustSubscribe(t, c, "unread")
	mustSubscribe(t, c, "hungry") // the reader goes on for this one, up to half
	overfill(s, unread)
	for seq := uint64(1); seq <= 3; seq++ {
		s.deliver(unread, seq, make([]byte, 1<<20))
	}
	time.Sleep(100 * time.Millisecond)
	within(t, "a request with half the limit unread", func() {
		if err := c.Publish(context.Background(), "s", "s.x", nil); err != nil {
			t.Errorf("publish: %v", err)
		}
	})
}

// The reply is a message, and comes behind those that nobody takes.
func TestACallIsAnsweredWithHalfTheLimitUnread(t *testing.T) {
	c, s := newFakeBroker(t).connect(WithMaxBufferedBytes(4 << 20))
	svc, err := c.Service("s").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	mine := svc.replies.prefix
	all := c.subs.all()
	replies := all[slices.IndexFunc(all, func(s *Subscription) bool { return string(s.filters[0]) == mine+">" })]
	unread := mustSubscribe(t, c, "unread")
	answered := make(chan error, 1)
	go func() {
		_, err := svc.Request(context.Background(), "other", "work", nil, patience)
		answered <- err
	}()
	s.next(t, isAction(proto.ActionPublishWithReply))
	go func() {
		overfill(s, unread)
		for seq := uint64(1); seq <= 3; seq++ {
			s.deliver(unread, seq, make([]byte, 1<<20))
		}
		s.deliverOn(mine+"1", replies, 1, []byte("done"))
	}()
	if err := <-answered; err != nil {
		t.Error(err)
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

func TestABatchIsWhatIsThere(t *testing.T) {
	c, s := newFakeBroker(t).connect()
	sub, into := mustSubscribe(t, c, "w"), make([]*Msg, 3)
	takes := func(want int, wrong error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		if n, err := sub.RecvBatch(ctx, into); n != want || !errors.Is(err, wrong) {
			t.Fatalf("took %d %v, want %d %v", n, err, want, wrong)
		}
	}
	takes(0, context.DeadlineExceeded)
	for seq := range uint64(5) {
		s.deliver(sub, seq+1, nil)
	}
	for late := time.Now().Add(patience); len(sub.ch) < 5 && time.Now().Before(late); {
		time.Sleep(time.Millisecond)
	}
	takes(3, nil)
	if into[0].Seq() != 1 || into[2].Seq() != 3 {
		t.Errorf("not in order: %d and %d", into[0].Seq(), into[2].Seq())
	}
	takes(2, nil)
	sub.Close()
	takes(0, ErrClosed)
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
	for i := 0; i < 1024; i++ {
		_ = s.conn.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
		if s.deliver(sub, uint64(subChanCap+1+i), payload) != nil {
			return
		}
	}
	t.Fatal("the client took 64 MiB that nobody asked for")
}
