//go:build integration

package tests

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

// Without the dedup store, which would hide a redelivery.
func plainClient(t *testing.T) *arbitro.Client {
	t.Helper()
	c, err := arbitro.Connect(context.Background(), brokerAddr(), arbitro.WithoutAckDedup())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func queueOf(t *testing.T, c *arbitro.Client, stream string) *arbitro.Subscription {
	t.Helper()
	sub, err := c.QueueSubscribe(context.Background(), stream, arbitro.QueueOptions{Group: "w", MaxInflight: burst})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	return sub
}

// fill publishes n messages without waiting for any, and closes: all of them
// have to be there after that.
func fill(t *testing.T, stream string, n int) {
	t.Helper()
	c := plainClient(t)
	s, err := c.CreateStream(context.Background(), stream, arbitro.StreamConfig{SubjectFilter: stream + ".>"})
	if err != nil {
		t.Fatalf("create stream: %v", err)
	}
	for i := 0; i < n; {
		switch err := s.PublishAsync(stream+".x", nil); {
		case err == nil:
			i++
		case !errors.Is(err, arbitro.ErrQueueFull):
			t.Fatal(err)
		default: // any publish that waits for the broker waits for room too
			if err := s.Publish(context.Background(), stream+".x", nil); err != nil {
				t.Fatal(err)
			}
			i++
		}
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

func ackAll(t *testing.T, sub *arbitro.Subscription, n int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	msgs, err := sub.Fetch(ctx, n)
	if err != nil {
		t.Fatalf("%d of %d messages came: %v", len(msgs), n, err)
	}
	for _, m := range msgs {
		m.Ack()
	}
}

// nothingLeft asks for a message, publishes one, and that one has to be the
// first to come.
func nothingLeft(t *testing.T, c *arbitro.Client, stream string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sub := queueOf(t, c, stream)
	if err := c.Publish(ctx, stream, stream+".x", []byte("new")); err != nil {
		t.Fatal(err)
	}
	msgs, err := sub.Fetch(ctx, 1)
	if err != nil || string(msgs[0].Data()) != "new" {
		t.Fatalf("something that was acked came again (or nothing at all: %v)", err)
	}
	c.DeleteStream(ctx, stream)
}

const burst = 20_000

func TestAcksBeforeCloseOfASubscriptionCount(t *testing.T) {
	stream := uniqueName("acked-sub")
	fill(t, stream, burst)
	c := plainClient(t)
	sub := queueOf(t, c, stream)
	ackAll(t, sub, burst)
	sub.Close()
	nothingLeft(t, c, stream)
}

func TestAckSyncSaysWhetherTheBrokerTookIt(t *testing.T) {
	c := plainClient(t)
	stream := newStream(t, connectT(t), "ack-sync")
	sub := queueOf(t, c, stream)
	check(t, c.Publish(ctx, stream, stream+".x", []byte("one")))
	msg := arrives(t, sub, "one")
	// A Msg remembers that it was acked. Only a copy asks the broker again.
	again, late := *msg, *msg
	for i, m := range []*arbitro.Msg{msg, msg, &again} {
		took, err := m.AckSync(ctx)
		check(t, err)
		if want := i == 0; took != want {
			t.Fatalf("call %d: the broker took it: %v, want %v", i, took, want)
		}
	}
	c.Close()
	if _, err := late.AckSync(ctx); !errors.Is(err, arbitro.ErrClosed) {
		t.Fatalf("nobody is there to answer: %v", err)
	}
}

func TestAcksBeforeCloseOfAClientCount(t *testing.T) {
	stream := uniqueName("acked-client")
	fill(t, stream, burst)
	c := plainClient(t)
	ackAll(t, queueOf(t, c, stream), burst)
	c.Close()
	nothingLeft(t, plainClient(t), stream)
}
