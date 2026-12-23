//go:build integration

package tests

import (
	"context"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
	"github.com/arbitro-io/arbitro-go/internal/ackstore"
)

// What the ackstore forgets: every seq up to the broker's cursor, and nothing
// above it. The broker never delivers those again. Twin of the Rust client's
// tests/ackstore_connect_purge.rs.

const purgeTotal = 10

func openStore(t *testing.T, dir string) *ackstore.WAL {
	t.Helper()
	w, err := ackstore.OpenWAL(ackstore.Config{Dir: dir})
	if err != nil {
		t.Fatalf("open the store: %v", err)
	}
	t.Cleanup(func() { w.Close() })
	return w
}

// purgeSession connects with the store in dir and subscribes the one consumer.
func purgeSession(t *testing.T, stream, dir string) (*arbitro.Client, *ackstore.WAL, *arbitro.Subscription) {
	t.Helper()
	ctx, w := context.Background(), openStore(t, dir)
	c, err := arbitro.Connect(ctx, brokerAddr(), arbitro.WithAckStore(w))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	if _, err := c.UpsertStream(ctx, stream, arbitro.StreamConfig{SubjectFilter: stream + ".>"}); err != nil {
		t.Fatalf("stream: %v", err)
	}
	sub, err := c.QueueSubscribe(ctx, stream, arbitro.QueueOptions{Group: "worker"})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	return c, w, sub
}

// work publishes and acks, and returns the seqs: a stream that got the place of
// a deleted one does not start at 1.
func work(t *testing.T, c *arbitro.Client, stream string, sub *arbitro.Subscription) (seqs []uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for range purgeTotal {
		if err := c.Publish(ctx, stream, stream+".job", nil); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}
	msgs, err := sub.Fetch(ctx, purgeTotal)
	if err != nil {
		t.Fatalf("%d of %d messages came: %v", len(msgs), purgeTotal, err)
	}
	for _, m := range msgs {
		m.Ack()
		seqs = append(seqs, m.Seq())
	}
	return seqs
}

// remembers waits until the store holds want seqs, and returns what it holds.
func remembers(t *testing.T, w *ackstore.WAL, stream string, want int) ackstore.SlotInfo {
	t.Helper()
	late := time.Now().Add(5 * time.Second)
	for {
		info, _ := w.SlotInfoByName(stream, "worker")
		if info.Live == want {
			return info
		}
		if time.Now().After(late) {
			t.Fatalf("%d seqs instead of %d", info.Live, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestTheStoreForgetsWhileTheConnectionLasts(t *testing.T) {
	stream := uniqueName("ackstore-forget")
	c, w, sub := purgeSession(t, stream, t.TempDir())
	work(t, c, stream, sub)
	remembers(t, w, stream, 0)
	c.DeleteStream(context.Background(), stream)
}

// A session that died before the broker told it anything leaves its seqs.
func TestAckStoreConnectPurge(t *testing.T) {
	stream, dir := uniqueName("ackstore-purge"), t.TempDir()
	c, _, sub := purgeSession(t, stream, dir)
	seqs := work(t, c, stream, sub)
	if err := c.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	lost := seqs[len(seqs)-1] + 10_000 // an ack that the broker never got
	left := openStore(t, dir)
	slot, err := left.Slot(stream, "worker")
	if err != nil {
		t.Fatal(err)
	}
	for _, seq := range append(seqs, lost) {
		if err := slot.Record(seq); err != nil {
			t.Fatal(err)
		}
	}
	if live := slot.Info().Live; live != purgeTotal+1 {
		t.Fatalf("%d seqs were planted", live)
	}
	if err := left.Close(); err != nil {
		t.Fatal(err)
	}

	c, w, _ := purgeSession(t, stream, dir)
	if info := remembers(t, w, stream, 1); info.MinSeq != lost {
		t.Fatalf("the seq above the cursor is %d, want %d", info.MinSeq, lost)
	}
	c.DeleteStream(context.Background(), stream)
}
