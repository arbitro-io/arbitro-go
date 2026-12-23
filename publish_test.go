package arbitro

import (
	"context"
	"encoding/binary"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// The id of an unknown stream was sent as zero, and the call said nil.
func TestAPublishToAnUnknownStreamIsAnError(t *testing.T) {
	c, _ := newFakeBroker(t).connect()
	batch := []BatchEntry{{Subject: "s.x"}}
	for name, publish := range map[string]func() error{
		"PublishAsync":        func() error { return c.PublishAsync("never", "s.x", nil) },
		"Stream.PublishAsync": func() error { return c.Stream("never").PublishAsync("s.x", nil) },
		"PublishBatchAsync":   func() error { return c.PublishBatchAsync("never", batch) },
	} {
		if err := publish(); !IsNotFound(err) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// Lengths travel as u16. A longer one was cut, and the rest of the subject
// became the message.
func TestWhatDoesNotFitIsRefused(t *testing.T) {
	c, _ := newFakeBroker(t).connect()
	ctx, long := context.Background(), strings.Repeat("x", 70_000)
	for name, publish := range map[string]func() error{
		"Publish":              func() error { return c.Publish(ctx, "s", long, nil) },
		"PublishFireAndForget": func() error { return c.PublishFireAndForget(1, long, nil) },
		"a message id":         func() error { return c.Publish(ctx, "s", "s.x", nil, WithMsgID(long)) },
		"PublishBatch": func() error {
			_, err := c.PublishBatch(ctx, "s", []BatchEntry{{Subject: "s.x"}, {Subject: long}})
			return err
		},
	} {
		if got, _ := code(publish()); got != ErrCodeInvalidLength {
			t.Errorf("%s: code 0x%04x", name, got)
		}
	}
}

// A stream that was deleted and created again has another id.
func TestAStreamThatWasCreatedAgainIsFoundAgain(t *testing.T) {
	b := newFakeBroker(t)
	c, s := b.connect()
	var id atomic.Uint64
	id.Store(1)
	b.on(proto.ActionGetStream, func(s *fakeSession, f fakeFrame) { s.ok(f, id.Load()) })
	b.on(proto.ActionPublish, func(s *fakeSession, f fakeFrame) {
		switch {
		case f.hdr.Flags&proto.FlagAckReq == 0:
		case uint64(binary.LittleEndian.Uint32(f.body)) == id.Load():
			s.ok(f, 1)
		default:
			s.refuse(f, ErrCodeStreamNotFound)
		}
	})
	ctx, handle := context.Background(), c.Stream("s")
	if err := handle.Publish(ctx, "s.x", nil); err != nil {
		t.Fatal(err)
	}
	id.Store(2) // by somebody else
	if err := handle.Publish(ctx, "s.x", nil); !IsNotFound(err) {
		t.Fatalf("the old id got %v", err)
	}
	if err := handle.Publish(ctx, "s.x", nil); err != nil {
		t.Errorf("the next publish: %v", err)
	}
	if err := handle.PublishAsync("s.last", nil); err != nil {
		t.Fatal(err)
	}
	f := s.next(t, func(f fakeFrame) bool { return f.hdr.Action == proto.ActionPublish && f.hdr.Flags == 0 })
	if got := binary.LittleEndian.Uint32(f.body); got != 2 {
		t.Errorf("the handle published to stream %d", got)
	}
}
