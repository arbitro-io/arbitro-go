package arbitro

import (
	"context"
	"crypto/tls"
	"errors"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

func isTimeout(err error) bool {
	c, ok := code(err)
	return ok && c == ErrCodeTimeout
}

func TestARequestNobodyAnswersTimesOut(t *testing.T) {
	b := newFakeBroker(t)
	c, _ := b.connect(WithTimeout(50 * time.Millisecond))
	b.on(proto.ActionGetStream, func(*fakeSession, fakeFrame) {})
	within(t, "a request without an answer", func() {
		if _, err := c.StreamExists(context.Background(), "s"); !isTimeout(err) {
			t.Errorf("got %v, want a timeout", err)
		}
	})
	if n := c.Metrics().PendingRequests; n != 0 {
		t.Errorf("%d requests are still pending", n)
	}
}

// The peer accepts the connection and says nothing.
func TestTheTLSHandshakeHasADeadline(t *testing.T) {
	b := newFakeBroker(t)
	insecure := WithTLS(&tls.Config{InsecureSkipVerify: true})
	for name, connect := range map[string]func() error{
		"of the option": func() error {
			_, err := Connect(context.Background(), b.addr, insecure, WithTimeout(50*time.Millisecond))
			return err
		},
		"of the caller": func() error {
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			_, err := Connect(ctx, b.addr, insecure, WithTimeout(time.Minute))
			return err
		},
	} {
		within(t, "the deadline "+name, func() {
			if err := connect(); err == nil {
				t.Errorf("%s: connected to a peer that said nothing", name)
			}
		})
	}
}

func TestABatchThatIsSplitWaitsForEveryFrame(t *testing.T) {
	b := newFakeBroker(t)
	c, _ := b.connect()
	frames := 0
	b.on(proto.ActionPublishBatch, func(s *fakeSession, f fakeFrame) {
		if frames++; frames == 3 {
			s.refuse(f, ErrCodeStreamFull)
			return
		}
		s.ok(f, uint64(frames))
	})
	entries := make([]BatchEntry, 2*publishBatchMax+1)
	for i := range entries {
		entries[i] = BatchEntry{Subject: "s.x"}
	}
	_, err := c.PublishBatch(context.Background(), "s", entries)
	var refused *ArbitroError
	if !errors.As(err, &refused) || refused.Code != ErrCodeStreamFull {
		t.Fatalf("got %v, the third frame was refused with 0x0203", err)
	}
}
