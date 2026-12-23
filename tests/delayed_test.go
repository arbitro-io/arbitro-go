//go:build integration

package tests

import (
	"testing"
	"time"
)

// The one with the shortest delay comes first, and none before its time.
func TestPublishDelayedDelivery(t *testing.T) {
	c := connectT(t)
	stream := newStream(t, c, "delayed")
	sub := queueOf(t, c, stream)
	start := time.Now()
	for _, delay := range []time.Duration{300, 100, 200, 0} {
		delay *= time.Millisecond
		check(t, c.PublishDelayed(ctx, stream, stream+".later", []byte(delay.String()), delay))
	}
	for _, delay := range []time.Duration{0, 100, 200, 300} {
		delay *= time.Millisecond
		works(t, sub, delay.String())
		if after := time.Since(start); after < delay {
			t.Errorf("the one of %v came after %v", delay, after)
		}
	}
}
