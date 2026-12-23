//go:build integration

package tests

import (
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

func TestIdempotencyDedup(t *testing.T) {
	c, stream := connectT(t), uniqueName("idemp")
	_, err := c.CreateStream(ctx, stream, arbitro.StreamConfig{
		SubjectFilter: stream + ".>", IdempotencyWindow: 5 * time.Second,
	})
	check(t, err)
	defer c.DeleteStream(ctx, stream)
	sub := queueOf(t, c, stream)

	check(t, c.Publish(ctx, stream, stream+".x", []byte("first"), arbitro.WithMsgID("a")))
	if err := c.Publish(ctx, stream, stream+".x", []byte("again"), arbitro.WithMsgID("a")); !arbitro.IsDuplicate(err) {
		t.Errorf("the same id again: %v", err)
	}
	check(t, c.Publish(ctx, stream, stream+".x", []byte("other"), arbitro.WithMsgID("b")))
	works(t, sub, "first", "other")
}
