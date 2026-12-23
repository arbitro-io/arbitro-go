//go:build integration

package tests

import (
	"testing"

	"github.com/arbitro-io/arbitro-go"
)

func TestDeliverNewSkipsHistorical(t *testing.T) {
	c := connectT(t)
	stream := newStream(t, c, "dnew")
	for range 10 {
		check(t, c.Publish(ctx, stream, stream+".x", []byte("historical")))
	}
	sub, err := c.Subscribe(ctx, stream, arbitro.ConsumerConfig{
		Name: "dnew", AckPolicy: arbitro.AckExplicit, DeliverPolicy: arbitro.DeliverNew,
	})
	check(t, err)
	check(t, c.Publish(ctx, stream, stream+".x", []byte("new")))
	works(t, sub, "new")
}
