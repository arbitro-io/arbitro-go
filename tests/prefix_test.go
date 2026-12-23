//go:build integration

package tests

import (
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

// prefixedStream is a client with a prefix, and a stream for all below it.
func prefixedStream(t *testing.T) (c *arbitro.Client, stream string) {
	t.Helper()
	stream = uniqueName("tenant")
	c, err := arbitro.Connect(ctx, brokerAddr(), arbitro.WithPrefix(stream))
	check(t, err)
	t.Cleanup(func() { c.Close() })
	_, err = c.CreateStream(ctx, stream, arbitro.StreamConfig{SubjectFilter: stream + ".>"})
	check(t, err)
	return c, stream
}

func arrives(t *testing.T, sub *arbitro.Subscription, want string) {
	t.Helper()
	select {
	case m := <-sub.Messages():
		if string(m.Data()) != want {
			t.Errorf("got %q, want %q", m.Data(), want)
		}
	case <-time.After(time.Second):
		t.Errorf("%q did not come", want)
	}
}

func TestNoFilterIsEverythingForAClientWithAPrefix(t *testing.T) {
	c, stream := prefixedStream(t)
	plain, err := c.Subscribe(ctx, stream, arbitro.ConsumerConfig{Name: "plain", Fanout: true})
	check(t, err)
	queue, err := c.QueueSubscribe(ctx, stream, arbitro.QueueOptions{Group: "queue"})
	check(t, err)
	check(t, c.Publish(ctx, stream, "orders.new", []byte("x")))
	arrives(t, plain, "x")
	arrives(t, queue, "x")
}

func TestASubjectLimitCountsForAClientWithAPrefix(t *testing.T) {
	c, stream := prefixedStream(t)
	sub, err := c.Subscribe(ctx, stream, arbitro.ConsumerConfig{
		Name: "limited", Filter: "jobs.>", AckPolicy: arbitro.AckExplicit,
		MaxSubjectInflights: []arbitro.SubjectLimit{{Pattern: "jobs.>", Limit: 1}},
	})
	check(t, err)
	for _, job := range []string{"1", "2"} {
		check(t, c.Publish(ctx, stream, "jobs.a", []byte(job)))
	}
	arrives(t, sub, "1")
	select {
	case m := <-sub.Messages():
		t.Errorf("%q came before the ack of the first", m.Data())
	case <-time.After(200 * time.Millisecond):
	}
}
