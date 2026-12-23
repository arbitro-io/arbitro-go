//go:build integration

package tests

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

// Mirrors the Rust e2e suite for QueueSubscribe. These run against a real
// broker; compiling is not evidence that a queue distributes anything.

// drainQueue collects up to want messages, acking each, giving up after budget.
func drainQueue(sub *arbitro.Subscription, want int, budget time.Duration) [][]byte {
	deadline := time.After(budget)
	got := make([][]byte, 0, want)
	for len(got) < want {
		select {
		case msg := <-sub.Messages():
			data := append([]byte(nil), msg.Data()...)
			got = append(got, data)
			msg.Ack()
		case <-deadline:
			return got
		}
	}
	return got
}

// Same group from three connections: every message lands on exactly one
// worker. A duplicate means queue dedup broke; a shortfall means loss.
func TestQueueSubscribeLoadBalances(t *testing.T) {
	admin := connectT(t)
	stream := newStream(t, admin, "qs-lb")

	const total = 30
	jobs := newCalls()
	for i := range 3 {
		worker := connectT(t)
		sub, err := worker.QueueSubscribe(ctx, stream, arbitro.QueueOptions{
			Group:  "workers",
			Filter: stream + ".>",
		})
		if err != nil {
			t.Fatalf("worker %d join: %v", i, err)
		}
		go func() {
			for m := range sub.Messages() {
				jobs.add(string(m.Data()))
				m.Ack()
			}
		}()
	}

	for i := range total {
		check(t, admin.Publish(ctx, stream, stream+".job", []byte(strconv.Itoa(i))))
	}
	jobs.reach(t, total)
	aMoment() // for one that comes twice
	got := jobs.list()
	slices.Sort(got)
	if n := len(slices.Compact(slices.Clone(got))); n != total || len(got) != total {
		t.Fatalf("%d messages came, %d different ones, want %d: %q", len(got), n, total, got)
	}
}

// One durable consumer per queue NAME, counted against the broker's own
// ListConsumers -- not per subscription and not per connection.
func TestQueueSubscribeOneConsumerPerQueueName(t *testing.T) {
	admin := connectT(t)
	ctx := context.Background()
	stream := newStream(t, admin, "qs-count")

	countConsumers := func() int {
		list, err := admin.ListConsumers(ctx, stream)
		if err != nil {
			t.Fatalf("list consumers: %v", err)
		}
		return len(list)
	}

	if n := countConsumers(); n != 0 {
		t.Fatalf("expected no consumers before any join, got %d", n)
	}

	for i := 0; i < 3; i++ {
		worker := connectT(t)
		sub, err := worker.QueueSubscribe(ctx, stream, arbitro.QueueOptions{Group: "workers"})
		if err != nil {
			t.Fatalf("worker %d join: %v", i, err)
		}
		defer sub.Close()
	}
	if n := countConsumers(); n != 1 {
		t.Fatalf("3 workers on one queue name must share ONE consumer, got %d "+
			"(a consumer per subscription would report 3)", n)
	}

	other := connectT(t)
	subB, err := other.QueueSubscribe(ctx, stream, arbitro.QueueOptions{Group: "audit"})
	if err != nil {
		t.Fatalf("audit join: %v", err)
	}
	defer subB.Close()
	if n := countConsumers(); n != 2 {
		t.Fatalf("a distinct queue name must add exactly one consumer, got %d", n)
	}

	rejoin := connectT(t)
	subC, err := rejoin.QueueSubscribe(ctx, stream, arbitro.QueueOptions{Group: "workers"})
	if err != nil {
		t.Fatalf("rejoin: %v", err)
	}
	defer subC.Close()
	if n := countConsumers(); n != 2 {
		t.Fatalf("re-joining an existing queue must not create a consumer, got %d", n)
	}
}

// A different Group is an independent durable queue: each gets its own full
// copy of the stream.
func TestQueueSubscribeDistinctGroupsAreIndependent(t *testing.T) {
	admin := connectT(t)
	ctx := context.Background()
	stream := newStream(t, admin, "qs-indep")

	billing := connectT(t)
	subA, err := billing.QueueSubscribe(ctx, stream, arbitro.QueueOptions{Group: "billing"})
	if err != nil {
		t.Fatalf("billing join: %v", err)
	}
	defer subA.Close()

	audit := connectT(t)
	subB, err := audit.QueueSubscribe(ctx, stream, arbitro.QueueOptions{Group: "audit"})
	if err != nil {
		t.Fatalf("audit join: %v", err)
	}
	defer subB.Close()

	const n = 5
	for i := 0; i < n; i++ {
		if err := admin.Publish(ctx, stream, stream+".evt", []byte{byte(i)}); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}

	gotA := drainQueue(subA, n, 5*time.Second)
	gotB := drainQueue(subB, n, 5*time.Second)
	if len(gotA) != n {
		t.Fatalf("queue 'billing' must get its own full copy of %d, got %d", n, len(gotA))
	}
	if len(gotB) != n {
		t.Fatalf("queue 'audit' must get its own full copy of %d, got %d "+
			"(a distinct group is an INDEPENDENT queue, not a member of the same one)", n, len(gotB))
	}
}

// An empty Group falls back to the stream name, so the zero value of
// QueueOptions is a usable queue.
func TestQueueSubscribeGroupDefaultsToStreamName(t *testing.T) {
	admin := connectT(t)
	ctx := context.Background()
	stream := newStream(t, admin, "qs-default")

	worker := connectT(t)
	sub, err := worker.QueueSubscribe(ctx, stream, arbitro.QueueOptions{})
	if err != nil {
		t.Fatalf("join with zero-value options: %v", err)
	}
	defer sub.Close()

	list, err := admin.ListConsumers(ctx, stream)
	if err != nil {
		t.Fatalf("list consumers: %v", err)
	}
	if len(list) != 1 {
		t.Fatalf("expected exactly one consumer, got %d", len(list))
	}
	// ListConsumers carries ids, not names, so resolve the name directly:
	// looking it up AS the stream name is what proves the fallback happened.
	info, err := admin.ConsumerInfo(ctx, stream, stream)
	if err != nil {
		t.Fatalf("an empty Group must create a consumer named after the stream "+
			"%q, but looking it up by that name failed: %v", stream, err)
	}
	if info.Name != stream {
		t.Fatalf("consumer name %q, want the stream name %q", info.Name, stream)
	}

	if err := admin.Publish(ctx, stream, stream+".job", []byte("x")); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if got := drainQueue(sub, 1, 5*time.Second); len(got) != 1 {
		t.Fatal("the default-group queue must actually deliver")
	}
}

// A job the worker never acked must come back. This is the half of
// at-least-once that separates a queue from fire-and-forget.
func TestQueueSubscribeRedeliversUnackedJob(t *testing.T) {
	admin := connectT(t)
	ctx := context.Background()
	stream := newStream(t, admin, "qs-redeliver")

	worker := connectT(t)
	sub, err := worker.QueueSubscribe(ctx, stream, arbitro.QueueOptions{Group: "workers"})
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	defer sub.Close()

	if err := admin.Publish(ctx, stream, stream+".job", []byte("job-1")); err != nil {
		t.Fatalf("publish: %v", err)
	}

	select {
	case msg := <-sub.Messages():
		if string(msg.Data()) != "job-1" {
			t.Fatalf("first delivery: got %q", msg.Data())
		}
		msg.Nack()
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for first delivery")
	}

	select {
	case msg := <-sub.Messages():
		if string(msg.Data()) != "job-1" {
			t.Fatalf("redelivery: got %q, want the same job", msg.Data())
		}
		msg.Ack()
	case <-time.After(8 * time.Second):
		t.Fatal("a nacked job MUST be redelivered -- without this the queue " +
			"silently loses work whenever a worker fails")
	}
}
