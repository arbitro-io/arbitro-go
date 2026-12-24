package arbitro

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// batchOf is the subscriptions that a SubscribeBatch asks for.
func batchOf(f fakeFrame) (ids []uint32) {
	var asked struct {
		Entries []struct {
			SubscriptionID uint32 `json:"subscription_id"`
		}
	}
	if f.hdr.Action == proto.ActionSubscribeBatch {
		_ = json.Unmarshal(f.body, &asked)
	}
	for _, e := range asked.Entries {
		ids = append(ids, e.SubscriptionID)
	}
	return ids
}

// The broker forgets all of it with the connection, and it has to be back
// before anything else leaves, however long the broker takes to answer.
func TestEverySubscriptionAndCronIsReopenedAfterAReconnect(t *testing.T) {
	b := newFakeBroker(t)
	c, s := b.connect(WithTimeout(200 * time.Millisecond))
	const n = replayBatch + 100
	missing := map[uint32]bool{}
	for i := 0; i < n; i++ {
		missing[mustSubscribe(t, c, fmt.Sprintf("w%d", i)).id] = true
	}
	crons := map[string]bool{}
	for i := 0; i < 3; i++ {
		name := fmt.Sprintf("cron%d", i)
		crons[name] = true
		if _, err := c.Cron(name).Every("* * * * *").Run(context.Background(), func(CronFire) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	b.on(proto.ActionSubscribeBatch, func(*fakeSession, fakeFrame) {})
	s.conn.Close()
	again := b.session()
	if err := c.PublishFireAndForget(1, "s.x", nil); err != nil {
		t.Fatalf("publish after the reconnect: %v", err)
	}
	again.next(t, func(f fakeFrame) bool {
		for _, id := range batchOf(f) {
			delete(missing, id)
		}
		var cron struct{ Name string }
		if f.hdr.Action == proto.ActionCreateCron && json.Unmarshal(f.body, &cron) == nil {
			delete(crons, cron.Name)
		}
		return f.hdr.Action == proto.ActionPublish
	})
	if len(missing) > 0 || len(crons) > 0 {
		t.Fatalf("%d of %d subscriptions and %d of 3 crons were not back before the next frame", len(missing), n, len(crons))
	}
}

func mustEnd(t *testing.T, sub *Subscription) {
	t.Helper()
	within(t, "the refused subscription", func() {
		if m, open := <-sub.Messages(); open {
			t.Errorf("got message %d", m.Seq())
		}
	})
}

// A subscription the broker refuses to reopen used to stay, would never get
// anything again, and nobody was told.
func TestOnlyTheSubscriptionRefusedAfterAReconnectEnds(t *testing.T) {
	b := newFakeBroker(t)
	c, s := b.connect()
	kept, refused := mustSubscribe(t, c, "kept"), mustSubscribe(t, c, "refused")
	b.on(proto.ActionSubscribeBatch, func(s *fakeSession, f fakeFrame) {
		answer, _ := json.Marshal(proto.SubscribeBatchReply{
			OK: 1, Errors: []proto.SubscribeReject{{SubscriptionID: refused.id, Code: ErrCodeConsumerNotFound}},
		})
		s.send(proto.Header{Action: proto.ActionRepSubscribeBatch, Seq: f.hdr.Seq}, answer)
	})
	s.conn.Close()
	mustEnd(t, refused)
	take(t, b.session(), kept, 1)
}

// The broker answers a batch with one error when it opens nothing of it.
func TestABatchRefusedAfterAReconnectEndsAllOfIt(t *testing.T) {
	b := newFakeBroker(t)
	c, s := b.connect()
	one, two := mustSubscribe(t, c, "one"), mustSubscribe(t, c, "two")
	b.on(proto.ActionSubscribeBatch, func(s *fakeSession, f fakeFrame) { s.refuse(f, ErrCodeConsumerNotFound) })
	s.conn.Close()
	mustEnd(t, one)
	mustEnd(t, two)
}

// A broker that stops says so with an error to no request, seq 0. It is not
// about any subscription, and all of them come back with the next broker.
func TestTheGoodbyeOfTheBrokerEndsNoSubscription(t *testing.T) {
	b := newFakeBroker(t)
	c, s := b.connect()
	sub := mustSubscribe(t, c, "w")
	s.refuse(fakeFrame{}, ErrCodeServerShuttingDown)
	s.conn.Close()
	take(t, b.session(), sub, 1)
}

func TestARequestInFlightEndsWithTheConnection(t *testing.T) {
	b := newFakeBroker(t)
	c, s := b.connect()
	if err := c.Publish(context.Background(), "s", "s.x", nil); err != nil {
		t.Fatal(err)
	}
	b.on(proto.ActionPublish, func(s *fakeSession, _ fakeFrame) { s.conn.Close() })
	within(t, "a request whose connection died", func() {
		if err := c.Publish(context.Background(), "s", "s.x", nil); err == nil {
			t.Error("the publish was never answered")
		}
	})
	s.conn.Close()
}

// The queue belongs to the client, not to the connection.
func TestAnAckOfALostConnectionLeavesOnTheNextOne(t *testing.T) {
	b := newFakeBroker(t)
	c, s := b.connect()
	sub := mustSubscribe(t, c, "w")
	msgs := take(t, s, sub, 3)
	// The error says that the client has noticed: until then an ack goes into
	// the dead socket, and the broker delivers its message again.
	b.on(proto.ActionPublish, func(*fakeSession, fakeFrame) { b.down() })
	if err := c.Publish(context.Background(), "s", "s.x", nil); err == nil {
		t.Fatal("the publish was never answered")
	}
	within(t, "acks while disconnected", func() {
		msgs[0].Ack()
		msgs[1].Nack()
	})
	b.up()
	again := b.session()
	msgs[2].Ack()

	want := map[uint64]bool{1: true, 2: true, 3: true}
	for len(want) > 0 {
		f := again.next(t, isAction(proto.ActionAck, proto.ActionBatchAck, proto.ActionNack, proto.ActionBatchNack))
		for _, e := range settledIn(*f) {
			delete(want, e.seq)
		}
	}
}
