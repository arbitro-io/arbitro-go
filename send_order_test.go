package arbitro

import (
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// settled is what one Ack, Nack, BatchAck or BatchNack frame says.
type settled struct {
	seq     uint64
	delayMs uint32
}

func settledIn(f fakeFrame) (out []settled) {
	switch f.hdr.Action {
	case proto.ActionAck, proto.ActionNack:
		return []settled{{seq: binary.LittleEndian.Uint64(f.body[8:])}}
	case proto.ActionBatchAck, proto.ActionBatchNack:
		for e := f.body[8:]; len(e) >= 16; e = e[16:] {
			out = append(out, settled{binary.LittleEndian.Uint64(e), binary.LittleEndian.Uint32(e[12:])})
		}
	}
	return out
}

func take(t *testing.T, s *fakeSession, sub *Subscription, n int) []*Msg {
	t.Helper()
	msgs := make([]*Msg, 0, n)
	for seq := uint64(1); seq <= uint64(n); seq++ {
		s.deliver(sub, seq, nil)
		msgs = append(msgs, recv(t, sub))
	}
	return msgs
}

// An Unsubscribe gives back what was not acked before it.
func TestAcksLeaveBeforeTheUnsubscribeThatFollows(t *testing.T) {
	c, s := newFakeBroker(t).connect()
	sub := mustSubscribe(t, c, "w")
	const n = 1000
	for _, m := range take(t, s, sub, n) {
		m.Ack()
	}
	sub.Close()

	acked := 0
	for {
		f := s.next(t, isAction(proto.ActionAck, proto.ActionBatchAck, proto.ActionUnsubscribe))
		if f.hdr.Action == proto.ActionUnsubscribe {
			break
		}
		acked += len(settledIn(*f))
	}
	if acked != n {
		t.Fatalf("%d of %d acks left before the Unsubscribe", acked, n)
	}
}

func TestOneUnsubscribeNamesOneSubscription(t *testing.T) {
	c, s := newFakeBroker(t).connect()
	sub := mustSubscribe(t, c, "w")
	sub.Close()
	f := s.next(t, isAction(proto.ActionUnsubscribe))
	want := fmt.Sprintf(`{"consumer_id":%d,"subscription_id":%d}`, sub.consumerID, sub.id)
	if got := string(f.body); got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

// Everything is settled while the broker does not read. Nothing may be lost,
// and a delay belongs to its own message.
func TestABurstOfAcksAndNacksArrivesWhole(t *testing.T) {
	c, s := newFakeBroker(t).connect(WithWriteQueue(16, 0))
	sub := mustSubscribe(t, c, "w")
	const n = 100_000
	s.reading.Lock()
	for seq := uint64(1); seq <= n; seq++ {
		m := &Msg{client: c, consumerID: sub.consumerID, subID: sub.id, seq: seq}
		switch seq % 3 {
		case 0:
			m.Ack()
		case 1:
			m.Nack()
		default:
			m.NackDelay(time.Duration(seq) * time.Millisecond)
		}
	}
	s.reading.Unlock()

	got := make(map[uint64]int, n)
	for len(got) < n {
		f := s.next(t, isAction(proto.ActionAck, proto.ActionBatchAck, proto.ActionNack, proto.ActionBatchNack))
		isAck := f.hdr.Action == proto.ActionAck || f.hdr.Action == proto.ActionBatchAck
		for _, e := range settledIn(*f) {
			got[e.seq]++
			if isAck != (e.seq%3 == 0) || (e.seq%3 == 2) != (uint64(e.delayMs) == e.seq) {
				t.Fatalf("message %d: ack=%v delay=%d", e.seq, isAck, e.delayMs)
			}
		}
	}
	for seq, times := range got {
		if times != 1 {
			t.Fatalf("message %d was settled %d times", seq, times)
		}
	}
}

func TestPublishesAndAcksLeaveInTheOrderOfTheCalls(t *testing.T) {
	c, s := newFakeBroker(t).connect()
	sub := mustSubscribe(t, c, "w")
	msgs := take(t, s, sub, 200)
	for _, m := range msgs {
		if err := c.PublishAsync("s", "s.made", binary.LittleEndian.AppendUint64(nil, m.Seq())); err != nil {
			t.Fatal(err)
		}
		m.Ack()
	}

	var made, acked uint64
	for acked < uint64(len(msgs)) {
		f := s.next(t, isAction(proto.ActionPublish, proto.ActionAck, proto.ActionBatchAck))
		if f.hdr.Action == proto.ActionPublish {
			made = binary.LittleEndian.Uint64(f.body[len(f.body)-8:])
			if acked != made-1 {
				t.Fatalf("publish %d left when %d was the last ack", made, acked)
			}
		}
		for _, e := range settledIn(*f) {
			if acked = e.seq; made < acked {
				t.Fatalf("the ack of %d left before what was published because of it", acked)
			}
		}
	}
}
