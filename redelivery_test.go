package arbitro

import (
	"testing"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// threeAcks waits until seqs 1 to 3 are acked on this connection.
func threeAcks(t *testing.T, s *fakeSession) {
	t.Helper()
	for acked := map[uint64]bool{}; len(acked) < 3; {
		f := s.next(t, isAction(proto.ActionAck, proto.ActionBatchAck))
		if f == nil {
			t.Fatalf("the connection ended after the acks %v", acked)
		}
		for _, a := range settledIn(*f) {
			acked[a.seq] = true
		}
	}
}

func workThree(t *testing.T, s *fakeSession, sub *Subscription) {
	t.Helper()
	for _, m := range take(t, s, sub, 3) {
		m.Ack()
	}
	threeAcks(t, s)
}

// onlyAckedAgain has the broker send the three again, and a new one. Only the
// new one may reach the handler, and the three are acked: the broker would
// never stop sending them.
func onlyAckedAgain(t *testing.T, s *fakeSession, sub *Subscription) {
	t.Helper()
	for seq := range uint64(4) {
		s.deliver(sub, seq+1, nil)
	}
	if m := recv(t, sub); m.Seq() != 4 {
		t.Errorf("seq %d came again", m.Seq())
	}
	threeAcks(t, s)
}

func TestWhatWasDoneBeforeAReconnectIsOnlyAckedAgain(t *testing.T) {
	b := newFakeBroker(t)
	c, s := b.connect()
	sub := mustSubscribe(t, c, "w")
	workThree(t, s, sub)
	s.conn.Close()
	again := b.session()
	again.next(t, isAction(proto.ActionSubscribeBatch))
	onlyAckedAgain(t, again, sub)
}

func TestWhatWasDoneBeforeARestartIsOnlyAckedAgain(t *testing.T) {
	b, dir := newFakeBroker(t), t.TempDir()
	c, s := b.connect(WithAckStoreDir(dir))
	workThree(t, s, mustSubscribe(t, c, "w"))
	c.Close()
	c, s = b.connect(WithAckStoreDir(dir))
	onlyAckedAgain(t, s, mustSubscribe(t, c, "w"))
}
