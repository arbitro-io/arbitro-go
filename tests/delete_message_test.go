//go:build integration

package tests

import (
	"testing"

	"github.com/arbitro-io/arbitro-go"
)

func deletes(t *testing.T, s *arbitro.Stream, seq uint64, want bool) {
	t.Helper()
	deleted, err := s.DeleteMessage(ctx, seq)
	check(t, err)
	if deleted != want {
		t.Errorf("deleting seq %d said %v, want %v", seq, deleted, want)
	}
}

// The seqs are read off a delivery: a stream does not have to start at 1. The
// second consumer asks the store, so for it the message is gone, not acked.
func TestDeleteMessage(t *testing.T) {
	c := connectT(t)
	stream := newStream(t, c, "delmsg")
	s, before := c.Stream(stream), queueOf(t, c, stream)
	for _, one := range []string{"0", "1", "2"} {
		check(t, s.Publish(ctx, stream+".x", []byte(one)))
	}
	works(t, before, "0")
	victim := arrives(t, before, "1")
	victim.Ack()

	deletes(t, s, victim.Seq(), true)
	deletes(t, s, victim.Seq(), false)
	after, err := c.QueueSubscribe(ctx, stream, arbitro.QueueOptions{Group: "after"})
	check(t, err)
	check(t, s.Publish(ctx, stream+".x", []byte("last")))
	works(t, after, "0", "2", "last")
}
