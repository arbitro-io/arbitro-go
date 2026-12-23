//go:build integration

package tests

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

// Restart chaos, the invariant the other three clients already pin:
//
//	every message the broker ACKED is eventually delivered.
//
// Duplicates are fine and expected -- a redelivery after reconnect is the
// queue doing its job. Loss is not. Publishes that fail while the broker is
// down are not losses either: they were never confirmed, so the caller knows
// they did not land.
func TestChaosBrokerRestartNoMessageLoss(t *testing.T) {
	b := newOwnBroker(t)
	admin, worker, stream := b.connect(), b.connect(), uniqueName("chaos-restart")
	_, err := admin.CreateStream(ctx, stream, arbitro.StreamConfig{
		SubjectFilter: stream + ".>", Journal: arbitro.JournalTolerant,
	})
	check(t, err)
	var received sync.Map
	_, err = worker.QueueSubscribe(ctx, stream, arbitro.QueueOptions{Group: "chaos-workers", AckWait: time.Second},
		arbitro.WithHandler(func(m *arbitro.Msg) {
			received.Store(string(m.Data()), true)
			m.Ack()
		}))
	check(t, err)

	var acked []string
	refused := 0
	restarts := make(chan struct{})
	for i := range 3000 {
		if i == 1000 {
			go func() {
				defer close(restarts)
				b.kill()
				b.up()
			}()
		}
		if payload := strconv.Itoa(i); admin.Publish(ctx, stream, stream+".job", []byte(payload)) == nil {
			acked = append(acked, payload)
		} else {
			refused++
		}
	}
	<-restarts
	if refused == 0 || len(acked) < 1000 {
		t.Fatalf("%d acked, %d refused: the broker did not go away meanwhile", len(acked), refused)
	}
	var missing []string
	for late := time.Now().Add(5 * time.Second); time.Now().Before(late); time.Sleep(20 * time.Millisecond) {
		missing = missing[:0]
		for _, payload := range acked {
			if _, ok := received.Load(payload); !ok {
				missing = append(missing, payload)
			}
		}
		if len(missing) == 0 {
			return
		}
	}
	t.Fatalf("LOSS: %d of %d acked messages never arrived (the first: %v)", len(missing), len(acked), missing[0])
}
