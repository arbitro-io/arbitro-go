//go:build integration

package tests

import (
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

// restarts works a queue, starts again with the same log, and only what is new
// may come. What a broker that lost the acks sends again is in the root
// package: TestWhatWasDoneBeforeARestartIsOnlyAckedAgain.
func restarts(t *testing.T, sameLog func() arbitro.Option) {
	t.Helper()
	stream := newStream(t, connectT(t), "restarts")
	session := func(jobs ...string) {
		c, err := arbitro.Connect(ctx, brokerAddr(), sameLog())
		check(t, err)
		sub := queueOf(t, c, stream)
		for _, job := range jobs {
			check(t, c.Publish(ctx, stream, stream+".job", []byte(job)))
		}
		works(t, sub, jobs...)
		check(t, c.Close())
	}
	session("1", "2", "3")
	session("4", "5")
}

func TestAckStorePersistentDedup(t *testing.T) {
	dir := t.TempDir()
	restarts(t, func() arbitro.Option { return arbitro.WithAckPersistence(dir, time.Hour, true) })
}
