//go:build integration

package tests

import (
	"context"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

// TestReconnectSupervisorFullCycle kills the broker under a connected client
// and starts it again. The client dials again by itself, its subscription is
// opened again, and a publish works.
func TestReconnectSupervisorFullCycle(t *testing.T) {
	b := newOwnBroker(t)
	client := b.connect()
	stream := uniqueName("reconn-full")
	_, err := client.CreateStream(ctx, stream, arbitro.StreamConfig{
		SubjectFilter: stream + ".>", Journal: arbitro.JournalTolerant,
	})
	check(t, err)
	sub, err := client.Subscribe(ctx, stream, arbitro.ConsumerConfig{Name: "c", Filter: stream + ".>"})
	check(t, err)
	const unanswered = "nobody listens"
	comes := func(want string) {
		t.Helper()
		check(t, client.Publish(ctx, stream, stream+".x", []byte(want)))
		for late := time.After(5 * time.Second); ; {
			select {
			case m := <-sub.Messages():
				m.Ack()
				switch string(m.Data()) {
				case want:
					return
				case unanswered: // its error leaves open whether it is stored
				default:
					t.Fatalf("got %q, want %q", m.Data(), want)
				}
			case <-late:
				t.Fatalf("%q did not come", want)
			}
		}
	}
	comes("before")

	b.kill()
	// It ends with the connection, or waits for the next one if that was faster.
	soon, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if err := client.Publish(soon, stream, stream+".x", []byte(unanswered)); err == nil {
		t.Error("a publish without a broker succeeded")
	}
	b.up()
	comes("after")
	if n := client.Metrics().Reconnects; n != 1 {
		t.Errorf("%d reconnects", n)
	}
}
