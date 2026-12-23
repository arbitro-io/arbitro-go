package arbitro

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

func (s *fakeSession) fire(name string) {
	body := binary.LittleEndian.AppendUint16(nil, uint16(len(name)))
	body = append(body, make([]byte, 16)...)
	s.send(proto.Header{Action: proto.ActionCronFire}, append(body, name...))
}

// cronOK is what the next CronAck says.
func cronOK(t *testing.T, s *fakeSession) bool {
	t.Helper()
	return s.next(t, isAction(proto.ActionCronAck)).body[2] == 0
}

func mustRun(t *testing.T, c *Client, name string, handler CronHandler) *CronHandle {
	t.Helper()
	h, err := c.Cron(name).Every("* * * * *").Run(context.Background(), handler)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// The broker gives a fire to one worker and waits for its answer.
func TestEveryFireIsAnswered(t *testing.T) {
	c, s := newFakeBroker(t).connect()
	mustRun(t, c, "good", func(CronFire) error { return nil })
	mustRun(t, c, "panics", func(CronFire) error { panic("no") })
	for name, want := range map[string]bool{"good": true, "panics": false, "nobody": false} {
		s.fire(name)
		if got := cronOK(t, s); got != want {
			t.Errorf("%s was acked with %v", name, got)
		}
	}
}

// With a schedule that is due the first fire comes in front of the reply.
func TestAFireInFrontOfTheReplyFindsItsHandler(t *testing.T) {
	b := newFakeBroker(t)
	c, s := b.connect()
	b.on(proto.ActionCreateCron, func(s *fakeSession, f fakeFrame) {
		s.fire("due")
		s.ok(f, 1)
	})
	mustRun(t, c, "due", func(CronFire) error { return nil })
	if !cronOK(t, s) {
		t.Error("the first fire found no handler")
	}
}

func TestACronThatCouldNotBeStoppedGoesOn(t *testing.T) {
	b := newFakeBroker(t)
	c, s := b.connect()
	h := mustRun(t, c, "c", func(CronFire) error { return nil })
	b.on(proto.ActionDeleteCron, func(s *fakeSession, f fakeFrame) { s.refuse(f, ErrCodeInternalError) })
	if err := h.Stop(context.Background()); err == nil {
		t.Fatal("the refusal was swallowed")
	}
	s.fire("c")
	if !cronOK(t, s) {
		t.Error("the handler is gone and the cron is not")
	}
}

// What the handler had before is back when the broker refuses its successor.
func TestARefusedCronLeavesTheOldHandler(t *testing.T) {
	b := newFakeBroker(t)
	c, s := b.connect()
	mustRun(t, c, "c", func(CronFire) error { return nil })
	b.on(proto.ActionCreateCron, func(s *fakeSession, f fakeFrame) { s.refuse(f, ErrCodeInternalError) })
	if _, err := c.Cron("c").Every("nonsense").Run(context.Background(), func(CronFire) error { panic("not me") }); err == nil {
		t.Fatal("the refusal was swallowed")
	}
	s.fire("c")
	if !cronOK(t, s) {
		t.Error("the fire went to the refused handler")
	}
}
