package arbitro

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// The broker is still sending when the client closes. A socket closed with
// unread bytes resets, and the reset throws away what was sent last.
func TestCloseSendsWhatIsQueued(t *testing.T) {
	c, s := newFakeBroker(t).connect()
	if err := c.Publish(context.Background(), "s", "s.x", nil); err != nil {
		t.Fatal(err)
	}
	sub := mustSubscribe(t, c, "w")
	msgs := take(t, s, sub, 500)
	go func() {
		for seq := uint64(1000); s.deliver(sub, seq, make([]byte, 4096)) == nil; seq++ {
		}
	}()
	s.reading.Lock()
	for _, m := range msgs {
		if err := c.PublishAsync("s", "s.made", nil); err != nil {
			t.Fatal(err)
		}
		m.Ack()
	}
	time.AfterFunc(50*time.Millisecond, s.reading.Unlock)
	within(t, "close", func() { c.Close() })

	var published, acked, goodbyes int
	s.next(t, func(f fakeFrame) bool {
		switch f.hdr.Action {
		case proto.ActionPublish:
			published++
		case proto.ActionAck, proto.ActionBatchAck:
			acked += len(settledIn(f))
		case proto.ActionDisconnect:
			goodbyes++
		}
		return false
	})
	if !errors.Is(s.ended, io.EOF) {
		t.Errorf("the connection ended with %v", s.ended)
	}
	if published != len(msgs)+1 || acked != len(msgs) || goodbyes != 1 {
		t.Errorf("got %d publishes, %d acks and %d goodbyes", published, acked, goodbyes)
	}
}

func TestCloseWakesEverybodyWhoWaits(t *testing.T) {
	b := newFakeBroker(t)
	c, s := b.connect(WithWriteQueue(4, -1))
	if err := c.Publish(context.Background(), "s", "s.x", nil); err != nil {
		t.Fatal(err)
	}
	sub := mustSubscribe(t, c, "w")
	b.on(proto.ActionPublish, func(*fakeSession, fakeFrame) {})
	s.reading.Lock()
	defer s.reading.Unlock()

	const publishers = 200
	ended := make(chan error, publishers+1)
	for i := 0; i < publishers; i++ {
		go func() { ended <- c.Publish(context.Background(), "s", "s.x", make([]byte, 64<<10)) }()
	}
	go func() {
		_, err := sub.Fetch(context.Background(), 1)
		if err == nil {
			err = errors.New("ended")
		}
		ended <- err
	}()
	time.Sleep(50 * time.Millisecond)
	go c.Close()
	within(t, "a request, a receive or a publish", func() {
		for i := 0; i <= publishers; i++ {
			if err := <-ended; err == nil {
				t.Error("a publish the broker never answered succeeded")
			}
		}
	})
}

func TestCloseEndsAClientThatIsReconnecting(t *testing.T) {
	b := newFakeBroker(t)
	c, _ := b.connect(WithReconnect(true, 0, time.Hour))
	sub := mustSubscribe(t, c, "w")
	b.down()
	time.Sleep(50 * time.Millisecond)
	within(t, "close while reconnecting", func() { c.Close() })
	within(t, "the subscription", func() {
		for range sub.Messages() {
		}
	})
}

func TestClosedSaysWhenItIsOver(t *testing.T) {
	c, _ := newFakeBroker(t).connect()
	select {
	case <-c.Closed():
		t.Fatal("closed before Close")
	default:
	}
	c.Close()
	within(t, "Closed", func() { <-c.Closed() })
}

// Nobody called Close: the client gave up by itself.
func TestClosedWhenTheClientGivesUp(t *testing.T) {
	b := newFakeBroker(t)
	c, _ := b.connect(WithReconnect(false, 0, 0))
	b.down()
	within(t, "Closed", func() { <-c.Closed() })
	within(t, "a publish on a client that gave up", func() {
		if err := c.Publish(context.Background(), "s", "s.x", nil); !errors.Is(err, ErrClosed) {
			t.Errorf("got %v", err)
		}
	})
}
