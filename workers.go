package arbitro

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime/debug"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/ackstore"
)

// What a workflow and a service share: joining the workers of a group, taking
// their messages and calling the handlers of the application.

// retryAfter is until a message that could not be handled comes again.
const retryAfter = 250 * time.Millisecond

// workerGroup says who shares the messages of a stream, and how.
type workerGroup struct {
	name        string
	filter      string // as it travels, the client's prefix included
	maxInflight uint16
	ackWait     time.Duration
}

// consumer is one for all, named after its settings: a worker that dies leaves
// none behind, and a new version may come with others.
func (g workerGroup) consumer() ConsumerConfig {
	maxInflight := cmp.Or(g.maxInflight, defaultMaxInflight)
	return ConsumerConfig{
		Name:  fmt.Sprintf("%s_%dx%d", g.name, maxInflight, g.ackWait.Milliseconds()),
		Group: g.name, Filter: g.filter,
		AckPolicy: AckExplicit, MaxInflight: maxInflight, AckWait: g.ackWait,
	}
}

// subscribeTo opens a subscription to what filter names of the consumer. Both
// filters go as they are, without the client's prefix.
func (c *Client) subscribeTo(ctx context.Context, streamID uint32, cfg ConsumerConfig, filter string, slot ackstore.SlotRef) (*Subscription, error) {
	consumerID, err := c.createConsumer(ctx, streamID, cfg)
	if err != nil {
		return nil, err
	}
	sub := c.newSubscription(consumerID, [][]byte{[]byte(filter)}, slot, nil)
	if err := c.openSubscription(ctx, sub); err != nil {
		return nil, err
	}
	return sub, nil
}

// serve gives every message a goroutine of its own, until stop is closed. It
// returns when the last one has ended.
func serve(from *Subscription, stop <-chan struct{}, handle func(*Msg)) {
	defer from.Close()
	var running sync.WaitGroup
	for {
		select {
		case <-stop:
			handBack(from, &running)
			return
		case m, ok := <-from.Messages():
			if !ok {
				running.Wait()
				return
			}
			running.Go(func() { handle(m) })
		}
	}
}

// handBack keeps the subscription until the handlers have ended: the broker
// would give away what they work on. What comes meanwhile is for the others.
func handBack(from *Subscription, running *sync.WaitGroup) {
	idle := make(chan struct{})
	go func() {
		running.Wait()
		close(idle)
	}()
	for {
		select {
		case <-idle:
			return
		case m, ok := <-from.Messages():
			if !ok {
				<-idle
				return
			}
			m.NackDelay(retryAfter)
		}
	}
}

// panicked is the error of a handler that did.
type panicked struct {
	value any
	stack []byte
}

func (p *panicked) Error() string { return fmt.Sprintf("panic: %v", p.value) }

// LogValue adds the stack, which is for the log only.
func (p *panicked) LogValue() slog.Value {
	return slog.StringValue(p.Error() + "\n" + string(p.stack))
}

// recovered makes an error of a panic in the application's code.
func recovered(handler func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = &panicked{value: p, stack: debug.Stack()}
		}
	}()
	return handler()
}

var (
	thisProcess = strconv.FormatUint(rand.Uint64(), 16)
	uniqueIDs   atomic.Uint64
)

// uniqueID is one that no other process gives either: a number drawn for this
// one, and a counter.
func uniqueID() string {
	return thisProcess + "-" + strconv.FormatUint(uniqueIDs.Add(1), 10)
}
