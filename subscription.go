package arbitro

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/arbitro-io/arbitro-go/internal/ackstore"
	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// subChanCap is the buffer size of the Subscription delivery channel.
// Matches the Rust client's QUEUE_HIGH in state/backlog.rs. What does not fit
// waits in `more`, so the reader never waits for one subscription.
const subChanCap = 4096

// Subscription represents an active message subscription.
//
// `id` is chosen by this client, unique per connection, and is what the
// broker stamps on deliveries and expects back on acks. Several
// subscriptions may share one consumer, each with its own filter; the
// broker sends a single wire copy and this client fans it out to the
// siblings whose filter matches.
type Subscription struct {
	client     *Client
	id         uint32
	consumerID uint32
	match      matcher
	filters    [][]byte // as the broker got them, for the replay
	handler    func(*Msg)
	slot       ackstore.SlotRef // redelivery-dedup handle (nil if dedup disabled)

	// openedBy is the seq of the request that opens it. While that one is
	// unanswered its frame is on the way, and a reconnect must not send a
	// second one.
	openedBy uint64
	// replayedBy is the seq of the last replay; its error reply names it.
	replayedBy atomic.Uint64

	ch chan *Msg
	// closed says that nobody takes the messages any more.
	closed    chan struct{}
	closeOnce sync.Once
	endOnce   sync.Once

	// behind says that `more` is in use and that a pump is moving it to ch.
	behind atomic.Bool
	mu     sync.Mutex // guards the two below, and every change of behind
	more   []*Msg
	ended  bool // nothing more comes: ch closes behind the last message
}

func (c *Client) newSubscription(consumerID uint32, filters [][]byte, slot ackstore.SlotRef, handler func(*Msg)) *Subscription {
	s := &Subscription{
		client:     c,
		id:         c.nextSubID.Add(1),
		consumerID: consumerID,
		filters:    filters,
		slot:       slot,
		handler:    handler,
		ch:         make(chan *Msg, subChanCap),
		closed:     make(chan struct{}),
	}
	if len(filters) > 0 {
		s.match = newMatcher(filters[0])
	}
	return s
}

// ID returns the subscription id this client assigned.
func (s *Subscription) ID() uint32 { return s.id }

// Messages returns the delivery channel. Range over it for push-mode consumption.
//
// It is closed when the subscription is over: closed here, its consumer
// deleted, refused by the broker after a reconnect, or the client is done for
// good. A reconnect does not close it. What it holds by then can still be
// taken.
func (s *Subscription) Messages() <-chan *Msg {
	return s.ch
}

// RecvBatch takes the messages that are here, up to len(into), and waits only
// when there is none: a consumer that keeps up sees batches of one, and one that
// falls behind sees them grow. It returns how many it took, and ErrClosed when
// the subscription is over and the last one was taken.
func (s *Subscription) RecvBatch(ctx context.Context, into []*Msg) (n int, err error) {
	if len(into) == 0 {
		return 0, nil
	}
	select {
	case m, ok := <-s.ch:
		if !ok {
			return 0, closedError("subscription")
		}
		into[0] = m
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	for n = 1; n < len(into); n++ {
		select {
		case m, ok := <-s.ch:
			if !ok {
				return n, nil
			}
			into[n] = m
		default:
			return n, nil
		}
	}
	return n, nil
}

// Fetch pulls up to count messages with a timeout. Returns partial results on timeout.
func (s *Subscription) Fetch(ctx context.Context, count int) ([]*Msg, error) {
	msgs := make([]*Msg, 0, count)
	for i := 0; i < count; i++ {
		select {
		case msg, ok := <-s.ch:
			if !ok {
				return msgs, nil
			}
			msgs = append(msgs, msg)
		case <-ctx.Done():
			return msgs, ctx.Err()
		}
	}
	return msgs, nil
}

// Close stops this subscription, and only this one, here and on the broker.
// What was delivered and not acked by then goes back to the queue; an ack made
// before Close arrives before it.
func (s *Subscription) Close() {
	s.closeOnce.Do(func() {
		close(s.closed)
		s.end()
		frame, err := proto.EncodeUnsubscribe(s.client.conn.NextSeq(), s.consumerID, s.id)
		if err == nil {
			// Only a closed client refuses it, and there the broker retires
			// every subscription of the connection by itself.
			_ = s.client.conn.Control(frame)
		}
	})
}
