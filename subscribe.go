package arbitro

import (
	"context"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// Subscribe creates a consumer (if needed) and starts receiving messages.
//
// The subscription outlives the connection: after a reconnect it is opened
// again by itself.
func (c *Client) Subscribe(ctx context.Context, stream string, cfg ConsumerConfig, opts ...SubscribeOption) (*Subscription, error) {
	so := subscribeOptions{}
	for _, fn := range opts {
		fn(&so)
	}
	consumerID, err := c.ensureConsumer(ctx, stream, cfg)
	if err != nil {
		return nil, err
	}
	// QueueSubscribe supplies the filter here rather than in cfg so the
	// consumer itself is created with an empty subject.
	filter := cfg.Filter
	if so.subFilter != nil {
		filter = *so.subFilter
	}
	sub := c.newSubscription(consumerID, c.wireFilters(filter), c.slotOf(stream, cfg.Name), so.handler)
	if err := c.openSubscription(ctx, sub); err != nil {
		return nil, err
	}
	return sub, nil
}

func (c *Client) wireFilters(filter string) [][]byte {
	if filter == "" {
		return nil
	}
	return [][]byte{[]byte(c.prefixed(filter))}
}

// openSubscription registers the subscription before the broker knows about
// it: deliveries can outrun the reply. After an error nothing of it is left,
// here or on the broker.
func (c *Client) openSubscription(ctx context.Context, sub *Subscription) error {
	seq := c.conn.NextSeq()
	frame, err := proto.EncodeSubscribe(seq, sub.consumerID, sub.id, sub.filters)
	if err != nil {
		return err
	}
	reply, err := c.conn.Expect(seq)
	if err != nil {
		return err
	}
	defer reply.Forget()
	sub.start(seq)
	var body []byte
	if err = c.conn.Send(ctx, frame); err == nil {
		body, err = c.replyBody(ctx, reply)
	}
	if err != nil {
		sub.Close()
		return err
	}
	// Bit 63 of the RepOk ref_seq is the delivery mode: set means fanout.
	// Queue mode has exactly one target per copy; fanout means this client
	// must hand each copy to every sibling whose filter matches.
	if ref, err := refSeq("subscribe", body); err == nil {
		c.subs.setFanout(sub.consumerID, ref>>63 == 1)
	}
	if sub.slot != nil {
		c.askForCursor(sub.consumerID)
	}
	return nil
}
