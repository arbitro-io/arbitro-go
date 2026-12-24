package arbitro

import (
	"slices"

	"github.com/arbitro-io/arbitro-go/internal/conn"
	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// replayBatch is half of what a batch may hold: with the longest filters, a
// full one would not fit in a body.
const replayBatch = proto.MaxSubscribeBatch / 2

// replay is everything the broker forgot with the old connection: the
// subscriptions, the cursor requests and the crons. It leaves before anything
// that is queued. Nobody waits for the replies: onReopened and onReplayRefused
// get them.
//
// The consumers themselves are expected to still exist server-side (durable by
// name/group). The sub ids are replayed verbatim: the client owns them, and
// the routes are keyed by them.
func (c *Client) replay() [][]byte {
	// Its own frame is on the way: with a second one its messages come twice.
	opening := func(sub *Subscription) bool { return c.conn.Awaits(sub.openedBy) }
	var frames [][]byte
	for subs := range slices.Chunk(slices.DeleteFunc(c.subs.all(), opening), replayBatch) {
		seq := c.conn.NextSeq()
		if frame, err := proto.EncodeSubscribeBatch(seq, batchEntries(subs)); err == nil {
			for _, sub := range subs {
				sub.replayedBy.Store(seq)
			}
			frames = append(frames, frame)
		}
	}
	for _, consumerID := range c.subs.dedupConsumers() {
		frames = append(frames, c.cursorRequest(consumerID))
	}
	return append(frames, c.crons.replay(c.conn)...)
}

// onReopened gets the answer to a replayed batch, which names only the
// subscriptions that were refused.
func (c *Client) onReopened(body []byte) error {
	answer, err := proto.DecodeSubscribeBatchReply(body)
	if err != nil {
		return conn.ErrMalformed
	}
	for _, refused := range answer.Errors {
		if sub := c.subs.sub(refused.SubscriptionID); sub != nil {
			c.endRefused(sub, refused.Code)
		}
	}
	return nil
}

// onReplayRefused gets every error reply nobody waited for. For a batch it
// means that nothing in it is open.
func (c *Client) onReplayRefused(seq uint64, code uint16) {
	if seq == 0 { // no request has it: this is about the connection
		c.conn.Logger().Warn("arbitro: the broker ends the connection", "error", &ArbitroError{Code: code})
		return
	}
	for _, sub := range c.subs.all() {
		if sub.replayedBy.Load() == seq {
			c.endRefused(sub, code)
		}
	}
	if name, ok := c.crons.replayedBy(seq); ok {
		c.conn.Logger().Error("arbitro: the broker refused to register a cron again after a reconnect",
			"cron", name, "error", &ArbitroError{Code: code})
	}
}

func (c *Client) endRefused(sub *Subscription, code uint16) {
	c.conn.Logger().Error("arbitro: the broker refused to reopen a subscription after a reconnect; it ends here",
		"consumer_id", sub.consumerID, "subscription_id", sub.id, "error", &ArbitroError{Code: code})
	sub.end()
}

// endSubscriptions runs once, when no session will follow.
func (c *Client) endSubscriptions() {
	for _, sub := range c.subs.all() {
		if c.closing.Load() {
			sub.Close()
		} else {
			sub.end()
		}
	}
}
