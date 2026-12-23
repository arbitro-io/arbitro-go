package arbitro

import "github.com/arbitro-io/arbitro-go/internal/proto"

// replay is everything the broker forgot with the old connection: the
// subscriptions, the cursor requests and the crons. It leaves before anything
// that is queued. Nobody waits for the replies: onReplayRefused gets the bad
// ones.
//
// The consumers themselves are expected to still exist server-side (durable by
// name/group). The sub ids are replayed verbatim: the client owns them, and
// the routes are keyed by them.
func (c *Client) replay() [][]byte {
	var frames [][]byte
	for _, sub := range c.subs.all() {
		// Its own frame is still on the way, and a second one would be refused.
		if c.conn.Awaits(sub.openedBy) {
			continue
		}
		seq := c.conn.NextSeq()
		if frame, err := proto.EncodeSubscribe(seq, sub.consumerID, sub.id, sub.filters); err == nil {
			sub.replayedBy.Store(seq)
			frames = append(frames, frame)
		}
	}
	for _, consumerID := range c.subs.dedupConsumers() {
		frames = append(frames, c.cursorRequest(consumerID))
	}
	return append(frames, c.crons.replay(c.conn)...)
}

// onReplayRefused gets every error reply nobody waited for.
func (c *Client) onReplayRefused(seq uint64, code uint16) {
	for _, sub := range c.subs.all() {
		if sub.replayedBy.Load() == seq {
			c.conn.Logger().Error("arbitro: the broker refused to reopen a subscription after a reconnect; it ends here",
				"consumer_id", sub.consumerID, "subscription_id", sub.id, "error", &ArbitroError{Code: code})
			sub.end()
			return
		}
	}
	if name, ok := c.crons.replayedBy(seq); ok {
		c.conn.Logger().Error("arbitro: the broker refused to register a cron again after a reconnect",
			"cron", name, "error", &ArbitroError{Code: code})
	}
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
