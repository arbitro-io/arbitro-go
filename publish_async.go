package arbitro

import "github.com/arbitro-io/arbitro-go/internal/proto"

// PublishAsync sends a message without waiting for confirmation (fire-and-forget).
// It never waits: the message is queued, and leaves in the order of the calls.
// While the client is reconnecting it stays in the queue.
//
// Returns ErrQueueFull when the outbound queue has no room — transient
// backpressure, not a dead connection; test for it with errors.Is. A nil says
// that the message is queued, not that the broker has it: what was on its way
// when a connection broke may be lost. Use Publish when that matters.
//
// The stream must be known to this client, because asking for its id would be a
// wait: create it here, publish to it once with Publish, or call
// ResolveStreamID. An unknown one is ErrCodeStreamNotFound.
func (c *Client) PublishAsync(stream, subject string, payload []byte, opts ...PublishOption) error {
	streamID, ok := c.streams.get(stream)
	if !ok {
		return c.published(errStreamUnknown(stream))
	}
	return c.publishNow(streamID, []byte(c.prefixed(subject)), msgIDOf(opts), payload)
}

func errStreamUnknown(stream string) error {
	return &ArbitroError{
		Code:    ErrCodeStreamNotFound,
		Message: "the id of stream " + stream + " is not known here yet; call ResolveStreamID first",
	}
}

// PublishFireAndForget is the fastest publish path — uses a pre-resolved stream ID,
// no options parsing, no string conversion overhead. Equivalent to Rust's publish().
func (c *Client) PublishFireAndForget(streamID uint32, subject string, payload []byte) error {
	return c.publishNow(streamID, unsafeStringBytes(subject), nil, payload)
}

// publishNow only reads subject, and copies it into the one frame it allocates.
func (c *Client) publishNow(streamID uint32, subject, msgID, payload []byte) error {
	err := checkMessage(len(subject), len(msgID), len(payload))
	if err == nil {
		err = c.conn.TrySend(proto.EncodePublish(c.conn.NextSeq(), streamID, subject, msgID, payload, proto.FlagNone))
	}
	return c.published(err)
}

// PublishBatchAsync sends a batch of messages without waiting for confirmation.
// Equivalent to Rust's publish_batch() — fire-and-forget, write-coalesced.
// Batches larger than publishBatchMax entries are split into multiple frames,
// matching the Rust client's automatic chunking.
//
// Returns ErrQueueFull when the outbound queue has no room — transient
// backpressure, not a dead connection; test for it with errors.Is. A chunked
// batch stops at the first chunk that cannot be enqueued, so earlier chunks
// may already be on their way. The stream must be known to this client, as for
// PublishAsync.
func (c *Client) PublishBatchAsync(stream string, entries []BatchEntry) error {
	if len(entries) == 0 {
		return nil
	}
	streamID, ok := c.streams.get(stream)
	if !ok {
		return c.published(errStreamUnknown(stream))
	}
	chunks, err := c.encodeBatch(streamID, entries, proto.FlagNone)
	for _, chunk := range chunks {
		if err == nil {
			err = c.conn.TrySend(chunk.frame)
		}
	}
	return c.published(err)
}
