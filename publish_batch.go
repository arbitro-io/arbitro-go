package arbitro

import (
	"context"

	"github.com/arbitro-io/arbitro-go/internal/conn"
	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// publishBatchMax mirrors Rust's PUBLISH_BATCH_MAX (arbitro-client-tokio) —
// the largest number of entries the broker accepts in a single PubBatch frame.
const publishBatchMax = 256

// batchChunk is one frame of a batch.
type batchChunk struct {
	seq   uint64
	frame []byte
}

// encodeBatch splits a batch into frames. All of them are ready before the
// first one leaves, so an entry that does not fit refuses the whole batch.
func (c *Client) encodeBatch(streamID uint32, entries []BatchEntry, flags byte) ([]batchChunk, error) {
	wire := make([]proto.BatchEntry, len(entries))
	for i, e := range entries {
		wire[i] = proto.BatchEntry{
			Subject: []byte(c.prefixed(e.Subject)),
			MsgID:   []byte(e.MsgID),
			Payload: e.Payload,
		}
		if err := checkMessage(len(wire[i].Subject), len(e.MsgID), len(e.Payload)); err != nil {
			return nil, err
		}
	}
	chunks := make([]batchChunk, 0, (len(wire)+publishBatchMax-1)/publishBatchMax)
	for start := 0; start < len(wire); start += publishBatchMax {
		end := min(start+publishBatchMax, len(wire))
		seq := c.conn.NextSeq()
		frame := proto.EncodePublishBatch(seq, streamID, wire[start:end], flags)
		if len(frame) > proto.HeaderSize+proto.MaxFrameBodyBytes {
			return nil, &ArbitroError{Code: ErrCodeInvalidLength, Message: "publish batch: 256 entries are larger than 256 MiB"}
		}
		chunks = append(chunks, batchChunk{seq, frame})
	}
	return chunks, nil
}

// PublishBatch publishes multiple messages in one go and waits for the broker.
// Returns the first seq assigned by the broker. Batches larger than 256 entries
// travel as several frames, and it waits for all of them: an error says that at
// least one frame was not stored, while others may have been.
func (c *Client) PublishBatch(ctx context.Context, stream string, entries []BatchEntry) (uint64, error) {
	first, err := c.publishBatch(ctx, stream, entries)
	return first, c.published(err)
}

func (c *Client) publishBatch(ctx context.Context, stream string, entries []BatchEntry) (uint64, error) {
	if len(entries) == 0 {
		return 0, &ArbitroError{Code: ErrCodeInternalError, Message: "publish batch: empty entries"}
	}
	streamID, err := c.resolveStreamID(ctx, stream)
	if err != nil {
		return 0, err
	}
	chunks, err := c.encodeBatch(streamID, entries, proto.FlagAckReq)
	if err != nil {
		return 0, err
	}
	replies := make([]conn.Reply, 0, len(chunks))
	defer func() {
		for _, r := range replies {
			r.Forget()
		}
	}()
	for _, chunk := range chunks {
		reply, err := c.conn.Expect(chunk.seq)
		if err != nil {
			return 0, err
		}
		replies = append(replies, reply)
		if err := c.conn.Send(ctx, chunk.frame); err != nil {
			return 0, err
		}
	}
	return c.batchReplies(ctx, stream, replies)
}

// batchReplies waits for every frame, also after an error: until then nobody
// can say what was stored.
func (c *Client) batchReplies(ctx context.Context, stream string, replies []conn.Reply) (first uint64, failed error) {
	for i, reply := range replies {
		body, err := c.replyBody(ctx, reply)
		if err == nil && i == 0 {
			first, err = refSeq("publish batch", body)
		}
		if err != nil && failed == nil {
			failed = err
		}
	}
	c.forgetIfGone(stream, failed)
	return first, failed
}
