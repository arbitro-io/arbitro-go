package arbitro

import (
	"context"
	"math"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// Publish sends a message and waits for broker confirmation.
//
// ErrDisconnected and ErrCodeTimeout leave open whether the broker stored it.
// To retry without a duplicate, use WithMsgID on a stream with an
// IdempotencyWindow.
func (c *Client) Publish(ctx context.Context, stream, subject string, payload []byte, opts ...PublishOption) error {
	msgID := msgIDOf(opts)
	return c.publishWait(ctx, stream, c.prefixed(subject), msgID, len(payload), func(seq uint64, streamID uint32, subject []byte) []byte {
		return proto.EncodePublish(seq, streamID, subject, msgID, payload, proto.FlagAckReq)
	})
}

// PublishWait sends a message and waits for the broker OK (RepOk) — a
// name-parity alias for the Rust reference client's publish_wait. It waits for
// the broker acknowledgement, NOT a disk fsync. Identical to Publish; provided
// so code ported from the Rust/other clients can use the same method name. Use
// PublishAsync / PublishFireAndForget for fire-and-forget.
func (c *Client) PublishWait(ctx context.Context, stream, subject string, payload []byte, opts ...PublishOption) error {
	return c.Publish(ctx, stream, subject, payload, opts...)
}

// PublishDelayed publishes a message that the broker delivers after the
// specified delay, seven days at most.
//
// A message id (WithMsgID) counts as seen from now, not from when it is due.
func (c *Client) PublishDelayed(ctx context.Context, stream, subject string, payload []byte, delay time.Duration, opts ...PublishOption) error {
	msgID := msgIDOf(opts)
	return c.publishWait(ctx, stream, c.prefixed(subject), msgID, len(payload), func(seq uint64, streamID uint32, subject []byte) []byte {
		return proto.EncodePublishDelayed(seq, streamID, subject, msgID, payload, uint64(delay.Milliseconds()), proto.FlagAckReq)
	})
}

// PublishWithHeaders sends a message carrying user-defined TLV headers
// (G10). If headers contains the well-known "msg-id" key, its value is also
// placed in the frame's dedicated msg_id field so the broker's idempotency
// tracker sees it exactly as it would for a plain Publish with WithMsgID.
// Waits for broker confirmation, mirroring Publish's semantics.
func (c *Client) PublishWithHeaders(ctx context.Context, stream, subject string, headers map[string][]byte, payload []byte) error {
	entries := make([]proto.HeaderEntry, 0, len(headers))
	for k, v := range headers {
		entries = append(entries, proto.HeaderEntry{Key: []byte(k), Val: v})
	}
	extended := proto.EncodeExtendedPayload(payload, entries)
	msgID := headers[proto.HdrMsgID]
	return c.publishWait(ctx, stream, c.prefixed(subject), msgID, len(extended), func(seq uint64, streamID uint32, subject []byte) []byte {
		return proto.EncodePublishWithHeaders(seq, streamID, subject, msgID, extended, proto.FlagAckReq)
	})
}

func msgIDOf(opts []PublishOption) []byte {
	if len(opts) == 0 {
		return nil
	}
	var po publishOptions
	for _, fn := range opts {
		fn(&po)
	}
	return []byte(po.msgID)
}

// publishWait is every publish that waits for the broker. The subject goes as
// it is.
func (c *Client) publishWait(
	ctx context.Context, stream, subject string, msgID []byte, payloadLen int,
	encode func(seq uint64, streamID uint32, subject []byte) []byte,
) error {
	subj := []byte(subject)
	err := checkMessage(len(subj), len(msgID), payloadLen)
	var streamID uint32
	if err == nil {
		streamID, err = c.resolveStreamID(ctx, stream)
	}
	if err == nil {
		_, err = c.request(ctx, func(seq uint64) ([]byte, error) { return encode(seq, streamID, subj), nil })
		c.forgetIfGone(stream, err)
	}
	return c.published(err)
}

// publishTo is a publish below the names: to the stream with this id, under
// exactly this subject. It returns the seq of the message, 0 of a delayed one.
func (c *Client) publishTo(
	ctx context.Context, streamID uint32, subject, msgID string, payload []byte, delay time.Duration,
) (uint64, error) {
	if err := checkMessage(len(subject), len(msgID), len(payload)); err != nil {
		return 0, c.published(err)
	}
	stored, err := c.ask(ctx, "publish", func(seq uint64) ([]byte, error) {
		subj, id := []byte(subject), []byte(msgID)
		if delay > 0 {
			return proto.EncodePublishDelayed(seq, streamID, subj, id, payload, uint64(delay.Milliseconds()), proto.FlagAckReq), nil
		}
		return proto.EncodePublish(seq, streamID, subj, id, payload, proto.FlagAckReq), nil
	})
	return stored, c.published(err)
}

// forgetIfGone makes the next publish ask for the id again: a stream that was
// deleted and created again has another one.
func (c *Client) forgetIfGone(stream string, err error) {
	if refused, ok := code(err); ok && refused == ErrCodeStreamNotFound {
		c.streams.forget(stream)
	}
}

func (c *Client) published(err error) error {
	if err != nil {
		c.publishErrors.Add(1)
	} else {
		c.publishesSent.Add(1)
	}
	return err
}

// checkMessage refuses what the wire has no room for: the lengths travel as u16,
// and a longer one would be cut without a word.
func checkMessage(subjectLen, msgIDLen, payloadLen int) error {
	what := ""
	switch {
	case subjectLen > math.MaxUint16:
		what = "the subject is longer than 65535 bytes"
	case msgIDLen > math.MaxUint16:
		what = "the message id is longer than 65535 bytes"
	case payloadLen+subjectLen+msgIDLen+maxPublishHead > proto.MaxFrameBodyBytes:
		what = "the message is larger than 256 MiB"
	default:
		return nil
	}
	return &ArbitroError{Code: ErrCodeInvalidLength, Message: "publish: " + what}
}

// maxPublishHead is the longest fixed part of a publish body.
const maxPublishHead = 16
