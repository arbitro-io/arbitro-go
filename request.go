package arbitro

import (
	"context"

	"github.com/arbitro-io/arbitro-go/internal/conn"
	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// encoder builds a request frame with the seq that its reply will name.
type encoder func(seq uint64) ([]byte, error)

// request sends a frame and returns the body of the reply. A refusal is an
// *ArbitroError with the broker's code.
func (c *Client) request(ctx context.Context, encode encoder) ([]byte, error) {
	seq := c.conn.NextSeq()
	frame, err := encode(seq)
	if err != nil {
		return nil, err
	}
	reply, err := c.conn.Expect(seq)
	if err != nil {
		return nil, err
	}
	defer reply.Forget()
	if err := c.conn.Send(ctx, frame); err != nil {
		return nil, err
	}
	return c.replyBody(ctx, reply)
}

// replyBody waits for a reply that was asked for.
func (c *Client) replyBody(ctx context.Context, reply conn.Reply) ([]byte, error) {
	frame, err := reply.Wait(ctx)
	if err == conn.ErrTimeout {
		return nil, &ArbitroError{Code: ErrCodeTimeout}
	}
	if err != nil {
		return nil, err
	}
	if err := c.checkReply(frame); err != nil {
		return nil, err
	}
	return frame[proto.HeaderSize:], nil
}

// ask is a request whose reply is one number: an id, a count or a seq.
func (c *Client) ask(ctx context.Context, what string, encode encoder) (uint64, error) {
	body, err := c.request(ctx, encode)
	if err != nil {
		return 0, err
	}
	return refSeq(what, body)
}

func refSeq(what string, body []byte) (uint64, error) {
	if len(body) < 8 {
		return 0, &ArbitroError{Code: ErrCodeInternalError, Message: what + ": reply body too short"}
	}
	return proto.RepOkRefSeq(body), nil
}

func (c *Client) checkReply(frame []byte) error {
	if len(frame) < proto.HeaderSize {
		return &ArbitroError{Code: ErrCodeInternalError, Message: "reply frame too short"}
	}
	hdr := proto.DecodeHeader(frame)
	if hdr.Action == proto.ActionRepError {
		body := frame[proto.HeaderSize:]
		if len(body) < 10 {
			return &ArbitroError{Code: ErrCodeInternalError, Message: "malformed error reply"}
		}
		return &ArbitroError{Code: proto.RepErrorCode(body)}
	}
	return nil
}

func (c *Client) prefixed(subject string) string {
	if c.opts.prefix == "" {
		return subject
	}
	return c.opts.prefix + "." + subject
}

// prefixedFilter is prefixed for a filter, where none means everything.
func (c *Client) prefixedFilter(filter string) string {
	if filter == "" && c.opts.prefix != "" {
		filter = ">"
	}
	return c.prefixed(filter)
}

// ResolveStreamID resolves the stream name to its broker-assigned numeric ID.
// Cache the result and pass it to PublishFireAndForget for maximum throughput.
func (c *Client) ResolveStreamID(ctx context.Context, stream string) (uint32, error) {
	return c.resolveStreamID(ctx, stream)
}

func (c *Client) resolveStreamID(ctx context.Context, name string) (uint32, error) {
	if id, ok := c.streams.get(name); ok {
		return id, nil
	}
	id, err := c.ask(ctx, "get stream", func(seq uint64) ([]byte, error) {
		return proto.EncodeGetStream(seq, []byte(name))
	})
	if err != nil {
		return 0, err
	}
	c.streams.set(name, uint32(id))
	return uint32(id), nil
}

func (c *Client) resolveConsumerID(ctx context.Context, streamID uint32, name string) (uint32, error) {
	id, err := c.ask(ctx, "get consumer", func(seq uint64) ([]byte, error) {
		return proto.EncodeGetConsumer(seq, streamID, []byte(name))
	})
	return uint32(id), err
}

// consumerByName is for the requests that address a consumer by its number.
func (c *Client) consumerByName(ctx context.Context, stream, name string) (uint32, error) {
	streamID, err := c.resolveStreamID(ctx, stream)
	if err != nil {
		return 0, err
	}
	return c.resolveConsumerID(ctx, streamID, name)
}
