package arbitro

import (
	"context"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// CreateStream creates a stream on the broker. One that is there keeps its
// messages and gets the limits of cfg; any refusal is an error.
func (c *Client) CreateStream(ctx context.Context, name string, cfg StreamConfig) (*Stream, error) {
	id, err := c.ask(ctx, "create stream", func(seq uint64) ([]byte, error) {
		return proto.EncodeCreateStream(
			seq, []byte(name), []byte(cfg.SubjectFilter),
			cfg.MaxMsgs, cfg.MaxBytes, uint64(cfg.MaxAge.Seconds()),
			cfg.Replicas, cfg.Journal, cfg.Retention, cfg.Discard,
			uint32(cfg.IdempotencyWindow.Milliseconds()),
		)
	})
	if err != nil {
		return nil, err
	}
	c.streams.set(name, uint32(id))
	return c.Stream(name), nil
}

// UpsertStream is CreateStream under the name the other clients have for it.
// StreamExists says beforehand whether it will be a new one.
func (c *Client) UpsertStream(ctx context.Context, name string, cfg StreamConfig) (*Stream, error) {
	return c.CreateStream(ctx, name, cfg)
}

// DeleteStream removes a stream from the broker.
func (c *Client) DeleteStream(ctx context.Context, name string, opts ...DeleteStreamOption) error {
	do := deleteStreamOptions{}
	for _, fn := range opts {
		fn(&do)
	}
	_, err := c.request(ctx, func(seq uint64) ([]byte, error) {
		return proto.EncodeDeleteStream(seq, []byte(name), !do.keepData)
	})
	if err == nil {
		c.streams.forget(name)
	}
	return err
}

// StreamInfo returns metadata about a stream, or nil when there is none of
// that name.
func (c *Client) StreamInfo(ctx context.Context, name string) (*StreamInfo, error) {
	id, err := c.ask(ctx, "stream info", func(seq uint64) ([]byte, error) {
		return proto.EncodeGetStream(seq, []byte(name))
	})
	if IsNotFound(err) {
		c.streams.forget(name)
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	c.streams.set(name, uint32(id))
	return &StreamInfo{Name: name, StreamID: uint32(id)}, nil
}

// StreamExists checks if a stream exists.
func (c *Client) StreamExists(ctx context.Context, name string) (bool, error) {
	info, err := c.StreamInfo(ctx, name)
	return info != nil, err
}

// listPage is how many entries a list asks for at a time.
const listPage uint32 = 1000

// ListStreams returns all streams on the broker. The reply is paginated
// server-side; the client walks pages until a short one.
func (c *Client) ListStreams(ctx context.Context) ([]StreamInfo, error) {
	var out []StreamInfo
	for {
		body, err := c.request(ctx, func(seq uint64) ([]byte, error) {
			return proto.EncodeListStreams(seq, uint32(len(out)), listPage)
		})
		if err != nil {
			return nil, err
		}
		entries, err := proto.DecodeListStreamsBody(body)
		if err != nil {
			return nil, &ArbitroError{Code: ErrCodeInternalError, Message: "list streams: " + err.Error()}
		}
		for _, e := range entries {
			out = append(out, StreamInfo{Name: string(e.Name), StreamID: e.StreamID})
			c.streams.set(string(e.Name), e.StreamID)
		}
		if uint32(len(entries)) < listPage {
			return out, nil
		}
	}
}

// PurgeStream deletes all messages in a stream. Returns message count purged.
func (c *Client) PurgeStream(ctx context.Context, name string) (uint64, error) {
	return c.ask(ctx, "purge stream", func(seq uint64) ([]byte, error) {
		return proto.EncodePurgeStream(seq, []byte(name))
	})
}

// DrainSubject deletes all messages matching a subject pattern.
func (c *Client) DrainSubject(ctx context.Context, stream, subject string) (uint64, error) {
	return c.ask(ctx, "drain subject", func(seq uint64) ([]byte, error) {
		return proto.EncodeDrainSubject(seq, []byte(stream), []byte(subject))
	})
}

// DeleteMessage tombstones a single message by sequence number.
func (c *Client) DeleteMessage(ctx context.Context, stream string, msgSeq uint64) (bool, error) {
	deleted, err := c.ask(ctx, "delete message", func(seq uint64) ([]byte, error) {
		return proto.EncodeDeleteMessage(seq, []byte(stream), msgSeq)
	})
	// Only a missing stream is a legitimate false. Anything else — a
	// malformed frame, a shard error — must reach the caller: swallowing
	// it reports "nothing to delete" for a delete that never ran, and the
	// message stays deliverable while the caller believes it is gone.
	if IsNotFound(err) {
		return false, nil
	}
	return deleted > 0, err
}
