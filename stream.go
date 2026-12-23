package arbitro

import (
	"context"
	"slices"
	"sync/atomic"
)

// Stream is a handle bound to one stream name, mirroring the Rust client's
// pre-resolved `stream_id: u32` pattern. The first publish/subscribe/info
// call lazy-resolves the broker-assigned ID; PublishAsync then skips the map
// lookup entirely.
//
// prefixBytes holds the client-configured subject prefix (with trailing dot)
// pre-converted to bytes, so PublishAsync can compose subjects without the
// double string→[]byte alloc that Client.PublishAsync suffers.
type Stream struct {
	client      *Client
	name        string
	streamID    *atomic.Uint32 // shared with the client's streamCache
	prefixBytes []byte
}

// Stream returns a handle bound to a stream name. No network calls — the
// stream ID is resolved lazily on the first Publish/Info call.
func (c *Client) Stream(name string) *Stream {
	s := &Stream{client: c, name: name, streamID: c.streams.entry(name)}
	if c.opts.prefix != "" {
		s.prefixBytes = []byte(c.opts.prefix + ".")
	}
	return s
}

// Publish sends a message to this stream and waits for broker confirmation.
func (s *Stream) Publish(ctx context.Context, subject string, payload []byte, opts ...PublishOption) error {
	return s.client.Publish(ctx, s.name, subject, payload, opts...)
}

// PublishAsync sends a message without waiting for confirmation. Hot path:
// once the stream ID is cached, this issues ONE allocation for the frame and
// encodes in-place (down from client.PublishAsync's 3 allocs: prefixed
// string, subject bytes, frame). Matches the Rust client's
// client.publish(stream_id, subject, payload) architecturally — a stack
// scratch was considered but Connection.Send only enqueues the slice, so
// the buffer must outlive the call.
//
// Returns ErrQueueFull when the outbound queue has no room — transient
// backpressure, not a dead connection; test for it with errors.Is. What else a
// nil does and does not say: see Client.PublishAsync.
func (s *Stream) PublishAsync(subject string, payload []byte, opts ...PublishOption) error {
	streamID := s.streamID.Load()
	if streamID == 0 {
		return s.client.published(errStreamUnknown(s.name))
	}
	subj := unsafeStringBytes(subject)
	if s.prefixBytes != nil {
		// Clipped, so the append always copies and never writes into the
		// prefix that other calls share.
		subj = append(slices.Clip(s.prefixBytes), subject...)
	}
	return s.client.publishNow(streamID, subj, msgIDOf(opts), payload)
}

// PublishBatch atomically publishes multiple messages.
func (s *Stream) PublishBatch(ctx context.Context, entries []BatchEntry) (uint64, error) {
	return s.client.PublishBatch(ctx, s.name, entries)
}

// DeleteMessage tombstones a single message by sequence number.
func (s *Stream) DeleteMessage(ctx context.Context, seq uint64) (bool, error) {
	return s.client.DeleteMessage(ctx, s.name, seq)
}

// Info returns stream metadata.
func (s *Stream) Info(ctx context.Context) (*StreamInfo, error) {
	return s.client.StreamInfo(ctx, s.name)
}

// Consumer returns a consumer context helper bound to this stream.
func (s *Stream) Consumer(cfg ConsumerConfig) *Consumer {
	return &Consumer{client: s.client, streamName: s.name, cfg: cfg}
}
