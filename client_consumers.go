package arbitro

import (
	"context"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// CreateConsumer creates a consumer on the broker. Returns the consumer ID.
func (c *Client) CreateConsumer(ctx context.Context, stream string, cfg ConsumerConfig) (uint32, error) {
	return c.ensureConsumer(ctx, stream, cfg)
}

// UpsertConsumer is the create-or-return-existing variant of CreateConsumer,
// mirroring arbitro-client-tokio's Client::upsert_consumer (client.rs:783) and
// the local UpsertStream idiom. ConsumerAlreadyExists is the idempotent path:
// the existing consumer's ID is resolved and returned.
func (c *Client) UpsertConsumer(ctx context.Context, stream string, cfg ConsumerConfig) (uint32, error) {
	return c.ensureConsumer(ctx, stream, cfg)
}

// DeleteConsumer removes a consumer by stream name and consumer name. Its
// subscriptions on this client end.
func (c *Client) DeleteConsumer(ctx context.Context, stream, name string) error {
	consumerID, err := c.onConsumer(ctx, stream, name, "delete consumer", proto.EncodeDeleteConsumer)
	if err == nil {
		for _, sub := range c.subs.consumerSubs(consumerID) {
			sub.end()
		}
	}
	return err
}

// GetPending returns the number of unacknowledged (delivered but not yet
// acked) messages for a consumer — a live broker round-trip via
// ConsumerStats (G13), equivalent to NATS JetStream's num_ack_pending.
// Mirrors arbitro-client-tokio's Client::get_pending (client.rs:703).
func (c *Client) GetPending(ctx context.Context, stream, name string) (uint64, error) {
	consumerID, err := c.consumerByName(ctx, stream, name)
	if err != nil {
		return 0, err
	}
	// RepOk body packs the live pending-ack count in place of ref_seq.
	return c.ask(ctx, "get pending", func(seq uint64) ([]byte, error) {
		return proto.EncodeConsumerStats(seq, consumerID)
	})
}

// PauseConsumer pauses delivery to a consumer.
func (c *Client) PauseConsumer(ctx context.Context, stream, name string) error {
	_, err := c.onConsumer(ctx, stream, name, "pause consumer", proto.EncodePauseConsumer)
	return err
}

// ResumeConsumer resumes delivery to a paused consumer.
func (c *Client) ResumeConsumer(ctx context.Context, stream, name string) error {
	_, err := c.onConsumer(ctx, stream, name, "resume consumer", proto.EncodeResumeConsumer)
	return err
}

// onConsumer runs a request that addresses a consumer by its number: the wire
// has no room for the name.
func (c *Client) onConsumer(
	ctx context.Context, stream, name, what string, encode func(seq uint64, consumerID uint32) ([]byte, error),
) (uint32, error) {
	consumerID, err := c.consumerByName(ctx, stream, name)
	if err != nil {
		return 0, err
	}
	_, err = c.ask(ctx, what, func(seq uint64) ([]byte, error) { return encode(seq, consumerID) })
	return consumerID, err
}

// ConsumerInfo returns metadata about a consumer, or nil when there is none of
// that name.
func (c *Client) ConsumerInfo(ctx context.Context, stream, name string) (*ConsumerInfo, error) {
	streamID, err := c.resolveStreamID(ctx, stream)
	if err != nil {
		return nil, err
	}
	// TODO: parse full consumer info from JSON body
	if _, err := c.resolveConsumerID(ctx, streamID, name); IsNotFound(err) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	return &ConsumerInfo{Name: name, StreamID: streamID}, nil
}

// ConsumerExists reports whether the broker has a consumer registered under
// (stream, name). Mirrors arbitro-client-tokio's Client::consumer_exists
// (client.rs:725) and the local StreamExists idiom — ConsumerInfo maps
// ConsumerNotFound/StreamNotFound to (nil, nil), so a missing consumer is
// reported as (false, nil), not an error.
func (c *Client) ConsumerExists(ctx context.Context, stream, name string) (bool, error) {
	info, err := c.ConsumerInfo(ctx, stream, name)
	return info != nil, err
}

// ListConsumers returns all consumers for a stream. Pass stream="" to list
// consumers across every stream (broker semantic: stream_id=0).
//
// The returned ConsumerInfo carries IDs only — Name and Filter stay empty.
// The ListConsumers reply is a fixed 13-byte-per-entry binary body
// (consumer_id, stream_id, queue_id, paused; dispatch_v2::v2_list_consumers)
// with no room for names. Use ConsumerInfo(stream, name) when the name
// matters; match on ConsumerID here.
func (c *Client) ListConsumers(ctx context.Context, stream string) ([]ConsumerInfo, error) {
	var streamID uint32
	if stream != "" {
		id, err := c.resolveStreamID(ctx, stream)
		if err != nil {
			return nil, err
		}
		streamID = id
	}
	var out []ConsumerInfo
	for {
		body, err := c.request(ctx, func(seq uint64) ([]byte, error) {
			return proto.EncodeListConsumers(seq, streamID, uint32(len(out)), listPage)
		})
		if err != nil {
			return nil, err
		}
		entries, err := proto.DecodeListConsumersBody(body)
		if err != nil {
			return nil, &ArbitroError{Code: ErrCodeInternalError, Message: "list consumers: " + err.Error()}
		}
		for _, e := range entries {
			out = append(out, ConsumerInfo{ConsumerID: e.ConsumerID, StreamID: e.StreamID})
		}
		if uint32(len(entries)) < listPage {
			return out, nil
		}
	}
}
