package arbitro

import (
	"context"
	"slices"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// Consumer is a convenience helper bound to a stream + consumer config.
type Consumer struct {
	client     *Client
	streamName string
	cfg        ConsumerConfig
}

// Subscribe creates the consumer (if needed) and starts receiving messages.
func (c *Consumer) Subscribe(ctx context.Context, opts ...SubscribeOption) (*Subscription, error) {
	return c.client.Subscribe(ctx, c.streamName, c.cfg, opts...)
}

// DeleteMessage tombstones a message by sequence number on the owning stream.
func (c *Consumer) DeleteMessage(ctx context.Context, seq uint64) (bool, error) {
	return c.client.DeleteMessage(ctx, c.streamName, seq)
}

// Pending returns the number of unacknowledged messages.
func (c *Consumer) Pending(ctx context.Context) (uint64, error) {
	name, _ := resolveConsumerNaming(c.cfg.Name, "", c.streamName)
	return c.client.GetPending(ctx, c.streamName, name)
}

// resolveConsumerNaming applies the consumer naming defaults shared by every
// arbitro client (arbitro-ts client.ts:521 is the reference):
//
//	name  = cfg.Name  else stream
//	group = cfg.Group else name else stream
//
// The group default is UNCONDITIONAL — it does NOT depend on the delivery
// mode. Two reasons:
//
//   - An empty group is never a useful request. On the broker an empty group
//     in queue mode allocates a real shared queue keyed (stream_id, ""), so
//     every no-group queue consumer on that stream silently lands in one
//     anonymous queue together. The broker now rejects an empty group
//     outright; filling it in is the client's job.
//   - Making the default conditional on the mode (the previous
//     `if !cfg.Fanout && group == ""` form) left fanout consumers sending an
//     empty group on the wire, which is exactly the request the broker
//     rejects.
//
// Defaulting the group to the consumer name is safe in fanout mode: the group
// only partitions delivery among consumers that SHARE it, and the consumer
// name is unique per stream, so a name-derived group is a group of one and
// fanout delivery is unchanged.
func resolveConsumerNaming(cfgName, cfgGroup, stream string) (name, group string) {
	name = cfgName
	if name == "" {
		name = stream
	}
	group = cfgGroup
	if group == "" {
		group = name
	}
	return name, group
}

func (c *Client) ensureConsumer(ctx context.Context, stream string, cfg ConsumerConfig) (uint32, error) {
	if err := cfg.Validate(); err != nil {
		return 0, err
	}
	streamID, err := c.resolveStreamID(ctx, stream)
	if err != nil {
		return 0, err
	}
	cfg.Name, cfg.Group = resolveConsumerNaming(cfg.Name, cfg.Group, stream)
	cfg.Filter = c.prefixedFilter(cfg.Filter)
	cfg.MaxSubjectInflights = slices.Clone(cfg.MaxSubjectInflights)
	for i, limit := range cfg.MaxSubjectInflights {
		cfg.MaxSubjectInflights[i].Pattern = c.prefixedFilter(limit.Pattern)
	}
	id, err := c.createConsumer(ctx, streamID, cfg)
	c.forgetIfGone(stream, err)
	return id, err
}

// createConsumer sends the name, the group and the filters of cfg as they are.
func (c *Client) createConsumer(ctx context.Context, streamID uint32, cfg ConsumerConfig) (uint32, error) {
	var deliverMode uint32 = 1 // Queue
	if cfg.Fanout {
		deliverMode = 0 // Fanout
	}
	if cfg.AckPolicy == AckExplicit && cfg.MaxInflight == 0 {
		cfg.MaxInflight = defaultMaxInflight // zero was no limit up to broker 0.8.0
	}
	id, err := c.ask(ctx, "create consumer", func(seq uint64) ([]byte, error) {
		return proto.EncodeCreateConsumer(
			seq, streamID,
			[]byte(cfg.Name), []byte(cfg.Group), []byte(cfg.Filter),
			cfg.MaxInflight, cfg.AckPolicy, cfg.DeliverPolicy, deliverMode,
			uint32(cfg.AckWait.Milliseconds()), cfg.StartSeq,
			subjectLimits(cfg.MaxSubjectInflights),
		)
	})
	return uint32(id), err
}

func subjectLimits(limits []SubjectLimit) []proto.SubjectLimitJSON {
	out := make([]proto.SubjectLimitJSON, len(limits))
	for i, sl := range limits {
		out[i] = proto.SubjectLimitJSON{Pattern: bytesArr([]byte(sl.Pattern)), Limit: sl.Limit}
	}
	return out
}

func bytesArr(b []byte) []int {
	arr := make([]int, len(b))
	for i, v := range b {
		arr[i] = int(v)
	}
	return arr
}
