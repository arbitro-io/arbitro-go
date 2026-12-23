package arbitro

import (
	"context"
	"fmt"
	"math"
	"time"
)

const (
	// serviceMaxAge: after that nobody waits for a reply, or for a call to be
	// carried out.
	serviceMaxAge = time.Hour
	// serviceAckWait is how long a handler may take before another instance gets
	// its request too.
	serviceAckWait = 30 * time.Second
	// serviceMaxInflight is the default of SetMaxInflight.
	serviceMaxInflight = 1024
)

// ServiceBuilder constructs a Service step by step.
type ServiceBuilder struct {
	client      *Client
	name        string
	maxInflight uint32
}

// Service returns a ServiceBuilder for the given name.
func (c *Client) Service(name string) *ServiceBuilder {
	return &ServiceBuilder{client: c, name: name, maxInflight: serviceMaxInflight}
}

// SetMaxInflight sets how many requests are handled at once, by all instances
// of the service together (default: 1024). At most 65535; 0 is no limit.
func (b *ServiceBuilder) SetMaxInflight(n uint32) *ServiceBuilder {
	b.maxInflight = n
	return b
}

// Build opens the service and takes requests. All instances of the same name,
// in any process, share them.
func (b *ServiceBuilder) Build(ctx context.Context) (*Service, error) {
	if b.maxInflight > math.MaxUint16 {
		return nil, &ArbitroError{
			Code: ErrCodeInvalidConfig, Message: fmt.Sprintf("service: max inflight %d is over 65535", b.maxInflight),
		}
	}
	names := serviceNames(b.name)
	stream, err := b.client.CreateStream(ctx, names.stream(), StreamConfig{
		SubjectFilter: names.everything(), MaxAge: serviceMaxAge, Replicas: 1,
	})
	if err != nil {
		return nil, fmt.Errorf("service create stream: %w", err)
	}
	streamID := stream.streamID.Load()
	mine := names.replies() + uniqueID() + "."
	replies, err := b.client.subscribeTo(ctx, streamID, repliers(names), mine+">", nil)
	if err != nil {
		return nil, fmt.Errorf("service reply consumer: %w", err)
	}
	group := workerGroup{names.workers(), names.methods() + ">", uint16(b.maxInflight), serviceAckWait}
	requests, err := b.client.subscribeTo(ctx, streamID, group.consumer(), group.filter, nil)
	if err != nil {
		replies.Close()
		return nil, fmt.Errorf("service worker consumer: %w", err)
	}
	stop, end := context.WithCancel(context.Background())
	s := &Service{
		names: names, client: b.client, stop: end, stopped: make(chan struct{}),
		replies: &serviceReplies{stream: streamID, prefix: mine, waiting: map[uint64]chan []byte{}},
	}
	go s.replies.take(replies)
	go s.run(stop.Done(), requests, replies)
	return s, nil
}

// repliers is one consumer for all instances: one of its own would outlive its
// instance.
func repliers(names serviceNames) ConsumerConfig {
	return ConsumerConfig{
		Name: names.repliers(), Group: names.repliers(), Filter: names.replies() + ">",
		Fanout: true, AckPolicy: AckExplicit, AckWait: serviceAckWait,
	}
}
