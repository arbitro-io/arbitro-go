package arbitro

import (
	"context"
	"fmt"
)

// intake is a subscription and what to do with its messages.
type intake struct {
	from *Subscription
	do   func(*Msg) error
}

type sourceDef struct {
	streamName string
	subject    string
}

// outside is a stream whose messages start instances.
type outside struct {
	stream  string
	subject string
	group   string
	end     string // of the ids of its instances
}

func (b *WorkflowBuilder) outsides() (all []outside) {
	if b.triggerSubject != "" && b.triggerStream != "" {
		all = append(all, outside{b.triggerStream, b.triggerSubject, "trigger", ""})
	}
	for i, src := range b.sources {
		all = append(all, outside{src.streamName, src.subject, fmt.Sprintf("src_%d", i), fmt.Sprintf("-%d", i)})
	}
	return all
}

func (b *WorkflowBuilder) takeFrom(ctx context.Context, w *workflowWorker, o outside) (in intake, err error) {
	stream, err := b.client.resolveStreamID(ctx, o.stream)
	if err != nil {
		return in, err
	}
	in.from, err = b.join(ctx, stream, o.stream, w.names.internal(o.group), b.client.prefixedFilter(o.subject))
	in.do = func(m *Msg) error {
		err := w.begin(context.Background(), fmt.Sprintf("%d-%d%s", stream, m.Seq(), o.end), m.Data())
		if IsDuplicate(err) {
			return nil
		}
		return err // it comes again until its instance has begun
	}
	return in, err
}

func (b *WorkflowBuilder) join(ctx context.Context, stream uint32, streamName, group, filter string) (*Subscription, error) {
	cfg := workerGroup{group, filter, b.maxInflight, b.ackWait}.consumer()
	return b.client.subscribeTo(ctx, stream, cfg, filter, b.client.slotOf(streamName, cfg.Name))
}
