package arbitro

import (
	"context"
	"slices"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// BatchSubscribeEntry is one filtered subscription inside a SubscribeBatch.
// An empty Filter inherits the consumer's, exactly as a plain Subscribe does.
type BatchSubscribeEntry struct {
	Filter  string
	Handler func(*Msg)
}

// SubscribeBatchFailure names one entry the broker refused.
type SubscribeBatchFailure struct {
	// Index in the slice the caller passed.
	Index  int
	Filter string
	// Wire error code — usually ErrCodeInvalidSubscriptionFilter.
	Code uint16
}

// SubscribeBatch opens N filtered subscriptions on one consumer in a SINGLE
// round-trip.
//
// A hundred Subscribe calls cost a hundred round-trips; the broker's work per
// subscription is a filter check and a binding, so the trip is nearly the
// whole cost. Every entry runs the same admission rules as Subscribe — the
// batch buys a trip, not a different contract.
//
// Returns the accepted subscriptions in the order requested. If the broker
// refused any entry, the error is *SubscribeBatchError, which names the
// offending indices and carries the accepted subscriptions so they can still
// be closed. A refused entry means its filter escapes the consumer's slice —
// a wiring mistake, not a runtime condition.
//
// The wire carries a consumer_id per entry, so a future variant could span
// several consumers. This one does not: that would need an ensureConsumer
// round-trip apiece, which is the cost being removed.
func (c *Client) SubscribeBatch(
	ctx context.Context, stream string, cfg ConsumerConfig, entries []BatchSubscribeEntry,
) ([]*Subscription, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	if len(entries) > proto.MaxSubscribeBatch {
		return nil, &ArbitroError{
			Code:    ErrCodeInvalidEntryCount,
			Message: "subscribe batch: too many entries",
		}
	}
	consumerID, err := c.ensureConsumer(ctx, stream, cfg)
	if err != nil {
		return nil, err
	}
	entries = slices.Clone(entries)
	subs := make([]*Subscription, len(entries))
	slot := c.slotOf(stream, cfg.Name)
	for i := range entries {
		e := &entries[i]
		if e.Filter == "" {
			e.Filter = cfg.Filter
		}
		subs[i] = c.newSubscription(consumerID, c.wireFilters(e.Filter), slot, e.Handler)
	}
	reply, err := c.openBatch(ctx, subs)
	if err != nil {
		// A whole-frame refusal: no entry has a verdict of its own, so none
		// of these routes may survive.
		for _, sub := range subs {
			sub.Close()
		}
		return nil, err
	}
	c.subs.setFanout(consumerID, slices.Contains(reply.FanoutConsumers, consumerID))
	if slot != nil {
		c.askForCursor(consumerID)
	}
	return splitRefused(entries, subs, reply.Errors)
}

// openBatch registers every subscription before the frame goes out, for the
// reason openSubscription does.
func (c *Client) openBatch(ctx context.Context, subs []*Subscription) (answer proto.SubscribeBatchReply, err error) {
	seq := c.conn.NextSeq()
	frame, err := proto.EncodeSubscribeBatch(seq, batchEntries(subs))
	if err != nil {
		return answer, err
	}
	reply, err := c.conn.Expect(seq)
	if err != nil {
		return answer, err
	}
	defer reply.Forget()
	for _, sub := range subs {
		sub.start(seq)
	}
	if err := c.conn.Send(ctx, frame); err != nil {
		return answer, err
	}
	body, err := c.replyBody(ctx, reply)
	if err != nil {
		return answer, err
	}
	if answer, err = proto.DecodeSubscribeBatchReply(body); err != nil {
		err = &ArbitroError{Code: ErrCodeInternalError, Message: "subscribe batch: malformed reply"}
	}
	return answer, err
}

func batchEntries(subs []*Subscription) []proto.SubscribeBatchEntry {
	entries := make([]proto.SubscribeBatchEntry, len(subs))
	for i, sub := range subs {
		entries[i] = proto.SubscribeBatchEntry{ConsumerID: sub.consumerID, SubID: sub.id, Filters: sub.filters}
	}
	return entries
}

// splitRefused closes the refused ones: leaving a route behind would strand
// deliveries meant for a sibling. The reply names only failures — this client
// allocated every id, so an id absent from it was accepted.
func splitRefused(entries []BatchSubscribeEntry, subs []*Subscription, refused []proto.SubscribeReject) ([]*Subscription, error) {
	codes := make(map[uint32]uint16, len(refused))
	for _, r := range refused {
		codes[r.SubscriptionID] = r.Code
	}
	accepted := make([]*Subscription, 0, len(subs))
	var failures []SubscribeBatchFailure
	for i, sub := range subs {
		code, bad := codes[sub.id]
		if !bad {
			accepted = append(accepted, sub)
			continue
		}
		sub.Close()
		failures = append(failures, SubscribeBatchFailure{Index: i, Filter: entries[i].Filter, Code: code})
	}
	if len(failures) > 0 {
		return nil, &SubscribeBatchError{Failures: failures, Accepted: accepted}
	}
	return accepted, nil
}
