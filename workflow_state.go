package arbitro

import (
	"context"
	"encoding/binary"
	"time"
)

// workflowWindow is how long a message id counts as seen.
const workflowWindow = 5 * time.Minute

func (w *workflowWorker) openStreams(ctx context.Context) (err error) {
	if w.tasks, err = w.openStream(ctx, "tasks", w.names.tasks(), RetentionWorkQueue); err != nil {
		return err
	}
	// Creating one that is there would take back the limits its user set.
	letters, err := w.client.StreamInfo(ctx, w.names.internal("dlq"))
	if err != nil {
		return err
	}
	if letters != nil {
		w.deadLetters = letters.StreamID
	} else if w.deadLetters, err = w.openStream(ctx, "dlq", w.names.deadLetters(), RetentionLimits); err != nil {
		return err
	}
	w.state, err = w.openStream(ctx, "state", w.names.states(), RetentionLimits)
	return err
}

func (w *workflowWorker) openStream(ctx context.Context, what, filter string, retention uint32) (uint32, error) {
	s, err := w.client.CreateStream(ctx, w.names.internal(what), StreamConfig{
		SubjectFilter: filter, Replicas: 1, Retention: retention, IdempotencyWindow: workflowWindow,
	})
	if err != nil {
		return 0, err
	}
	return s.streamID.Load(), nil
}

// followState reads the state stream. When it returns, everything that was
// parked before is known.
//
// Nobody acks here, so every subscription reads the stream from its start.
func (w *workflowWorker) followState(ctx context.Context) (*Subscription, error) {
	name, all := w.names.internal("state"), w.names.states()
	sub, err := w.client.subscribeTo(ctx, w.state, ConsumerConfig{
		Name: name, Group: name, Filter: all, Fanout: true, AckPolicy: AckNone,
	}, all, nil)
	if err != nil {
		return nil, err
	}
	go func() {
		for m := range sub.Messages() {
			w.learn(m)
		}
	}()
	if err := w.catchUp(ctx, name); err != nil {
		sub.Close()
		return nil, err
	}
	return sub, nil
}

func (w *workflowWorker) catchUp(ctx context.Context, stream string) error {
	mark, err := w.client.publishTo(ctx, w.state, w.names.mark(), "", nil, 0)
	if err != nil {
		return err
	}
	if err := w.suspended.readUpTo(mark); err != nil {
		return err
	}
	_, err = w.client.DeleteMessage(ctx, stream, mark)
	return err
}

func (w *workflowWorker) learn(m *Msg) {
	defer w.suspended.wasRead(m.Seq())
	kind, id, _ := w.names.parts("_wfstate.", m.Subject())
	switch kind {
	case "park":
		if p, ok := decodePark(m.Seq(), m.Data()); ok {
			w.suspended.park(id, p)
			return
		}
	case "remove": // of the park with this seq, or of whichever came before
		var park uint64
		if len(m.Data()) >= 8 {
			park = binary.LittleEndian.Uint64(m.Data())
		}
		w.suspended.over(id, func(seq uint64) bool { return seq < m.Seq() && (park == 0 || park == seq) })
		return
	}
	if m.Subject() != w.names.mark() {
		w.warn("not a message of its state", "subject", m.Subject(), "seq", m.Seq())
	}
}
