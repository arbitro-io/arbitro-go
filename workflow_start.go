package arbitro

import (
	"context"
	"fmt"
	"sync"
)

// Start registers the workflow and begins processing. The worker stops when ctx
// ends, as if Stop had been called.
func (b *WorkflowBuilder) Start(ctx context.Context) (*WorkflowHandle, error) {
	if err := b.check(); err != nil {
		return nil, err
	}
	handlers, cancel := context.WithCancel(ctx)
	w := &workflowWorker{
		client: b.client, names: workflowNames(b.name), steps: b.steps,
		maxRetries: b.maxRetries, maxContext: b.maxContextSize,
		suspended: newSuspended(b.client.Closed()), handlers: handlers,
	}
	state, intakes, err := b.open(ctx, w)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("arbitro: workflow %q: %w", b.name, err)
	}
	stop, end := context.WithCancel(ctx)
	h := &WorkflowHandle{worker: w, stop: end, cancel: cancel, stopped: make(chan struct{})}
	go h.run(stop.Done(), state, intakes)
	return h, nil
}

func (b *WorkflowBuilder) check() error {
	b.expect(b.triggerSubject != "" || len(b.sources) > 0, "a Trigger or a Source is required")
	b.expect(len(b.steps) > 0, "at least one Step is required")
	b.expect(len(b.steps) < int(compensationBit), "%d steps are too many", len(b.steps))
	if b.mistake == "" {
		return nil
	}
	return &ArbitroError{Code: ErrCodeInvalidConfig, Message: fmt.Sprintf("workflow %q: %s", b.name, b.mistake)}
}

// open makes the streams and the subscriptions. After an error none is left
// open.
func (b *WorkflowBuilder) open(ctx context.Context, w *workflowWorker) (*Subscription, []intake, error) {
	if err := w.openStreams(ctx); err != nil {
		return nil, nil, err
	}
	// Before any task: a resume must find the instances that wait.
	state, err := w.followState(ctx)
	if err != nil {
		return nil, nil, err
	}
	var intakes []intake
	for _, o := range b.outsides() {
		in, err := b.takeFrom(ctx, w, o)
		if err != nil {
			return nil, nil, closeAll(err, state, intakes)
		}
		intakes = append(intakes, in)
	}
	tasks, err := b.join(ctx, w.tasks, w.names.internal("tasks"), w.names.internal("workers"), w.names.tasks())
	if err != nil {
		return nil, nil, closeAll(err, state, intakes)
	}
	return state, append(intakes, intake{tasks, w.react}), nil
}

func closeAll(why error, state *Subscription, intakes []intake) error {
	state.Close()
	for _, in := range intakes {
		in.from.Close()
	}
	return why
}

// run lasts until the last handler is done.
func (h *WorkflowHandle) run(stop <-chan struct{}, state *Subscription, intakes []intake) {
	var serving sync.WaitGroup
	for _, in := range intakes {
		serving.Go(func() { serve(in.from, stop, func(m *Msg) { h.worker.handle(m, in.do) }) })
	}
	serving.Wait()
	state.Close()
	h.stop()
	h.cancel()
	close(h.stopped)
}
