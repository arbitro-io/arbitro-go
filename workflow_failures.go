package arbitro

import "fmt"

// failed: once more, with an attempt more, or never again.
func (w *workflowWorker) failed(t workflowTask, seq uint64, why error) error {
	if t.attempt >= w.maxRetries {
		return w.giveUp(t, seq, why)
	}
	t.attempt++
	return w.send(t, seq)
}

// giveUp tells it, and undoes what was done before.
func (w *workflowWorker) giveUp(t workflowTask, cause uint64, why error) error {
	w.warn("dead letter", "instance", t.instance, "step", t.step, "attempt", t.attempt, "error", why)
	id := fmt.Sprintf("wf:%s:dlq:%d:%d", t.instance, t.step, cause)
	if _, err := w.publish(w.deadLetters, w.names.deadLetter(t), id, t.deadLetter(why.Error()), 0); err != nil {
		return err
	}
	return w.undoBefore(t, cause)
}

// undoBefore: one at a time, the last step first. Each hands over to the one
// before it.
func (w *workflowWorker) undoBefore(t workflowTask, cause uint64) error {
	for i := min(int(t.index()), len(w.steps)) - 1; i >= 0; i-- {
		if w.steps[i].compensate != nil {
			t.step, t.attempt = compensationBit|uint16(i), 0
			return w.send(t, cause)
		}
	}
	return nil
}

func (w *workflowWorker) compensate(t workflowTask, seq uint64) error {
	if int(t.index()) >= len(w.steps) {
		// A newer version of the workflow has it, and a worker of its own.
		return fmt.Errorf("there is no step %d here", t.index())
	}
	if undo := w.steps[t.index()].compensate; undo != nil {
		if err := recovered(func() error { return undo(w.contextOf(t)) }); err != nil {
			w.warn("a compensation failed", "instance", t.instance, "step", t.index(), "attempt", t.attempt, "error", err)
			return w.failed(t, seq, err)
		}
	}
	return w.undoBefore(t, seq)
}
