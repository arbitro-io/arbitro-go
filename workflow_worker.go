package arbitro

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
)

// workflowWorker takes the messages of its workflow and runs the handlers.
//
// Every message it sends has an id made of the one that caused it, so handling
// a message twice sends the same things, and the broker keeps one. A message is
// acked when everything it causes is with the broker.
type workflowWorker struct {
	client      *Client
	names       workflowNames
	steps       []stepDef
	maxRetries  uint8
	maxContext  int
	suspended   *suspended
	handlers    context.Context // what the handlers get
	tasks       uint32          // ids of the streams
	deadLetters uint32
	state       uint32
}

// stepError says that the step failed. It is counted, and in the end it is a
// dead letter. Any other error is nobody's fault: the message comes again.
type stepError string

func (e stepError) Error() string { return string(e) }

func (w *workflowWorker) warn(what string, args ...any) {
	w.client.conn.Logger().Warn("arbitro: workflow: "+what, append(args, "workflow", string(w.names))...)
}

func (w *workflowWorker) handle(m *Msg, do func(*Msg) error) {
	if err := do(m); err != nil {
		w.warn("again later", "seq", m.Seq(), "error", err)
		m.NackDelay(retryAfter)
		return
	}
	m.Ack()
}

// react handles a message of the task stream.
func (w *workflowWorker) react(m *Msg) error {
	kind, id, _ := w.names.parts("_wf.", m.Subject())
	switch kind {
	case "step":
		if t, ok := decodeTask(m.Data()); ok {
			return w.step(t, m.Seq())
		}
	case "compensate":
		if t, ok := decodeTask(m.Data()); ok {
			return w.compensate(t, m.Seq())
		}
	case "resume":
		return w.resume(id, m.Data())
	case "timeout":
		if due, ok := decodeDue(m.Data()); ok {
			return w.timedOut(id, due, m.Seq())
		}
	case "cancel":
		return w.cancel(id, m.Seq())
	}
	// It would be the same every time it came.
	w.warn("not a task, dropped", "subject", m.Subject(), "seq", m.Seq())
	return nil
}

func (w *workflowWorker) step(t workflowTask, seq uint64) error {
	if int(t.step) >= len(w.steps) {
		// A newer version of the workflow has it, and a worker of its own.
		return fmt.Errorf("there is no step %d here", t.step)
	}
	if err := w.checkSize(t.context); err != nil {
		return w.giveUp(t, seq, err)
	}
	err := w.run(w.steps[t.step], t, seq)
	if failed := stepError(""); errors.As(err, &failed) {
		return w.failed(t, seq, failed)
	}
	return err
}

func (w *workflowWorker) run(step stepDef, t workflowTask, seq uint64) error {
	var out StepOutcome
	err := recovered(func() (err error) { out, err = step.run(w.contextOf(t)); return err })
	switch {
	case err != nil:
		w.warn("a step failed", "instance", t.instance, "step", t.step, "attempt", t.attempt, "error", err)
		return stepError(err.Error())
	case out.Done != nil:
		return w.advance(t.instance, t.step, seq, out.Done.Context)
	case out.Suspend != nil:
		return w.park(t, seq, out.Suspend.State, cmp.Or(out.Suspend.TimeoutMs, step.timeoutMs))
	}
	return stepError("the outcome is neither done nor suspended")
}

func (w *workflowWorker) contextOf(t workflowTask) StepContext {
	return StepContext{
		Context: w.handlers, Name: string(w.names), InstanceID: t.instance,
		StepIndex: t.index(), Attempt: t.attempt, Input: bytes.Clone(t.context),
	}
}

func (w *workflowWorker) checkSize(context []byte) error {
	if len(context) > w.maxContext {
		return stepError(fmt.Sprintf("a context of %d bytes, over %d", len(context), w.maxContext))
	}
	return nil
}

// advance: step is done, the next one goes on with its result.
func (w *workflowWorker) advance(id string, step uint16, cause uint64, result []byte) error {
	if err := w.checkSize(result); err != nil {
		return err
	}
	if int(step)+1 == len(w.steps) {
		return nil
	}
	return w.send(workflowTask{instance: id, step: step + 1, context: result}, cause)
}
