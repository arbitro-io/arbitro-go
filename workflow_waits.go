package arbitro

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"
)

// maxPublishDelay is the longest the broker keeps a message for
// (MAX_DELAY_MS in arbitro-proto, pub_delayed_frame.rs).
const maxPublishDelay = 7 * 24 * time.Hour

func (w *workflowWorker) park(t workflowTask, seq uint64, state []byte, timeoutMs uint64) error {
	id := fmt.Sprintf("wf:%s:park:%d:%d", t.instance, t.step, seq)
	park, err := w.publish(w.state, w.names.park(t.instance), id, encodePark(t.step, state, t.context), 0)
	if err != nil || timeoutMs == 0 {
		return err
	}
	return w.endIn(t.instance, timeoutDue{step: t.step, park: park, leftMs: timeoutMs}, seq)
}

// endIn has the broker keep the time, so it runs without this worker. It keeps
// no message for longer than its limit: a longer wait takes several.
func (w *workflowWorker) endIn(id string, due timeoutDue, cause uint64) error {
	delayMs := min(due.leftMs, uint64(maxPublishDelay.Milliseconds()))
	due.leftMs -= delayMs
	msgID := fmt.Sprintf("wf:%s:timeout:%d:%d", id, due.step, cause)
	_, err := w.publish(w.tasks, w.names.timeout(id), msgID, due.encode(), time.Duration(delayMs)*time.Millisecond)
	return err
}

func (w *workflowWorker) resume(id string, event []byte) error {
	p := w.suspended.claimSoon(id)
	if p == nil {
		w.warn("resumed, but it does not wait", "instance", id)
		return nil
	}
	var wake func() (StepResult, error)
	if int(p.step) < len(w.steps) && w.steps[p.step].onResume != nil {
		wake = func() (StepResult, error) {
			return w.steps[p.step].onResume(ResumeContext{
				Name: string(w.names), InstanceID: id, StepIndex: p.step,
				State: bytes.Clone(p.state), Event: bytes.Clone(event),
			})
		}
	}
	return w.woken(id, p, "a resume", wake)
}

func (w *workflowWorker) timedOut(id string, due timeoutDue, seq uint64) error {
	if due.leftMs > 0 {
		return w.endIn(id, due, seq)
	}
	if err := w.suspended.readUpTo(due.park); err != nil {
		return err
	}
	p := w.suspended.claim(id, due.ends)
	if p == nil {
		return nil // resumed in time, as most are
	}
	var wake func() (StepResult, error)
	if int(p.step) < len(w.steps) && w.steps[p.step].onTimeout != nil {
		wake = func() (StepResult, error) {
			return w.steps[p.step].onTimeout(TimeoutContext{
				Name: string(w.names), InstanceID: id, StepIndex: p.step, State: bytes.Clone(p.state),
			})
		}
	}
	return w.woken(id, p, "its timeout", wake)
}

// cancel ends the wait of an instance. One that runs goes on.
func (w *workflowWorker) cancel(id string, seq uint64) error {
	park, waited := w.suspended.over(id, func(uint64) bool { return true })
	msgID := fmt.Sprintf("wf:%s:remove:%d", id, seq)
	if _, err := w.publish(w.state, w.names.over(id), msgID, nil, 0); err != nil {
		return err
	}
	if waited {
		w.discard(park)
	}
	return nil
}

// woken calls the handler. The wait is over when what comes next is with the
// broker. Until then the instance goes on waiting, and its event comes again.
func (w *workflowWorker) woken(id string, p *parked, what string, wake func() (StepResult, error)) error {
	var result StepResult
	var err error
	if wake == nil {
		p.failures = w.maxRetries // nobody will be there the next time either
		err = fmt.Errorf("nothing handles %s of step %d", what, p.step)
	} else {
		err = recovered(func() (err error) { result, err = wake(); return err })
	}
	if err = w.conclude(id, p, result, err); err != nil {
		w.suspended.release(id, p)
		return err
	}
	w.suspended.over(id, func(seq uint64) bool { return seq == p.seq })
	w.discard(p.seq)
	return nil
}

func (w *workflowWorker) conclude(id string, p *parked, result StepResult, err error) error {
	if err != nil {
		err = stepError(err.Error())
	} else {
		err = w.advance(id, p.step, p.seq, result.Context)
	}
	if failed := stepError(""); errors.As(err, &failed) {
		if p.failures < w.maxRetries {
			p.failures++
			return err
		}
		t := workflowTask{instance: id, step: p.step, attempt: p.failures, context: p.context}
		err = w.giveUp(t, p.seq, failed)
	}
	if err != nil {
		return err
	}
	msgID := fmt.Sprintf("wf:%s:remove:%d", id, p.seq)
	_, err = w.publish(w.state, w.names.over(id), msgID, binary.LittleEndian.AppendUint64(nil, p.seq), 0)
	return err
}

// discard only makes room: the others know that this wait is over.
func (w *workflowWorker) discard(park uint64) {
	if _, err := w.client.DeleteMessage(context.Background(), w.names.internal("state"), park); err != nil {
		w.warn("a wait that is over stays in the state stream", "seq", park, "error", err)
	}
}
