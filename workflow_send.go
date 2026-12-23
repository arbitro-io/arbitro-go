package arbitro

import (
	"context"
	"fmt"
	"time"
)

// begin starts an instance. The id of its first task is its own, so an instance
// begins once.
func (w *workflowWorker) begin(ctx context.Context, id string, input []byte) error {
	t := workflowTask{instance: id, context: input}
	_, err := w.client.publishTo(ctx, w.tasks, w.names.task(t), "wf:"+id+":0:0", t.encode(), 0)
	return err
}

func (w *workflowWorker) send(t workflowTask, cause uint64) error {
	id := fmt.Sprintf("wf:%s:%d:%d:%d", t.instance, t.step, t.attempt, cause)
	_, err := w.publish(w.tasks, w.names.task(t), id, t.encode(), 0)
	return err
}

// publish returns the seq of the message, or 0 when the broker had it already:
// that is as good as one it has now.
func (w *workflowWorker) publish(stream uint32, subject, msgID string, payload []byte, delay time.Duration) (uint64, error) {
	seq, err := w.client.publishTo(context.Background(), stream, subject, msgID, payload, delay)
	switch refused, _ := code(err); refused {
	case ErrCodeIdempotencyDuplicate:
		return 0, nil
	case ErrCodeInvalidLength: // what does not fit into a frame never will
		return 0, stepError(err.Error())
	}
	return seq, err
}
