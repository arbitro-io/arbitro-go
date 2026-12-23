package arbitro

import (
	"context"
	"fmt"
)

// WorkflowHandle is the live handle to a running workflow.
type WorkflowHandle struct {
	worker  *workflowWorker
	stop    context.CancelFunc // take no more
	cancel  context.CancelFunc // the context of the handlers
	stopped chan struct{}      // the last handler is done
}

// Trigger manually fires the workflow with an auto-generated instance ID.
// Returns the generated instance ID.
func (h *WorkflowHandle) Trigger(ctx context.Context, payload []byte) (string, error) {
	id := uniqueID()
	return id, h.TriggerWithID(ctx, id, payload)
}

// TriggerWithID fires the workflow with an explicit instance ID (e.g. a
// business key like "ord_123"). The same ID can be used by external
// systems to address this workflow instance. Within five minutes the same ID
// again is an error (IsDuplicate), and nothing runs twice.
func (h *WorkflowHandle) TriggerWithID(ctx context.Context, instanceID string, payload []byte) error {
	return h.worker.begin(ctx, instanceID, payload)
}

// Resume a suspended workflow instance with an external event.
//
// The worker that gets it calls the resume handler of the step the instance
// waits in. An instance that does not wait within a second is not resumed.
func (h *WorkflowHandle) Resume(ctx context.Context, instanceID string, event []byte) error {
	return h.send(ctx, "resume", h.worker.names.resume(instanceID), instanceID, event)
}

// Cancel a suspended workflow instance. If the instance is currently
// running or doesn't exist, the cancel is a no-op (idempotent).
func (h *WorkflowHandle) Cancel(ctx context.Context, instanceID string) error {
	return h.send(ctx, "cancel", h.worker.names.cancel(instanceID), instanceID, nil)
}

func (h *WorkflowHandle) send(ctx context.Context, what, subject, id string, payload []byte) error {
	msgID := fmt.Sprintf("wf:%s:%s:%s", id, what, uniqueID())
	_, err := h.worker.client.publishTo(ctx, h.worker.tasks, subject, msgID, payload, 0)
	return err
}

// DLQStreamID returns the stream ID where failed instances land.
func (h *WorkflowHandle) DLQStreamID() uint32 {
	return h.worker.deadLetters
}

// Stop takes no more tasks and waits until the handlers that run are finished.
// When ctx ends before, their context is cancelled and the error is ctx.Err().
func (h *WorkflowHandle) Stop(ctx context.Context) error {
	h.stop()
	select {
	case <-h.stopped:
		return nil
	case <-ctx.Done():
		h.cancel()
		return ctx.Err()
	}
}
