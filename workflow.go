package arbitro

import "context"

// A workflow is a chain of steps, kept by the clients: the broker has no code
// for it. Everything uses streams, one shared consumer, publishes with a
// message id, acks and nacks.
//
// What is promised: an instance outlives its worker, and the broker if that
// keeps its data on disk. Every step runs AT LEAST once: a worker that dies
// before it acks, or a handler that takes longer than AckWait, makes it run
// again. So handlers have to bear being called twice for the same step.
//
// A handler that returns an error or panics is called again, MaxRetries times.
// Then the task goes to the stream "_wf_{name}_dlq", and the steps before it
// are compensated.

// StepResult is returned by a step handler to pass context to the next step.
type StepResult struct {
	Context []byte
}

// StepContext provides per-step execution context.
type StepContext struct {
	// Context ends together with the one given to Start, or when the time
	// given to Stop is over. Stop alone does not end it.
	Context    context.Context
	Name       string
	InstanceID string
	StepIndex  uint16
	Attempt    uint8
	Input      []byte // accumulated context from previous steps
}

// StepOutcome is the return type for suspend step run handlers.
type StepOutcome struct {
	// If Done is non-nil, proceed to next step (or finish).
	Done *StepResult
	// If Suspend is non-nil, park the instance.
	Suspend *SuspendData
}

// SuspendData holds the state to persist while suspended.
type SuspendData struct {
	State     []byte // opaque state passed back to resume/timeout handler
	TimeoutMs uint64 // 0 = the one the step was added with
}

// OutcomeDone creates a StepOutcome that proceeds to the next step.
func OutcomeDone(result StepResult) StepOutcome {
	return StepOutcome{Done: &result}
}

// OutcomeSuspend creates a StepOutcome that suspends the instance. The broker
// keeps the time, so the timeout comes even if this worker does not live to see
// it. timeoutMs 0 is the one the step was added with.
func OutcomeSuspend(state []byte, timeoutMs uint64) StepOutcome {
	return StepOutcome{Suspend: &SuspendData{State: state, TimeoutMs: timeoutMs}}
}

// ResumeContext is passed to resume handlers when a suspended step
// receives an external event.
type ResumeContext struct {
	Name       string
	InstanceID string
	StepIndex  uint16
	State      []byte // state persisted by the run handler
	Event      []byte // payload of the resume event
}

// TimeoutContext is passed to timeout handlers when a suspended step
// times out without receiving a resume event.
type TimeoutContext struct {
	Name       string
	InstanceID string
	StepIndex  uint16
	State      []byte // state persisted by the run handler
}

// StepFunc is the function signature for a normal workflow step.
type StepFunc func(StepContext) ([]byte, error)

// SuspendRunFunc is the function signature for a suspend step's run handler.
type SuspendRunFunc func(StepContext) (StepOutcome, error)

// ResumeFunc is the function signature for a resume handler.
type ResumeFunc func(ResumeContext) (StepResult, error)

// TimeoutFunc is the function signature for a timeout handler.
type TimeoutFunc func(TimeoutContext) (StepResult, error)

// CompensateFunc is the function signature for a compensation (rollback).
type CompensateFunc func(StepContext) error
