package arbitro

import (
	"fmt"
	"math"
	"time"
)

type stepDef struct {
	name       string
	run        SuspendRunFunc
	onResume   ResumeFunc     // of a suspend step
	onTimeout  TimeoutFunc    // of a suspend step (optional)
	timeoutMs  uint64         // of a suspend step whose run names none
	suspends   bool           // false: a normal step
	compensate CompensateFunc // optional
}

// WorkflowBuilder constructs a workflow with fluent API.
type WorkflowBuilder struct {
	client         *Client
	name           string
	triggerSubject string
	triggerStream  string
	sources        []sourceDef
	steps          []stepDef
	maxRetries     uint8
	ackWait        time.Duration
	maxInflight    uint16
	maxContextSize int
	mistake        string // the first call that made no sense; Start returns it
}

// Workflow starts building a client-side workflow/saga.
func (c *Client) Workflow(name string) *WorkflowBuilder {
	return &WorkflowBuilder{
		client:         c,
		name:           name,
		maxRetries:     3,
		ackWait:        30 * time.Second,
		maxInflight:    defaultMaxInflight,
		maxContextSize: 256 * 1024,
	}
}

// expect remembers the first thing that is not as it has to be.
func (b *WorkflowBuilder) expect(ok bool, format string, args ...any) *WorkflowBuilder {
	if !ok && b.mistake == "" {
		b.mistake = fmt.Sprintf(format, args...)
	}
	return b
}

// Trigger sets the subject filter that triggers the workflow.
func (b *WorkflowBuilder) Trigger(subject string) *WorkflowBuilder {
	b.triggerSubject = subject
	return b
}

// TriggerStream sets the stream to subscribe for triggers.
func (b *WorkflowBuilder) TriggerStream(stream string) *WorkflowBuilder {
	b.triggerStream = stream
	return b
}

// Source pipes messages from an external stream into this workflow.
// Each message matching subject on the given stream creates a new
// workflow instance. Multiple sources can be registered.
func (b *WorkflowBuilder) Source(streamName, subject string) *WorkflowBuilder {
	b.sources = append(b.sources, sourceDef{streamName: streamName, subject: subject})
	return b
}

// Step adds a named step to the workflow.
func (b *WorkflowBuilder) Step(name string, handler StepFunc) *WorkflowBuilder {
	b.steps = append(b.steps, stepDef{name: name, run: func(s StepContext) (StepOutcome, error) {
		context, err := handler(s)
		return OutcomeDone(StepResult{Context: context}), err
	}})
	return b
}

// SuspendStep adds a suspend step — the run handler can return
// OutcomeSuspend to release the worker and wait for an external event
// or timeout. timeoutMs 0 waits for ever.
func (b *WorkflowBuilder) SuspendStep(name string, timeoutMs uint64, run SuspendRunFunc, onResume ResumeFunc) *WorkflowBuilder {
	b.steps = append(b.steps, stepDef{
		name: name, suspends: true, run: run, onResume: onResume, timeoutMs: timeoutMs,
	})
	return b
}

// OnTimeout sets the timeout handler for the most recently added step, which
// has to be a suspend step. An instance that times out without one is a dead
// letter, and its earlier steps are compensated.
func (b *WorkflowBuilder) OnTimeout(handler TimeoutFunc) *WorkflowBuilder {
	last := len(b.steps) - 1
	if last < 0 || !b.steps[last].suspends {
		return b.expect(false, "OnTimeout has to follow a SuspendStep")
	}
	b.steps[last].onTimeout = handler
	return b
}

// Compensate attaches a compensation function to the named step.
//
// When a later step fails for good, the compensations of the steps before it
// run one at a time, the last step first. One that fails is tried again like a
// step, then it is a dead letter and the rest goes on.
func (b *WorkflowBuilder) Compensate(name string, handler CompensateFunc) *WorkflowBuilder {
	for i := len(b.steps) - 1; i >= 0; i-- {
		if b.steps[i].name == name {
			b.steps[i].compensate = handler
			return b
		}
	}
	return b.expect(false, "Compensate: there is no step %q before it", name)
}

// MaxRetries sets how often a handler that fails is called again (default 3).
// After that the task goes to the dead letter stream and the compensations of
// the steps before it run.
func (b *WorkflowBuilder) MaxRetries(n int) *WorkflowBuilder {
	b.maxRetries = uint8(n)
	return b.expect(n >= 0 && n <= math.MaxUint8, "MaxRetries %d is not in 0..255", n)
}

// AckWait sets how long a handler may take before another worker gets its
// message too (default 30s).
func (b *WorkflowBuilder) AckWait(d time.Duration) *WorkflowBuilder {
	b.ackWait = d
	return b.expect(d >= 0 && d.Milliseconds() <= math.MaxUint32, "AckWait %v is not in 0..49 days", d)
}

// MaxInflight sets how many messages are handled at once, by all workers of
// this workflow together (default 1000, and so is 0). Set less if the steps
// call something that cannot take as many.
func (b *WorkflowBuilder) MaxInflight(n int) *WorkflowBuilder {
	b.maxInflight = uint16(n)
	return b.expect(n >= 0 && n <= math.MaxUint16, "MaxInflight %d is not in 0..65535", n)
}

// MaxContextSize sets the maximum accumulated context bytes (default 256 KiB).
// A step whose result is larger has failed.
func (b *WorkflowBuilder) MaxContextSize(n int) *WorkflowBuilder {
	b.maxContextSize = n
	return b
}
