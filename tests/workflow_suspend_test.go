//go:build integration

package tests

import (
	"fmt"
	"slices"
	"testing"

	"github.com/arbitro-io/arbitro-go"
)

// waits is a workflow whose first step waits and whose second one tells the
// context it got.
func waits(c *arbitro.Client, name string, timeoutMs uint64, runs, last *calls) *arbitro.WorkflowBuilder {
	return c.Workflow(name).Trigger("unused").
		SuspendStep("wait", timeoutMs,
			func(s arbitro.StepContext) (arbitro.StepOutcome, error) {
				runs.add(s.InstanceID)
				return arbitro.OutcomeSuspend([]byte("prepared:"+string(s.Input)), 0), nil
			},
			func(r arbitro.ResumeContext) (arbitro.StepResult, error) {
				return arbitro.StepResult{Context: []byte(string(r.State) + "|resumed:" + string(r.Event))}, nil
			}).
		OnTimeout(func(o arbitro.TimeoutContext) (arbitro.StepResult, error) {
			return arbitro.StepResult{Context: []byte("timed_out:" + string(o.State))}, nil
		}).
		Step("finalize", ends(last))
}

func TestWorkflowSuspendResume(t *testing.T) {
	c, runs, last := connectT(t), newCalls(), newCalls()
	wf := started(t, waits(c, uniqueName("suspres"), 0, runs, last))
	check(t, wf.TriggerWithID(ctx, "pay_1", []byte("init")))
	runs.reach(t, 1)
	check(t, wf.Resume(ctx, "pay_1", []byte("card_ok")))
	last.want(t, "prepared:init|resumed:card_ok")
}

func TestWorkflowSuspendTimeout(t *testing.T) {
	c, runs, last := connectT(t), newCalls(), newCalls()
	wf := started(t, waits(c, uniqueName("timeout"), 200, runs, last))
	check(t, wf.TriggerWithID(ctx, "to_1", []byte("start")))
	last.want(t, "timed_out:prepared:start")
}

func TestWorkflowCancel(t *testing.T) {
	c, runs, last := connectT(t), newCalls(), newCalls()
	wf := started(t, waits(c, uniqueName("cancel"), 200, runs, last))
	check(t, wf.TriggerWithID(ctx, "can_1", nil))
	runs.reach(t, 1)
	check(t, wf.Cancel(ctx, "can_1"))
	aMoment() // its timeout comes meanwhile
	last.want(t)
}

func TestWorkflowCancelThenResume(t *testing.T) {
	c, runs, last := connectT(t), newCalls(), newCalls()
	wf := started(t, waits(c, uniqueName("canthenres"), 0, runs, last))
	check(t, wf.TriggerWithID(ctx, "ctr_1", nil))
	runs.reach(t, 1)
	aMoment()
	check(t, wf.Cancel(ctx, "ctr_1"))
	aMoment()
	check(t, wf.Resume(ctx, "ctr_1", []byte("late")))
	aMoment()
	last.want(t)
}

const (
	manyWorkers   = 4
	manyInstances = 8
)

// manyWaits starts the workers, each with a client of its own, and instances
// that all wait.
func manyWaits(t *testing.T, last *calls) (handles []*arbitro.WorkflowHandle) {
	t.Helper()
	name, runs := uniqueName("distrib"), newCalls()
	for range manyWorkers {
		handles = append(handles, started(t, waits(connectT(t), name, 0, runs, last)))
	}
	for i := range manyInstances {
		check(t, handles[0].TriggerWithID(ctx, fmt.Sprint(i), []byte(fmt.Sprint(i))))
	}
	runs.reach(t, manyInstances)
	return handles
}

func TestWorkflowDistribSuspendResume(t *testing.T) {
	last := newCalls()
	handles := manyWaits(t, last)
	var want []string
	for i := range manyInstances {
		check(t, handles[i%manyWorkers].Resume(ctx, fmt.Sprint(i), []byte("ev")))
		want = append(want, fmt.Sprintf("prepared:%d|resumed:ev", i))
	}
	got := last.reach(t, manyInstances)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("got %q", got)
	}
}

func TestWorkflowDistribSuspendCancel(t *testing.T) {
	last := newCalls()
	handles := manyWaits(t, last)
	aMoment()
	for i := range manyInstances {
		check(t, handles[i%manyWorkers].Cancel(ctx, fmt.Sprint(i)))
	}
	aMoment()
	for i := range manyInstances {
		check(t, handles[(i+1)%manyWorkers].Resume(ctx, fmt.Sprint(i), []byte("late")))
	}
	aMoment()
	last.want(t)
}
