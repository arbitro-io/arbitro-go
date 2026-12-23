//go:build integration

package tests

import (
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

// waitsTwice has two steps that wait. The first one gives up after timeoutMs.
func waitsTwice(c *arbitro.Client, name string, timeoutMs uint64, all *calls) *arbitro.WorkflowBuilder {
	wakes := func(what string) arbitro.ResumeFunc {
		return func(arbitro.ResumeContext) (arbitro.StepResult, error) {
			all.add(what)
			return arbitro.StepResult{}, nil
		}
	}
	return c.Workflow(name).Trigger("unused").
		SuspendStep("first", timeoutMs, parks(all, "park 0"), wakes("resume 0")).
		OnTimeout(func(arbitro.TimeoutContext) (arbitro.StepResult, error) {
			all.add("timeout 0")
			return arbitro.StepResult{}, nil
		}).
		SuspendStep("second", 0, parks(all, "park 1"), wakes("resume 1"))
}

func TestAnOldTimeoutDoesNotTouchALaterWait(t *testing.T) {
	c, all := connectT(t), newCalls()
	wf := started(t, waitsTwice(c, uniqueName("old-timeout"), 400, all))
	check(t, wf.TriggerWithID(ctx, "order", nil))
	all.reach(t, 1)
	check(t, wf.Resume(ctx, "order", nil))
	all.reach(t, 3)
	// The timeout of the first wait comes while the second one lasts.
	time.Sleep(600 * time.Millisecond)
	check(t, wf.Resume(ctx, "order", nil))
	all.want(t, "park 0", "resume 0", "park 1", "resume 1")
}

func TestAWaitThatIsOverIsOverForTheNextWorker(t *testing.T) {
	c, name, all, after := connectT(t), uniqueName("over"), newCalls(), newCalls()
	wf := started(t, waitsTwice(c, name, 0, all))
	check(t, wf.TriggerWithID(ctx, "order", nil))
	for _, soFar := range []int{1, 3} {
		all.reach(t, soFar)
		check(t, wf.Resume(ctx, "order", nil))
	}
	all.reach(t, 4)
	aMoment()
	stop(wf)

	wf = started(t, waitsTwice(c, name, 0, after))
	check(t, wf.Resume(ctx, "order", nil))
	aMoment()
	after.want(t)
}

func TestATimeoutOutlivesItsWorker(t *testing.T) {
	first, second, name, all := connectT(t), connectT(t), uniqueName("outlives"), newCalls()
	wf := started(t, waitsTwice(first, name, 600, all))
	check(t, wf.TriggerWithID(ctx, "order", nil))
	all.reach(t, 1)
	time.Sleep(100 * time.Millisecond)
	stop(wf)
	check(t, first.Close())

	started(t, waitsTwice(second, name, 600, all))
	all.want(t, "park 0", "timeout 0", "park 1")
}

func TestAParkedInstanceIsResumedByTheNextWorker(t *testing.T) {
	first, second, name := connectT(t), connectT(t), uniqueName("next")
	runs, last := newCalls(), newCalls()
	flow := func(c *arbitro.Client) *arbitro.WorkflowBuilder {
		return c.Workflow(name).Trigger("unused").
			SuspendStep("wait", 0, parks(runs, "run"), resumed).Step("last", ends(last))
	}
	wf := started(t, flow(first))
	check(t, wf.TriggerWithID(ctx, "order", nil))
	runs.reach(t, 1)
	time.Sleep(100 * time.Millisecond)
	stop(wf)
	check(t, first.Close())

	wf = started(t, flow(second))
	check(t, wf.Resume(ctx, "order", []byte("paid")))
	last.want(t, "paid")
	runs.want(t, "run")
}

func TestAWaitThatEndsWithNobodyForItIsTold(t *testing.T) {
	c, name := connectT(t), uniqueName("nobody")
	wf := started(t, c.Workflow(name).Trigger("unused").SuspendStep("wait", 100, parks(newCalls(), ""), resumed))
	letters := deadLetters(t, c, name)
	_, err := wf.Trigger(ctx, nil)
	check(t, err)
	letters.want(t, "0: nothing handles its timeout of step 0")
}

func TestTheSameInstanceIsCancelledTwice(t *testing.T) {
	c, runs, last := connectT(t), newCalls(), newCalls()
	wf := started(t, c.Workflow(uniqueName("twice")).Trigger("unused").
		SuspendStep("wait", 0, parks(runs, "run"), resumed).Step("last", ends(last)))
	// The first one comes too early to find it.
	check(t, wf.Cancel(ctx, "order"))
	aMoment()
	check(t, wf.TriggerWithID(ctx, "order", nil))
	runs.reach(t, 1)
	aMoment()
	check(t, wf.Cancel(ctx, "order"))
	aMoment()
	check(t, wf.Resume(ctx, "order", nil))
	aMoment()
	last.want(t)
}
