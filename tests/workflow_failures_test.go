//go:build integration

package tests

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

// ctx is for tests that end no context.
var ctx = context.Background()

func TestAFailedResumeIsTriedAgain(t *testing.T) {
	c, name := connectT(t), uniqueName("resume-fails")
	runs, tries, last := newCalls(), newCalls(), newCalls()
	wf := started(t, c.Workflow(name).Trigger("unused").
		SuspendStep("wait", 0, parks(runs, "run"), func(r arbitro.ResumeContext) (arbitro.StepResult, error) {
			if tries.add("resume") == 1 {
				return arbitro.StepResult{}, errors.New("the bank is down")
			}
			return resumed(r)
		}).
		Step("last", ends(last)))
	check(t, wf.TriggerWithID(ctx, "order", nil))
	runs.reach(t, 1)
	check(t, wf.Resume(ctx, "order", []byte("paid")))
	last.want(t, "paid")
}

func TestAResumeThatNeverWorksIsADeadLetter(t *testing.T) {
	c, name := connectT(t), uniqueName("resume-dies")
	runs, tries, undone := newCalls(), newCalls(), newCalls()
	wf := started(t, c.Workflow(name).Trigger("unused").MaxRetries(2).
		Step("reserve", func(arbitro.StepContext) ([]byte, error) { return []byte("reserved"), nil }).
		Compensate("reserve", func(s arbitro.StepContext) error { undone.add(string(s.Input)); return nil }).
		SuspendStep("wait", 0, parks(runs, "run"), func(arbitro.ResumeContext) (arbitro.StepResult, error) {
			tries.add("resume")
			return arbitro.StepResult{}, errors.New("the bank is gone")
		}))
	letters := deadLetters(t, c, name)
	check(t, wf.TriggerWithID(ctx, "order", nil))
	runs.reach(t, 1)
	check(t, wf.Resume(ctx, "order", []byte("paid")))
	letters.want(t, "1: the bank is gone")
	undone.want(t, "reserved")
	aMoment()
	tries.want(t, "resume", "resume", "resume")
	letters.want(t, "1: the bank is gone")
}

func TestAPanicOfAStepIsAFailure(t *testing.T) {
	c, name := connectT(t), uniqueName("panics")
	tries := newCalls()
	wf := started(t, c.Workflow(name).Trigger("unused").MaxRetries(1).
		Step("one", func(s arbitro.StepContext) ([]byte, error) {
			tries.add(s.InstanceID)
			if s.InstanceID == "bad" {
				panic("a bug of its own")
			}
			return nil, nil
		}))
	letters := deadLetters(t, c, name)
	check(t, wf.TriggerWithID(ctx, "bad", nil))
	if letter := letters.reach(t, 1)[0]; !strings.Contains(letter, "a bug of its own") {
		t.Fatalf("got %q", letter)
	}
	check(t, wf.TriggerWithID(ctx, "good", nil))
	tries.want(t, "bad", "bad", "good")
}

func TestAContextThatIsTooBigIsAFailureOfItsStep(t *testing.T) {
	c, name := connectT(t), uniqueName("too-big")
	tries := newCalls()
	wf := started(t, c.Workflow(name).Trigger("unused").MaxRetries(2).MaxContextSize(1000).
		Step("grows", func(arbitro.StepContext) ([]byte, error) { tries.add("run"); return make([]byte, 1001), nil }).
		Step("never", done))
	letters := deadLetters(t, c, name)
	_, err := wf.Trigger(ctx, nil)
	check(t, err)
	letters.reach(t, 1)
	tries.want(t, "run", "run", "run")
	// One that comes in too big is told as well.
	_, err = wf.Trigger(ctx, make([]byte, 1001))
	check(t, err)
	letters.reach(t, 2)
	tries.want(t, "run", "run", "run")
}

func TestCompensationsGoOneAtATimeLastFirst(t *testing.T) {
	c, undone := connectT(t), newCalls()
	undo := func(what string, takes time.Duration) arbitro.CompensateFunc {
		return func(arbitro.StepContext) error { time.Sleep(takes); undone.add(what); return nil }
	}
	wf := started(t, c.Workflow(uniqueName("by-name")).Trigger("unused").MaxRetries(0).
		Step("reserve", done).Step("charge", done).Step("notify", done).Step("ship", fails("no trucks")).
		// The last one is the slowest: it has to be waited for.
		Compensate("charge", undo("charge", 200*time.Millisecond)).Compensate("reserve", undo("reserve", 0)))
	_, err := wf.Trigger(ctx, nil)
	check(t, err)
	undone.want(t, "charge", "reserve")
}

func TestAFailedCompensationIsTriedAgainAndTold(t *testing.T) {
	c, name, undone := connectT(t), uniqueName("undo-fails"), newCalls()
	wf := started(t, c.Workflow(name).Trigger("unused").MaxRetries(1).
		Step("reserve", done).
		Compensate("reserve", func(arbitro.StepContext) error { undone.add("reserve"); return nil }).
		Step("charge", done).
		Compensate("charge", func(arbitro.StepContext) error { undone.add("charge"); return errors.New("no refund") }).
		Step("ship", fails("no trucks")))
	letters := deadLetters(t, c, name)
	_, err := wf.Trigger(ctx, nil)
	check(t, err)
	undone.want(t, "charge", "charge", "reserve")
	// The high bit tells a compensation from its step.
	letters.want(t, "2: no trucks", "32769: no refund")
}

func TestABuilderThatNamesNoStepIsRefused(t *testing.T) {
	c := connectT(t)
	one := func() *arbitro.WorkflowBuilder {
		return c.Workflow(uniqueName("refused")).Trigger("unused").Step("one", done)
	}
	for what, flow := range map[string]*arbitro.WorkflowBuilder{
		"no such step":     one().Compensate("oen", func(arbitro.StepContext) error { return nil }),
		"no suspend step":  one().OnTimeout(func(arbitro.TimeoutContext) (arbitro.StepResult, error) { return arbitro.StepResult{}, nil }),
		"too many retries": one().MaxRetries(256),
		"too much at once": one().MaxInflight(65_536),
	} {
		if wf, err := flow.Start(ctx); err == nil {
			t.Errorf("%s: it started", what)
			stop(wf)
		}
	}
}
