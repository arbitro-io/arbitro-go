//go:build integration

package tests

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

func TestAWaitAndItsTimeoutSurviveTheBroker(t *testing.T) {
	b, all := newOwnBroker(t), newCalls()
	c := b.connect()
	wf := started(t, waitsTwice(c, "restart", 1000, all))
	check(t, wf.TriggerWithID(ctx, "order", nil))
	all.reach(t, 1)
	time.Sleep(100 * time.Millisecond)
	b.kill()
	b.up()
	all.want(t, "park 0", "timeout 0", "park 1")
	check(t, wf.Resume(ctx, "order", nil))
	all.want(t, "park 0", "timeout 0", "park 1", "resume 1")
}

// A stream that takes one message and refuses the next.
func fullDeadLetters(t *testing.T, c *arbitro.Client, name string) (stream string) {
	stream = "_wf_" + name + "_dlq"
	_, err := c.CreateStream(ctx, stream, arbitro.StreamConfig{
		SubjectFilter: "_wfdlq." + name + ".>", MaxMsgs: 1, Discard: arbitro.DiscardNew,
	})
	check(t, err)
	check(t, c.Publish(ctx, stream, "_wfdlq."+name+".x", []byte("in the way")))
	err = c.Publish(ctx, stream, "_wfdlq."+name+".x", nil)
	if codeOf(err) != arbitro.ErrCodeStreamFull {
		t.Fatalf("the stream is not full: %v", err)
	}
	return stream
}

func TestADeadLetterThatIsRefusedIsSentAgain(t *testing.T) {
	c, name, tries := connectT(t), uniqueName("full"), newCalls()
	letters := fullDeadLetters(t, c, name)
	wf := started(t, c.Workflow(name).Trigger("unused").MaxRetries(0).
		Step("fails", func(arbitro.StepContext) ([]byte, error) { tries.add("run"); return nil, errors.New("no") }))
	_, err := wf.Trigger(ctx, nil)
	check(t, err)
	tries.reach(t, 1)
	aMoment()
	_, err = c.PurgeStream(ctx, letters)
	check(t, err)
	deadLetters(t, c, name).want(t, "0: no")
}

func TestAMessageThatCannotBeginAnInstanceComesAgain(t *testing.T) {
	c, name, orders, runs := connectT(t), uniqueName("begins"), uniqueName("orders"), newCalls()
	_, err := c.CreateStream(ctx, orders, arbitro.StreamConfig{SubjectFilter: orders + ".>"})
	check(t, err)
	flow := func() *arbitro.WorkflowBuilder {
		return c.Workflow(name).Trigger(orders+".new").TriggerStream(orders).Step("one", ends(runs))
	}
	wf := started(t, flow())
	// Nowhere to put the instance.
	check(t, c.DeleteStream(ctx, "_wf_"+name+"_tasks"))
	check(t, c.Publish(ctx, orders, orders+".new", []byte("order")))
	aMoment()
	stop(wf)
	runs.want(t)
	started(t, flow())
	runs.want(t, "order")
}

func TestAWorkflowOfAClientWithAPrefix(t *testing.T) {
	prefix := uniqueName("tenant")
	c, err := arbitro.Connect(ctx, brokerAddr(), arbitro.WithPrefix(prefix))
	check(t, err)
	t.Cleanup(func() { c.Close() })
	orders, runs, last := uniqueName("orders"), newCalls(), newCalls()
	_, err = c.CreateStream(ctx, orders, arbitro.StreamConfig{SubjectFilter: prefix + ".>"})
	check(t, err)
	wf := started(t, c.Workflow(uniqueName("prefixed")).Trigger("new").TriggerStream(orders).
		SuspendStep("wait", 0, parks(runs, "run"), resumed).Step("last", ends(last)))
	check(t, c.Publish(ctx, orders, "new", nil))
	check(t, wf.TriggerWithID(ctx, "by-hand", nil))
	runs.want(t, "run", "run")
	check(t, wf.Resume(ctx, "by-hand", []byte("paid")))
	last.want(t, "paid")
}

func TestAWorkerStopsWithTheContextItWasStartedWith(t *testing.T) {
	c, starts, told := connectT(t), newCalls(), newCalls()
	life, end := context.WithCancel(ctx)
	defer end()
	wf, err := c.Workflow(uniqueName("context")).Trigger("unused").
		Step("long", func(s arbitro.StepContext) ([]byte, error) {
			starts.add("run")
			<-s.Context.Done()
			told.add("told")
			return nil, nil
		}).Start(life)
	check(t, err)
	_, err = wf.Trigger(ctx, nil)
	check(t, err)
	starts.reach(t, 1)

	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if err := wf.Stop(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("stopped although a handler runs: %v", err)
	}
	told.reach(t, 1) // the time it was given is over
	check(t, wf.Stop(ctx))
}
