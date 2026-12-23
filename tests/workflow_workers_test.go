//go:build integration

package tests

import (
	"encoding/binary"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

func slow(starts, stops *calls, takes time.Duration) arbitro.StepFunc {
	return func(s arbitro.StepContext) ([]byte, error) {
		starts.add(s.InstanceID)
		time.Sleep(takes)
		stops.add(s.InstanceID)
		return nil, nil
	}
}

func TestSlowInstancesAreHandledTogetherAndOnce(t *testing.T) {
	c, starts, stops := connectT(t), newCalls(), newCalls()
	wf := started(t, c.Workflow(uniqueName("slow")).Trigger("unused").AckWait(time.Second).
		Step("slow", slow(starts, stops, 300*time.Millisecond)))
	for range 10 {
		_, err := wf.Trigger(ctx, nil)
		check(t, err)
	}
	began := time.Now()
	stops.reach(t, 10)
	if took := time.Since(began); took > time.Second {
		t.Errorf("one after the other: 10 steps of 0.3s took %v", took)
	}
	time.Sleep(1200 * time.Millisecond) // longer than AckWait
	if n := len(starts.list()); n != 10 {
		t.Errorf("%d runs of 10 instances", n)
	}
}

func TestWhatRunsWhenAWorkerStopsIsFinishedThere(t *testing.T) {
	first, second, name := connectT(t), connectT(t), uniqueName("stops")
	starts, stops := newCalls(), newCalls()
	flow := func(c *arbitro.Client) *arbitro.WorkflowBuilder {
		return c.Workflow(name).Trigger("unused").Step("slow", slow(starts, stops, 300*time.Millisecond))
	}
	wf := started(t, flow(first))
	check(t, wf.TriggerWithID(ctx, "a", nil))
	starts.reach(t, 1)
	check(t, wf.Stop(ctx))
	stops.want(t, "a")
	started(t, flow(second))
	aMoment()
	starts.want(t, "a")
}

func TestAnotherWorkerTakesOverFromOneThatDied(t *testing.T) {
	first, second, name := connectT(t), connectT(t), uniqueName("dies")
	began, runs, hang := newCalls(), newCalls(), make(chan struct{})
	defer close(hang)
	wf := started(t, first.Workflow(name).Trigger("unused").Step("one", func(s arbitro.StepContext) ([]byte, error) {
		began.add(s.InstanceID)
		<-hang
		return nil, nil
	}))
	started(t, second.Workflow(name).Trigger("other").Step("one", ends(runs)))
	for range 4 {
		_, err := wf.Trigger(ctx, []byte("x"))
		check(t, err)
	}
	held := len(began.reach(t, 1))
	aMoment()
	held = len(began.list())
	first.Close()
	if all := runs.reach(t, 4); len(all) != 4 || held == 0 {
		t.Fatalf("%q ran, and the other one held %d", all, held)
	}
}

func TestAnIDCanBeUsedAgainWhenItsInstanceIsOver(t *testing.T) {
	c, name, last := connectT(t), uniqueName("again"), newCalls()
	started(t, c.Workflow(name).Trigger("unused").Step("one", done).
		Step("two", func(arbitro.StepContext) ([]byte, error) { last.add("two"); return nil, nil }))
	// Past the window of its trigger, still inside the one of its second step.
	step0 := append(binary.LittleEndian.AppendUint16(nil, 5), "order\x00\x00\x00"...)
	for _, id := range []string{"first", "second"} {
		check(t, c.Publish(ctx, "_wf_"+name+"_tasks", "_wf."+name+".step.0", step0, arbitro.WithMsgID(id)))
	}
	last.want(t, "two", "two")
}

func TestWhatIsFinishedDoesNotStayOnTheDisk(t *testing.T) {
	c, name, runs := connectT(t), uniqueName("tidy"), newCalls()
	wf := started(t, c.Workflow(name).Trigger("unused").Step("one", ends(runs)))
	for range 50 {
		_, err := wf.Trigger(ctx, nil)
		check(t, err)
	}
	runs.reach(t, 50)
	aMoment()
	if left, err := c.PurgeStream(ctx, "_wf_"+name+"_tasks"); left != 0 || err != nil {
		t.Fatalf("%d messages of finished steps are left (%v)", left, err)
	}
}

// partOf names the workflow for the process that a test starts itself in.
const partOf = "ARBITRO_TEST_PART_OF"

func TestTwoProcessesNeverGiveTheSameID(t *testing.T) {
	if name := os.Getenv(partOf); name != "" {
		wf := started(t, connectT(t).Workflow(name).Trigger("unused").Step("one", done))
		if id, err := wf.Trigger(ctx, nil); err != nil {
			t.Fatalf("id %s: %v", id, err)
		}
		return
	}
	name := uniqueName("ids")
	for range 2 {
		again := exec.Command(os.Args[0], "-test.run=^TestTwoProcessesNeverGiveTheSameID$", "-test.v")
		again.Env = append(os.Environ(), partOf+"="+name)
		if out, err := again.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
	}
}
