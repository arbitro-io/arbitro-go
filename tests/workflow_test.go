//go:build integration

package tests

import (
	"errors"
	"fmt"
	"testing"

	"github.com/arbitro-io/arbitro-go"
)

// outsideStream is one whose messages start instances.
func outsideStream(t *testing.T, c *arbitro.Client, prefix string) string {
	t.Helper()
	stream := uniqueName(prefix)
	_, err := c.CreateStream(ctx, stream, arbitro.StreamConfig{SubjectFilter: stream + ".>"})
	check(t, err)
	t.Cleanup(func() { c.DeleteStream(ctx, stream) })
	return stream
}

func says(all *calls, what string) arbitro.StepFunc {
	return func(s arbitro.StepContext) ([]byte, error) {
		all.add(what + "(" + string(s.Input) + ")")
		return []byte(what), nil
	}
}

func TestWorkflowHappyPath(t *testing.T) {
	c, all := connectT(t), newCalls()
	stream := outsideStream(t, c, "wf-happy")
	started(t, c.Workflow(uniqueName("happy")).Trigger(stream+".created").TriggerStream(stream).
		Step("validate", says(all, "validate")).Step("process", says(all, "process")).Step("notify", says(all, "notify")))
	check(t, c.Publish(ctx, stream, stream+".created", []byte("order")))
	all.want(t, "validate(order)", "process(validate)", "notify(process)")
}

func TestWorkflowSagaCompensation(t *testing.T) {
	c, undone := connectT(t), newCalls()
	stream := outsideStream(t, c, "wf-saga")
	started(t, c.Workflow(uniqueName("saga")).Trigger(stream+".created").TriggerStream(stream).MaxRetries(1).
		Step("charge", says(newCalls(), "charged")).
		Compensate("charge", func(s arbitro.StepContext) error { undone.add("undo " + string(s.Input)); return nil }).
		Step("ship", fails("shipping unavailable")))
	check(t, c.Publish(ctx, stream, stream+".created", []byte("order")))
	undone.want(t, "undo charged")
}

// The JSON helpers have unit coverage, but that only proves they transform
// bytes correctly in isolation. This proves the transformed bytes actually
// survive the trip through the broker into the next step.
func TestWorkflowJSONHelpersRoundTrip(t *testing.T) {
	c, last := connectT(t), newCalls()
	stream := outsideStream(t, c, "wf-json")
	type order struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		Total  int    `json:"total"`
	}
	started(t, c.Workflow(uniqueName("json")).Trigger(stream+".new").TriggerStream(stream).
		Step("price", func(s arbitro.StepContext) ([]byte, error) {
			return s.JSONMerge(map[string]any{"total": 250})
		}).
		Step("finish", func(s arbitro.StepContext) ([]byte, error) {
			return s.JSONMerge(map[string]any{"status": "shipped"})
		}).
		Step("tell", func(s arbitro.StepContext) ([]byte, error) {
			var o order
			err := s.JSON(&o)
			last.add(fmt.Sprintf("%+v", o))
			return nil, err
		}))
	check(t, c.Publish(ctx, stream, stream+".new", []byte(`{"id":"A-1","status":"new"}`)))
	// id came from the trigger, total from step 1, status overwritten by step 2.
	last.want(t, "{ID:A-1 Status:shipped Total:250}")
}

// A step that always fails stops at MaxRetries.
func TestWorkflowMaxRetriesStops(t *testing.T) {
	c, name, tries, undone := connectT(t), uniqueName("maxretry"), newCalls(), newCalls()
	wf := started(t, c.Workflow(name).Trigger("unused").MaxRetries(2).
		Step("ok", done).
		Compensate("ok", func(arbitro.StepContext) error { undone.add("undone"); return nil }).
		Step("always-fails", func(s arbitro.StepContext) ([]byte, error) {
			tries.add(fmt.Sprint(s.Attempt))
			return nil, errors.New("permanent failure")
		}))
	letters := deadLetters(t, c, name)
	_, err := wf.Trigger(ctx, nil)
	check(t, err)
	undone.want(t, "undone")
	aMoment()
	tries.want(t, "0", "1", "2")
	letters.want(t, "1: permanent failure")
}

func TestWorkflowManualTrigger(t *testing.T) {
	c, all := connectT(t), newCalls()
	wf := started(t, c.Workflow(uniqueName("manual")).Trigger("unused").
		Step("process", func(s arbitro.StepContext) ([]byte, error) { all.add(s.InstanceID); return nil, nil }))
	id, err := wf.Trigger(ctx, nil)
	check(t, err)
	all.want(t, id)
}

func TestWorkflowContextOverflow(t *testing.T) {
	c, name, last := connectT(t), uniqueName("overflow"), newCalls()
	wf := started(t, c.Workflow(name).Trigger("unused").MaxContextSize(512).MaxRetries(0).
		Step("big-output", func(arbitro.StepContext) ([]byte, error) { return make([]byte, 1024), nil }).
		Step("next", ends(last)))
	letters := deadLetters(t, c, name)
	_, err := wf.Trigger(ctx, nil)
	check(t, err)
	letters.want(t, "0: a context of 1024 bytes, over 512")
	last.want(t)
}

func TestWorkflowTriggerWithID(t *testing.T) {
	c, all := connectT(t), newCalls()
	wf := started(t, c.Workflow(uniqueName("twid")).Trigger("unused").
		Step("capture", func(s arbitro.StepContext) ([]byte, error) {
			all.add(s.InstanceID + " " + string(s.Input))
			return nil, nil
		}))
	check(t, wf.TriggerWithID(ctx, "ord_42", []byte("hello")))
	all.want(t, "ord_42 hello")
}

func TestWorkflowTriggerWithIDIdempotent(t *testing.T) {
	c, runs := connectT(t), newCalls()
	wf := started(t, c.Workflow(uniqueName("twidem")).Trigger("unused").Step("count", ends(runs)))
	check(t, wf.TriggerWithID(ctx, "idem_1", []byte("first")))
	if err := wf.TriggerWithID(ctx, "idem_1", []byte("second")); !arbitro.IsDuplicate(err) {
		t.Errorf("the second one: %v", err)
	}
	aMoment()
	runs.want(t, "first")
}

func TestWorkflowSource(t *testing.T) {
	c, runs := connectT(t), newCalls()
	first, second := outsideStream(t, c, "wfsrc-a"), outsideStream(t, c, "wfsrc-b")
	started(t, c.Workflow(uniqueName("source")).Source(first, first+".orders.>").Source(second, second+".>").
		Step("process", ends(runs)))
	check(t, c.Publish(ctx, first, first+".orders.new", []byte("a")))
	runs.want(t, "a")
	check(t, c.Publish(ctx, second, second+".x", []byte("b")))
	runs.want(t, "a", "b")
}
