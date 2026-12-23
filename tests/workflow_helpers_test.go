//go:build integration

package tests

import (
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

// patience is how long a test waits for what must happen.
const patience = 5 * time.Second

// calls remembers what handlers were called with.
type calls struct {
	mu   sync.Mutex
	all  []string
	more chan struct{}
}

func newCalls() *calls { return &calls{more: make(chan struct{}, 1)} }

func (c *calls) add(what string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.all = append(c.all, what)
	select {
	case c.more <- struct{}{}:
	default:
	}
	return len(c.all)
}

func (c *calls) list() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.all)
}

// reach waits until there are n, and returns them all.
func (c *calls) reach(t *testing.T, n int) []string {
	t.Helper()
	late := time.After(patience)
	for {
		if all := c.list(); len(all) >= n {
			return all
		}
		select {
		case <-c.more:
		case <-late:
			t.Fatalf("%q: not %d within %v", c.list(), n, patience)
		}
	}
}

func (c *calls) want(t *testing.T, want ...string) {
	t.Helper()
	if all := c.reach(t, len(want)); !slices.Equal(all, want) {
		t.Fatalf("got %q, want %q", all, want)
	}
}

// aMoment is time for something that must not happen to happen.
func aMoment() { time.Sleep(300 * time.Millisecond) }

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func started(t *testing.T, flow *arbitro.WorkflowBuilder) *arbitro.WorkflowHandle {
	t.Helper()
	wf, err := flow.Start(context.Background())
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { stop(wf) })
	return wf
}

func stop(wf *arbitro.WorkflowHandle) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	wf.Stop(ctx)
}

func done(arbitro.StepContext) ([]byte, error) { return nil, nil }

func fails(why string) arbitro.StepFunc {
	return func(arbitro.StepContext) ([]byte, error) { return nil, fmt.Errorf("%s", why) }
}

func resumed(r arbitro.ResumeContext) (arbitro.StepResult, error) {
	return arbitro.StepResult{Context: r.Event}, nil
}

// parks tells `runs` and suspends.
func parks(runs *calls, what string) arbitro.SuspendRunFunc {
	return func(arbitro.StepContext) (arbitro.StepOutcome, error) {
		runs.add(what)
		return arbitro.OutcomeSuspend([]byte("state"), 0), nil
	}
}

// ends is a last step that tells its context.
func ends(all *calls) arbitro.StepFunc {
	return func(s arbitro.StepContext) ([]byte, error) {
		all.add(string(s.Input))
		return nil, nil
	}
}

// deadLetters are those of a workflow, each as "step: error".
func deadLetters(t *testing.T, c *arbitro.Client, name string) *calls {
	t.Helper()
	letters := newCalls()
	_, err := c.QueueSubscribe(context.Background(), "_wf_"+name+"_dlq", arbitro.QueueOptions{Group: "reader"},
		arbitro.WithHandler(func(m *arbitro.Msg) {
			head := m.Data()[2+binary.LittleEndian.Uint16(m.Data()):]
			why := head[7 : 7+binary.LittleEndian.Uint32(head[3:])]
			letters.add(fmt.Sprintf("%d: %s", binary.LittleEndian.Uint16(head), why))
			m.Ack()
		}))
	check(t, err)
	return letters
}
