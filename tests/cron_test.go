//go:build integration

package tests

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

// These wait for the clock, so they do it together.

func everySecond(t *testing.T, c *arbitro.Client, name string, handler arbitro.CronHandler) *arbitro.CronHandle {
	t.Helper()
	cron, err := c.Cron(name).Every("* * * * * *").Run(ctx, handler)
	check(t, err)
	t.Cleanup(func() { cron.Stop(ctx) })
	return cron
}

func counts(fires *calls) arbitro.CronHandler {
	return func(fire arbitro.CronFire) error {
		fires.add(strconv.FormatUint(fire.Index, 10))
		return nil
	}
}

func TestCronCreateAndStop(t *testing.T) {
	t.Parallel()
	fires := newCalls()
	cron := everySecond(t, connectT(t), uniqueName("basic"), counts(fires))
	fires.reach(t, 1)
	check(t, cron.Stop(ctx))
	n := len(fires.list())
	time.Sleep(1200 * time.Millisecond)
	if all := fires.list(); len(all) != n {
		t.Errorf("%q: it goes on after Stop", all)
	}
}

// Each fire goes to one of the workers, and to the others when that one dies.
func TestCronFailover(t *testing.T) {
	t.Parallel()
	name, fires := uniqueName("shared"), newCalls()
	first, second := connectT(t), connectT(t)
	everySecond(t, first, name, counts(fires))
	everySecond(t, second, name, counts(fires))
	fires.want(t, "1", "2")
	first.Close()
	n := len(fires.list())
	all := fires.reach(t, n+1)
	if slices.Sort(all); len(slices.Compact(all)) != n+1 {
		t.Errorf("%q: a fire went to both", all)
	}
}

func TestCronOverlapGuard(t *testing.T) {
	t.Parallel()
	steps := newCalls()
	everySecond(t, connectT(t), uniqueName("alone"), func(arbitro.CronFire) error {
		steps.add("start")
		time.Sleep(1200 * time.Millisecond) // the next fire is due meanwhile
		steps.add("end")
		return nil
	})
	if all := steps.reach(t, 3)[:3]; !slices.Equal(all, []string{"start", "end", "start"}) {
		t.Errorf("two handlers at once: %q", all)
	}
}

// The broker allows 1000 crons to a connection.
func TestACronThatWasStoppedDoesNotCount(t *testing.T) {
	c, name := connectT(t), uniqueName("again")
	for i := range 1001 {
		cron, err := c.Cron(name+strconv.Itoa(i)).Every("0 0 1 1 *").Run(ctx, counts(newCalls()))
		if err != nil {
			t.Fatalf("cron %d: %v", i, err)
		}
		check(t, cron.Stop(ctx))
	}
}

func TestACronNameHasALimit(t *testing.T) {
	c := connectT(t)
	for _, long := range []int{300, 70_000} {
		if _, err := c.Cron(strings.Repeat("c", long)).Every("0 0 1 1 *").Run(ctx, counts(newCalls())); err == nil {
			t.Errorf("a name of %d bytes was accepted", long)
		}
	}
}
