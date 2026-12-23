//go:build integration

package tests

import (
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

func TestAStoppedHandlerIsNotCalled(t *testing.T) {
	c, name := connectT(t), uniqueName("store")
	s := service(t, c, name)
	s.Handle("get", answers("first"))
	newer := s.Handle("get", answers("newer"))
	hears(t, s, name, "get", "", "newer")
	newer.Stop()
	newer.Stop()
	hears(t, s, name, "get", "", "first")
}

func TestARequestThatRunsWhenTheServiceClosesIsAnswered(t *testing.T) {
	c, own, name, runs := connectT(t), connectT(t), uniqueName("slow"), newCalls()
	caller, slow := service(t, c, name+"-caller"), service(t, own, name)
	slow.Handle("work", func(*arbitro.Request) ([]byte, error) {
		runs.add("run")
		time.Sleep(200 * time.Millisecond)
		return []byte("done"), nil
	})
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		runs.reach(t, 1)
		slow.Close()
		select {
		case <-slow.Stopped():
			t.Error("stopped although a handler runs")
		default:
		}
		<-slow.Stopped()
		own.Close()
	}()
	hears(t, caller, name, "work", "", "done")
	<-closed
	runs.want(t, "run")
}
