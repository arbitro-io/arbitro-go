//go:build integration

package tests

import (
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

func service(t *testing.T, c *arbitro.Client, name string) *arbitro.Service {
	t.Helper()
	s, err := c.Service(name).Build(ctx)
	check(t, err)
	t.Cleanup(s.Close)
	return s
}

func answers(with string) arbitro.ServiceHandler {
	return func(*arbitro.Request) ([]byte, error) { return []byte(with), nil }
}

// hears asks and wants this answer.
func hears(t *testing.T, caller *arbitro.Service, target, method, say, want string) {
	t.Helper()
	got, err := caller.Request(ctx, target, method, []byte(say), patience)
	if err != nil || string(got) != want {
		t.Fatalf("%s: got %q %v, want %q", method, got, err, want)
	}
}

func TestRepliesReachTheProcessThatAsked(t *testing.T) {
	// The caller is the first service of its process, in both of them.
	if name := os.Getenv(partOf); name != "" {
		hears(t, service(t, connectT(t), name+"-caller"), name, "both", "child", "child")
		return
	}
	c, name := connectT(t), uniqueName("mirror")
	caller, mirror := service(t, c, name+"-caller"), service(t, c, name)
	var both sync.WaitGroup
	both.Add(2)
	mirror.Handle("both", func(r *arbitro.Request) ([]byte, error) {
		both.Done()
		both.Wait() // neither is answered before both have asked
		return r.Data(), nil
	})
	child := make(chan error, 1)
	go func() { child <- inAnotherProcess(t, name) }()
	hears(t, caller, name, "both", "parent", "parent")
	check(t, <-child)
}

func TestInstancesThatComeAndGoLeaveNothingBehind(t *testing.T) {
	c, name := connectT(t), uniqueName("mirror")
	for range 4 {
		s := service(t, c, name)
		s.Handle("echo", answers("x"))
		hears(t, s, name, "echo", "", "x")
		s.Close()
	}
	stream := "_svc-" + name
	all, err := c.ListConsumers(ctx, stream)
	check(t, err)
	if len(all) != 2 {
		t.Errorf("%d consumers", len(all))
	}
	// The names all clients agree on (service/names.rs, workers.rs).
	for _, consumer := range []string{stream + "-reply", stream + "-worker_1024x30000"} {
		if there, err := c.ConsumerExists(ctx, stream, consumer); !there {
			t.Errorf("no consumer %s: %v", consumer, err)
		}
	}
}

func TestAMethodIsNotTheStartOfAnother(t *testing.T) {
	c, name := connectT(t), uniqueName("store")
	s := service(t, c, name)
	for _, method := range []string{"get", "get_all", "get.old"} {
		s.Handle(method, answers(method))
	}
	for range 10 {
		hears(t, s, name, "get_all", "", "get_all")
		hears(t, s, name, "get.old", "", "get.old")
		hears(t, s, name, "get.new", "", "get")
	}
}

func TestAHandlerThatPanicsIsCalledAgain(t *testing.T) {
	c, name, runs := connectT(t), uniqueName("shaky"), newCalls()
	s := service(t, c, name)
	s.Handle("work", func(*arbitro.Request) ([]byte, error) {
		if runs.add("run") == 1 {
			panic("a bug of its own")
		}
		return []byte("done"), nil
	})
	hears(t, s, name, "work", "", "done")
	runs.want(t, "run", "run")
}

// What nobody can handle now goes round between the broker and the service.
func TestWhatIsGivenBackDoesNotComeAtOnce(t *testing.T) {
	c, name, runs := connectT(t), uniqueName("picky"), newCalls()
	s := service(t, c, name)
	s.Handle("fails", func(*arbitro.Request) ([]byte, error) {
		runs.add("run")
		return nil, errors.New("never")
	})
	check(t, s.Send(ctx, name, "fails", nil))
	check(t, s.Send(ctx, name, "unknown", nil))
	runs.reach(t, 2)
	aMoment()
	if n := c.Metrics().DeliveriesRecv; n >= 20 {
		t.Errorf("%d deliveries of two messages", n)
	}
}

// waitingRequest is one that nobody answers.
func waitingRequest(t *testing.T, caller *arbitro.Service, target string) <-chan error {
	t.Helper()
	asked := make(chan error, 1)
	go func() {
		_, err := caller.Request(ctx, target, "anything", nil, 10*time.Second)
		asked <- err
	}()
	time.Sleep(100 * time.Millisecond)
	return asked
}

func endsAtOnce(t *testing.T, asked <-chan error) {
	t.Helper()
	select {
	case err := <-asked:
		if !errors.Is(err, arbitro.ErrClosed) {
			t.Errorf("got %v", err)
		}
	case <-time.After(time.Second):
		t.Error("the request still waits")
	}
}

func TestClosingEndsTheRequestsThatWait(t *testing.T) {
	c, name := connectT(t), uniqueName("silent")
	service(t, c, name)
	caller := service(t, c, name+"-caller")
	asked := waitingRequest(t, caller, name)
	caller.Close()
	endsAtOnce(t, asked)
	endsAtOnce(t, waitingRequest(t, caller, name))
}

func TestClosingTheClientEndsTheRequestsThatWait(t *testing.T) {
	c, name := connectT(t), uniqueName("silent")
	service(t, c, name)
	mine := connectT(t)
	asked := waitingRequest(t, service(t, mine, name+"-caller"), name)
	mine.Close()
	endsAtOnce(t, asked)
}

func TestAClosedInstanceTakesNoRequests(t *testing.T) {
	name := uniqueName("pair")
	gone, stays := service(t, connectT(t), name), service(t, connectT(t), name)
	caller := service(t, connectT(t), name+"-caller")
	gone.Handle("who", answers("gone"))
	stays.Handle("who", answers("stays"))
	gone.Close()
	for range 10 {
		hears(t, caller, name, "who", "", "stays")
	}
}

func TestMoreThanTheWireCanSayIsRefused(t *testing.T) {
	c := connectT(t)
	if _, err := c.Service(uniqueName("many")).SetMaxInflight(65_536).Build(ctx); codeOf(err) != arbitro.ErrCodeInvalidConfig {
		t.Errorf("got %v", err)
	}
}
