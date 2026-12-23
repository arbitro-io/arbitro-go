package arbitro

import (
	"testing"
	"time"
)

// Fixed: the other clients read and write the same bytes (workflow/codec.rs).
func TestTheBytesOfAWorkflowAreFixed(t *testing.T) {
	task := workflowTask{instance: "ord-7", step: 3, attempt: 2, context: []byte("ctx")}
	for what, both := range map[string][2]string{
		"task":        {string(task.encode()), "\x05\x00ord-7\x03\x00\x02ctx"},
		"dead letter": {string(task.deadLetter("no")), "\x05\x00ord-7\x03\x00\x02\x02\x00\x00\x00noctx"},
		"park":        {string(encodePark(4, []byte("state"), []byte("ctx"))), "\x04\x00\x05\x00\x00\x00statectx"},
		"timeout":     {string(timeoutDue{4, 9, 7}.encode()), "\x04\x00\x09\x00\x00\x00\x00\x00\x00\x00\x07\x00\x00\x00\x00\x00\x00\x00"},
	} {
		if both[0] != both[1] {
			t.Errorf("%s: %q, want %q", what, both[0], both[1])
		}
	}
}

func TestATaskComesBackAsItWasWritten(t *testing.T) {
	bytes := workflowTask{instance: "ord-7", step: 3, attempt: 2, context: []byte("ctx")}.encode()
	back, ok := decodeTask(bytes)
	if !ok || back.instance != "ord-7" || back.step != 3 || back.attempt != 2 || string(back.context) != "ctx" {
		t.Errorf("got %+v", back)
	}
	for short := range len(bytes) - 3 {
		if _, ok := decodeTask(bytes[:short]); ok {
			t.Errorf("%d bytes are a task", short)
		}
	}
	if _, ok := decodePark(9, []byte("\x04\x00\x05\x00\x00\x00stat")); ok {
		t.Error("half a park is a park")
	}
}

func TestATimeoutEndsItsOwnWaitOnly(t *testing.T) {
	p, _ := decodePark(9, encodePark(4, nil, nil))
	older, _ := decodeDue(nil)
	for due, want := range map[timeoutDue]bool{
		{step: 4, park: 9}: true, {step: 4}: true, older: true, {step: 4, park: 8}: false, {step: 3}: false,
	} {
		if due.ends(p) != want {
			t.Errorf("%+v ends the wait of step 4, parked by 9: %v", due, !want)
		}
	}
}

func TestTheSubjectOfAnotherWorkflowIsNothing(t *testing.T) {
	names := workflowNames("pay")
	if kind, id, ok := names.parts("_wf.", "_wf.pay.resume.a.b"); kind != "resume" || id != "a.b" || !ok {
		t.Errorf("got %q %q", kind, id)
	}
	for _, other := range []string{"_wf.payments.resume.a.b", "_wf.pa.resume.a.b"} {
		if _, _, ok := names.parts("_wf.", other); ok {
			t.Errorf("%s is one of pay", other)
		}
	}
}

func anyWait(*parked) bool { return true }

func TestOneHandlerAtATimeHasAWait(t *testing.T) {
	all := newSuspended(nil)
	all.park("a", &parked{seq: 5})
	taken := all.claim("a", anyWait)
	// The stream is read again: that does not free it.
	all.park("a", &parked{seq: 5})
	if taken == nil || all.claim("a", anyWait) != nil {
		t.Fatal("two have it")
	}
	taken.failures = 1
	all.release("a", taken)
	if again := all.claim("a", anyWait); again == nil || again.failures != 1 {
		t.Fatalf("got %+v", again)
	}
}

func TestALaterWaitIsNotTouchedByWhatWasBefore(t *testing.T) {
	all := newSuspended(nil)
	all.park("a", &parked{seq: 5})
	taken := all.claim("a", anyWait)
	all.park("a", &parked{seq: 9})
	all.release("a", taken)
	all.park("a", &parked{seq: 5})
	if _, ended := all.over("a", func(seq uint64) bool { return seq < 6 }); ended {
		t.Error("the end of the first wait ended the second")
	}
	if p := all.claim("a", anyWait); p == nil || p.seq != 9 {
		t.Errorf("got %+v", p)
	}
	if seq, ended := all.over("a", func(seq uint64) bool { return seq < 10 }); seq != 9 || !ended {
		t.Errorf("got %d %v", seq, ended)
	}
}

func TestAnEventWaitsForAnInstanceThatIsAboutToPark(t *testing.T) {
	all := newSuspended(nil)
	got := make(chan *parked)
	go func() { got <- all.claimSoon("a") }()
	all.park("a", &parked{seq: 5})
	all.wasRead(5)
	select {
	case p := <-got:
		if p == nil || p.seq != 5 {
			t.Errorf("got %+v", p)
		}
	case <-time.After(patience):
		t.Error("it never came")
	}
}
