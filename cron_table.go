package arbitro

import (
	"sync"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/conn"
	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// cronEntry is one cron of this client: what the broker was told, for the
// replay, and the handler.
type cronEntry struct {
	CronBuilder
	handler CronHandler
	// openedBy is the seq of the request that creates it. While that one is
	// unanswered its frame is on the way, and a reconnect sends no second one.
	openedBy   uint64
	replayedBy uint64
}

func (e *cronEntry) createFrame(seq uint64) ([]byte, error) {
	return proto.EncodeCreateCron(seq, []byte(e.name), e.expr, e.tz, uint32(e.timeout.Milliseconds()), e.overlap)
}

type cronTable struct {
	mu      sync.Mutex
	byName  map[string]*cronEntry
	running int
	closing bool
	idle    chan struct{} // closed when the last handler ends; nil: nobody waits
}

// bind returns what the name had before.
func (t *cronTable) bind(e *cronEntry) *cronEntry {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.byName == nil {
		t.byName = make(map[string]*cronEntry)
	}
	before := t.byName[e.name]
	t.byName[e.name] = e
	return before
}

// unbind puts back what the name had, unless somebody bound it since.
func (t *cronTable) unbind(e, before *cronEntry) {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case t.byName[e.name] != e:
	case before != nil:
		t.byName[e.name] = before
	default:
		delete(t.byName, e.name)
	}
}

func (t *cronTable) remove(name string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.byName, name)
}

// start finds the handler of a fire. done has to follow. A nil says that
// nobody here will run it.
func (t *cronTable) start(name string) *cronEntry {
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.byName[name]
	if t.closing || e == nil {
		return nil
	}
	t.running++
	return e
}

func (t *cronTable) done() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.running--; t.running == 0 && t.idle != nil {
		close(t.idle)
		t.idle = nil
	}
}

// wait refuses new fires and gives the running handlers some time.
func (t *cronTable) wait(limit time.Duration) {
	t.mu.Lock()
	t.closing = true
	if t.running > 0 && t.idle == nil {
		t.idle = make(chan struct{})
	}
	idle := t.idle
	t.mu.Unlock()
	if idle != nil {
		select {
		case <-idle:
		case <-time.After(limit):
		}
	}
}

// replay registers every cron again on a new connection.
func (t *cronTable) replay(cn *conn.Connection) (frames [][]byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, e := range t.byName {
		if cn.Awaits(e.openedBy) {
			continue
		}
		seq := cn.NextSeq()
		if frame, err := e.createFrame(seq); err == nil {
			e.replayedBy = seq
			frames = append(frames, frame)
		}
	}
	return frames
}

func (t *cronTable) replayedBy(seq uint64) (name string, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for name, e := range t.byName {
		if e.replayedBy == seq {
			return name, true
		}
	}
	return "", false
}
