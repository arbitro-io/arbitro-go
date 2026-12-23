package arbitro

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// patience is how long a test waits for what must happen at once.
const patience = 3 * time.Second

// fakeBroker answers every request with a RepOk until a test says otherwise.
// It can stop reading, stop answering and hang up, which a real one will not
// do on demand.
type fakeBroker struct {
	t        *testing.T
	addr     string
	sessions chan *fakeSession

	mu     sync.Mutex
	ln     net.Listener
	live   []*fakeSession
	answer map[uint16]fakeAnswer
}

// fakeAnswer replies to one request in place of the standard RepOk.
type fakeAnswer func(s *fakeSession, f fakeFrame)

type fakeFrame struct {
	hdr  proto.Header
	body []byte
}

func newFakeBroker(t *testing.T) *fakeBroker {
	t.Helper()
	b := &fakeBroker{
		t: t, addr: "127.0.0.1:0", answer: map[uint16]fakeAnswer{},
		sessions: make(chan *fakeSession, 64),
	}
	b.up()
	t.Cleanup(b.down)
	return b
}

// up listens, again on the same port after a down.
func (b *fakeBroker) up() {
	ln, err := net.Listen("tcp", b.addr)
	if err != nil {
		b.t.Fatalf("listen: %v", err)
	}
	b.mu.Lock()
	b.ln, b.addr = ln, ln.Addr().String()
	b.mu.Unlock()
	go b.accept(ln)
}

func (b *fakeBroker) accept(ln net.Listener) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		s := &fakeSession{broker: b, conn: c, arrived: make(chan struct{}, 1)}
		b.mu.Lock()
		b.live = append(b.live, s)
		b.mu.Unlock()
		b.sessions <- s
		go s.read()
	}
}

// down hangs up on everybody and refuses new connections.
func (b *fakeBroker) down() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ln.Close()
	for _, s := range b.live {
		s.conn.Close()
	}
	b.live = nil
}

// on replaces the answer to one action.
func (b *fakeBroker) on(action uint16, a fakeAnswer) {
	b.mu.Lock()
	b.answer[action] = a
	b.mu.Unlock()
}

// session is the next connection a client opened.
func (b *fakeBroker) session() *fakeSession {
	b.t.Helper()
	select {
	case s := <-b.sessions:
		return s
	case <-time.After(patience):
		b.t.Fatal("the client did not connect")
		return nil
	}
}

func (b *fakeBroker) connect(opts ...Option) (*Client, *fakeSession) {
	b.t.Helper()
	opts = append([]Option{WithReconnect(true, 0, 5*time.Millisecond)}, opts...)
	c, err := Connect(context.Background(), b.addr, opts...)
	if err != nil {
		b.t.Fatalf("connect: %v", err)
	}
	b.t.Cleanup(func() { c.Close() })
	return c, b.session()
}

// within fails the test when f takes longer than patience.
func within(t *testing.T, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(patience):
		t.Fatalf("%s: still waiting after %v", what, patience)
	}
}

func readFull(r io.Reader, n int) ([]byte, error) {
	buf := make([]byte, n)
	_, err := io.ReadFull(r, buf)
	return buf, err
}
