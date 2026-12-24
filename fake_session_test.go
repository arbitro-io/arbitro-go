package arbitro

import (
	"encoding/binary"
	"encoding/json"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// fakeSession is the broker's end of one connection. It keeps every frame it
// read, in order.
type fakeSession struct {
	broker *fakeBroker
	conn   net.Conn
	write  sync.Mutex
	// reading is held by a test that wants the broker to stop reading.
	reading sync.Mutex

	mu      sync.Mutex
	frames  []fakeFrame
	seen    int
	ended   error
	arrived chan struct{}
}

func (s *fakeSession) read() {
	_, err := readFull(s.conn, proto.HelloSize)
	for err == nil {
		s.reading.Lock()
		s.reading.Unlock()
		var f fakeFrame
		if f, err = s.readFrame(); err == nil {
			s.keep(f, nil)
			s.reply(f)
		}
	}
	s.conn.Close() // as the real one: a client that closes waits for it
	s.keep(fakeFrame{}, err)
}

func (s *fakeSession) readFrame() (f fakeFrame, err error) {
	head, err := readFull(s.conn, proto.HeaderSize)
	if err != nil {
		return f, err
	}
	f.hdr = proto.DecodeHeader(head)
	f.body, err = readFull(s.conn, int(f.hdr.MsgLen))
	return f, err
}

func (s *fakeSession) keep(f fakeFrame, err error) {
	s.mu.Lock()
	if err != nil {
		s.ended = err
	} else {
		s.frames = append(s.frames, f)
	}
	s.mu.Unlock()
	select {
	case s.arrived <- struct{}{}:
	default:
	}
}

func (s *fakeSession) reply(f fakeFrame) {
	s.broker.mu.Lock()
	custom := s.broker.answer[f.hdr.Action]
	s.broker.mu.Unlock()
	switch {
	case custom != nil:
		custom(s, f)
	case f.hdr.Action == proto.ActionPing:
		s.send(proto.Header{Action: proto.ActionPong, Seq: f.hdr.Seq}, nil)
	case f.hdr.Action == proto.ActionCreateConsumer:
		s.ok(f, consumerIDOf(f.body))
	case isRequest(f.hdr):
		s.ok(f, 1)
	}
}

// consumerIDOf gives each consumer name an id of its own, the same every time.
func consumerIDOf(body []byte) uint64 {
	var asked struct{ Name []int }
	_ = json.Unmarshal(body, &asked)
	id := uint64(7)
	for _, b := range asked.Name {
		id = (id*31 + uint64(b)) % 1_000_003
	}
	return id + 1
}

func isRequest(h proto.Header) bool {
	switch h.Action {
	case proto.ActionPublish, proto.ActionPublishBatch, proto.ActionPublishDelayed, proto.ActionPublishWithReply:
		return h.Flags&proto.FlagAckReq != 0
	}
	family := h.Action >> 8
	return family == 0x03 && h.Action != proto.ActionUnsubscribe ||
		family == 0x04 || family == 0x05 ||
		h.Action == proto.ActionCreateCron || h.Action == proto.ActionDeleteCron
}

func (s *fakeSession) send(h proto.Header, body []byte) error {
	h.MsgLen = uint32(len(body))
	frame := make([]byte, proto.HeaderSize, proto.HeaderSize+len(body))
	proto.EncodeHeader(frame, h)
	return s.sendRaw(append(frame, body...))
}

func (s *fakeSession) sendRaw(b []byte) error {
	s.write.Lock()
	defer s.write.Unlock()
	_, err := s.conn.Write(b)
	return err
}

func (s *fakeSession) ok(f fakeFrame, ref uint64) {
	s.send(proto.Header{Action: proto.ActionRepOk, Seq: f.hdr.Seq}, binary.LittleEndian.AppendUint64(nil, ref))
}

func (s *fakeSession) refuse(f fakeFrame, code uint16) {
	body := binary.LittleEndian.AppendUint64(nil, f.hdr.Seq)
	body = binary.LittleEndian.AppendUint16(body, code)
	s.send(proto.Header{Action: proto.ActionRepError, Seq: f.hdr.Seq}, append(body, make([]byte, 6)...))
}

func (s *fakeSession) deliver(sub *Subscription, seq uint64, payload []byte) error {
	return s.deliverOn("s.x", sub, seq, payload)
}

func (s *fakeSession) deliverOn(subject string, sub *Subscription, seq uint64, payload []byte) error {
	body := binary.LittleEndian.AppendUint32(nil, sub.consumerID)
	body = binary.LittleEndian.AppendUint32(body, sub.id)
	body = binary.LittleEndian.AppendUint32(body, uint32(len(subject)))
	body = append(append(body, subject...), payload...)
	return s.send(proto.Header{Action: proto.ActionDeliver, Seq: seq}, body)
}

// next is the first frame not looked at yet that `want` accepts. A nil frame
// says that the connection ended first.
func (s *fakeSession) next(t *testing.T, want func(fakeFrame) bool) *fakeFrame {
	t.Helper()
	late := time.After(patience)
	for {
		s.mu.Lock()
		for s.seen < len(s.frames) {
			f := s.frames[s.seen]
			s.seen++
			if want(f) {
				s.mu.Unlock()
				return &f
			}
		}
		ended := s.ended
		s.mu.Unlock()
		if ended != nil {
			return nil
		}
		select {
		case <-s.arrived:
		case <-late:
			t.Fatal("the frame never came")
		}
	}
}

func isAction(actions ...uint16) func(fakeFrame) bool {
	return func(f fakeFrame) bool {
		for _, a := range actions {
			if f.hdr.Action == a {
				return true
			}
		}
		return false
	}
}
