package arbitro

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"testing"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// callTo delivers a call of `method` to the workers of service "s", which has
// just been built on this session.
func callTo(t *testing.T, s *fakeSession, method string, replyTo []byte) {
	t.Helper()
	var worker struct {
		ConsumerID     uint32 `json:"consumer_id"`
		SubscriptionID uint32 `json:"subscription_id"`
	}
	s.next(t, func(f fakeFrame) bool {
		var asked struct{ Filters [][]int }
		if f.hdr.Action != proto.ActionSubscribe || json.Unmarshal(f.body, &asked) != nil {
			return false
		}
		filter := asked.Filters[0]
		return filter[len("_svc.s.")] == 'm' && json.Unmarshal(f.body, &worker) == nil
	})
	subject := "_svc.s.m." + method
	body := binary.LittleEndian.AppendUint32(nil, 1)
	body = binary.LittleEndian.AppendUint32(body, worker.ConsumerID)
	body = binary.LittleEndian.AppendUint64(body, 1)
	body = binary.LittleEndian.AppendUint16(body, uint16(len(subject)))
	body = binary.LittleEndian.AppendUint16(body, uint16(len(replyTo)))
	body = binary.LittleEndian.AppendUint32(body, uint32(len(subject)+len(replyTo)))
	body = binary.LittleEndian.AppendUint32(body, worker.SubscriptionID)
	body = append(append(body, subject...), replyTo...)
	// A batch comes in an envelope: action, flags, stream id, length, its number.
	head := binary.LittleEndian.AppendUint32(nil, uint32(proto.ActionRepBatch))
	head = binary.LittleEndian.AppendUint32(head, 1)
	head = binary.LittleEndian.AppendUint32(head, uint32(len(body)))
	head = binary.LittleEndian.AppendUint32(head, 1)
	s.sendRaw(append(head, body...))
}

func builtService(t *testing.T) (*Service, *fakeSession) {
	t.Helper()
	b := newFakeBroker(t)
	c, s := b.connect()
	svc, err := c.Service("s").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(svc.Close)
	return svc, s
}

var isSettled = isAction(proto.ActionAck, proto.ActionBatchAck, proto.ActionNack, proto.ActionBatchNack)

// It would be the same the next time, and for ever.
func TestARequestWithAnAddressNobodyCanReadIsDone(t *testing.T) {
	svc, s := builtService(t)
	svc.Handle("get", func(*Request) ([]byte, error) { return []byte("x"), nil })
	callTo(t, s, "get", []byte("not an address"))
	if f := s.next(t, isSettled); f == nil || !isAction(proto.ActionAck, proto.ActionBatchAck)(*f) {
		t.Errorf("not acked: %+v", f)
	}
}

func TestAReplyThatDoesNotFitIsNotSent(t *testing.T) {
	svc, s := builtService(t)
	svc.Handle("get", func(*Request) ([]byte, error) { return make([]byte, proto.MaxFrameBodyBytes), nil })
	callTo(t, s, "get", append([]byte{ReplyToMagic, 1, 0, 0, 0}, "_svc.other._r.1.1"...))
	f := s.next(t, func(f fakeFrame) bool { return isSettled(f) || f.hdr.Action == proto.ActionPublish })
	if f == nil {
		t.Error("the connection is lost")
	} else if f.hdr.Action == proto.ActionPublish {
		t.Errorf("a frame of %d bytes left", f.hdr.MsgLen)
	}
}
