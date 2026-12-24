package arbitro

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"time"
	"unsafe"

	"github.com/arbitro-io/arbitro-go/internal/ackstore"
	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// ReplyToMagic is the leading byte of an encoded reply_to field.
const ReplyToMagic = 0xFF

// Msg represents a delivered message. Zero-copy: Subject/Data are slices into the frame buffer.
type Msg struct {
	frame      []byte
	consumerID uint32
	// subID is the subscription this copy belongs to — not necessarily the
	// one the broker stamped on the wire, since a fanned-out sibling carries
	// its own id. It is what the ack echoes back.
	subID      uint32
	seq        uint64
	subjectOff int
	subjectLen int
	replyToOff int
	replyToLen int
	payloadOff int
	payloadLen int
	client     *Client
	slot       ackstore.SlotRef // dedup handle for this message's consumer (may be nil)
	acked      bool
}

// Subject returns the message subject as a string.
func (m *Msg) Subject() string {
	return string(m.SubjectBytes())
}

// SubjectBytes returns the raw subject bytes (no allocation).
func (m *Msg) SubjectBytes() []byte {
	return m.frame[m.subjectOff : m.subjectOff+m.subjectLen]
}

// Data returns the message payload (zero-copy slice into frame buffer).
func (m *Msg) Data() []byte {
	return m.frame[m.payloadOff : m.payloadOff+m.payloadLen]
}

// ReplyTo returns the raw reply_to bytes (empty if none).
func (m *Msg) ReplyTo() []byte {
	if m.replyToLen == 0 {
		return nil
	}
	return m.frame[m.replyToOff : m.replyToOff+m.replyToLen]
}

// heldBytes is about what a message costs while it waits.
func (m *Msg) heldBytes() int64 {
	return int64(unsafe.Sizeof(*m)) + int64(m.subjectLen+m.replyToLen+m.payloadLen)
}

var errNoReplyAddress = errors.New("arbitro: the message has no reply address")

// reply sends a response to the requester by decoding the reply_to field.
// Format: [0xFF][stream_id LE u32][subject bytes]. It waits for room in the
// queue, not for the broker.
//
// Unexported on purpose: this is how the service dispatcher ships a
// handler's return value, not something callers drive themselves. Only
// Service.Request attaches a reply_to, so on any other delivery this can
// do nothing but fail. Handlers answer by returning bytes; the framework then
// pairs the reply with exactly one ack or nack, which hand-rolled
// request/reply cannot guarantee.
func (m *Msg) reply(ctx context.Context, payload []byte) error {
	rt := m.ReplyTo()
	if len(rt) < 6 || rt[0] != ReplyToMagic {
		return errNoReplyAddress
	}
	streamID, subject := binary.LittleEndian.Uint32(rt[1:5]), rt[5:]
	err := checkMessage(len(subject), 0, len(payload))
	if err == nil {
		err = m.client.conn.Send(ctx, proto.EncodePublish(m.client.conn.NextSeq(), streamID, subject, nil, payload, proto.FlagNone))
	}
	return m.client.published(err)
}

// Seq returns the delivery sequence number.
func (m *Msg) Seq() uint64 {
	return m.seq
}

// ConsumerID returns the consumer that received this message.
func (m *Msg) ConsumerID() uint32 {
	return m.consumerID
}

// Dup returns true if this is a redelivery.
func (m *Msg) Dup() bool {
	hdr := proto.DecodeHeader(m.frame)
	return hdr.Flags&proto.FlagDup != 0
}

// Ack acknowledges the message. It never waits: the ack is queued and leaves in
// the order of the calls, so a Close of the subscription or of the client right
// after it does not undo it. While the client is reconnecting it waits in the
// queue. After Client.Close it does nothing, and the broker delivers the
// message again.
//
// Also records the seq in the redelivery-dedup store (G18) so a future
// redelivery of this message is recognized and skipped. The store write is a
// buffered append; a background goroutine flushes it durably.
func (m *Msg) Ack() {
	if m.acked {
		return
	}
	m.acked = true
	m.record()
	if m.client.conn.Ack(m.consumerID, m.subID, m.seq) == nil {
		m.client.acksSent.Add(1)
	}
}

// AckSync is an Ack that waits until the broker has it. False means that the
// broker did not wait for this ack: the message was acked before, or is to be
// delivered again. After an error it is not known, and AckSync can be called
// again.
//
// Every call is a round-trip, so one after the other is much slower than Ack.
// The broker writes the progress of a consumer down within half a second: one
// that crashes before that may still deliver the message again. A broker older
// than this method does not answer, and the call times out.
func (m *Msg) AckSync(ctx context.Context) (bool, error) {
	if m.acked {
		return false, nil
	}
	m.record()
	inFlight, err := m.client.ask(ctx, "ack", func(seq uint64) ([]byte, error) {
		return proto.EncodeAck(seq, m.consumerID, m.subID, m.seq, proto.FlagAckReq), nil
	})
	if err != nil {
		return false, err
	}
	m.acked = true
	m.client.acksSent.Add(1)
	return inFlight > 0, nil
}

func (m *Msg) record() {
	if m.slot != nil {
		m.client.storeFailed("record", m.slot.Record(m.seq))
	}
}

// Nack negatively acknowledges — broker requeues immediately. Queued like an
// Ack.
func (m *Msg) Nack() { m.nack(0) }

// NackDelay negatively acknowledges with a redelivery delay. Queued like an
// Ack.
func (m *Msg) NackDelay(d time.Duration) {
	m.nack(uint32(min(max(d.Milliseconds(), 0), math.MaxUint32)))
}

func (m *Msg) nack(delayMs uint32) {
	if m.acked {
		return
	}
	m.acked = true
	if m.client.conn.Nack(m.consumerID, m.subID, m.seq, delayMs) == nil {
		m.client.nacksSent.Add(1)
	}
}

// Copy creates a long-lived copy of the message data (escapes sync.Pool lifecycle).
func (m *Msg) Copy() MsgCopy {
	return MsgCopy{
		Subject: m.Subject(),
		Data:    append(make([]byte, 0, m.payloadLen), m.Data()...),
		Seq:     m.seq,
	}
}

// MsgCopy is a heap-allocated copy safe to hold indefinitely.
type MsgCopy struct {
	Subject string
	Data    []byte
	Seq     uint64
}
