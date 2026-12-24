package arbitro

import (
	"encoding/binary"

	"github.com/arbitro-io/arbitro-go/internal/conn"
	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// What the reader does with a delivery. Nothing here waits for the
// application.
//
// A frame that does not add up is an error, not a shorter batch: its entries
// are in flight on the broker, and only ending the session gets them delivered
// again.

// deliver takes a Deliver frame, which holds one message.
func (c *Client) deliver(hdr proto.Header, frame []byte) (full bool, err error) {
	const subjectOff = proto.HeaderSize + proto.DeliverBodyOffset
	if len(frame) < subjectOff {
		return false, conn.ErrMalformed
	}
	head := proto.DecodeDeliverHeader(frame[proto.HeaderSize:])
	payloadOff := subjectOff + int(head.SubjectLen)
	if payloadOff > len(frame) {
		return false, conn.ErrMalformed
	}
	c.subs.mu.RLock()
	defer c.subs.mu.RUnlock()
	return c.handOut(Msg{
		frame:      frame,
		client:     c,
		consumerID: head.ConsumerID,
		subID:      head.SubID,
		seq:        hdr.Seq,
		subjectOff: subjectOff,
		subjectLen: int(head.SubjectLen),
		payloadOff: payloadOff,
		payloadLen: len(frame) - payloadOff,
	}), nil
}

const (
	batchHeadSize  = 4  // count(2) + pad(2)
	batchEntrySize = 24 // consumer_id(4) seq(8) subj_len(2) reply_len(2) data_len(4) sub_id(4)
)

// deliverBatch takes the body of a RepBatch or FanoutBatch.
func (c *Client) deliverBatch(body []byte) (full bool, err error) {
	if len(body) < batchHeadSize {
		return false, conn.ErrMalformed
	}
	c.subs.mu.RLock()
	defer c.subs.mu.RUnlock()
	off := batchHeadSize
	for range binary.LittleEndian.Uint16(body) {
		m, ok := c.batchEntry(body, off)
		if !ok {
			return full, conn.ErrMalformed
		}
		if c.handOut(m) {
			full = true
		}
		off = m.payloadOff + m.payloadLen
	}
	return full, nil
}

// batchEntry reads the entry at off. data_len is all that follows its head:
// subject, reply_to and payload.
func (c *Client) batchEntry(body []byte, off int) (m Msg, ok bool) {
	if off+batchEntrySize > len(body) {
		return m, false
	}
	head := body[off : off+batchEntrySize]
	m = Msg{
		frame:      body,
		client:     c,
		consumerID: binary.LittleEndian.Uint32(head[0:]),
		seq:        binary.LittleEndian.Uint64(head[4:]),
		subjectLen: int(binary.LittleEndian.Uint16(head[12:])),
		replyToLen: int(binary.LittleEndian.Uint16(head[14:])),
		subID:      binary.LittleEndian.Uint32(head[20:]),
		subjectOff: off + batchEntrySize,
	}
	m.replyToOff = m.subjectOff + m.subjectLen
	m.payloadOff = m.replyToOff + m.replyToLen
	m.payloadLen = m.subjectOff + int(binary.LittleEndian.Uint32(head[16:])) - m.payloadOff
	return m, m.payloadLen >= 0 && m.payloadOff+m.payloadLen <= len(body)
}

// handOut gives one delivered entry to every subscription that owns it. The
// caller holds the registry still.
//
// Queue mode has exactly one target, resolved by index with no search. Fanout
// walks the consumer's siblings and tests each filter — that walk is the whole
// point of the broker sending one copy instead of N.
func (c *Client) handOut(m Msg) (full bool) {
	c.deliveriesRecv.Add(1)
	rt := c.subs.lookup(m.subID)
	if rt == nil {
		// Closed a moment ago. Its Unsubscribe gives the message back.
		return false
	}
	named := rt.subs[rt.idx]
	// Redelivery dedup (G18): the slot is keyed (stream, consumer), so the
	// probe runs ONCE for the whole group — per sibling it would let the
	// first one mark the seq and the rest discard the message as a dup.
	if named.slot != nil && named.slot.Seen(m.seq) {
		_ = c.conn.Ack(m.consumerID, m.subID, m.seq) // refused only when closing
		return false
	}
	m.slot = named.slot
	if !rt.fanout {
		return give(named, m)
	}
	subject := m.SubjectBytes()
	for _, sub := range rt.subs {
		if sub.match.accepts(subject) && give(sub, m) {
			full = true
		}
	}
	return full
}

// give makes the copy of one subscription, which carries its OWN id: the broker
// opened one pending per subscription and each must be released by name.
func give(sub *Subscription, m Msg) (full bool) {
	m.subID = sub.id
	return sub.push(&m)
}
