package conn

import (
	"net"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

const (
	// takeMax is how many queued items one turn of the writer takes.
	takeMax = 256
	// ackBatchMax is how many acks or nacks one frame carries.
	ackBatchMax = 64
	// coalesceBytes is how much small frames are joined into one write.
	coalesceBytes = 64 << 10
	// writeAloneBytes: from this size on, copying a frame costs more than a
	// write of its own.
	writeAloneBytes = 16 << 10
)

// writer turns what is in the outbox into writes, in the same order. Only acks
// and nacks next to each other are joined.
type writer struct {
	conn    net.Conn
	nextSeq func() uint64
	buf     []byte
	batch   [takeMax]outItem
	acks    []proto.AckEntry
	nacks   []proto.NackEntry
}

func newWriter(nc net.Conn, nextSeq func() uint64) *writer {
	return &writer{conn: nc, nextSeq: nextSeq, buf: make([]byte, 0, coalesceBytes)}
}

// run ends without an error when the outbox was closed and is empty.
func (w *writer) run(out *outbox, hungUp <-chan struct{}) error {
	for {
		n := out.take(w.batch[:])
		if n > 0 {
			if err := w.items(w.batch[:n]); err != nil {
				return err
			}
			continue
		}
		if err := w.flush(); err != nil {
			return err
		}
		if out.drained() {
			return nil
		}
		select {
		case <-out.ready:
		case <-hungUp:
			return ErrDisconnected
		}
	}
}

func (w *writer) items(items []outItem) error {
	from := 0
	for i := range items {
		if items[i].frame == nil {
			continue
		}
		if err := w.settle(items[from:i]); err != nil {
			return err
		}
		if err := w.write(items[i].frame); err != nil {
			return err
		}
		items[i].frame, from = nil, i+1
	}
	return w.settle(items[from:])
}

// settle joins acks and nacks, a frame for each consumer.
func (w *writer) settle(run []outItem) error {
	for i := range run {
		if run[i].kind == itemControl {
			continue // already in the frame of an earlier one
		}
		if err := w.write(w.joined(run[i:])); err != nil {
			return err
		}
	}
	return nil
}

// joined is one frame for the first item and what goes with it.
func (w *writer) joined(run []outItem) []byte {
	kind, consumerID := run[0].kind, run[0].consumerID
	w.acks, w.nacks = w.acks[:0], w.nacks[:0]
	for i := range run {
		it := &run[i]
		if it.kind != kind || it.consumerID != consumerID {
			continue
		}
		if kind == itemAck {
			w.acks = append(w.acks, proto.AckEntry{Seq: it.seq, SubID: it.subID})
		} else {
			w.nacks = append(w.nacks, proto.NackEntry{Seq: it.seq, SubID: it.subID, DelayMs: it.delayMs})
		}
		it.kind = itemControl
		if len(w.acks)+len(w.nacks) == ackBatchMax {
			break
		}
	}
	return w.encodeSettled(consumerID)
}

func (w *writer) encodeSettled(consumerID uint32) []byte {
	seq := w.nextSeq()
	switch {
	case len(w.acks) == 1:
		return proto.EncodeAck(seq, consumerID, w.acks[0].SubID, w.acks[0].Seq, proto.FlagNone)
	case len(w.acks) > 1:
		return proto.EncodeBatchAck(seq, consumerID, w.acks)
	case len(w.nacks) == 1 && w.nacks[0].DelayMs == 0:
		return proto.EncodeNack(seq, consumerID, w.nacks[0].SubID, w.nacks[0].Seq)
	default: // the single frame has no room for a delay
		return proto.EncodeBatchNack(seq, consumerID, w.nacks)
	}
}

func (w *writer) write(frame []byte) error {
	alone := len(frame) >= writeAloneBytes
	if alone || len(w.buf)+len(frame) > coalesceBytes {
		if err := w.flush(); err != nil {
			return err
		}
	}
	if alone {
		_, err := w.conn.Write(frame)
		return err
	}
	w.buf = append(w.buf, frame...)
	return nil
}

func (w *writer) flush() error {
	if len(w.buf) == 0 {
		return nil
	}
	_, err := w.conn.Write(w.buf)
	w.buf = w.buf[:0]
	return err
}
