package conn

import (
	"context"
	"errors"
	"time"
)

// ErrQueueFull reports that the outbound queue had no room. It is TRANSIENT:
// the writer is draining and a retry may succeed. Callers must not treat it
// like a closed connection — that conflation is what turns backpressure into
// either a silent drop or an infinite retry against a dead socket.
var ErrQueueFull = errors.New("arbitro: outgoing queue full")

// ErrClosed reports that the client is over for good, closed by its owner or
// because it gave up. No call on it will ever work again.
var ErrClosed = errors.New("arbitro: client closed")

// ErrDisconnected reports that the connection was lost before the reply came.
// The broker may have acted on the request or not. The client is reconnecting.
var ErrDisconnected = errors.New("arbitro: connection lost while waiting for the reply")

// ErrTimeout reports that no reply came in time.
var ErrTimeout = errors.New("arbitro: no reply in time")

// NextSeq returns the next monotonically increasing sequence number.
func (c *Connection) NextSeq() uint64 {
	return c.seq.Add(1)
}

// TrySend enqueues a frame without ever blocking. Returns ErrQueueFull when
// the queue is full, so the caller decides: retry, drop, slow down, or switch
// to Send and wait. A closed client reports ErrClosed instead; the two must
// never be conflated.
func (c *Connection) TrySend(frame []byte) error {
	return c.out.push(outItem{kind: itemFrame, frame: frame})
}

// Control enqueues a frame that has to leave however full the queue is. Only a
// closed client refuses it.
func (c *Connection) Control(frame []byte) error {
	return c.out.push(outItem{kind: itemControl, frame: frame})
}

// Ack enqueues an ack. It never waits: only a closed client refuses it.
func (c *Connection) Ack(consumerID, subID uint32, seq uint64) error {
	return c.out.push(outItem{kind: itemAck, consumerID: consumerID, subID: subID, seq: seq})
}

// Nack enqueues a nack with its delay. Like Ack, it never waits.
func (c *Connection) Nack(consumerID, subID uint32, seq uint64, delayMs uint32) error {
	return c.out.push(outItem{kind: itemNack, consumerID: consumerID, subID: subID, seq: seq, delayMs: delayMs})
}

// Send enqueues a frame, waiting for room while the queue is full.
//
// The wait is bounded by ctx, and by MaxBlock when ctx has no deadline of its
// own. A deadline reached while still waiting for room returns ErrQueueFull,
// which is transient and safe to retry.
func (c *Connection) Send(ctx context.Context, frame []byte) error {
	err := c.TrySend(frame)
	if err != ErrQueueFull {
		return err
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && c.cfg.MaxBlock > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.cfg.MaxBlock)
		defer cancel()
	}
	for err == ErrQueueFull {
		select {
		case <-c.out.roomLeft():
			err = c.TrySend(frame)
		case <-ctx.Done():
			if ctx.Err() == context.DeadlineExceeded {
				return ErrQueueFull
			}
			return ctx.Err()
		}
	}
	return err
}

// Reply is the reply to a request that was sent, or is about to be.
type Reply struct {
	c   *Connection
	seq uint64
	w   *waiter
}

// Expect has to come before the request is sent. Forget has to follow.
func (c *Connection) Expect(seq uint64) (Reply, error) {
	w, err := c.pending.register(seq)
	if err != nil {
		return Reply{}, err
	}
	// The reply comes behind the messages, so the reader has to go on.
	c.backlog.nudge()
	return Reply{c, seq, w}, nil
}

// Forget frees the slot of the request, answered or not.
func (r Reply) Forget() { r.c.pending.release(r.seq, r.w) }

// Wait returns the reply frame. It waits until ctx ends or, when ctx has no
// deadline, for RequestTimeout.
func (r Reply) Wait(ctx context.Context) ([]byte, error) {
	select {
	case frame := <-r.w.reply:
		if frame != nil {
			return frame, nil
		}
		if r.c.ending.Load() {
			return nil, ErrClosed
		}
		return nil, ErrDisconnected
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.late(ctx):
		return nil, ErrTimeout
	}
}

// late never fires when the caller brought a deadline.
func (r Reply) late(ctx context.Context) <-chan time.Time {
	limit := r.c.cfg.RequestTimeout
	if _, has := ctx.Deadline(); has || limit <= 0 {
		return nil
	}
	if r.w.late == nil {
		r.w.late = time.NewTimer(limit)
	} else {
		r.w.late.Reset(limit)
	}
	return r.w.late.C
}
