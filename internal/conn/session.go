package conn

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// closeFlush is how long a closing client goes on sending what was queued, and
// then how long it waits for the broker to have read it.
const closeFlush = time.Second

// session is one socket, from the handshake to its end.
type session struct {
	conn        net.Conn
	lastPong    atomic.Int64 // unix nanoseconds
	readerEnded chan struct{}
	writerEnded chan struct{}
}

func (s *session) sawPong() { s.lastPong.Store(time.Now().UnixNano()) }

// session runs one connection until it ends. Its error says why, and is nil
// when the client closed and the broker read everything.
func (c *Connection) session(nc net.Conn) error {
	s := &session{conn: nc, readerEnded: make(chan struct{}), writerEnded: make(chan struct{})}
	s.sawPong()
	// The first closeFlush is the writer's; hangUp gives the reader its own.
	stop := context.AfterFunc(c.closing, func() { _ = nc.SetWriteDeadline(time.Now().Add(closeFlush)) })
	defer stop()

	var readErr error
	go func() {
		defer close(s.readerEnded)
		readErr = c.read(s)
		nc.Close() // the writer may be stuck in a write
	}()
	if c.cfg.KeepAliveInterval > 0 {
		go c.heartbeat(s)
	}

	err := c.writeAll(s)
	hangUp(nc, err)
	close(s.writerEnded)
	// Not before it is gone: it would hand old frames to the next session.
	<-s.readerEnded
	if err == nil || errors.Is(err, ErrDisconnected) || errors.Is(err, net.ErrClosed) {
		return readErr
	}
	return err
}

// writeAll sends what the broker forgot with the old connection, then the
// queue. It ends without an error when the client closed and all of it left.
func (c *Connection) writeAll(s *session) error {
	w := newWriter(s.conn, c.NextSeq)
	for _, frame := range c.events.Replay() {
		if err := w.write(frame); err != nil {
			return err
		}
	}
	if err := w.flush(); err != nil {
		return err
	}
	return w.run(c.out, s.readerEnded)
}

// hangUp ends a flushed socket in order: the broker reads all of it and closes
// its end, which ends the reader. After an error there is nothing to wait for.
func hangUp(nc net.Conn, err error) {
	half, ok := nc.(interface{ CloseWrite() error })
	if err != nil || !ok || half.CloseWrite() != nil {
		nc.Close()
		return
	}
	_ = nc.SetReadDeadline(time.Now().Add(closeFlush))
}

// heartbeat sends a Ping every KeepAliveInterval and closes the socket when no
// Pong came for KeepAliveTimeout.
func (c *Connection) heartbeat(s *session) {
	ticker := time.NewTicker(c.cfg.KeepAliveInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.readerEnded:
			return
		case <-ticker.C:
		}
		if c.backlog.paused.Load() {
			s.sawPong()
		}
		silent := time.Since(time.Unix(0, s.lastPong.Load()))
		if c.cfg.KeepAliveTimeout > 0 && silent > c.cfg.KeepAliveTimeout {
			c.cfg.Logger.Warn("arbitro: no answer from the broker, closing the connection", "silent", silent)
			s.conn.Close()
			return
		}
		if c.Control(proto.EncodePing(c.NextSeq())) != nil {
			return // closing
		}
	}
}
