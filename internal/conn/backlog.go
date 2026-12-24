package conn

import "sync/atomic"

// backlog decides when the reader stops: only while going on would pile up
// what nobody takes. A reply comes behind the messages, so while somebody
// waits for one the reader goes on, up to the limit.
type backlog struct {
	held    atomic.Int64 // bytes the subscriptions hold
	awaited atomic.Int64 // how many wait for a reply that comes as a message
	paused  atomic.Bool
	wake    chan struct{}
}

// Held adds to what the subscriptions hold; a negative n was taken from them.
func (c *Connection) Held(n int64) {
	c.backlog.held.Add(n)
	if n < 0 {
		c.backlog.nudge()
	}
}

// nudge makes a reader that stopped look again. Everything that can change
// mustStop has to call it.
func (b *backlog) nudge() {
	if b.paused.Load() {
		select {
		case b.wake <- struct{}{}:
		default:
		}
	}
}

// Nudge is for a subscription that has room again or is gone.
func (c *Connection) Nudge() { c.backlog.nudge() }

// AwaitMessage makes the reader go on for a reply that comes as a message, as
// it does for any other, until done is called.
func (c *Connection) AwaitMessage() (done func()) {
	c.backlog.awaited.Add(1)
	c.backlog.nudge()
	return func() { c.backlog.awaited.Add(-1) }
}

// hold waits until it is worth reading on. With nobody waiting for a reply it
// resumes at half of what stopped it, not to stop again at the next frame.
func (c *Connection) hold(s *session) {
	if !c.mustStop(c.cfg.MaxBufferedBytes / 2) {
		return
	}
	c.backlog.paused.Store(true)
	defer c.backlog.paused.Store(false)
	for c.mustStop(c.cfg.MaxBufferedBytes / 4) {
		select {
		case <-c.backlog.wake:
		case <-s.writerEnded:
			return
		}
	}
	// No Pong was read meanwhile, and that was not the broker's fault.
	s.sawPong()
}

// mustStop says no while a reply can still come, up to the limit. With nobody
// waiting for one, enough bytes are enough.
func (c *Connection) mustStop(enough int64) bool {
	held := c.backlog.held.Load()
	switch {
	case c.ending.Load():
		return false
	case c.pending.Len() > 0, c.backlog.awaited.Load() > 0:
		return held >= c.cfg.MaxBufferedBytes
	default:
		return held >= enough || !c.events.Hungry()
	}
}
