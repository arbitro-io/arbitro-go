// Package conn is the client's end of the wire: one connection for the life of
// the client, whatever happens to the sockets under it.
package conn

import (
	"context"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// stableAfter: a session shorter than this did not work, the broker accepted
// and hung up. The backoff then goes on growing instead of starting over.
const stableAfter = time.Second

// Events is what the connection asks of the client that owns it. All of them
// but Replay and Ended are called by the reader, and must not wait for the
// application.
type Events struct {
	// Deliver and DeliverBatch say whether some subscription has enough. Their
	// error ends the session.
	Deliver      func(hdr proto.Header, frame []byte) (full bool, err error)
	DeliverBatch func(body []byte) (full bool, err error)
	CronFire     func(body []byte) error
	// AckState says how far the broker has a consumer acked.
	AckState func(consumerID uint32, cursor uint64)
	// Reopened gets the answers to a SubscribeBatch that nobody waits for: a
	// replay. Its error ends the session.
	Reopened func(body []byte) error
	// Refused gets the error replies nobody waits for.
	Refused func(seq uint64, code uint16)
	// Hungry says whether some subscription has room.
	Hungry func() bool
	// Replay is what a new broker session has to be told before all else.
	Replay func() [][]byte
	// Ended is called once, when no session will follow.
	Ended func()
}

// Connection is the client's link to the broker. Its queue, its sequence
// numbers and its subscriptions survive a reconnect.
type Connection struct {
	cfg     Config
	events  Events
	seq     atomic.Uint64
	out     *outbox
	pending *PendingMap
	backlog backlog

	up      atomic.Bool
	ending  atomic.Bool
	closing context.Context // ends a dial, or the wait for the next one
	cancel  context.CancelFunc
	over    chan struct{}

	BatchRecv  atomic.Uint64
	Unknown    atomic.Uint64
	Reconnects atomic.Uint64
}

// New makes a connection that is not connected yet.
func New(cfg Config, events Events) *Connection {
	cfg = cfg.withDefaults()
	c := &Connection{
		cfg:     cfg,
		events:  events,
		out:     newOutbox(cfg.WriteQueueCap),
		pending: NewPendingMap(),
		backlog: backlog{wake: make(chan struct{}, 1)},
		over:    make(chan struct{}),
	}
	c.closing, c.cancel = context.WithCancel(context.Background())
	return c
}

// Open dials the broker once, so that a wrong address fails at once, and keeps
// the connection up from then on.
func (c *Connection) Open(ctx context.Context) error {
	nc, err := dial(ctx, c.cfg)
	if err != nil {
		c.shutDown()
		close(c.over)
		return err
	}
	go c.supervise(nc)
	return nil
}

func (c *Connection) supervise(nc net.Conn) {
	defer c.finish()
	back := backoff{cfg: c.cfg.Reconnect}
	for nc != nil {
		began := time.Now()
		c.up.Store(true)
		err := c.session(nc)
		c.up.Store(false)
		c.pending.CloseAll()
		if c.ending.Load() {
			if err != nil {
				c.cfg.Logger.Warn("arbitro: closed before the broker had read everything", "error", err)
			}
			return
		}
		c.cfg.Logger.Warn("arbitro: connection lost", "error", err, "reconnect", c.cfg.Reconnect.Enabled)
		if !c.cfg.Reconnect.Enabled {
			return
		}
		if time.Since(began) >= stableAfter {
			back.reset()
		}
		if nc = c.redial(&back); nc != nil {
			c.Reconnects.Add(1)
		}
	}
}

// redial is nil when the client was closed or ran out of attempts.
func (c *Connection) redial(back *backoff) net.Conn {
	for attempt := 0; back.cfg.MaxRetries <= 0 || attempt < back.cfg.MaxRetries; attempt++ {
		select {
		case <-c.closing.Done():
			return nil
		case <-time.After(back.next()):
		}
		nc, err := dial(c.closing, c.cfg)
		if err == nil {
			return nc
		}
		c.cfg.Logger.Warn("arbitro: reconnect failed", "error", err)
	}
	c.cfg.Logger.Error("arbitro: reconnect attempts exhausted, giving up", "attempts", back.cfg.MaxRetries)
	return nil
}

// shutDown refuses new work, wakes everybody who waits and lets the session
// flush. finish follows.
func (c *Connection) shutDown() {
	// First: the reader takes a refused Pong for a fault until this is set.
	c.ending.Store(true)
	c.out.close(proto.EncodeDisconnect())
	c.cancel()
	c.pending.CloseAll()
	c.backlog.nudge()
}

func (c *Connection) finish() {
	c.shutDown()
	if frames, settled := c.out.left(); frames+settled > 0 {
		c.cfg.Logger.Warn("arbitro: the client ended with work that never left", "frames", frames, "acks", settled)
	}
	c.events.Ended()
	close(c.over)
}

// Close sends what is queued, says goodbye and waits until the broker has read
// it, or gives up after a moment.
func (c *Connection) Close() {
	c.shutDown()
	<-c.over
}

// Done is closed when the client is over, by Close or because it gave up.
func (c *Connection) Done() <-chan struct{} { return c.over }

// Up says whether there is a session with the broker right now.
func (c *Connection) Up() bool { return c.up.Load() }

// Logger is for what no caller is there to be told.
func (c *Connection) Logger() *slog.Logger { return c.cfg.Logger }

// PendingLen returns the number of in-flight requests.
func (c *Connection) PendingLen() int { return c.pending.Len() }

// Awaits says whether the request with this seq is still unanswered.
func (c *Connection) Awaits(seq uint64) bool { return c.pending.Awaits(seq) }
