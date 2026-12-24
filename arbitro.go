// Package arbitro provides the official Go client for the Arbitro message broker.
//
// Connect to a broker and start publishing/subscribing:
//
//	client, err := arbitro.Connect(ctx, "127.0.0.1:9898")
//	defer client.Close()
//
//	err = client.Publish(ctx, "orders", "orders.created", payload)
//
//	sub, err := client.Subscribe(ctx, "orders", arbitro.ConsumerConfig{
//	    Name:   "workers",
//	    Filter: "orders.>",
//	})
//	for msg := range sub.Messages() {
//	    msg.Ack()
//	}
package arbitro

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/ackstore"
	"github.com/arbitro-io/arbitro-go/internal/conn"
)

// Client is the main handle to the Arbitro broker.
type Client struct {
	// conn outlives every socket: its queue, its sequence numbers and the
	// subscriptions below stay as they are through a reconnect.
	conn    *conn.Connection
	opts    clientOptions
	streams streamCache
	subs    *registry
	crons   cronTable

	// nextSubID hands out subscription ids. The first is 1: zero means
	// "unnamed" on the wire and sends the broker down its binding-scan path.
	nextSubID atomic.Uint32

	// ackStore is the redelivery-dedup store keyed by (stream, consumer, seq).
	// Default in-memory; WithAckPersistence swaps in a durable WAL. Nil when
	// dedup is disabled.
	ackStore  ackstore.Store
	storeStop chan struct{}
	closeOnce sync.Once
	// closing says that Close was called: nobody will take what is left.
	closing atomic.Bool

	publishesSent  atomic.Uint64
	publishErrors  atomic.Uint64
	deliveriesRecv atomic.Uint64
	acksSent       atomic.Uint64
	nacksSent      atomic.Uint64
	storeErrors    atomic.Uint64
}

// Connect establishes a connection to the Arbitro broker.
func Connect(ctx context.Context, addr string, opts ...Option) (*Client, error) {
	o := defaultOptions()
	for _, fn := range opts {
		fn(&o)
	}
	// Fail before dialling on a broken ack-store configuration (missing
	// directory, unwritable path, directory already held by another process).
	if o.ackStoreErr != nil {
		return nil, o.ackStoreErr
	}
	// The kill switch closes a WAL this package opened, so that its directory
	// lock is not held for the client's lifetime.
	if os.Getenv("ARBITRO_GO_DISABLE_SEEN") == "1" {
		WithoutAckDedup()(&o)
	}
	c := newClient(addr, o)
	if err := c.conn.Open(ctx); err != nil {
		// The caller never gets a Client to Close, and a retained directory
		// lock would fail the very next Connect with ErrLocked. A store
		// supplied via WithAckStore stays the caller's to manage.
		o.releaseOwnedStore()
		return nil, err
	}
	if c.ackStore != nil {
		go c.keepStore()
	}
	return c, nil
}

func newClient(addr string, o clientOptions) *Client {
	c := &Client{opts: o, subs: newRegistry(), storeStop: make(chan struct{})}
	if o.ackDedup {
		if c.ackStore = o.ackStore; c.ackStore == nil {
			c.ackStore = ackstore.NewMemory(0)
		}
	}
	c.conn = conn.New(o.connConfig(addr), conn.Events{
		Deliver:      c.deliver,
		DeliverBatch: c.deliverBatch,
		CronFire:     c.onCronFire,
		AckState:     c.forgetUpTo,
		Reopened:     c.onReopened,
		Refused:      c.onReplayRefused,
		Hungry:       c.subs.hungry,
		Replay:       c.replay,
		Ended:        c.endSubscriptions,
	})
	return c
}

// connConfig is what the options say about the connection.
func (o *clientOptions) connConfig(addr string) conn.Config {
	return conn.Config{
		Addr:              addr,
		DialTimeout:       o.timeout,
		RequestTimeout:    o.requestTimeout,
		KeepAliveInterval: o.keepAlive.Interval,
		KeepAliveTimeout:  o.keepAlive.Timeout,
		TLS:               o.tlsConfig,
		AuthToken:         o.authToken,
		WriteQueueCap:     o.writeQueueCap,
		MaxBlock:          o.maxBlock,
		MaxBufferedBytes:  o.maxBufferedBytes,
		Logger:            o.logger,
		Reconnect: conn.ReconnectConfig{
			Enabled:    o.reconnect,
			MaxRetries: o.maxRetries,
			BaseDelay:  o.retryInterval,
			MaxDelay:   30 * time.Second,
		},
	}
}

// Close sends what is still queued (acks, nacks and PublishAsync messages
// included), waits until the broker has read it and disconnects. With a broker
// that does not read, it gives up after about two seconds.
//
// It wakes everybody who waits on this client: a call in flight returns
// ErrClosed and every subscription ends.
func (c *Client) Close() error {
	c.closing.Store(true)
	c.crons.wait(cronsAtClose)
	c.conn.Close()
	var err error
	c.closeOnce.Do(func() {
		close(c.storeStop)
		if c.ackStore != nil {
			err = c.closeStore()
		}
	})
	return err
}

// Closed returns a channel that is closed when the client is over for good:
// Close has finished, or the connection was lost and will not come back
// (reconnect disabled, attempts exhausted, or a rejected token). While the
// client is reconnecting it stays open.
func (c *Client) Closed() <-chan struct{} { return c.conn.Done() }

// Metrics returns a point-in-time snapshot of client counters.
func (c *Client) Metrics() MetricsSnapshot {
	return MetricsSnapshot{
		PublishesSent:   c.publishesSent.Load(),
		DeliveriesRecv:  c.deliveriesRecv.Load(),
		AcksSent:        c.acksSent.Load(),
		NacksSent:       c.nacksSent.Load(),
		Reconnects:      c.conn.Reconnects.Load(),
		PendingRequests: uint64(c.conn.PendingLen()),
		ActiveSubs:      uint64(c.subs.len()),
		BatchFramesRecv: c.conn.BatchRecv.Load(),
		PublishErrors:   c.publishErrors.Load(),
		AckStoreErrors:  c.storeErrors.Load(),
		UnknownFrames:   c.conn.Unknown.Load(),
	}
}
