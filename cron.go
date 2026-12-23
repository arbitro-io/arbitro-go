package arbitro

import (
	"context"
	"time"
	"unicode/utf8"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// CronFire is the payload delivered when a cron triggers.
type CronFire struct {
	Name      string    // cron name
	Time      time.Time // scheduled fire time
	Index     uint64    // monotonic fire counter
	Partition uint32    // assigned partition (for sharded crons)
}

// CronHandler processes a cron fire event. Return nil to ack, error to signal
// failure. A panic is a failure too.
type CronHandler func(fire CronFire) error

const defaultCronTimeout = 30 * time.Second

// CronBuilder constructs a cron job with fluent API.
type CronBuilder struct {
	client  *Client
	name    string
	expr    string
	tz      string
	timeout time.Duration
	overlap bool
}

// CronHandle is the live handle to a running cron. Use Stop() to deregister.
type CronHandle struct {
	client *Client
	name   string
}

// Cron starts building a cron job.
func (c *Client) Cron(name string) *CronBuilder {
	return &CronBuilder{client: c, name: name, timeout: defaultCronTimeout}
}

// Every sets the cron expression (standard 5-field or extended).
func (b *CronBuilder) Every(expr string) *CronBuilder {
	b.expr = expr
	return b
}

// Timezone sets the IANA timezone for schedule evaluation.
func (b *CronBuilder) Timezone(tz string) *CronBuilder {
	b.tz = tz
	return b
}

// Timeout sets the maximum time allowed for a handler invocation.
func (b *CronBuilder) Timeout(d time.Duration) *CronBuilder {
	b.timeout = d
	return b
}

// Overlap sets whether concurrent fires are allowed.
func (b *CronBuilder) Overlap(allow bool) *CronBuilder {
	b.overlap = allow
	return b
}

// Run registers the cron on the broker and starts dispatching fires to the
// handler, each in a goroutine of its own. ctx bounds the registration, not the
// cron: end that one with Stop.
func (b *CronBuilder) Run(ctx context.Context, handler CronHandler) (*CronHandle, error) {
	// The name travels as JSON one way and as bytes the other; a repaired one
	// would never find its handler again.
	if !utf8.ValidString(b.name) {
		return nil, &ArbitroError{Code: ErrCodeInvalidConfig, Message: "cron: the name is not UTF-8"}
	}
	entry := &cronEntry{CronBuilder: *b, handler: handler}
	if entry.timeout <= 0 {
		entry.timeout = defaultCronTimeout
	}
	c := b.client
	seq := c.conn.NextSeq()
	reply, err := c.conn.Expect(seq)
	if err != nil {
		return nil, err
	}
	defer reply.Forget()
	entry.openedBy = seq
	// Bound first: the first fire can outrun the reply.
	before := c.crons.bind(entry)
	if err = c.sendCreateCron(ctx, entry, seq); err == nil {
		_, err = c.replyBody(ctx, reply)
	}
	if err != nil {
		c.crons.unbind(entry, before)
		return nil, err
	}
	return &CronHandle{client: c, name: b.name}, nil
}

func (c *Client) sendCreateCron(ctx context.Context, e *cronEntry, seq uint64) error {
	frame, err := e.createFrame(seq)
	if err != nil {
		return err
	}
	return c.conn.Send(ctx, frame)
}

// Stop deregisters the cron from the broker, for every worker that shares its
// name, and then removes the handler here. After an error the cron is still
// registered: call it again.
func (h *CronHandle) Stop(ctx context.Context) error {
	_, err := h.client.request(ctx, func(seq uint64) ([]byte, error) {
		return proto.EncodeDeleteCron(seq, []byte(h.name))
	})
	if err != nil {
		return err
	}
	h.client.crons.remove(h.name)
	return nil
}
