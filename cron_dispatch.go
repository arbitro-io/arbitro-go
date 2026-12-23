package arbitro

import (
	"fmt"
	"runtime/debug"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/conn"
	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// cronsAtClose is how long Close waits for running handlers, so that their acks
// still leave.
const cronsAtClose = time.Second

// onCronFire starts the handler of a fired cron; its CronAck leaves when it
// ends. A fire nobody takes is given back at once, for another worker.
func (c *Client) onCronFire(body []byte) error {
	name, fireTimeMs, fireCount, err := proto.DecodeCronFireBody(body)
	if err != nil {
		return conn.ErrMalformed
	}
	entry := c.crons.start(name)
	if entry == nil {
		return c.cronAck(name, false)
	}
	fire := CronFire{Name: name, Time: time.UnixMilli(int64(fireTimeMs)), Index: fireCount}
	go func() {
		defer c.crons.done()
		// Only a closed client refuses it, and the broker forgot the fire
		// together with the connection.
		_ = c.cronAck(name, c.runCron(entry, fire))
	}()
	return nil
}

// runCron says whether the handler succeeded in time. The result of one that
// did not is discarded and never makes a second, contradicting ack.
func (c *Client) runCron(e *cronEntry, fire CronFire) bool {
	result := make(chan error, 1)
	go func() { result <- recovered(func() error { return e.handler(fire) }) }()
	late := time.NewTimer(e.timeout)
	defer late.Stop()
	var err error
	select {
	case err = <-result:
	case <-late.C:
		err = fmt.Errorf("no result after %v", e.timeout)
	}
	if err != nil {
		c.conn.Logger().Warn("arbitro: a cron handler failed", "cron", fire.Name, "fire", fire.Index, "error", err)
	}
	return err == nil
}

// recovered makes an error of a panic in the application's code.
func recovered(handler func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v\n%s", p, debug.Stack())
		}
	}()
	return handler()
}

func (c *Client) cronAck(name string, ok bool) error {
	frame, err := proto.EncodeCronAck(c.conn.NextSeq(), []byte(name), ok)
	if err != nil {
		return err
	}
	return c.conn.Control(frame)
}
