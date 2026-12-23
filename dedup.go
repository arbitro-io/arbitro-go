package arbitro

import (
	"time"

	"github.com/arbitro-io/arbitro-go/internal/ackstore"
	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// What ties the dedup store to the connection: it is saved every so often, and
// the broker's cursor says what it can forget.

const (
	// storeSyncEvery: a crash loses at most what was acked in this time.
	storeSyncEvery = 100 * time.Millisecond
	// cursorAskEvery: while the store remembers anything, the broker is asked
	// this often what it can forget.
	cursorAskEvery = time.Second
)

func (c *Client) keepStore() {
	sync := time.NewTicker(storeSyncEvery)
	defer sync.Stop()
	ask := time.NewTicker(cursorAskEvery)
	defer ask.Stop()
	for {
		select {
		case <-c.storeStop:
			return
		case <-sync.C:
			c.storeFailed("sync", c.ackStore.Sync())
		case <-ask.C:
			c.askWhatToForget()
		}
	}
}

func (c *Client) askWhatToForget() {
	// A new session asks by itself, and until then these would pile up.
	if !c.conn.Up() || c.ackStore.Metrics().LiveEntries == 0 {
		return
	}
	for _, consumerID := range c.subs.dedupConsumers() {
		c.askForCursor(consumerID)
	}
}

func (c *Client) closeStore() error {
	err := c.ackStore.Sync()
	c.storeFailed("last sync", err)
	if closed := c.ackStore.Close(); err == nil {
		err = closed
	}
	return err
}

// storeFailed counts and logs what an application would only notice as a
// handler that ran twice.
func (c *Client) storeFailed(what string, err error) {
	if err != nil {
		c.storeErrors.Add(1)
		c.conn.Logger().Warn("arbitro: the ack store failed", "what", what, "error", err)
	}
}

// slotOf resolves the dedup handle of a consumer by its DURABLE names, which
// survive a delete and recreate. An error leaves the subscription without
// dedup rather than failing it.
func (c *Client) slotOf(stream, consumer string) ackstore.SlotRef {
	if c.ackStore == nil {
		return nil
	}
	if consumer == "" {
		consumer = stream
	}
	slot, err := c.ackStore.Slot(c.prefixed(stream), consumer)
	c.storeFailed("slot", err)
	if err != nil {
		return nil
	}
	return slot
}

// askForCursor is only for a consumer the broker is known to have.
func (c *Client) askForCursor(consumerID uint32) {
	// Only a closed client refuses it, and then nothing is left to ask.
	_ = c.conn.Control(c.cursorRequest(consumerID))
}

// cursorRequest asks how far a consumer is acked. forgetUpTo takes the answer.
func (c *Client) cursorRequest(consumerID uint32) []byte {
	return proto.EncodeAckStateReq(c.conn.NextSeq(), consumerID, 0)
}

// forgetUpTo drops what the broker will never deliver again.
func (c *Client) forgetUpTo(consumerID uint32, cursor uint64) {
	if slot := c.subs.slotOf(consumerID); slot != nil {
		_, err := slot.ConfirmUpTo(cursor)
		c.storeFailed("confirm", err)
	}
}
