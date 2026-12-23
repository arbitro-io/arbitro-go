package conn

import (
	"math/rand"
	"time"
)

// ReconnectConfig controls reconnection behavior.
type ReconnectConfig struct {
	Enabled bool
	// MaxRetries is how many dials in a row may fail. <= 0 never gives up.
	MaxRetries int
	BaseDelay  time.Duration
	MaxDelay   time.Duration
}

// backoff calculates the delay before each dial using decorrelated jitter
// (AWS architecture blog / Rust conn/reconnect.rs Backoff):
//
//	next = min(cap, random_between(base, prev*3))
//
// This spreads out reconnect storms better than plain exponential backoff
// when many clients disconnect from the same broker simultaneously.
type backoff struct {
	cfg  ReconnectConfig
	prev time.Duration // zero: the next dial comes at once
	used bool
}

func (b *backoff) reset() { b.prev, b.used = 0, false }

func (b *backoff) next() time.Duration {
	if !b.used {
		b.used = true
		return 0
	}
	base := max(b.cfg.BaseDelay, time.Millisecond)
	prev := max(b.prev, base)
	b.prev = base + time.Duration(rand.Int63n(int64(prev*3-base)))
	if limit := max(b.cfg.MaxDelay, base); b.prev > limit {
		b.prev = limit
	}
	return b.prev
}
