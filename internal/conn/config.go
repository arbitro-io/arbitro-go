package conn

import (
	"crypto/tls"
	"log/slog"
	"time"
)

// Config holds connection parameters.
type Config struct {
	Addr string

	// DialTimeout bounds one attempt to reach the broker: TCP, TLS and the
	// handshake together.
	DialTimeout time.Duration
	// RequestTimeout is how long a reply is waited for when the caller's
	// context has no deadline of its own.
	RequestTimeout time.Duration

	// KeepAliveInterval is how often a Ping is sent. <= 0 sends none.
	KeepAliveInterval time.Duration
	// KeepAliveTimeout is how long to wait without a Pong before the
	// connection is declared dead and closed.
	KeepAliveTimeout time.Duration

	// AuthToken is a bearer token sent once per connection, right after the
	// Hello frame. Empty sends no Auth frame at all, which is what a broker
	// with authentication disabled expects.
	//
	// Re-sent on every reconnect — it travels in the handshake, so a reconnect
	// cannot silently drop it. Authentication happens once per connection and
	// is never re-checked per message; rotating a credential means
	// reconnecting. A wrong token is terminal: the broker replies AuthFailed
	// and closes, and the connection is not tried again. Capped at 4096 bytes
	// by the broker.
	AuthToken string

	// TLS, when non-nil, upgrades the broker connection to TLS (G15).
	TLS *tls.Config

	// WriteQueueCap is how many publishes may wait before Send waits and
	// TrySend reports ErrQueueFull. Zero means DefaultWriteQueueCap.
	//
	// This is the client's memory-vs-tolerance dial: a deeper queue absorbs
	// longer broker stalls at the cost of more frames held in RAM.
	WriteQueueCap int

	// MaxBlock caps how long Send waits for room when the caller's context
	// has no deadline. Zero means DefaultMaxBlock; negative means wait
	// forever, which has to be asked for.
	MaxBlock time.Duration

	// MaxBufferedBytes is what the subscriptions may hold between them, beside
	// what is in their channels, before the client stops reading. Zero means
	// DefaultMaxBufferedBytes.
	MaxBufferedBytes int64

	Reconnect ReconnectConfig
	Logger    *slog.Logger
}

// DefaultWriteQueueCap matches the Rust client's WRITE_QUEUE_CAP.
const DefaultWriteQueueCap = 4096

// DefaultMaxBlock caps how long Send waits for room when the caller's context
// carries no deadline of its own. Same role as Kafka's max.block.ms and the
// Rust client's ClientConfig::max_block: a peer that stopped draining has to
// surface as an error, not as a publish that never returns.
const DefaultMaxBlock = 5 * time.Second

// DefaultMaxBufferedBytes matches the Rust client's max_buffered_bytes.
const DefaultMaxBufferedBytes = 64 << 20

// withDefaults gives every zero value its meaning once, at Open.
func (cfg Config) withDefaults() Config {
	if cfg.WriteQueueCap <= 0 {
		cfg.WriteQueueCap = DefaultWriteQueueCap
	}
	if cfg.MaxBlock == 0 {
		cfg.MaxBlock = DefaultMaxBlock
	}
	if cfg.MaxBufferedBytes <= 0 {
		cfg.MaxBufferedBytes = DefaultMaxBufferedBytes
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	return cfg
}
