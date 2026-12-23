package conn

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// dial opens a socket and sends the handshake. One deadline covers TCP, TLS
// and the handshake: a peer that accepts and says nothing stops any of them.
func dial(ctx context.Context, cfg Config) (net.Conn, error) {
	if cfg.DialTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.DialTimeout)
		defer cancel()
	}
	nc, err := dialSocket(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("arbitro: dial %s: %w", cfg.Addr, err)
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = nc.SetWriteDeadline(deadline)
	}
	if _, err := nc.Write(handshake(cfg.AuthToken)); err != nil {
		nc.Close()
		return nil, fmt.Errorf("arbitro: handshake with %s: %w", cfg.Addr, err)
	}
	_ = nc.SetWriteDeadline(time.Time{})
	return nc, nil
}

func dialSocket(ctx context.Context, cfg Config) (net.Conn, error) {
	if cfg.TLS != nil {
		d := tls.Dialer{Config: cfg.TLS}
		return d.DialContext(ctx, "tcp", cfg.Addr)
	}
	var d net.Dialer
	return d.DialContext(ctx, "tcp", cfg.Addr)
}

// handshake is Hello, then the Auth frame when a token is configured.
//
// The only place either frame is built, and every dial sends it, so a
// reconnect cannot silently drop authentication.
//
// Nothing is read back: the broker answers only on failure (an error frame,
// then close). Success is silent, so waiting for a reply would hang forever.
// The reader classifies AuthRequired/AuthFailed and marks the failure terminal.
func handshake(token string) []byte {
	hello := make([]byte, proto.HelloSize, proto.HelloSize+proto.HeaderSize+len(token))
	proto.EncodeHello(hello, proto.DefaultCaps())
	if token == "" {
		return hello
	}
	// Seq 0: the broker consumes this during the handshake, before the
	// dispatcher (and any request/reply correlation) exists.
	auth := hello[proto.HelloSize : proto.HelloSize+proto.HeaderSize]
	proto.EncodeHeader(auth, proto.Header{Action: proto.ActionAuth, MsgLen: uint32(len(token))})
	return append(hello[:proto.HelloSize+proto.HeaderSize], token...)
}
