package arbitro

import (
	"errors"
	"fmt"

	"github.com/arbitro-io/arbitro-go/internal/conn"
)

// ErrQueueFull reports that the outbound queue had no room: PublishAsync and
// friends found it full, or a blocking Publish exhausted its wait budget.
//
// TRANSIENT. The writer is draining and a retry may succeed. That is the
// whole distinction this alias exists to make usable — the sentinel itself
// lives in internal/conn, which nothing outside this module can import, so
// without it a caller had a documented contract and no way to test for it:
//
//	if err := client.PublishAsync(stream, subj, payload); err != nil {
//	    if errors.Is(err, arbitro.ErrQueueFull) {
//	        // back off and retry — the message was NOT sent
//	    }
//	    // anything else is terminal for this connection
//	}
//
// Same alias pattern as ErrAckStoreLocked in options.go.
var ErrQueueFull = conn.ErrQueueFull

// ErrClosed reports that the client is over for good: Close was called, or the
// connection was lost and will not come back. See Client.Closed.
var ErrClosed = conn.ErrClosed

// closedError is ErrClosed for a part of the client that was closed by itself.
type closedError string

func (e closedError) Error() string      { return "arbitro: " + string(e) + " closed" }
func (closedError) Is(target error) bool { return target == ErrClosed }

// ErrDisconnected reports that the connection broke while a request was in
// flight. The broker may have executed it or not. The client is reconnecting,
// so the call can be made again.
var ErrDisconnected = conn.ErrDisconnected

// Error codes from the broker (wire-level uint16).
//
// These MUST track arbitro-proto's `ErrorCode` enum (crates/arbitro-proto/
// src/error.rs) byte for byte — they are compared against the code the
// broker puts on the wire, so a stale value silently turns every predicate
// below into `false`. The high byte is the family: 0x00 protocol, 0x01 auth,
// 0x02 stream, 0x03 consumer, 0x05 system, 0x06 cron.
const (
	// 0x00xx — protocol (the frame itself arrived malformed)
	ErrCodeUnknownAction     uint16 = 0x0001
	ErrCodeBufferTooShort    uint16 = 0x0002
	ErrCodeInvalidLength     uint16 = 0x0003
	ErrCodeInvalidEntryCount uint16 = 0x0004

	// 0x01xx — auth
	ErrCodeAuthRequired uint16 = 0x0101
	ErrCodeAuthFailed   uint16 = 0x0102
	// The user is known, but may not do this. The connection stays open.
	ErrCodePermissionDenied uint16 = 0x0103

	// 0x02xx — stream
	ErrCodeStreamNotFound      uint16 = 0x0201
	ErrCodeStreamAlreadyExists uint16 = 0x0202
	ErrCodeStreamFull          uint16 = 0x0203
	// The publish carried a msg_id the broker has already stored for this
	// stream inside idempotency_window_ms. The message was NOT stored, and
	// the original write is what survives — safe to treat as success.
	ErrCodeIdempotencyDuplicate uint16 = 0x0206
	// The stream's own filter is unusable — absent, or a bare ">" that would
	// claim every subject and leave no slice for any other stream. Nothing
	// was created. Distinct from ErrCodeStreamFilterConflict, which is about
	// a filter that is fine alone but collides with a peer.
	ErrCodeInvalidStreamFilter uint16 = 0x0207
	// The stream's filter collides with a slice another stream already owns.
	ErrCodeStreamFilterConflict uint16 = 0x0208

	// 0x03xx — consumer
	ErrCodeConsumerNotFound      uint16 = 0x0301
	ErrCodeConsumerAlreadyExists uint16 = 0x0302
	// The CreateConsumer request carried an unusable configuration (most
	// often an empty group, which is mandatory). The consumer was NOT created.
	ErrCodeInvalidConsumerConfig uint16 = 0x0304
	// The consumer's filter reaches outside its stream's slice, or nests
	// strictly inside a sibling consumer's. The consumer was NOT created.
	ErrCodeInvalidConsumerFilter uint16 = 0x0305
	// The subscription's filter reaches outside its consumer's, or the
	// subscription arrived without an id of its own. Nothing was created.
	// This is what names a refused entry inside a SubscribeBatch reply.
	ErrCodeInvalidSubscriptionFilter uint16 = 0x0306

	// 0x05xx — system
	ErrCodeServerShuttingDown uint16 = 0x0501
	ErrCodeInternalError      uint16 = 0x0502
	// The broker recognised the action but has no handler wired in this
	// build — distinct from "I don't know this code" (ErrCodeUnknownAction).
	ErrCodeUnimplemented uint16 = 0x0503

	// 0x06xx — cron
	// The cron's expression or time zone cannot be read, or names a time that
	// never comes. Nothing was created.
	ErrCodeInvalidSchedule uint16 = 0x0601

	// Client-side only — never seen on the wire. Kept outside every broker
	// family so they can never collide with a future server code.
	ErrCodeTimeout       uint16 = 0xFF01 // request deadline elapsed locally
	ErrCodeInvalidConfig uint16 = 0xFF02 // ConsumerConfig.Validate() failure
)

// codeMessages maps error codes to human-readable descriptions.
var codeMessages = map[uint16]string{
	ErrCodeUnknownAction:         "unknown action",
	ErrCodeBufferTooShort:        "buffer too short",
	ErrCodeInvalidLength:         "invalid frame length",
	ErrCodeInvalidEntryCount:     "invalid entry count",
	ErrCodeAuthRequired:          "authentication required",
	ErrCodeAuthFailed:            "authentication failed",
	ErrCodePermissionDenied:      "permission denied",
	ErrCodeInvalidSchedule:       "cron schedule or time zone unusable",
	ErrCodeStreamNotFound:        "stream not found",
	ErrCodeStreamAlreadyExists:   "stream already exists",
	ErrCodeStreamFull:            "stream is full (max messages or bytes reached)",
	ErrCodeIdempotencyDuplicate:  "duplicate message (idempotency window)",
	ErrCodeConsumerNotFound:      "consumer not found",
	ErrCodeConsumerAlreadyExists: "consumer already exists",
	ErrCodeInvalidStreamFilter:   "stream filter unusable (absent, or a bare '>')",
	ErrCodeStreamFilterConflict:  "stream filter collides with a slice another stream owns",
	ErrCodeInvalidConsumerConfig: "invalid consumer config",
	ErrCodeInvalidConsumerFilter: "consumer filter reaches outside its stream's slice",

	ErrCodeInvalidSubscriptionFilter: "subscription filter reaches outside its consumer's",
	ErrCodeServerShuttingDown:    "server shutting down",
	ErrCodeInternalError:         "internal server error",
	ErrCodeUnimplemented:         "action not implemented in this build",
	ErrCodeTimeout:               "request timed out",
	ErrCodeInvalidConfig:         "invalid client config",
}

// SubscribeBatchError is returned by SubscribeBatch when the broker refused
// entries. The accepted subscriptions ride along so the caller can still
// close them — a refusal is per entry, not all-or-nothing.
type SubscribeBatchError struct {
	Failures []SubscribeBatchFailure
	Accepted []*Subscription
}

func (e *SubscribeBatchError) Error() string {
	first := e.Failures[0]
	return fmt.Sprintf(
		"subscribe batch: %d of %d entries refused (first: index %d, filter %q, code 0x%04x)",
		len(e.Failures), len(e.Failures)+len(e.Accepted), first.Index, first.Filter, first.Code,
	)
}

// ArbitroError represents an error from the broker or client.
type ArbitroError struct {
	Code    uint16
	Message string
}

func (e *ArbitroError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("arbitro: [0x%04X] %s", e.Code, e.Message)
	}
	if msg, ok := codeMessages[e.Code]; ok {
		return fmt.Sprintf("arbitro: [0x%04X] %s", e.Code, msg)
	}
	return fmt.Sprintf("arbitro: error code 0x%04X", e.Code)
}

// code extracts the wire code from err, unwrapping anything wrapped with
// %w along the way. A direct type assertion would miss a wrapped error and
// report the wrong answer, which for these predicates means silently
// classifying a known broker reply as "not this one".
func code(err error) (uint16, bool) {
	var ae *ArbitroError
	if errors.As(err, &ae) {
		return ae.Code, true
	}
	return 0, false
}

// IsNotFound returns true if the error is a stream/consumer not found.
func IsNotFound(err error) bool {
	c, ok := code(err)
	return ok && (c == ErrCodeStreamNotFound || c == ErrCodeConsumerNotFound)
}

// IsAlreadyExists returns true if the broker has no place for the entity:
// another stream name has the same hash, or no consumer id is left.
//
// It does NOT say that the entity is there and can be used. Creating what is
// there is accepted without an error, so do not swallow this one.
func IsAlreadyExists(err error) bool {
	c, ok := code(err)
	return ok && (c == ErrCodeStreamAlreadyExists || c == ErrCodeConsumerAlreadyExists)
}

// IsDuplicate returns true if the publish was rejected as an idempotency
// duplicate. The original write is stored, so callers retrying a publish can
// treat this as success.
func IsDuplicate(err error) bool {
	c, ok := code(err)
	return ok && c == ErrCodeIdempotencyDuplicate
}
