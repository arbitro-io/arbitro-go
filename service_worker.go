package arbitro

import (
	"context"
	"errors"
	"strings"
)

// Request is a read-only view over an incoming service request.
//
// Ack, nack, and reply are managed by the framework based on the handler's
// return value, so this type intentionally does not expose them.
type Request struct {
	subject    []byte
	payload    []byte
	hasReply   bool
	seq        uint64
	consumerID uint32
}

// Subject returns the full subject (e.g., "_svc.orders.m.charge").
func (r *Request) Subject() []byte { return r.subject }

// Data returns the request payload bytes.
func (r *Request) Data() []byte { return r.payload }

// HasReply reports whether the requester is waiting for a reply.
func (r *Request) HasReply() bool { return r.hasReply }

// Seq returns the delivery sequence assigned by the broker.
func (r *Request) Seq() uint64 { return r.seq }

// ConsumerID returns the consumer that received this request.
func (r *Request) ConsumerID() uint32 { return r.consumerID }

// Method returns the method segment after the service prefix
// (e.g., "charge"). Returns nil if the subject is malformed.
func (r *Request) Method(serviceName string) []byte {
	prefixLen := len(serviceNames(serviceName).methods())
	if len(r.subject) <= prefixLen {
		return nil
	}
	return r.subject[prefixLen:]
}

func (s *Service) handle(m *Msg) {
	if err := s.answer(m); err != nil {
		s.warn("a service request comes again later", m, err)
		m.NackDelay(retryAfter)
		return
	}
	m.Ack()
}

var errNoHandler = errors.New("nothing handles it here") // another instance may

func (s *Service) answer(m *Msg) error {
	run := s.handlers.find(strings.TrimPrefix(m.Subject(), s.names.methods()))
	if run == nil {
		return errNoHandler
	}
	var reply []byte
	err := recovered(func() (err error) {
		reply, err = run(&Request{
			subject: []byte(m.Subject()), payload: m.Data(),
			hasReply: m.replyToLen > 0, seq: m.seq, consumerID: m.consumerID,
		})
		return err
	})
	if err != nil || len(reply) == 0 || m.replyToLen == 0 {
		return err
	}
	if err = m.reply(context.Background(), reply); err == errNoReplyAddress {
		s.warn("nobody can read the reply address of a service request", m, err)
		return nil // it would be the same the next time
	}
	return err
}

func (s *Service) warn(what string, m *Msg, err error) {
	s.client.conn.Logger().Warn("arbitro: "+what, "subject", m.Subject(), "seq", m.seq, "error", err)
}
