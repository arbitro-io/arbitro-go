package arbitro

import (
	"context"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// ServiceHandler handles an incoming service request.
//
// Return value semantics (framework handles ack/nack/reply automatically):
//   - Return non-empty bytes — framework replies to the requester (if a
//     reply address is present) and acks the delivery.
//   - Return no bytes and no error — framework acks without replying.
//   - Return an error, or panic — the request is handled again a little later,
//     by any instance. The requester is not told.
//
// The framework guarantees exactly one ack or nack per invocation. Each
// handler runs in its own goroutine, so slow handlers do not block the
// dispatcher. A request that is not finished when its instance dies goes to
// another one, so a handler has to stand being called twice for it.
type ServiceHandler func(req *Request) ([]byte, error)

// ServiceConfig holds optional configuration for a Service.
type ServiceConfig struct {
	MaxInflight uint32
}

// Service is an RPC service that handles incoming requests and supports outbound request/reply.
//
// Start the same service in as many processes as you like: they share its
// requests, and each gets the replies to its own.
type Service struct {
	names    serviceNames
	client   *Client
	replies  *serviceReplies
	handlers serviceHandlers
	stop     context.CancelFunc // take no more
	stopped  chan struct{}
}

// Handle registers a handler for the requests to method, and to what is below
// it: "card" also gets "card.charge", unless that has a handler too. The newer
// one counts when there are two for the same method.
//
// It stays until ServiceHandle.Stop or Close.
func (s *Service) Handle(method string, handler ServiceHandler) *ServiceHandle {
	one := &methodHandler{method, handler}
	s.handlers.add(one)
	return &ServiceHandle{&s.handlers, one}
}

// Request sends an RPC request to a target service and waits for the reply.
//
// ErrCodeTimeout says that no reply came in time: the request may still be
// carried out. ErrClosed says that this service, or its client, was closed.
func (s *Service) Request(ctx context.Context, target, method string, payload []byte, timeout time.Duration) ([]byte, error) {
	number, reply, err := s.replies.expect()
	if err != nil {
		return nil, err
	}
	defer s.replies.forget(number)
	defer s.client.conn.AwaitMessage()()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	to, replyTo := serviceNames(target), s.replies.address(number)
	err = s.client.publishWait(ctx, to.stream(), to.methods()+method, nil, len(replyTo)+len(payload),
		func(seq uint64, streamID uint32, subject []byte) []byte {
			return proto.EncodePublishWithReply(seq, streamID, subject, replyTo, nil, payload, proto.FlagAckReq)
		})
	if err != nil {
		return nil, err
	}
	select {
	case data, ok := <-reply:
		if !ok {
			return nil, errServiceClosed
		}
		return data, nil
	case <-ctx.Done():
		return nil, &ArbitroError{Code: ErrCodeTimeout, Message: "request timeout"}
	}
}

// Send publishes a fire-and-forget message to a target service method.
func (s *Service) Send(ctx context.Context, target, method string, payload []byte) error {
	to := serviceNames(target)
	streamID, err := s.client.resolveStreamID(ctx, to.stream())
	if err != nil {
		return err
	}
	return s.client.publishNow(streamID, []byte(to.methods()+method), nil, payload)
}

// Close takes no more requests, and ends those that wait for a reply with
// ErrClosed. The handlers that run are finished: wait for Stopped before
// closing the client.
func (s *Service) Close() {
	s.replies.close()
	s.stop()
}

// Stopped is closed when the service was closed, or its client, and its last
// handler is done.
func (s *Service) Stopped() <-chan struct{} { return s.stopped }

func (s *Service) run(stop <-chan struct{}, requests, replies *Subscription) {
	serve(requests, stop, s.handle)
	replies.Close()
	s.stop()
	close(s.stopped)
}
