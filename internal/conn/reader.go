package conn

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

const readerBufSize = 64 << 10

var errFrameTooLong = errors.New("arbitro: the broker announced a frame past the protocol limit")

// ErrMalformed ends a session: the broker counts every entry of a batch as
// delivered, and only a new session gets the unread ones delivered again.
var ErrMalformed = errors.New("arbitro: malformed frame from the broker")

// read takes frames off the socket until the session ends. Nothing in it waits
// for the application, except hold, between two frames.
func (c *Connection) read(s *session) error {
	r := bufio.NewReaderSize(s.conn, readerBufSize)
	for !c.ending.Load() {
		hdr, frame, err := readFrame(r)
		if err == io.EOF && c.ending.Load() {
			return nil
		}
		if err != nil {
			return err
		}
		look, err := c.dispatch(s, hdr, frame)
		if err != nil && !c.ending.Load() {
			return err
		}
		if look {
			c.hold(s)
		}
	}
	// Closing a socket with unread bytes resets it, and the reset throws away
	// what the broker had not read yet.
	_, err := io.Copy(io.Discard, r)
	return err
}

// readFrame allocates the frame: messages and replies keep slices of it.
func readFrame(r *bufio.Reader) (hdr proto.Header, frame []byte, err error) {
	head, err := r.Peek(proto.HeaderSize)
	if err != nil {
		return hdr, nil, err
	}
	if proto.IsEnvelopeAction(binary.LittleEndian.Uint16(head)) {
		env := proto.DecodeEnvelope(head)
		hdr = proto.Header{Action: env.Action, Flags: env.Flags, MsgLen: env.MsgLen}
	} else {
		hdr = proto.DecodeHeader(head)
	}
	if hdr.MsgLen > proto.MaxFrameBodyBytes {
		return hdr, nil, errFrameTooLong
	}
	frame = make([]byte, proto.HeaderSize+int(hdr.MsgLen))
	_, err = io.ReadFull(r, frame)
	return hdr, frame, err
}

// dispatch acts on one frame. look says that it is time to ask whether to go
// on reading; an error ends the session.
func (c *Connection) dispatch(s *session, hdr proto.Header, frame []byte) (look bool, err error) {
	body := frame[proto.HeaderSize:]
	switch hdr.Action {
	case proto.ActionRepBatch, proto.ActionFanoutBatch:
		c.BatchRecv.Add(1)
		return c.events.DeliverBatch(body)
	case proto.ActionDeliver:
		return c.events.Deliver(hdr, frame)

	// Lists answer with the action of the request; the caller decodes the
	// body either way.
	case proto.ActionRepOk, proto.ActionListStreams, proto.ActionListConsumers:
		c.pending.Resolve(hdr.Seq, frame)
	case proto.ActionRepSubscribeBatch:
		if !c.pending.Resolve(hdr.Seq, frame) {
			return false, c.events.Reopened(body)
		}
	case proto.ActionRepError:
		c.onErrorReply(hdr.Seq, frame)

	case proto.ActionPong:
		s.sawPong()
	case proto.ActionPing:
		return false, c.Control(proto.EncodePong(hdr.Seq))

	case proto.ActionCronFire:
		return false, c.events.CronFire(body)
	case proto.ActionAckStateRep:
		c.onAckState(body)
	default:
		if c.Unknown.Add(1) == 1 {
			c.cfg.Logger.Warn("arbitro: the broker sent a frame this client does not know; is the client older than the broker?", "action", hdr.Action)
		}
	}
	return false, nil
}

func (c *Connection) onErrorReply(seq uint64, frame []byte) {
	var code uint16
	if len(frame) >= proto.HeaderSize+10 {
		code = proto.RepErrorCode(frame[proto.HeaderSize:])
	}
	// By code and not by seq: the broker refuses a handshake with seq 0, which
	// no request has. Only a new config can fix a token, so no reconnect.
	if code == proto.ErrCodeAuthFailed || code == proto.ErrCodeAuthRequired {
		c.cfg.Logger.Error("arbitro: the broker rejected authentication, not reconnecting; check WithAuthToken / ARBITRO_TOKEN", "code", code)
		c.shutDown()
		return
	}
	if !c.pending.Resolve(seq, frame) {
		c.events.Refused(seq, code)
	}
}

// onAckState trusts a cursor only when the broker vouches for it. A consumer it
// does not know may be created again under the same name, and an entry kept in
// vain costs a little disk, while one dropped in vain runs a handler twice.
func (c *Connection) onAckState(body []byte) {
	consumerID, _, cursor, _, _, status, err := proto.DecodeAckStateRep(body)
	if err == nil && status == proto.AckStatusOK {
		c.events.AckState(consumerID, cursor)
	}
}
