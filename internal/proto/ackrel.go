package proto

import (
	"encoding/binary"
	"errors"
)

// How far the broker has a consumer acked. Mirrors arbitro-proto
// v2::ingress::ack_state (AckStateReqFrame) and v2::egress::ack_state
// (AckStateRepFrame). All multi-byte fields are little-endian.

// Status codes of an AckStateRep.
const (
	AckStatusOK                 uint8 = 0
	AckStatusBatchTooLarge      uint8 = 1
	AckStatusGenerationMismatch uint8 = 2
	AckStatusConsumerUnknown    uint8 = 3
)

// EncodeAckStateReq builds an AckStateReq frame (header 16 + body 8).
// Body layout: consumer_id(4) + generation(4).
func EncodeAckStateReq(seq uint64, consumerID uint32, generation uint32) []byte {
	const bodyLen = 8
	frame := make([]byte, HeaderSize+bodyLen)
	EncodeHeader(frame, Header{
		Action: ActionAckStateReq,
		Flags:  FlagNone,
		MsgLen: bodyLen,
		Seq:    seq,
	})
	body := frame[HeaderSize:]
	binary.LittleEndian.PutUint32(body[0:4], consumerID)
	binary.LittleEndian.PutUint32(body[4:8], generation)
	return frame
}

// DecodeAckStateRep parses an AckStateRep reply body (40 bytes, fixed size):
//
//	consumer_id(4) + generation(4) + cursor(8) + low_seq(8) + high_seq(8) + status(4) + _pad(4)
func DecodeAckStateRep(body []byte) (consumerID uint32, generation uint32, cursor uint64, lowSeq uint64, highSeq uint64, status uint8, err error) {
	if len(body) < 40 {
		return 0, 0, 0, 0, 0, 0, errors.New("ack state rep: body too short")
	}
	consumerID = binary.LittleEndian.Uint32(body[0:4])
	generation = binary.LittleEndian.Uint32(body[4:8])
	cursor = binary.LittleEndian.Uint64(body[8:16])
	lowSeq = binary.LittleEndian.Uint64(body[16:24])
	highSeq = binary.LittleEndian.Uint64(body[24:32])
	status = uint8(binary.LittleEndian.Uint32(body[32:36]))
	return consumerID, generation, cursor, lowSeq, highSeq, status, nil
}
