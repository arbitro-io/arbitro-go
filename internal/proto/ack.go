package proto

import "encoding/binary"

// EncodeAck builds a 32-byte Ack frame (header 16 + body 16).
//
// Body is `consumer_id(4) | sub_id(4) | ack_seq(8)`. `subID` must be the id
// the delivery carried: the broker keys pendings by (connection,
// subscription), so a wrong or zero id sends the ack down the scan path
// instead of the hash, and under fanout leaves sibling pendings open.
//
// The broker answers only with FlagAckReq: a RepOk with 1, or 0 if the message
// was not in flight.
func EncodeAck(seq uint64, consumerID uint32, subID uint32, ackSeq uint64, flags byte) []byte {
	frame := make([]byte, 32)
	EncodeHeader(frame, Header{
		Action: ActionAck,
		Flags:  flags,
		MsgLen: 16,
		Seq:    seq,
	})
	body := frame[HeaderSize:]
	binary.LittleEndian.PutUint32(body[0:4], consumerID)
	binary.LittleEndian.PutUint32(body[4:8], subID)
	binary.LittleEndian.PutUint64(body[8:16], ackSeq)
	return frame
}

// EncodeNack builds a 32-byte Nack frame (header 16 + body 16).
func EncodeNack(seq uint64, consumerID uint32, subID uint32, nackSeq uint64) []byte {
	frame := make([]byte, 32)
	EncodeHeader(frame, Header{
		Action: ActionNack,
		Flags:  FlagNone,
		MsgLen: 16,
		Seq:    seq,
	})
	body := frame[HeaderSize:]
	binary.LittleEndian.PutUint32(body[0:4], consumerID)
	binary.LittleEndian.PutUint32(body[4:8], subID)
	binary.LittleEndian.PutUint64(body[8:16], nackSeq)
	return frame
}

// AckEntry is one entry in a BatchAck or BatchNack.
type AckEntry struct {
	Seq   uint64
	SubID uint32
}

// NackEntry is one entry in a BatchNack (with delay).
type NackEntry struct {
	Seq     uint64
	SubID   uint32
	DelayMs uint32
}

// EncodeBatchAck builds a BatchAck frame.
// Body: consumer_id(4) + count(4) + entries(count * 16)
// Each entry: seq(8) + sub_id(4) + pad(4). Entries of one batch may name
// different subscriptions, which is why the id is per entry.
func EncodeBatchAck(seq uint64, consumerID uint32, entries []AckEntry) []byte {
	bodyLen := 8 + len(entries)*16
	frame := make([]byte, HeaderSize+bodyLen)
	EncodeHeader(frame, Header{
		Action: ActionBatchAck,
		Flags:  FlagNone,
		MsgLen: uint32(bodyLen),
		Seq:    seq,
	})
	body := frame[HeaderSize:]
	binary.LittleEndian.PutUint32(body[0:4], consumerID)
	binary.LittleEndian.PutUint32(body[4:8], uint32(len(entries)))
	off := 8
	for i := range entries {
		binary.LittleEndian.PutUint64(body[off:off+8], entries[i].Seq)
		binary.LittleEndian.PutUint32(body[off+8:off+12], entries[i].SubID)
		binary.LittleEndian.PutUint32(body[off+12:off+16], 0) // pad
		off += 16
	}
	return frame
}

// EncodeBatchNack builds a BatchNack frame.
// Body: consumer_id(4) + count(4) + entries(count * 16)
// Each entry: seq(8) + sub_id(4) + delay_ms(4)
func EncodeBatchNack(seq uint64, consumerID uint32, entries []NackEntry) []byte {
	bodyLen := 8 + len(entries)*16
	frame := make([]byte, HeaderSize+bodyLen)
	EncodeHeader(frame, Header{
		Action: ActionBatchNack,
		Flags:  FlagNone,
		MsgLen: uint32(bodyLen),
		Seq:    seq,
	})
	body := frame[HeaderSize:]
	binary.LittleEndian.PutUint32(body[0:4], consumerID)
	binary.LittleEndian.PutUint32(body[4:8], uint32(len(entries)))
	off := 8
	for i := range entries {
		binary.LittleEndian.PutUint64(body[off:off+8], entries[i].Seq)
		binary.LittleEndian.PutUint32(body[off+8:off+12], entries[i].SubID)
		binary.LittleEndian.PutUint32(body[off+12:off+16], entries[i].DelayMs)
		off += 16
	}
	return frame
}

// EncodePing builds a header-only Ping frame (16 bytes, no body).
func EncodePing(seq uint64) []byte {
	frame := make([]byte, HeaderSize)
	EncodeHeader(frame, Header{Action: ActionPing, Seq: seq})
	return frame
}

// EncodePong answers the broker's Ping with the same seq. Header only.
func EncodePong(seq uint64) []byte {
	frame := make([]byte, HeaderSize)
	EncodeHeader(frame, Header{Action: ActionPong, Seq: seq})
	return frame
}

// EncodeDisconnect builds the 24-byte goodbye: a header and 8 reserved bytes.
func EncodeDisconnect() []byte {
	const bodyLen = 8
	frame := make([]byte, HeaderSize+bodyLen)
	EncodeHeader(frame, Header{Action: ActionDisconnect, MsgLen: bodyLen})
	return frame
}
