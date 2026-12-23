package proto

import "testing"

func TestEncodeAckStateReqWireSize(t *testing.T) {
	frame := EncodeAckStateReq(1, 42, 7)
	if len(frame) != 24 {
		t.Fatalf("wire size = %d, want 24", len(frame))
	}
	hdr := DecodeHeader(frame)
	if hdr.Action != ActionAckStateReq {
		t.Fatalf("action = %#x, want %#x", hdr.Action, ActionAckStateReq)
	}
	body := frame[HeaderSize:]
	if got := decodeU32(body[0:4]); got != 42 {
		t.Fatalf("consumer_id = %d, want 42", got)
	}
	if got := decodeU32(body[4:8]); got != 7 {
		t.Fatalf("generation = %d, want 7", got)
	}
}

func TestDecodeAckStateRep(t *testing.T) {
	body := make([]byte, 40)
	putU32(body[0:4], 42)
	putU32(body[4:8], 3)
	putU64(body[8:16], 1000)
	putU64(body[16:24], 500)
	putU64(body[24:32], 2000)
	putU32(body[32:36], 0)

	cid, gen, cursor, low, high, status, err := DecodeAckStateRep(body)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cid != 42 || gen != 3 || cursor != 1000 || low != 500 || high != 2000 || status != 0 {
		t.Fatalf("got (%d,%d,%d,%d,%d,%d)", cid, gen, cursor, low, high, status)
	}
}

func TestDecodeAckStateRepTooShort(t *testing.T) {
	if _, _, _, _, _, _, err := DecodeAckStateRep(make([]byte, 10)); err == nil {
		t.Fatal("expected error for short body")
	}
}

// --- small helpers local to this test file ---

func decodeU32(b []byte) uint32 {
	return uint32(b[0]) | uint32(b[1])<<8 | uint32(b[2])<<16 | uint32(b[3])<<24
}

func putU32(b []byte, v uint32) {
	b[0] = byte(v)
	b[1] = byte(v >> 8)
	b[2] = byte(v >> 16)
	b[3] = byte(v >> 24)
}

func putU64(b []byte, v uint64) {
	for i := 0; i < 8; i++ {
		b[i] = byte(v >> (8 * i))
	}
}
