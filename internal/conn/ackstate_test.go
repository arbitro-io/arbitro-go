package conn

import (
	"encoding/binary"
	"slices"
	"testing"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// ackStateRepBody builds a raw 40-byte AckStateRep body:
// consumer_id(4) + generation(4) + cursor(8) + low_seq(8) + high_seq(8) +
// status(4) + _pad(4).
func ackStateRepBody(consumerID, generation uint32, cursor, lowSeq, highSeq uint64, status uint8) []byte {
	body := make([]byte, 40)
	binary.LittleEndian.PutUint32(body[0:4], consumerID)
	binary.LittleEndian.PutUint32(body[4:8], generation)
	binary.LittleEndian.PutUint64(body[8:16], cursor)
	binary.LittleEndian.PutUint64(body[16:24], lowSeq)
	binary.LittleEndian.PutUint64(body[24:32], highSeq)
	binary.LittleEndian.PutUint32(body[32:36], uint32(status))
	return body
}

type confirmCall struct {
	cid    uint32
	cursor uint64
}

func TestOnlyACursorTheBrokerVouchesForPurges(t *testing.T) {
	for _, tc := range []struct {
		name string
		body []byte
		want []confirmCall
	}{
		{"status OK", ackStateRepBody(3, 0, 42, 1, 100, proto.AckStatusOK), []confirmCall{{3, 42}}},
		// The store is keyed by durable names, so what a dead session recorded
		// is covered whatever the generation says.
		{"another generation", ackStateRepBody(5, 7, 15, 1, 20, proto.AckStatusOK), []confirmCall{{5, 15}}},
		// A wrongly kept entry costs disk, a wrongly dropped one costs a
		// duplicate execution.
		{"a consumer the broker does not know", ackStateRepBody(4, 0, 10_000, 0, 0, proto.AckStatusConsumerUnknown), nil},
		{"a short body", ackStateRepBody(3, 0, 42, 1, 100, proto.AckStatusOK)[:20], nil},
	} {
		var calls []confirmCall
		c := New(Config{}, Events{AckState: func(cid uint32, cursor uint64) {
			calls = append(calls, confirmCall{cid, cursor})
		}})
		c.onAckState(tc.body)
		if !slices.Equal(calls, tc.want) {
			t.Errorf("%s: purged %v, want %v", tc.name, calls, tc.want)
		}
	}
}
