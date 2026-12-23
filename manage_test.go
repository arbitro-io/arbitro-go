package arbitro

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// Creating what is there is accepted by the broker. "Already exists" says that
// another name has the same hash, or that no id is left.
func TestAlreadyExistsIsARefusal(t *testing.T) {
	b := newFakeBroker(t)
	c, _ := b.connect()
	b.on(proto.ActionCreateStream, func(s *fakeSession, f fakeFrame) { s.refuse(f, ErrCodeStreamAlreadyExists) })
	b.on(proto.ActionCreateConsumer, func(s *fakeSession, f fakeFrame) { s.refuse(f, ErrCodeConsumerAlreadyExists) })
	ctx := context.Background()
	for name, create := range map[string]func() error{
		"UpsertStream":   func() error { _, err := c.UpsertStream(ctx, "s", StreamConfig{}); return err },
		"UpsertConsumer": func() error { _, err := c.UpsertConsumer(ctx, "s", ConsumerConfig{Name: "w"}); return err },
		"Subscribe":      func() error { _, err := c.Subscribe(ctx, "s", ConsumerConfig{Name: "w"}); return err },
	} {
		if err := create(); !IsAlreadyExists(err) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// The wire counts an age in seconds, and 0 is for ever.
func TestAnAgeIsRoundedUpToSeconds(t *testing.T) {
	b := newFakeBroker(t)
	c, _ := b.connect()
	var asked struct {
		Secs uint64 `json:"max_age_secs"`
	}
	b.on(proto.ActionCreateStream, func(s *fakeSession, f fakeFrame) {
		_ = json.Unmarshal(f.body, &asked)
		s.ok(f, 1)
	})
	for age, want := range map[time.Duration]uint64{0: 0, 500 * time.Millisecond: 1, 2 * time.Second: 2} {
		_, err := c.CreateStream(context.Background(), "s", StreamConfig{MaxAge: age})
		if err != nil || asked.Secs != want {
			t.Errorf("%v: %d seconds, %v", age, asked.Secs, err)
		}
	}
}

// pages answers a list request out of `all` equal entries.
func pages(all int, entry []byte) fakeAnswer {
	return func(s *fakeSession, f fakeFrame) {
		var asked struct{ Offset, Limit int }
		_ = json.Unmarshal(f.body, &asked)
		n := max(0, min(asked.Limit, all-asked.Offset))
		body := binary.LittleEndian.AppendUint32(nil, uint32(n))
		s.send(proto.Header{Action: f.hdr.Action, Seq: f.hdr.Seq}, append(body, bytes.Repeat(entry, n)...))
	}
}

func TestListsGoPageByPage(t *testing.T) {
	b := newFakeBroker(t)
	c, _ := b.connect()
	b.on(proto.ActionListStreams, pages(2500, []byte{1, 0, 0, 0, 1, 0, 's'}))
	b.on(proto.ActionListConsumers, pages(2000, make([]byte, 13)))
	streams, err := c.ListStreams(context.Background())
	if len(streams) != 2500 || err != nil {
		t.Errorf("%d of 2500 streams: %v", len(streams), err)
	}
	consumers, err := c.ListConsumers(context.Background(), "")
	if len(consumers) != 2000 || err != nil {
		t.Errorf("%d of 2000 consumers: %v", len(consumers), err)
	}
}

func TestTheCodesOfTheBrokerHaveNames(t *testing.T) {
	for _, code := range []uint16{
		0x0001, 0x0002, 0x0003, 0x0004, 0x0101, 0x0102, 0x0103,
		0x0201, 0x0202, 0x0203, 0x0206, 0x0207, 0x0208,
		0x0301, 0x0302, 0x0304, 0x0305, 0x0306, 0x0501, 0x0502, 0x0503, 0x0601,
	} {
		err := &ArbitroError{Code: code}
		if strings.Contains(err.Error(), "error code") {
			t.Errorf("0x%04x has no message: %v", code, err)
		}
	}
}

func TestADelayedPublishCarriesItsMessageID(t *testing.T) {
	c, s := newFakeBroker(t).connect()
	if err := c.PublishDelayed(context.Background(), "s", "s.x", []byte("payload"), time.Second, WithMsgID("id-1")); err != nil {
		t.Fatal(err)
	}
	f := s.next(t, isAction(proto.ActionPublishDelayed))
	got := fmt.Sprintf("%d %d %d %s", binary.LittleEndian.Uint16(f.body[4:]), binary.LittleEndian.Uint16(f.body[6:]),
		binary.LittleEndian.Uint64(f.body[8:]), f.body[16:])
	if want := "3 4 1000 s.xid-1payload"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
