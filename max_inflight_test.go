package arbitro

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/arbitro-io/arbitro-go/internal/proto"
)

// Zero was no limit up to broker 0.8.0, so a broker may never see one from a
// consumer with acks.
func TestAConsumerWithAcksAlwaysAsksForAWindow(t *testing.T) {
	b := newFakeBroker(t)
	asked := make(chan uint16, 1)
	b.on(proto.ActionCreateConsumer, func(s *fakeSession, f fakeFrame) {
		var body struct {
			MaxInflight uint16 `json:"max_inflight"`
		}
		if err := json.Unmarshal(f.body, &body); err != nil {
			t.Error(err)
		}
		asked <- body.MaxInflight
		s.ok(f, 1)
	})
	c, _ := b.connect()
	for _, tc := range []struct {
		cfg  ConsumerConfig
		want uint16
	}{
		{ConsumerConfig{AckPolicy: AckExplicit}, 1000},
		{ConsumerConfig{AckPolicy: AckExplicit, MaxInflight: 1}, 1},
		{ConsumerConfig{AckPolicy: AckNone}, 0},
	} {
		if _, err := c.CreateConsumer(context.Background(), "orders", tc.cfg); err != nil {
			t.Fatal(err)
		}
		if got := <-asked; got != tc.want {
			t.Errorf("%+v asked for %d, want %d", tc.cfg, got, tc.want)
		}
	}
}

// Its window is part of the name, and all clients have to come to the same one.
func TestAWorkerGroupWithoutAWindowIsTheOneOfTheDefault(t *testing.T) {
	name := func(maxInflight uint16) string {
		return workerGroup{"w", ">", maxInflight, serviceAckWait}.consumer().Name
	}
	if name(0) != "w_1000x30000" || name(1000) != name(0) || name(7) != "w_7x30000" {
		t.Errorf("0: %s, 1000: %s, 7: %s", name(0), name(1000), name(7))
	}
}

func TestServicesAndWorkflowsHaveTheDefaultWindow(t *testing.T) {
	c, _ := newFakeBroker(t).connect()
	if s, w := c.Service("s").maxInflight, c.Workflow("w").maxInflight; s != 1000 || w != 1000 {
		t.Errorf("service %d, workflow %d", s, w)
	}
}
