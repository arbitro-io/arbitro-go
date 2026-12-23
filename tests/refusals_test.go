//go:build integration

package tests

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

func codeOf(err error) uint16 {
	var refused *arbitro.ArbitroError
	if errors.As(err, &refused) {
		return refused.Code
	}
	return 0
}

func TestADelayPastSevenDaysIsRefused(t *testing.T) {
	c, ctx, stream := connectT(t), context.Background(), uniqueName("too-late")
	if _, err := c.CreateStream(ctx, stream, arbitro.StreamConfig{SubjectFilter: stream + ".>"}); err != nil {
		t.Fatal(err)
	}
	defer c.DeleteStream(ctx, stream)
	const week = 7 * 24 * time.Hour
	if err := c.PublishDelayed(ctx, stream, stream+".x", nil, week); err != nil {
		t.Errorf("seven days: %v", err)
	}
	for _, delay := range []time.Duration{week + time.Second, -time.Second} {
		if err := c.PublishDelayed(ctx, stream, stream+".x", nil, delay); codeOf(err) == 0 {
			t.Errorf("%v: %v", delay, err)
		} else {
			t.Logf("%v: %v", delay, err)
		}
	}
}

// Creating what is there changes its limits, and is not an error.
func TestCreatingTwiceIsAccepted(t *testing.T) {
	c, ctx, stream := connectT(t), context.Background(), uniqueName("twice")
	defer c.DeleteStream(ctx, stream)
	for _, limit := range []uint64{10, 20} {
		cfg := arbitro.StreamConfig{SubjectFilter: stream + ".>", MaxMsgs: limit}
		if _, err := c.CreateStream(ctx, stream, cfg); err != nil {
			t.Errorf("CreateStream with %d: %v", limit, err)
		}
		if _, err := c.UpsertStream(ctx, stream, cfg); err != nil {
			t.Errorf("UpsertStream with %d: %v", limit, err)
		}
		if _, err := c.UpsertConsumer(ctx, stream, arbitro.ConsumerConfig{Name: "w"}); err != nil {
			t.Errorf("UpsertConsumer: %v", err)
		}
	}
}

func TestAScheduleNobodyCanReadIsRefused(t *testing.T) {
	c := connectT(t)
	_, err := c.Cron(uniqueName("nonsense")).Every("every now and then").
		Run(context.Background(), func(arbitro.CronFire) error { return nil })
	if codeOf(err) != 0x0601 {
		t.Errorf("got %v", err)
	}
}
