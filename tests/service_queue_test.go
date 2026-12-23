//go:build integration

package tests

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

// The instances of a service share its requests, and each request is handled
// exactly once. Two faults break that, and each has an assertion of its own:
//
//   - one binding for all instances: the last one to subscribe takes all the
//     traffic, and the others sit offline (one of them handles 0);
//   - a fanout consumer: every instance gets its own copy of every request (the
//     total comes back as 2N).
//
// A total alone passes while one instance sits offline, and a spread alone
// passes while every request runs twice.
func TestServiceWorkersShareLoadAcrossInstances(t *testing.T) {
	name, handled := uniqueName("svcq"), []*calls{newCalls(), newCalls()}
	for i, log := range handled {
		service(t, connectT(t), name).Handle("work", func(r *arbitro.Request) ([]byte, error) {
			log.add(string(r.Data()))
			return fmt.Appendf(nil, "%d:%s", i, r.Data()), nil
		})
	}
	caller := service(t, connectT(t), name+"-caller")
	var want []string
	for i := range 20 {
		body := fmt.Sprintf("m%02d", i)
		want = append(want, body)
		reply, err := caller.Request(ctx, name, "work", []byte(body), patience)
		if err != nil || string(reply) != "0:"+body && string(reply) != "1:"+body {
			t.Fatalf("%s: got %q %v", body, reply, err)
		}
	}
	aMoment() // a second copy races the reply that was already taken
	first, second := handled[0].list(), handled[1].list()
	all := slices.Sorted(slices.Values(append(slices.Clone(first), second...)))
	if !slices.Equal(all, want) {
		t.Errorf("handled %q", all)
	}
	// The broker takes turns, but an exact split is no contract.
	if len(first) == 0 || len(second) == 0 {
		t.Errorf("the load was not shared: %d and %d", len(first), len(second))
	}
}

// Whoever upgrades does not have to stop everything first: every instance of a
// client up to 0.8 has a consumer of its own for the replies.
func TestServiceStartsNextToOlderInstances(t *testing.T) {
	c, name := connectT(t), uniqueName("svcold")
	stream := "_svc-" + name
	_, err := c.CreateStream(ctx, stream, arbitro.StreamConfig{SubjectFilter: "_svc." + name + ".>", MaxAge: time.Hour})
	check(t, err)
	t.Cleanup(func() { c.DeleteStream(ctx, stream) })
	older := func(number string) {
		_, err := c.CreateConsumer(ctx, stream, arbitro.ConsumerConfig{
			Name:      stream + "-reply-" + number,
			Filter:    "_svc." + name + "._r." + number + ".>",
			Fanout:    true,
			AckPolicy: arbitro.AckExplicit,
		})
		check(t, err)
	}
	older("1")
	s := service(t, c, name)
	older("2")
	s.Handle("who", answers("me"))
	hears(t, s, name, "who", "x", "me")
}
