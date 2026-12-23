//go:build integration

package tests

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

const defaultAddr = "127.0.0.1:9898"

// ctx is for tests that end no context.
var ctx = context.Background()

func brokerAddr() string {
	if addr := os.Getenv("ARBITRO_ADDR"); addr != "" {
		return addr
	}
	return defaultAddr
}

func connectT(t *testing.T) *arbitro.Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := arbitro.Connect(ctx, brokerAddr(), arbitro.WithTimeout(5*time.Second))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

// uniqueName differs between two calls and between two runs against one broker.
func uniqueName(prefix string) string {
	return prefix + "-" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

// newStream owns every subject below its name, and goes with the test.
func newStream(t *testing.T, c *arbitro.Client, prefix string) string {
	t.Helper()
	stream := uniqueName(prefix)
	_, err := c.CreateStream(ctx, stream, arbitro.StreamConfig{SubjectFilter: stream + ".>"})
	check(t, err)
	t.Cleanup(func() { c.DeleteStream(ctx, stream) })
	return stream
}

// arrives says that `want` is the next to come.
func arrives(t *testing.T, sub *arbitro.Subscription, want string) *arbitro.Msg {
	t.Helper()
	select {
	case m, ok := <-sub.Messages():
		if !ok {
			t.Fatalf("the subscription ended before %q", want)
		}
		if got := string(m.Data()); got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		return m
	case <-time.After(patience):
		t.Fatalf("%q did not come", want)
		return nil
	}
}

// works acks these messages, which have to be the next ones. That something did
// not come is proven by the one that comes after it.
func works(t *testing.T, sub *arbitro.Subscription, want ...string) {
	t.Helper()
	for _, one := range want {
		arrives(t, sub, one).Ack()
	}
}
