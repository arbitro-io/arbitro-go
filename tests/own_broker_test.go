//go:build integration

package tests

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
)

// ownBroker is a broker that a test may kill. It listens on the port after the
// one of ARBITRO_ADDR, and what it stores survives a restart.
type ownBroker struct {
	t         *testing.T
	bin       string
	addr, dir string
	cmd       *exec.Cmd
}

func newOwnBroker(t *testing.T) *ownBroker {
	t.Helper()
	b := &ownBroker{t: t, bin: findBrokerBinary(), dir: t.TempDir()}
	if b.bin == "" {
		t.Skip("no arbitro-server binary to start and kill: set ARBITRO_SERVER_BIN")
	}
	host, port, err := net.SplitHostPort(brokerAddr())
	check(t, err)
	n, err := strconv.Atoi(port)
	check(t, err)
	b.addr = net.JoinHostPort(host, strconv.Itoa(n+1))
	b.up()
	t.Cleanup(b.kill)
	return b
}

// connect is a client that notices soon when its broker dies and comes back.
func (b *ownBroker) connect() *arbitro.Client {
	b.t.Helper()
	c, err := arbitro.Connect(ctx, b.addr,
		arbitro.WithTimeout(5*time.Second),
		arbitro.WithReconnect(true, 1000, 10*time.Millisecond),
	)
	check(b.t, err)
	b.t.Cleanup(func() { c.Close() })
	return c
}

// findBrokerBinary locates the arbitro-server executable: ARBITRO_SERVER_BIN,
// or the one built in the sibling Rust workspace. "" if there is none.
func findBrokerBinary() string {
	if p := os.Getenv("ARBITRO_SERVER_BIN"); p != "" {
		return p
	}
	name := "arbitro-server"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	// tests/ -> arbitro-go/ -> arbitro-io/ -> arbitro/target/release/<name>
	candidate, err := filepath.Abs(filepath.Join("..", "..", "arbitro", "target", "release", name))
	if err != nil {
		return ""
	}
	if _, err := os.Stat(candidate); err != nil {
		return ""
	}
	return candidate
}

// up starts it, and returns when it takes connections.
func (b *ownBroker) up() {
	b.t.Helper()
	b.cmd = exec.Command(b.bin)
	b.cmd.Env = append(os.Environ(),
		"ARBITRO_LISTEN="+b.addr, "ARBITRO_DATA_DIR="+b.dir, "ARBITRO_FSYNC_POLICY=none")
	if err := b.cmd.Start(); err != nil {
		b.t.Fatalf("start broker %s: %v", b.bin, err)
	}
	for late := time.Now().Add(10 * time.Second); time.Now().Before(late); time.Sleep(10 * time.Millisecond) {
		if c, err := net.DialTimeout("tcp", b.addr, 200*time.Millisecond); err == nil {
			c.Close()
			return
		}
	}
	b.t.Fatalf("the broker does not listen on %s", b.addr)
}

// kill gives it no chance to say goodbye.
func (b *ownBroker) kill() {
	b.t.Helper()
	if b.cmd == nil {
		return
	}
	if err := killProcess(b.cmd); err != nil {
		b.t.Errorf("kill broker: %v", err)
	}
	_ = b.cmd.Wait()
	b.cmd = nil
}

// killProcess: on Windows Process.Kill is sometimes refused while the system
// still holds a handle on a program that has just started; taskkill /F, tried
// again, gets past that.
func killProcess(cmd *exec.Cmd) (err error) {
	if runtime.GOOS != "windows" {
		return cmd.Process.Kill()
	}
	for range 10 {
		var out []byte
		out, err = exec.Command("taskkill", "/F", "/PID", strconv.Itoa(cmd.Process.Pid)).CombinedOutput()
		if err == nil || strings.Contains(string(out), "not found") {
			return nil
		}
		err = fmt.Errorf("%w: %s", err, out)
		time.Sleep(300 * time.Millisecond)
	}
	return err
}
