//go:build integration

package tests

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/arbitro-io/arbitro-go"
	"github.com/arbitro-io/arbitro-go/internal/ackstore"
)

// TestAckStoreDirOptionAgainstBroker proves the storage path is real client
// configuration end-to-end: WithAckStoreDir puts the WAL exactly where the
// caller asked, against a live broker, and the dedup guarantee still holds
// across a restart on that directory.
func TestAckStoreDirOptionAgainstBroker(t *testing.T) {
	// Nested and non-existent on purpose: the client must create the tree.
	walDir := filepath.Join(t.TempDir(), "var", "lib", "myapp", "ackstore")
	restarts(t, func() arbitro.Option { return arbitro.WithAckStoreDir(walDir) })
	if _, err := os.Stat(filepath.Join(walDir, "ackstore.log")); err != nil {
		t.Fatalf("the WAL must materialize at the configured path: %v", err)
	}
}

// TestAckStoreEnvOverrideAgainstBroker: an operator can relocate the store with
// ARBITRO_ACKSTORE_DIR alone, no code change.
func TestAckStoreEnvOverrideAgainstBroker(t *testing.T) {
	ctx := context.Background()
	walDir := filepath.Join(t.TempDir(), "env-located")
	t.Setenv(ackstore.EnvDir, walDir)

	resolved, err := arbitro.DefaultAckStoreDir()
	if err != nil {
		t.Fatalf("DefaultAckStoreDir: %v", err)
	}
	if resolved != walDir {
		t.Fatalf("DefaultAckStoreDir = %q, want %q", resolved, walDir)
	}

	c, err := arbitro.Connect(ctx, brokerAddr(),
		arbitro.WithTimeout(5*time.Second),
		arbitro.WithAckStoreDir(""), // "" == platform default == the env value
	)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Close()

	if _, err := os.Stat(filepath.Join(walDir, "ackstore.log")); err != nil {
		t.Fatalf("the env override must decide the location: %v", err)
	}
}

// TestAckStoreTwoClientsOneDirRefused: two live clients pointed at one store
// directory must be refused, not silently allowed to interleave writes into one
// log (which would misattribute records after a restart and skip real work).
func TestAckStoreTwoClientsOneDirRefused(t *testing.T) {
	ctx := context.Background()
	walDir := filepath.Join(t.TempDir(), "shared")

	c1, err := arbitro.Connect(ctx, brokerAddr(),
		arbitro.WithTimeout(5*time.Second),
		arbitro.WithAckStoreDir(walDir),
	)
	if err != nil {
		t.Fatalf("connect 1: %v", err)
	}

	_, err = arbitro.Connect(ctx, brokerAddr(),
		arbitro.WithTimeout(5*time.Second),
		arbitro.WithAckStoreDir(walDir),
	)
	if !errors.Is(err, arbitro.ErrAckStoreLocked) {
		t.Fatalf("second client must be refused with ErrAckStoreLocked, got: %v", err)
	}
	if !strings.Contains(err.Error(), walDir) {
		t.Fatalf("the error must name the directory, got: %v", err)
	}

	// After the first client closes, the directory is reusable.
	if err := c1.Close(); err != nil {
		t.Fatalf("close 1: %v", err)
	}
	c2, err := arbitro.Connect(ctx, brokerAddr(),
		arbitro.WithTimeout(5*time.Second),
		arbitro.WithAckStoreDir(walDir),
	)
	if err != nil {
		t.Fatalf("directory must be free after close: %v", err)
	}
	c2.Close()
}
