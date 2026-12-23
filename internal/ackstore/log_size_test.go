package ackstore

import "testing"

// Handlers that run side by side do not ack in the order of the messages.
func TestASeqBelowTheFirstOneIsSeen(t *testing.T) {
	wal, _ := openTestWAL(t, t.TempDir(), nil)
	defer wal.Close()
	for name, store := range map[string]Store{"wal": wal, "memory": NewMemory(0)} {
		slot := mustSlot(t, store, "s", "c")
		for _, seq := range []uint64{101, 100, 102} {
			if err := slot.Record(seq); err != nil {
				t.Fatal(err)
			}
		}
		for _, seq := range []uint64{100, 101, 102} {
			if !slot.Seen(seq) {
				t.Errorf("%s: %d was acked and would run again", name, seq)
			}
		}
		if _, err := slot.ConfirmUpTo(100); err != nil {
			t.Fatal(err)
		}
		if slot.Seen(100) || !slot.Seen(101) {
			t.Errorf("%s: the cursor dropped the wrong ones", name)
		}
	}
}

// The slot goes on recording after the compaction, and after a restart its
// records need a name.
func TestWAL_CompactKeepsTheNameOfAnEmptySlot(t *testing.T) {
	dir := t.TempDir()
	w, _ := openTestWAL(t, dir, nil)
	slot := mustSlot(t, w, "s", "c")
	slot.Record(1)
	slot.ConfirmUpTo(1)
	if err := w.Compact(); err != nil {
		t.Fatal(err)
	}
	slot.Record(2)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	w, _ = openTestWAL(t, dir, nil)
	defer w.Close()
	if other := mustSlot(t, w, "s", "other"); other.Info().Live != 0 {
		t.Error("another consumer got what this one recorded")
	}
	if !mustSlot(t, w, "s", "c").Seen(2) {
		t.Error("what was recorded after the compaction is lost")
	}
}

// A log whose live part is over the limit was rewritten at every sync.
func TestWAL_AFullLogIsRewrittenOnlyWhenItDoubled(t *testing.T) {
	w, _ := openTestWAL(t, t.TempDir(), func(c *Config) { c.CompactAtBytes = 1024 })
	defer w.Close()
	slot := mustSlot(t, w, "s", "c")
	record := func(from, to uint64) (size int64) {
		for seq := from; seq <= to; seq++ {
			slot.Record(seq)
		}
		if err := w.Sync(); err != nil {
			t.Fatal(err)
		}
		return w.Metrics().FileSize
	}
	full := record(1, 1000) // compacted, and all of it is live
	if size := record(1001, 1001); size != full+int64(recordFrameSize()) {
		t.Errorf("one more record made %d bytes of %d", size, full)
	}
	if size := record(1002, 2000); size > 2*full {
		t.Errorf("the log has %d bytes and was never rewritten", size)
	}
}

// A full slot does not write down what it forgets, so the log says more.
func TestWAL_TheCapHoldsAfterARestart(t *testing.T) {
	const maxCap = 100
	dir := t.TempDir()
	open := func() (*WAL, SlotRef) {
		w, _ := openTestWAL(t, dir, func(c *Config) { c.MaxCap = maxCap })
		return w, mustSlot(t, w, "s", "c")
	}
	w, slot := open()
	for seq := uint64(1); seq <= 10_000; seq++ {
		slot.Record(seq)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	w, slot = open()
	defer w.Close()
	if info := slot.Info(); info.Live != maxCap || info.MinSeq != 9_901 {
		t.Errorf("%d seqs came back, from %d on", info.Live, info.MinSeq)
	}
	if err := w.Compact(); err != nil {
		t.Fatal(err)
	}
	if size := w.Metrics().FileSize; size > 1024 {
		t.Errorf("%d seqs are live, and the log has %d bytes", maxCap, size)
	}
	// And the oldest one makes room for the next.
	slot.Record(10_001)
	if info := slot.Info(); info.Live != maxCap || info.MinSeq != 9_902 {
		t.Errorf("%d seqs are live, from %d on", info.Live, info.MinSeq)
	}
}

// The broker is asked every second, and mostly it has nothing new to say.
func TestWAL_ACursorThatBringsNothingNewIsNotWritten(t *testing.T) {
	w, _ := openTestWAL(t, t.TempDir(), nil)
	defer w.Close()
	slot := mustSlot(t, w, "s", "c")
	slot.Record(10)
	before := w.Metrics().FileSize
	for range 100 {
		slot.ConfirmUpTo(5)
	}
	if size := w.Metrics().FileSize; size != before {
		t.Errorf("the log grew by %d bytes", size-before)
	}
}
