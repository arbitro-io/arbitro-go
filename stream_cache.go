package arbitro

import (
	"sync"
	"sync/atomic"
)

// streamCache maps stream names to their broker-assigned IDs.
//
// The id is behind a pointer that every Stream handle of the name shares, so a
// stream that was deleted or created again is new for all of them.
type streamCache struct {
	mu    sync.RWMutex
	cache map[string]*atomic.Uint32 // zero: not known
}

func (sc *streamCache) get(name string) (uint32, bool) {
	sc.mu.RLock()
	id := sc.cache[name]
	sc.mu.RUnlock()
	if id == nil {
		return 0, false
	}
	known := id.Load()
	return known, known != 0
}

// entry is where the id of a stream is, or will be.
func (sc *streamCache) entry(name string) *atomic.Uint32 {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.cache == nil {
		sc.cache = make(map[string]*atomic.Uint32)
	}
	id := sc.cache[name]
	if id == nil {
		id = new(atomic.Uint32)
		sc.cache[name] = id
	}
	return id
}

func (sc *streamCache) set(name string, id uint32) { sc.entry(name).Store(id) }

func (sc *streamCache) forget(name string) { sc.entry(name).Store(0) }
