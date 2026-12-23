package arbitro

import (
	"slices"
	"strings"
	"sync"
)

// serviceHandlers says which handler a request is for.
type serviceHandlers struct {
	mu  sync.RWMutex
	all []*methodHandler // in the order they were added
}

type methodHandler struct {
	method string
	run    ServiceHandler
}

func (h *serviceHandlers) add(one *methodHandler) {
	h.mu.Lock()
	h.all = append(h.all, one)
	h.mu.Unlock()
}

func (h *serviceHandlers) remove(one *methodHandler) {
	h.mu.Lock()
	h.all = slices.DeleteFunc(h.all, func(other *methodHandler) bool { return other == one })
	h.mu.Unlock()
}

// find returns the one that names the most of method, and of two the newer one.
func (h *serviceHandlers) find(method string) ServiceHandler {
	h.mu.RLock()
	defer h.mu.RUnlock()
	var best *methodHandler
	for _, one := range h.all {
		rest, ok := strings.CutPrefix(method, one.method)
		if ok && (rest == "" || rest[0] == '.') && (best == nil || len(one.method) >= len(best.method)) {
			best = one
		}
	}
	if best == nil {
		return nil
	}
	return best.run
}

// ServiceHandle is a registered service handler.
type ServiceHandle struct {
	handlers *serviceHandlers
	one      *methodHandler
}

// Stop: the handler is not called again. One that runs is finished.
func (h *ServiceHandle) Stop() { h.handlers.remove(h.one) }
