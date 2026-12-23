package arbitro

// How a message gets from the reader to the application.

// start makes the subscription ready for its first message.
func (s *Subscription) start(openedBy uint64) {
	s.openedBy = openedBy
	s.client.subs.register(s)
	if s.handler != nil {
		go s.run()
	}
}

// run calls the handler, one message at a time.
func (s *Subscription) run() {
	for m := range s.ch {
		select {
		case <-s.closed:
			return
		default:
			s.handler(m)
		}
	}
}

// push never waits. Only the reader calls it, with the registry held still, so
// ch is open. full says that this subscription has enough.
func (s *Subscription) push(m *Msg) (full bool) {
	if !s.behind.Load() {
		select {
		case s.ch <- m:
			return false
		default:
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.more = append(s.more, m)
	s.client.conn.Held(m.heldBytes())
	if !s.behind.Load() {
		s.behind.Store(true)
		s.client.subs.behind.Add(1)
		go s.pump()
	}
	return true
}

// pump moves what did not fit to ch as the application makes room.
func (s *Subscription) pump() {
	for {
		s.mu.Lock()
		batch := s.more
		s.more = nil
		if len(batch) == 0 {
			s.behind.Store(false)
			s.client.subs.behind.Add(-1)
			if s.ended {
				close(s.ch)
			}
			s.mu.Unlock()
			s.client.conn.Nudge()
			return
		}
		s.mu.Unlock()
		for _, m := range batch {
			select {
			case s.ch <- m:
			case <-s.closed: // the broker gives it to somebody else
			}
			s.client.conn.Held(-m.heldBytes())
		}
	}
}

// end stops the deliveries. What came before can still be taken, and then the
// channel is closed.
func (s *Subscription) end() {
	s.endOnce.Do(func() {
		s.client.subs.remove(s.id)
		s.mu.Lock()
		s.ended = true
		if !s.behind.Load() {
			close(s.ch)
		}
		s.mu.Unlock()
		s.client.conn.Nudge()
	})
}
