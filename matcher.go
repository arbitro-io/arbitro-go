package arbitro

import "bytes"

// matchKind picks the cheapest test a filter allows.
type matchKind uint8

const (
	// matchAll: no filter — every subject belongs to this subscription.
	matchAll matchKind = iota
	// matchExact: no wildcard — one bytes.Equal.
	matchExact
	// matchPattern: contains `*` or `>` — token walk.
	matchPattern
)

// matcher decides whether a subject belongs to a subscription. The filter is
// classified once at subscribe time so the hot path branches on a byte, not
// on a re-scan for wildcards.
type matcher struct {
	kind    matchKind
	pattern []byte
}

func newMatcher(filter []byte) matcher {
	// A bare `>` is the catch-all, same as no filter — classifying it as a
	// pattern would walk tokens to reach the same answer.
	if len(filter) == 0 || (len(filter) == 1 && filter[0] == '>') {
		return matcher{kind: matchAll}
	}
	if bytes.IndexByte(filter, '*') < 0 && bytes.IndexByte(filter, '>') < 0 {
		return matcher{kind: matchExact, pattern: filter}
	}
	return matcher{kind: matchPattern, pattern: filter}
}

// accepts reports whether subject belongs to this subscription. Byte
// comparison only — the client never sees the broker's subject hash, so
// there is nothing to compare but the bytes themselves.
func (m *matcher) accepts(subject []byte) bool {
	switch m.kind {
	case matchAll:
		return true
	case matchExact:
		return bytes.Equal(m.pattern, subject)
	default:
		return patternMatch(m.pattern, subject)
	}
}

// patternMatch walks pattern and subject token by token. `*` takes exactly
// one token, `>` takes one or MORE and must be last. Allocation-free: both
// sides are sliced in place, never split into a slice of tokens.
func patternMatch(pattern, subject []byte) bool {
	for {
		if len(pattern) == 0 {
			return len(subject) == 0
		}
		pTok, pRest := nextToken(pattern)
		if len(pTok) == 1 && pTok[0] == '>' {
			// One or more, never zero: `orders.>` does not match the bare
			// `orders`. Returning true here unconditionally is how this
			// drifted from the Rust client, which requires a token to be
			// left.
			return len(subject) > 0
		}
		if len(subject) == 0 {
			return false
		}
		sTok, sRest := nextToken(subject)
		if !(len(pTok) == 1 && pTok[0] == '*') && !bytes.Equal(pTok, sTok) {
			return false
		}
		pattern, subject = pRest, sRest
	}
}

// nextToken splits off the leading dot-delimited token.
func nextToken(b []byte) (tok, rest []byte) {
	if i := bytes.IndexByte(b, '.'); i >= 0 {
		return b[:i], b[i+1:]
	}
	return b, nil
}
