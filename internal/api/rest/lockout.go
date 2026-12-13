package rest

import (
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/daishakpatel/flowforge/internal/api/auth"
	"github.com/daishakpatel/flowforge/internal/clock"
)

// Brute-force lockout (09.01, docs/security/hardening.md): maxAuthFailures wrong secrets for one
// key id from one client IP within authFailureWindow lock that pair out until the window ends:
// further wrong secrets get 429. The right secret always passes, so knowing a key id (they are not
// secret) is not enough to lock its owner out. Per API instance and in memory, like the rate
// limiter; the 401s and 429s are audited.
const (
	maxAuthFailures   = 10
	authFailureWindow = 15 * time.Minute
	maxGuardEntries   = 10000 // bounds memory; when full, every pair not locked out is dropped
)

type failureKey struct{ ip, keyID string }

type failureCount struct {
	n     int
	first time.Time
}

// failureGuard counts authentication failures per client IP and key id. Safe for concurrent use.
type failureGuard struct {
	mu    sync.Mutex
	clock clock.Clock
	seen  map[failureKey]*failureCount
}

func newFailureGuard(c clock.Clock) *failureGuard {
	return &failureGuard{clock: c, seen: map[failureKey]*failureCount{}}
}

// keyOf is the request's client IP (RemoteAddr: no proxy header is trusted) and the key id of its
// bearer token; keyID is "" unless the token is well formed (auth.ParseToken), since a malformed
// token can match no key and guesses nothing.
func keyOf(r *http.Request) failureKey {
	ip, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		ip = r.RemoteAddr
	}
	tok, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	id, _, err := auth.ParseToken(tok)
	if err != nil {
		id = ""
	}
	return failureKey{ip: ip, keyID: id}
}

// blocked reports whether k is locked out, and for how long.
func (g *failureGuard) blocked(k failureKey) (bool, time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	c, ok := g.seen[k]
	if !ok {
		return false, 0
	}
	left := c.first.Add(authFailureWindow).Sub(g.clock.Now())
	if left <= 0 {
		delete(g.seen, k)
		return false, 0
	}
	return c.n >= maxAuthFailures, left
}

// fail records an authentication failure for k.
func (g *failureGuard) fail(k failureKey) {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.clock.Now()
	c, ok := g.seen[k]
	if ok && now.Sub(c.first) >= authFailureWindow {
		ok = false
	}
	if !ok {
		if len(g.seen) >= maxGuardEntries {
			g.evict(now)
		}
		if len(g.seen) >= maxGuardEntries { // all locked out: not counting this one keeps them locked
			return
		}
		c = &failureCount{first: now}
		g.seen[k] = c
	}
	c.n++
}

// succeed forgets k's failures.
func (g *failureGuard) succeed(k failureKey) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.seen, k)
}

// evict drops every pair that is expired or not locked out, in one pass, so a flood of new pairs
// costs one scan per maxGuardEntries failures and never frees a locked-out pair. Called with mu held.
func (g *failureGuard) evict(now time.Time) {
	for k, c := range g.seen {
		if now.Sub(c.first) >= authFailureWindow || c.n < maxAuthFailures {
			delete(g.seen, k)
		}
	}
}
