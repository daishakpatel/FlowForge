package rest

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/api/auth"
	"github.com/daishakpatel/flowforge/internal/apperrors"
	"github.com/daishakpatel/flowforge/internal/clock"
)

// keyCheck accepts the one token good and rejects every other (UNAUTHENTICATED).
type keyCheck struct{ good string }

func (k keyCheck) Authenticate(r *http.Request) (auth.Principal, error) {
	tok, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return k.VerifyToken(r.Context(), tok)
}

func (k keyCheck) VerifyToken(_ context.Context, tok string) (auth.Principal, error) {
	if tok == k.good {
		return auth.Principal{KeyID: "goodkeyid", Role: auth.RoleViewer}, nil
	}
	return auth.Principal{}, apperrors.Unauthenticated("invalid API key")
}

// token is a well-formed key token for id whose secret is 32 copies of b.
func token(id string, b byte) string {
	return "ff_" + id + "_" + base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{b}, 32))
}

// TestAuthLockout (09.01 §8): after maxAuthFailures wrong secrets for one key id from one client
// address, further wrong secrets there get 429 with Retry-After until the window ends. The right
// secret always passes (a known key id cannot be locked out by someone else), other addresses and
// key ids are unaffected, malformed tokens are not counted, and a success resets the count.
func TestAuthLockout(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	guard := newFailureGuard(clk)
	right, wrong, otherID := token("targetkeyid2", 'r'), token("targetkeyid2", 'w'), token("otherkeyid22", 'w')
	h := authMiddleware(keyCheck{good: right}, guard)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	try := func(addr, token string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/runs", nil)
		req.RemoteAddr = addr
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	const attacker, samehost, other = "203.0.113.7:5000", "203.0.113.7:5001", "198.51.100.9:6000"
	for range 3 * maxAuthFailures { // malformed tokens can match no key: never counted
		if code := try(attacker, "ff_targetkeyid2_guess").Code; code != http.StatusUnauthorized {
			t.Fatalf("malformed token: %d, want 401", code)
		}
	}
	for i := range maxAuthFailures {
		if code := try(attacker, wrong).Code; code != http.StatusUnauthorized {
			t.Fatalf("failure %d: %d, want 401", i+1, code)
		}
	}
	rec := try(samehost, wrong) // another port: the lockout is per IP
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("locked out: %d Retry-After=%q, want 429 with Retry-After", rec.Code, rec.Header().Get("Retry-After"))
	}
	if code := try(attacker, otherID).Code; code != http.StatusUnauthorized {
		t.Errorf("another key id from the same IP: %d, want 401", code)
	}
	if code := try(other, wrong).Code; code != http.StatusUnauthorized {
		t.Errorf("same key id from another address: %d, want 401", code)
	}
	clk.Advance(authFailureWindow)
	if code := try(attacker, wrong).Code; code != http.StatusUnauthorized {
		t.Errorf("after the window: %d, want 401", code)
	}

	// Locked out again, the right secret still passes, and that success resets the count.
	for range maxAuthFailures {
		try(attacker, wrong)
	}
	if code := try(attacker, right).Code; code != http.StatusOK {
		t.Errorf("the right secret while locked out: %d, want 200", code)
	}
	if code := try(attacker, wrong).Code; code != http.StatusUnauthorized {
		t.Errorf("a failure after the reset: %d, want 401", code)
	}
}

// TestFailureGuard_Bounded: the guard never holds more than maxGuardEntries pairs, and flooding it
// with new pairs never evicts one that is locked out (which would reset its lockout).
func TestFailureGuard_Bounded(t *testing.T) {
	t.Parallel()
	g := newFailureGuard(clock.NewFake(time.Unix(0, 0)))
	target := failureKey{ip: "203.0.113.7", keyID: "targetkeyid2"}
	for range maxAuthFailures {
		g.fail(target)
	}
	for i := range maxGuardEntries + 50 {
		g.fail(failureKey{ip: fmt.Sprintf("10.0.%d.%d", i/256, i%256), keyID: "k"})
	}
	if n := len(g.seen); n > maxGuardEntries {
		t.Errorf("entries = %d, want ≤ %d", n, maxGuardEntries)
	}
	if locked, _ := g.blocked(target); !locked {
		t.Error("the flood evicted a locked-out pair")
	}
}
