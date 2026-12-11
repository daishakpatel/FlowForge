package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/daishakpatel/flowforge/internal/api/auth"
)

// The dashboard (07.01) learns the caller's role from GET /api/v1/me to build its navigation.
func TestMe_ReturnsTheCallersIdentity(t *testing.T) {
	t.Parallel()
	r, err := NewRouter(testDeps(auth.NewStub(true), nil, nil, func(context.Context) error { return nil }))
	if err != nil {
		t.Fatal(err)
	}
	rec := newContract(t).do(t, r, "GET", "/api/v1/me", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/me = %d %s", rec.Code, rec.Body)
	}
	var me struct {
		KeyID string `json:"key_id"`
		Name  string `json:"name"`
		Role  string `json:"role"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	if me.KeyID != auth.DevKeyID || me.Name != "dev" || me.Role != auth.RoleAdmin {
		t.Fatalf("me = %+v; want the stub's admin principal", me)
	}
}

func TestMe_WithoutAKeyIs401(t *testing.T) {
	t.Parallel()
	r, err := NewRouter(testDeps(auth.NewStub(false), nil, nil, func(context.Context) error { return nil }))
	if err != nil {
		t.Fatal(err)
	}
	if rec := newContract(t).do(t, r, "GET", "/api/v1/me", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/v1/me without a key = %d; want 401", rec.Code)
	}
}
