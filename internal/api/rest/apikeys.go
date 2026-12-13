package rest

import (
	"crypto/rand"
	"net/http"
	"slices"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"

	"github.com/daishakpatel/flowforge/internal/api/auth"
	"github.com/daishakpatel/flowforge/internal/apperrors"
	"github.com/daishakpatel/flowforge/internal/persistence"
)

const maxKeyNameLen = 100

// me answers GET /api/v1/me with the calling key's identity and role, which the dashboard (07.01)
// builds its navigation from; the server stays the authority on every action.
func me(w http.ResponseWriter, r *http.Request) {
	p, _ := auth.PrincipalFrom(r.Context()) // the auth middleware ran, so a principal is present
	writeJSON(w, http.StatusOK, map[string]string{"key_id": p.KeyID, "name": p.Name, "role": p.Role})
}

// apiKeyResponse is the APIKey schema. The secret, salt and hash are never part of it.
type apiKeyResponse struct {
	ID        string     `json:"id"`
	Name      string     `json:"name"`
	Role      string     `json:"role"`
	CreatedBy string     `json:"created_by"`
	CreatedAt time.Time  `json:"created_at"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	RevokedAt *time.Time `json:"revoked_at,omitempty"`
	// LastUsedAt is the last successful authentication, to about a minute (09.01).
	LastUsedAt *time.Time `json:"last_used_at,omitempty"`
}

// createdAPIKeyResponse is the CreatedAPIKey schema: the only response that carries the key.
type createdAPIKeyResponse struct {
	apiKeyResponse
	Key string `json:"key"`
}

func toAPIKey(k persistence.APIKeyView) apiKeyResponse {
	return apiKeyResponse{
		ID: k.ID, Name: k.Name, Role: k.Role, CreatedBy: k.CreatedBy, CreatedAt: k.CreatedAt.UTC(),
		ExpiresAt: utc(k.ExpiresAt), RevokedAt: utc(k.RevokedAt), LastUsedAt: utc(k.LastUsedAt),
	}
}

type createAPIKeyRequest struct {
	Name      string     `json:"name"`
	Role      string     `json:"role"`
	ExpiresAt *time.Time `json:"expires_at"`
}

// createAPIKey creates a key and returns its secret, this once (FR-SEC-01).
func (h *handlers) createAPIKey(w http.ResponseWriter, r *http.Request) {
	var req createAPIKeyRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, r, err)
		return
	}
	switch {
	case req.Name == "" || len(req.Name) > maxKeyNameLen:
		writeError(w, r, apperrors.InvalidArgument("name is required and at most 100 characters"))
		return
	case !slices.Contains(auth.Roles(), req.Role):
		writeError(w, r, apperrors.InvalidArgument("role must be one of viewer, operator, admin, worker, ai-readonly"))
		return
	case req.ExpiresAt != nil && !req.ExpiresAt.After(h.clock.Now()):
		writeError(w, r, apperrors.InvalidArgument("expires_at must be in the future"))
		return
	}
	k, err := auth.GenerateKey(rand.Reader)
	if err != nil {
		writeError(w, r, err)
		return
	}
	v, err := h.keys.Create(r.Context(), h.db, persistence.NewAPIKey{
		ID: k.ID, Name: req.Name, Role: req.Role, SecretHash: k.Hash, Salt: k.Salt,
		CreatedBy: actor(r), ExpiresAt: req.ExpiresAt,
	})
	if err != nil {
		writeError(w, r, err)
		return
	}
	w.Header().Set("Location", "/api/v1/api-keys/"+v.ID)
	writeJSON(w, http.StatusCreated, createdAPIKeyResponse{apiKeyResponse: toAPIKey(v), Key: k.Token})
}

func (h *handlers) listAPIKeys(w http.ResponseWriter, r *http.Request) {
	page, err := pageParams(r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	keys, next, err := h.keys.List(r.Context(), h.db, page)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, newList(mapList(keys, toAPIKey), next))
}

// Rotation overlap (09.01): how long the replaced key keeps working, so clients can switch.
const (
	defaultRotationOverlap = time.Hour
	maxRotationOverlap     = 7 * 24 * time.Hour
)

type rotateAPIKeyRequest struct {
	OverlapSeconds *int64 `json:"overlap_seconds"`
}

// rotateAPIKey replaces a key (09.01): a new key with the same name, role and expiry, returned
// once like a created key, while the old one keeps working for overlap_seconds (default an hour,
// 0 for at once, at most 7 days) and then expires. Both happen in one transaction.
func (h *handlers) rotateAPIKey(w http.ResponseWriter, r *http.Request) {
	var req rotateAPIKeyRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, r, err)
		return
	}
	overlap := defaultRotationOverlap
	if req.OverlapSeconds != nil {
		if *req.OverlapSeconds < 0 || *req.OverlapSeconds > int64(maxRotationOverlap/time.Second) { // before converting: no overflow
			writeError(w, r, apperrors.InvalidArgument("overlap_seconds must be from 0 to 604800 (7 days)"))
			return
		}
		overlap = time.Duration(*req.OverlapSeconds) * time.Second
	}
	k, err := auth.GenerateKey(rand.Reader)
	if err != nil {
		writeError(w, r, err)
		return
	}
	ctx, id := r.Context(), chi.URLParam(r, "key_id")
	var created persistence.APIKeyView
	err = h.tx.WithTx(ctx, pgx.TxOptions{}, func(tx pgx.Tx) error {
		old, err := h.keys.Get(ctx, tx, id)
		if err != nil {
			return err
		}
		now := h.clock.Now()
		if err := h.keys.Expire(ctx, tx, id, now, now.Add(overlap)); err != nil {
			return err
		}
		created, err = h.keys.Create(ctx, tx, persistence.NewAPIKey{
			ID: k.ID, Name: old.Name, Role: old.Role, SecretHash: k.Hash, Salt: k.Salt,
			CreatedBy: actor(r), ExpiresAt: old.ExpiresAt,
		})
		return err
	})
	if err != nil {
		writeError(w, r, err)
		return
	}
	if inv, ok := h.auth.(interface{ Invalidate(keyID string) }); ok {
		inv.Invalidate(id) // the new expiry applies here at once; elsewhere within auth.CacheTTL
	}
	w.Header().Set("Location", "/api/v1/api-keys/"+created.ID)
	writeJSON(w, http.StatusCreated, createdAPIKeyResponse{apiKeyResponse: toAPIKey(created), Key: k.Token})
}

// revokeAPIKey revokes a key (idempotently) and drops it from this instance's cache, so it stops
// working here at once; other instances stop accepting it within auth.CacheTTL.
func (h *handlers) revokeAPIKey(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), chi.URLParam(r, "key_id")
	err := h.tx.WithTx(ctx, pgx.TxOptions{}, func(tx pgx.Tx) error { return h.keys.Revoke(ctx, tx, id) })
	if err != nil {
		writeError(w, r, err)
		return
	}
	if inv, ok := h.auth.(interface{ Invalidate(keyID string) }); ok {
		inv.Invalidate(id)
	}
	w.WriteHeader(http.StatusNoContent)
}
