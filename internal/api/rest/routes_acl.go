package rest

import "github.com/daishakpatel/flowforge/internal/api/auth"

// routeACL is the minimum role of every /api/v1 route, keyed "METHOD pattern" (00E §9). It is
// the authorization source of truth together with that table. Every route a task adds MUST get
// an entry here: TestACL_EveryRouteHasAnEntry fails the build otherwise, and a route that slips
// through anyway is admin-only (requiredRole).
func routeACL() map[string]string {
	return map[string]string{
		"POST /api/v1/workflows":                        auth.RoleOperator,
		"GET /api/v1/workflows":                         auth.RoleViewer,
		"GET /api/v1/workflows/{id}":                    auth.RoleViewer,
		"GET /api/v1/workflows/by-name/{name}":          auth.RoleViewer,
		"POST /api/v1/workflows/{id}/runs":              auth.RoleOperator,
		"GET /api/v1/runs":                              auth.RoleViewer,
		"GET /api/v1/runs/{run_id}":                     auth.RoleViewer,
		"POST /api/v1/runs/{run_id}/cancel":             auth.RoleOperator,
		"POST /api/v1/runs/{run_id}/pause":              auth.RoleOperator,
		"POST /api/v1/runs/{run_id}/resume":             auth.RoleOperator,
		"POST /api/v1/runs/{run_id}/rerun":              auth.RoleOperator,
		"POST /api/v1/runs/{run_id}/retry":              auth.RoleOperator,
		"GET /api/v1/runs/{run_id}/tasks":               auth.RoleViewer,
		"GET /api/v1/runs/{run_id}/events":              auth.RoleViewer,
		"GET /api/v1/tasks/{task_id}":                   auth.RoleViewer,
		"GET /api/v1/tasks/{task_id}/attempts":          auth.RoleViewer,
		"GET /api/v1/me":                                auth.RoleViewer, // 07.01: the dashboard reads its role
		"POST /api/v1/api-keys":                         auth.RoleAdmin,
		"GET /api/v1/api-keys":                          auth.RoleAdmin,
		"DELETE /api/v1/api-keys/{key_id}":              auth.RoleAdmin,
		"POST /api/v1/api-keys/{key_id}/rotate":         auth.RoleAdmin, // 09.01
		"POST /api/v1/triggers":                         auth.RoleAdmin,
		"GET /api/v1/triggers":                          auth.RoleViewer,
		"GET /api/v1/triggers/{trigger_id}":             auth.RoleViewer,
		"PATCH /api/v1/triggers/{trigger_id}":           auth.RoleAdmin,
		"DELETE /api/v1/triggers/{trigger_id}":          auth.RoleAdmin,
		"GET /api/v1/approvals":                         auth.RoleViewer,
		"GET /api/v1/approvals/{approval_id}":           auth.RoleViewer,
		"POST /api/v1/approvals/{approval_id}/approve":  auth.RoleOperator,
		"POST /api/v1/approvals/{approval_id}/reject":   auth.RoleOperator,
		"GET /api/v1/investigations":                    auth.RoleViewer,
		"POST /api/v1/investigations":                   auth.RoleOperator, // 07.03
		"GET /api/v1/investigations/{investigation_id}": auth.RoleViewer,
		"GET /api/v1/workers":                           auth.RoleViewer,
		"GET /api/v1/cluster/status":                    auth.RoleViewer,
		"GET /api/v1/attempts/{attempt_id}":             auth.RoleViewer, // 07.03
		"GET /api/v1/attempts/{attempt_id}/logs":        auth.RoleViewer,
		"GET /api/v1/events/stream":                     auth.RoleViewer,
		"GET /api/v1/marketdata/ohlcv":                  auth.RoleViewer,
		"GET /api/v1/marketdata/symbols":                auth.RoleViewer,
		"GET /api/v1/marketdata/freshness":              auth.RoleViewer,
		"GET /api/v1/marketdata/lag":                    auth.RoleViewer,
		"GET /api/v1/marketdata/pipeline":               auth.RoleViewer,
		"GET /api/v1/marketdata/quality":                auth.RoleViewer,
		"GET /internal/v1/marketdata/ohlcv":             auth.RoleAIReadonly,
		"GET /internal/v1/marketdata/symbols":           auth.RoleAIReadonly,
		"GET /internal/v1/marketdata/freshness":         auth.RoleAIReadonly,
		"GET /internal/v1/marketdata/lag":               auth.RoleAIReadonly,
		"GET /internal/v1/marketdata/pipeline":          auth.RoleAIReadonly,
		// Task 06.02: the rest of the internal read API, for ai-readonly only.
		"GET /internal/v1/runs":                       auth.RoleAIReadonly,
		"GET /internal/v1/runs/{run_id}":              auth.RoleAIReadonly,
		"GET /internal/v1/runs/{run_id}/tasks":        auth.RoleAIReadonly,
		"GET /internal/v1/runs/{run_id}/events":       auth.RoleAIReadonly,
		"GET /internal/v1/tasks/{task_id}/attempts":   auth.RoleAIReadonly,
		"GET /internal/v1/attempts/{attempt_id}/logs": auth.RoleAIReadonly,
		"GET /internal/v1/workers":                    auth.RoleAIReadonly,
		"GET /internal/v1/workers/{worker_id}":        auth.RoleAIReadonly,
		"GET /internal/v1/cluster/status":             auth.RoleAIReadonly,
		"GET /internal/v1/kafka/lag":                  auth.RoleAIReadonly,
		"GET /internal/v1/db/health":                  auth.RoleAIReadonly,
		"GET /internal/v1/definitions/{name}":         auth.RoleAIReadonly,
		"GET /internal/v1/evidence/{ref}":             auth.RoleAIReadonly,
	}
}

// requiredRole returns the minimum role for a route; a route without an entry is admin-only.
func requiredRole(acl map[string]string, method, pattern string) string {
	if role, ok := acl[method+" "+pattern]; ok {
		return role
	}
	return auth.RoleAdmin
}
