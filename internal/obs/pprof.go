package obs

import (
	"net/http"
	"net/http/pprof" //nolint:gosec // G108: served only through WithPprof, off by default and refused in prod; no server here uses DefaultServeMux
)

// WithPprof serves net/http/pprof under /debug/pprof/ in front of h when enabled
// (FF_PPROF_ENABLED, task 09.03), and returns h unchanged otherwise. The endpoints are
// unauthenticated and expose stacks, command lines and allocation sites, which is why config
// refuses them when FF_ENV=prod. A CPU profile must end before the server's WriteTimeout (30 s on
// the metrics servers): the load scenarios take ?seconds=20.
func WithPprof(h http.Handler, enabled bool) http.Handler {
	if !enabled {
		return h
	}
	mux := http.NewServeMux()
	mux.Handle("/", h)
	mux.HandleFunc("/debug/pprof/", pprof.Index) // heap, goroutine, allocs, block, mutex, threadcreate
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}
