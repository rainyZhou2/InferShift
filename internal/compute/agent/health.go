package agent

import (
	"net/http"
	"time"

	"infershift/internal/compute"
)

func (a *Agent) Health(w http.ResponseWriter, r *http.Request) {
	now := time.Now().Unix()
	fresh := func(at, ttl int64) bool { return at > 0 && at <= now && now-at < ttl }
	ok := false
	switch r.URL.Path {
	case "/startup":
		ok = a.progress.Load() > 0
	case "/live":
		ok = fresh(a.progress.Load(), 75)
	case "/ready":
		ok = fresh(a.success.Load(), compute.Freshness)
	default:
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if !ok {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}
