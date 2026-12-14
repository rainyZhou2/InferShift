package routing

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/transport"
)

func Register(mux *http.ServeMux, s *control.Service, live Live, pools ...LivePools) {
	c := Catalog{Service: s, Live: live, Scheduler: NewScheduler()}
	if len(pools) > 0 {
		c.Pools = pools[0]
	}
	for _, path := range []string{"POST /v1/routing/paths/{plan}", "GET /v1/routing/{$}", "GET /v1/routing/snapshot/{plan}", "POST /v1/routing/policy", "POST /v1/routing/preview", "POST /v1/routing/signals"} {
		mux.HandleFunc(path, c.serve)
	}
}

func (c Catalog) serve(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
	defer cancel()
	a := platform.Identity(r)
	id := r.Header.Get("Idempotency-Key")
	fail := func(err error) { transport.Error(w, id, err) }
	if !model.ID.MatchString(a.Tenant) || !model.ID.MatchString(a.Scope) || !model.ID.MatchString(a.Subject) {
		fail(model.Fail(401, "unauthorized"))
		return
	}
	if r.Method == "GET" {
		if plan := r.PathValue("plan"); plan != "" {
			if platform.Lab(r) || a.Role != "executor" || !c.Guarded {
				fail(model.Fail(403, "guard-disabled"))
				return
			}
			if !model.ID.MatchString(plan) {
				fail(model.Fail(400, "invalid-id"))
				return
			}
			snap, err := c.project(ctx, platform.Domain(a), plan, r.URL.Query().Get("ingress"), a.Subject)
			if err != nil {
				fail(err)
				return
			}
			transport.JSON(w, 200, snap)
			return
		}
		v, err := c.inspect(ctx, platform.Domain(a))
		if err != nil {
			fail(err)
			return
		}
		w.Header().Set("ETag", fmt.Sprintf("\"%d\"", v.Policy.Version))
		transport.JSON(w, 200, v)
		return
	}
	if len(r.Header.Values("Idempotency-Key")) != 1 || !model.ID.MatchString(id) {
		fail(model.Fail(400, "invalid-key"))
		return
	}
	match := r.Header.Get("If-Match")
	rev, err := strconv.ParseUint(strings.Trim(match, "\""), 10, 53)
	if err != nil || len(r.Header.Values("If-Match")) != 1 || match != fmt.Sprintf("\"%d\"", rev) {
		fail(model.Fail(412, "stale-version"))
		return
	}
	parse := func(body any, key *string, version *int64) bool {
		var limit int64 = 1 << 20
		if r.Pattern == "POST /v1/routing/policy" {
			limit = 2 << 20
		}
		if err := transport.LimitedBody(w, r, body, limit); err != nil {
			fail(err)
			return false
		}
		if *key != id {
			fail(model.Fail(400, "key-mismatch"))
			return false
		}
		if version != nil && *version != int64(rev) {
			fail(model.Fail(412, "stale-version"))
			return false
		}
		return true
	}
	var value any
	switch r.Pattern {
	case "POST /v1/routing/paths/{plan}":
		if platform.Lab(r) || a.Role != "executor" {
			fail(model.Fail(403, "guard-disabled"))
			return
		}
		var v control.PathReport
		if err := transport.Body(w, r, &v); err != nil {
			fail(err)
			return
		}
		if v.Policy != int64(rev) {
			fail(model.Fail(412, "stale-version"))
			return
		}
		if err := c.ReportPaths(ctx, a, r.PathValue("plan"), v); err != nil {
			fail(err)
			return
		}
		w.WriteHeader(204)
		return
	case "POST /v1/routing/policy":
		var x Change
		if !parse(&x, &x.RequestID, &x.Policy.Version) {
			return
		}
		value, err = c.Configure(ctx, a, x)
	case "POST /v1/routing/signals":
		var x Observation
		if !parse(&x, &x.RequestID, &x.Revision) {
			return
		}
		value, err = c.Report(ctx, a, x)
	case "POST /v1/routing/preview":
		var q Query
		if !parse(&q, &q.RequestID, nil) {
			return
		}
		value, err = c.preview(ctx, a, q, int64(rev))
	}
	if err != nil {
		fail(err)
		return
	}
	transport.JSON(w, 200, value)
}
