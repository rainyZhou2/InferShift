package api

import (
	"context"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/simulation"
	"infershift/internal/transport"
	"net/http"
	"time"
)

func (s Server) console(w http.ResponseWriter, r *http.Request) {
	id := r.Header.Get("Idempotency-Key")
	fail := func(err error) { transport.Error(w, id, err) }
	a := platform.Identity(r)
	var err error
	ctx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
	defer cancel()
	if r.Method == http.MethodGet {
		out, err := s.Service.Overview(ctx, a)
		if err != nil {
			fail(err)
			return
		}
		if s.Lab {
			out.Environment = "lab"
		}
		transport.JSON(w, 200, out)
		return
	}
	if len(r.Header.Values("Idempotency-Key")) != 1 || !model.ID.MatchString(id) {
		fail(model.Fail(400, "invalid-key"))
		return
	}
	parse := func(target any, rid *string, version *int64) bool {
		if err := transport.Body(w, r, target); err != nil {
			fail(err)
			return false
		}
		if *rid != id {
			fail(model.Fail(400, "key-mismatch"))
			return false
		}
		if version != nil && (len(r.Header.Values("If-Match")) != 1 || r.Header.Get("If-Match") != etag(*version)) {
			fail(model.Fail(412, "stale-version"))
			return false
		}
		return true
	}
	var result any
	switch r.Pattern {
	case "POST /v1/clusters":
		var cmd fleet.Command
		if !parse(&cmd, &cmd.RequestID, &cmd.Version) {
			return
		}
		result, err = s.Service.Fleet().Command(ctx, a.FleetActor(), cmd)
	case "POST /v1/telemetry":
		var report fleet.Report
		if !parse(&report, &report.RequestID, &report.Version) {
			return
		}
		result, err = s.Service.Fleet().Report(ctx, a.FleetActor(), report)
	case "POST /v1/simulations":
		var spec simulation.Scenario
		if !parse(&spec, &spec.RequestID, nil) {
			return
		}
		select {
		case s.slots <- struct{}{}:
			defer func() { <-s.slots }()
		default:
			fail(model.Fail(429, "simulation-busy"))
			return
		}
		result, err = s.Service.Simulate(ctx, a, spec)
	}
	if err != nil {
		fail(err)
		return
	}
	transport.JSON(w, 200, result)
}
