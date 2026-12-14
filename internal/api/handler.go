package api

import (
	"context"
	"fmt"
	"infershift/internal/escrow"
	"net/http"
	"slices"
	"strconv"
	"time"

	"infershift/internal/activity"
	"infershift/internal/control"
	"infershift/internal/governance"
	"infershift/internal/identity"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/topology"
	"infershift/internal/transport"
)

type Server struct {
	Service *control.Service
	Auth    interface {
		Authenticate(*http.Request) (control.Identity, error)
	}
	OIDC    *identity.Provider
	Modules []func(*http.ServeMux, *control.Service)
	streams chan struct{}
	Lab     bool
	slots   chan struct{}
}

func (s Server) Handler() http.Handler {
	mux := http.NewServeMux()
	s.streams = make(chan struct{}, 256)
	s.slots = make(chan struct{}, 4)
	for _, path := range []string{"GET /v1/console", "POST /v1/clusters", "POST /v1/telemetry", "POST /v1/simulations"} {
		mux.HandleFunc(path, s.console)
	}
	for _, route := range []string{
		"GET /v1/upstream/{ingress}", "GET /v1/shares/{resource}", "GET /v1/plans/{plan}/execution", "GET /v1/capacity", "POST /v1/topology", "POST /v1/surveys", "GET /v1/surveys/{survey}", "POST /v1/shadow", "GET /v1/plans", "POST /v1/evaluations", "GET /v1/operations/{operation}", "GET /v1/decisions/{request}",
		"POST /v1/plans/{plan}/transitions", "GET /v1/evidence/{digest}", "GET /v1/plans/{plan}/requirements", "GET /v1/plans/{plan}/audit", "POST /v1/plans/{plan}/windows",
	} {
		mux.HandleFunc(route, s.serve)
	}
	mux.HandleFunc("GET /v1/stream", s.stream)
	mux.HandleFunc("GET /v1/checks", s.readiness)
	mux.HandleFunc("GET /v1/fleet", s.page)
	governance.Register(mux, s.Service)
	activity.Register(mux, s.Service)
	for _, register := range s.Modules {
		register(mux, s.Service)
	}
	root := http.NewServeMux()
	s.OIDC.Register(root)
	root.Handle("/", s.authenticated(activity.Observe(s.Service, mux)))
	return root
}

func etag(n int64) string { return fmt.Sprintf("\"%d\"", n) }
func (s Server) serve(w http.ResponseWriter, r *http.Request) {
	id := r.Header.Get("Idempotency-Key")
	fail := func(err error) { transport.Error(w, id, err) }
	a := platform.Identity(r)
	var err error
	ctx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
	defer cancel()
	for _, k := range []string{"operation", "request", "plan"} {
		if v := r.PathValue(k); v != "" && !model.ID.MatchString(v) {
			fail(model.Fail(400, "invalid-id"))
			return
		}
	}
	if r.Method == http.MethodGet {
		switch {
		case r.Pattern == "GET /v1/surveys/{survey}":
			out, err := s.Service.Proposal(ctx, a, r.PathValue("survey"))
			if err != nil {
				fail(err)
				return
			}
			transport.JSON(w, 200, out)
		case r.Pattern == "GET /v1/upstream/{ingress}":
			out, err := s.Service.Upstream(ctx, a, r.PathValue("ingress"))
			if err != nil {
				fail(err)
				return
			}
			transport.JSON(w, 200, out)
		case r.Pattern == "GET /v1/shares/{resource}":
			if !slices.Contains([]string{"auditor", "operator", "sre", "executor", "approver"}, a.Role) {
				fail(model.Fail(403, "forbidden"))
				return
			}
			_, b, e := s.Service.Current(ctx, a)
			if e != nil {
				fail(e)
				return
			}
			resource := r.PathValue("resource")
			out, e := escrow.Status(ctx, s.Service.DB, resource, b.Snapshot.Resources[resource].Partition, r.URL.Query().Get("after"))
			if e != nil {
				fail(e)
				return
			}
			transport.JSON(w, 200, out)
		case r.Pattern == "GET /v1/plans/{plan}/execution":
			out, e := s.Service.Execution(ctx, a, r.PathValue("plan"))
			if e != nil {
				fail(e)
				return
			}
			transport.JSON(w, 200, out)
		case r.Pattern == "GET /v1/capacity":
			out, err := s.Service.Capacity(ctx, a)
			if err != nil {
				fail(err)
				return
			}
			transport.JSON(w, 200, out)
		case r.Pattern == "GET /v1/plans":
			q := r.URL.Query()
			out, err := s.Service.Plans(ctx, a, q.Get("after"), q.Get("state"), q.Get("id"))
			if err != nil {
				fail(err)
				return
			}
			transport.JSON(w, 200, out)
		case r.Pattern == "GET /v1/plans/{plan}/requirements":
			out, err := s.Service.Requirements(ctx, a, r.PathValue("plan"))
			if err != nil {
				fail(err)
				return
			}
			transport.JSON(w, 200, out)
		case r.PathValue("plan") != "":
			var after int64
			if value := r.URL.Query().Get("after"); value != "" {
				after, err = strconv.ParseInt(value, 10, 53)
				if err != nil || after < 0 {
					fail(model.Fail(400, "invalid-version"))
					return
				}
			}
			events, err := s.Service.History(ctx, a, r.PathValue("plan"), after)
			if err != nil {
				fail(err)
				return
			}
			w.Header().Set("ETag", etag(after+int64(len(events))))
			transport.JSON(w, 200, events)
		case r.PathValue("operation") != "":
			op, err := s.Service.Operation(ctx, a, r.PathValue("operation"))
			if err != nil {
				fail(err)
				return
			}
			w.Header().Set("ETag", etag(op.Version))
			transport.JSON(w, 200, op)
		case r.PathValue("request") != "":
			p, err := s.Service.Decision(ctx, a, r.PathValue("request"))
			if err != nil {
				fail(err)
				return
			}
			w.Header().Set("ETag", etag(p.Version))
			w.Header().Set("Plan-Digest", model.Hash(p.Decision))
			w.Header().Set("Plan-State", p.State)
			transport.JSON(w, 200, p.Decision)
		default:
			digest := r.PathValue("digest")
			if !model.Digest.MatchString(digest) {
				fail(model.Fail(400, "invalid-digest"))
				return
			}
			proof, err := s.Service.Evidence(ctx, a, digest)
			if err != nil {
				fail(err)
				return
			}
			transport.JSON(w, 200, proof)
		}
		return
	}
	if len(r.Header.Values("Idempotency-Key")) != 1 || !model.ID.MatchString(id) {
		fail(model.Fail(400, "invalid-key"))
		return
	}
	parse := func(dst any, request *string) bool {
		maxBytes := int64(1 << 20)
		if r.Pattern == "POST /v1/plans/{plan}/windows" {
			maxBytes = 8 << 20
		}
		if err := transport.LimitedBody(w, r, dst, maxBytes); err != nil {
			fail(err)
			return false
		}
		if *request != id {
			fail(model.Fail(400, "key-mismatch"))
			return false
		}
		return true
	}
	var op model.Operation
	switch r.Pattern {
	case "POST /v1/topology":
		var v topology.Reading
		if !parse(&v, &v.RequestID) {
			return
		}
		op, err = s.Service.RecordTopology(ctx, a, v)
	case "POST /v1/surveys":
		var x control.SurveyChange
		if !parse(&x, &x.RequestID) {
			return
		}
		out, err := s.Service.Survey(ctx, a, x)
		if err != nil {
			fail(err)
			return
		}
		transport.JSON(w, 200, out)
		return
	case "POST /v1/shadow":
		var v control.ShadowReport
		if !parse(&v, &v.RequestID) {
			return
		}
		op, err = s.Service.Shadow(ctx, a, v)
	case "POST /v1/evaluations":
		var e model.Evaluation
		if !parse(&e, &e.RequestID) {
			return
		}
		op, err = s.Service.Evaluate(ctx, a, e)
	case "POST /v1/plans/{plan}/windows":
		var body control.Window
		if !parse(&body, &body.RequestID) {
			return
		}
		op, err = s.Service.Observe(ctx, a, r.PathValue("plan"), body)
	case "POST /v1/plans/{plan}/transitions":
		var t model.Transition
		if !parse(&t, &t.RequestID) {
			return
		}
		tag := r.Header.Get("If-Match")
		if len(tag) < 3 || len(r.Header.Values("If-Match")) != 1 {
			fail(model.Fail(400, "missing-version"))
			return
		}
		version, parseErr := strconv.ParseInt(tag[1:len(tag)-1], 10, 64)
		if parseErr != nil || version < 1 || etag(version) != tag {
			fail(model.Fail(400, "invalid-version"))
			return
		}
		op, err = s.Service.Transition(ctx, a, r.PathValue("plan"), version, t)
	default:
		fail(model.Fail(400, "invalid-method"))
		return
	}
	if err != nil {
		fail(err)
		return
	}
	w.Header().Set("ETag", etag(op.Version))
	w.Header().Set("Location", "/v1/operations/"+op.ID)
	transport.JSON(w, http.StatusAccepted, op)
}
