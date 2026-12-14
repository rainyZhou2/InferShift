package compute

import (
	"context"
	"fmt"
	"net/http"
	"slices"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/transport"
)

func (h Header) header() Header { return h }

func (r Result) revision() int64 { return r.Version }

func post[T interface{ header() Header }, O interface{ revision() int64 }](mux *http.ServeMux, s *control.Service, path, role string, apply func(context.Context, *control.Service, control.Identity, T) (O, error)) {
	mux.HandleFunc("POST /v1/compute/"+path, func(w http.ResponseWriter, r *http.Request) {
		a := platform.Identity(r)
		id := r.Header.Get("Idempotency-Key")
		fail := func(err error) { transport.Error(w, id, err) }
		if a.Role != role {
			fail(model.Fail(403, "forbidden"))
			return
		}
		if len(r.Header.Values("Idempotency-Key")) != 1 || !model.ID.MatchString(id) {
			fail(model.Fail(400, "invalid-key"))
			return
		}
		var body T
		if err := transport.Body(w, r, &body); err != nil {
			fail(err)
			return
		}
		h := body.header()
		if id != h.RequestID {
			fail(model.Fail(400, "key-mismatch"))
			return
		}
		if len(r.Header.Values("If-Match")) != 1 || r.Header.Get("If-Match") != fmt.Sprintf("\"%d\"", h.Version) {
			fail(model.Fail(412, "stale-version"))
			return
		}
		out, err := apply(r.Context(), s, a, body)
		if err != nil {
			fail(err)
			return
		}
		w.Header().Set("ETag", fmt.Sprintf("\"%d\"", out.revision()))
		transport.JSON(w, 200, out)
	})
}

func Register(mux *http.ServeMux, s *control.Service) {
	post(mux, s, "permits", "operator", Authorize)
	post(mux, s, "enroll", "observer", Enroll)
	post(mux, s, "inventory", "observer", Observe)
	post(mux, s, "growth", "observer", WriteGrowth)
	post(mux, s, "windows", "observer", ObserveWindow)
	post(mux, s, "models", "operator", Publish)
	post(mux, s, "model-archives", "operator", ArchiveModel)
	post(mux, s, "deployments", "operator", Deploy)
	post(mux, s, "placements", "operator", Preview)
	post(mux, s, "schedules", "operator", Schedule)
	post(mux, s, "changes", "operator", Change)
	for _, pattern := range []string{"GET /v1/compute", "GET /v1/compute/permits", "GET /v1/compute/history", "GET /v1/compute/inventory/{id}", "GET /v1/compute/agent/{id}"} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			a := platform.Identity(r)
			d := platform.Domain(a)
			id := r.PathValue("id")
			var out any
			var err error
			switch {
			case pattern == "GET /v1/compute/agent/{id}":
				out, err = Work(r.Context(), s, a, id)
			case !slices.Contains([]string{"operator", "sre", "auditor", "approver", "automation"}, a.Role):
				err = model.Fail(403, "forbidden")
			case pattern == "GET /v1/compute/permits":
				out, err = permitPage(r.Context(), s, a, r.URL.Query().Get("after"))
			case pattern == "GET /v1/compute/history":
				out, err = History(r.Context(), s, d, r.URL.Query().Get("after"))
			case pattern == "GET /v1/compute":
				out, err = Summary(r.Context(), s, d)
			case !model.ID.MatchString(id):
				err = model.Fail(400, "invalid-id")
			default:
				out, err = store.Get[Inventory](r.Context(), s.DB, "compute/nodes/"+d+id)
			}
			if err != nil {
				transport.Error(w, "", err)
				return
			}
			transport.JSON(w, 200, out)
		})
	}
}
