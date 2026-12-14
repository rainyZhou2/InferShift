package workflow

import (
	"context"
	"fmt"
	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/transport"
	"net/http"
	"regexp"
	"strings"
)

type recipeView struct {
	definition
	CanRequestHold bool `json:",omitempty"`
}
type view struct {
	Recipes []recipeView
	Runs    []Execution
	Next    string
}

var cursor = regexp.MustCompile("^[0-9]{16}-[a-f0-9]{32}$")

func list(ctx context.Context, s *control.Service, a control.Identity, after, plan string) (view, error) {
	out := view{Recipes: []recipeView{}, Runs: []Execution{}}
	d := platform.Domain(a)
	if plan != "" && !model.ID.MatchString(plan) {
		return out, model.Fail(400, "invalid-plan")
	}
	if after != "" && !cursor.MatchString(after) {
		return out, model.Fail(400, "invalid-cursor")
	}
	keys, err := s.DB.Scan(ctx, "recipes/"+d, "", 128)
	if err != nil {
		return out, err
	}
	rows, err := store.Many[definition](ctx, s.DB, "", keys)
	if err != nil {
		return out, err
	}
	for _, k := range keys {
		if plan == "" || rows[k].Plan == plan {
			r := rows[k]
			out.Recipes = append(out.Recipes, recipeView{r, s.Guarded && s.StrictObservations && r.Enabled && r.Active == "" && r.protective()})
		}
	}
	prefix := "timeline/" + d
	if after != "" {
		after = prefix + after
	}
	keys, err = s.DB.Scan(ctx, prefix, after, 26)
	if err != nil {
		return out, err
	}
	if len(keys) > 25 {
		keys = keys[:25]
		out.Next = strings.TrimPrefix(keys[24], prefix)
	}
	ids := make([]string, len(keys))
	for i, k := range keys {
		_, ids[i], _ = strings.Cut(strings.TrimPrefix(k, prefix), "-")
	}
	runs, err := store.Many[Execution](ctx, s.DB, "runs/"+d, ids)
	if err != nil {
		return out, err
	}
	for _, id := range ids {
		if run, ok := runs[id]; ok && (plan == "" || run.Recipe.Plan == plan) {
			out.Runs = append(out.Runs, run)
		}
	}
	return out, nil
}
func Register(mux *http.ServeMux, s *control.Service) {
	mux.HandleFunc("GET /v1/workflows/{run}/steps/{step}", func(w http.ResponseWriter, r *http.Request) {
		a := platform.Identity(r)
		v, err := readStep(r.Context(), s, a, r.PathValue("run"), r.PathValue("step"))
		if err != nil {
			transport.Error(w, "", err)
			return
		}
		transport.JSON(w, 200, v)
	})
	mux.HandleFunc("GET /v1/workflows", func(w http.ResponseWriter, r *http.Request) {
		out, err := list(r.Context(), s, platform.Identity(r), r.URL.Query().Get("after"), r.URL.Query().Get("plan"))
		if err != nil {
			transport.Error(w, "", err)
			return
		}
		transport.JSON(w, 200, out)
	})
	mux.HandleFunc("POST /v1/workflows", func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("Idempotency-Key")
		var c Command
		if err := transport.Body(w, r, &c); err != nil {
			transport.Error(w, id, err)
			return
		}
		version := c.Version
		if c.Action == "SAVE" {
			version = c.Recipe.Version
		}
		if c.RequestID != id || len(r.Header.Values("If-Match")) != 1 || r.Header.Get("If-Match") != fmt.Sprintf("\"%d\"", version) {
			transport.Error(w, id, model.Fail(412, "stale-version"))
			return
		}
		result, err := Change(r.Context(), s, platform.Identity(r), c)
		if err != nil {
			transport.Error(w, id, err)
			return
		}
		transport.JSON(w, 200, struct{ ID string }{result})
	})
}
