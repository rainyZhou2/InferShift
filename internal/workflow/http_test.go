package workflow

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/platform"
)

func TestIndependentHTTPApprovalAndPlanFilter(t *testing.T) {
	s, a, _, r := setup(t)
	mux := http.NewServeMux()
	Register(mux, s)
	post := func(actor control.Identity, c Command, status int) string {
		t.Helper()
		w := httptest.NewRecorder()
		req := httptest.NewRequest("POST", "/v1/workflows", bytes.NewReader(model.Canonical(c)))
		req.Header.Set("Idempotency-Key", c.RequestID)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("If-Match", fmt.Sprintf("%q", fmt.Sprint(c.Version)))
		mux.ServeHTTP(w, platform.With(req, actor, false))
		if w.Code != status {
			t.Fatal(w.Code, w.Body.String())
		}
		var v struct{ ID string }
		if err := json.Unmarshal(w.Body.Bytes(), &v); err != nil {
			t.Fatal(err)
		}
		return v.ID
	}
	get := func(filter string) view {
		t.Helper()
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, platform.With(httptest.NewRequest("GET", "/v1/workflows"+filter, nil), a, false))
		var result view
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil {
			t.Fatal(w.Code, w.Body.String())
		}
		return result
	}
	id := post(a, Command{RequestID: "run", Action: "START", ID: r.ID, Version: 1}, 200)
	if err := advance(t.Context(), s, platform.Domain(a)+id); err != nil {
		t.Fatal(err)
	}
	row := get("").Runs[0]
	cmd := Command{Action: "APPROVE", ID: id, Version: row.Version, Digest: row.Digest, RequestID: "allow"}
	post(a, cmd, 403)
	reviewer := a
	reviewer.Role = "approver"
	post(reviewer, cmd, 403)
	reviewer.Subject = "other"
	for range 2 {
		if post(reviewer, cmd, 200) != id {
			t.Fatal("wrong receipt")
		}
	}
	row = get("").Runs[0]
	if row.State != "AUTHORIZED" || row.Version != 3 {
		t.Fatal(row)
	}
	if len(get("?plan=unrelated").Runs) != 0 {
		t.Fatal("unrelated execution leaked into plan view")
	}
}
