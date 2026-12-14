package activity

import (
	"infershift/internal/control"
	"infershift/internal/platform"
	"infershift/internal/testutil"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestIsolatedMutationTrace(t *testing.T) {
	s := &control.Service{DB: &testutil.Memory{}, Now: time.Now}
	a := control.Identity{Tenant: "one", Scope: "two", Role: "operator", Subject: "alice"}
	w := httptest.NewRecorder()
	req := platform.With(httptest.NewRequest("POST", "/v1/change?secret=private", nil), a, false)
	req.Header.Set("Idempotency-Key", "work")
	Observe(s, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(202) })).ServeHTTP(w, req)
	rows, err := Search(t.Context(), s, a, "work", "")
	if err != nil || len(rows.Rows) != 1 || rows.Rows[0].Status != 202 || rows.Rows[0].Path != "/v1/change" || rows.Rows[0].Trace != w.Header().Get("X-Trace-Id") {
		t.Fatal(rows, err)
	}
	a.Tenant = "another"
	rows, err = Search(t.Context(), s, a, "", "")
	if err != nil || len(rows.Rows) != 0 {
		t.Fatal(rows, err)
	}
}
