package compute

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"infershift/internal/control"
	"infershift/internal/platform"
)

func TestPermitInventoryIncludesPendingCloudWithoutCrossingOperatorBoundary(t *testing.T) {
	s, _, _ := setup(t)
	mux := http.NewServeMux()
	Register(mux, s)
	get := func(a control.Identity, status int) string {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, platform.With(httptest.NewRequest("GET", "/v1/compute/permits", nil), a, false))
		if w.Code != status {
			t.Fatalf("status %v want %v", w.Code, status)
		}
		return w.Body.String()
	}
	get(observer, 403)
	p := permit()
	p.UID = "uid-new"
	p.Config.ID = "cloud-new"
	p.Config.Pool = "new-pool"
	check(t, json.Unmarshal([]byte(`{"Cloud":"aws"}`), &p))
	_, err := Authorize(t.Context(), s, op, p)
	check(t, err)
	var page struct{ Items []struct{ Cloud, UID string } }
	check(t, json.Unmarshal([]byte(get(op, 200)), &page))
	if len(page.Items) != 2 || page.Items[0].Cloud != "aws" || page.Items[0].UID != "uid-new" {
		t.Fatal(page)
	}
	outsider := op
	outsider.Scope = "different"
	var empty struct{ Items []any }
	check(t, json.Unmarshal([]byte(get(outsider, 200)), &empty))
	if len(empty.Items) != 0 {
		t.Fatal("cross-domain permits", empty)
	}
}
