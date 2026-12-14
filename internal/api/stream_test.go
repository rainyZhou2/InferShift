package api

import (
	"context"
	"infershift/internal/control"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type authUser struct{ actor control.Identity }

func (a authUser) Authenticate(r *http.Request) (control.Identity, error) { return a.actor, nil }
func TestResumeSkipsUnrelatedScopes(t *testing.T) {
	db := &testutil.Memory{}
	s := &control.Service{DB: db, Now: time.Now}
	a := authUser{control.Identity{Tenant: "team", Scope: "app", Subject: "ops", Role: "operator"}}
	for _, k := range []string{"signal/team/app/old", "signal/team/other/context", "signal/team/app/refresh"} {
		if err := store.Update(t.Context(), db, func(tx *store.Tx) error { tx.Put(k, true); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
	defer cancel()
	req := httptest.NewRequest("GET", "/v1/stream", nil).WithContext(ctx)
	req.Header.Set("Last-Event-ID", "1")
	w := httptest.NewRecorder()
	Server{Service: s, Auth: a}.Handler().ServeHTTP(w, req)
	if !strings.Contains(w.Body.String(), "id: 3") || strings.Contains(w.Body.String(), "id: 2") || !strings.Contains(w.Body.String(), "refresh") {
		t.Fatal(w.Body.String())
	}
}
