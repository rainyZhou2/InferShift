package incidents

import (
	"bytes"
	"encoding/json"
	"fmt"
	"infershift/internal/planner"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestIncidentSurvivesAlarmEviction(t *testing.T) {
	ctx := t.Context()
	now := int64(1800000000)
	s := &control.Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(now, 0) }}
	a := control.Identity{Tenant: "t", Scope: "s", Subject: "ops", Role: "operator"}
	domain := platform.Domain(a)
	key := "fleet/" + domain + "east"
	c := fleet.Cluster{Config: fleet.Config{ID: "east", Source: "obs", Pool: "east"}, State: "ACTIVE", Version: 1, Generation: 1, Rules: fleet.Thresholds{Util: 80, KV: 85, TTFT: 500, TPOT: 60}}
	snap := planner.Snapshot{Revision: 10, Graph: map[string][]string{"gateway": {"east"}}}
	if err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		tx.Put(key, c)
		tx.Put("current/"+domain, control.Manifest{Revision: 10, Snapshot: model.Hash(snap)})
		tx.Put("inputs/"+domain+model.Hash(snap), snap)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	addAlarm := func() {
		t.Helper()
		for _, u := range []int64{90, 20} {
			now++
			_, err := s.Fleet().Report(ctx, fleet.Actor{Domain: domain, Subject: "obs", Role: "observer"}, fleet.Report{RequestID: model.NewID(), ID: "east", Version: 1, Sample: fleet.Sample{At: now, GPUs: 1, Util: u, Healthy: true, Peers: []string{}}})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	addAlarm()
	if err := store.Update(ctx, s.DB, func(tx *store.Tx) error { tx.Delete("current/" + domain); return nil }); err != nil {
		t.Fatal(err)
	}
	state, err := store.Get[fleet.Cluster](ctx, s.DB, key)
	if err != nil || len(state.Alarms) != 1 {
		t.Fatal(err)
	}
	id := state.Alarms[0].ID
	mux := http.NewServeMux()
	Register(mux, s)
	get := func() int {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, platform.With(httptest.NewRequest("GET", "/v1/incidents/east/"+id, nil), a, false))
		return w.Code
	}
	update := Update{RequestID: model.NewID(), Cluster: "east", Alarm: id}
	update.Review.Assignee = "ops"
	update.Review.FollowUp = "verify load"
	update.Review.Cause = "load spike"
	req := httptest.NewRequest("POST", "/v1/incidents", bytes.NewReader(model.Canonical(update)))
	req.Header.Set("Idempotency-Key", update.RequestID)
	req.Header.Set("If-Match", "\"0\"")
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, platform.With(req, a, false))
	if w.Code != 200 || get() != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	for range 79 {
		addAlarm()
	}
	if get() != 200 {
		t.Fatal("early eviction")
	}
	addAlarm()
	update.RequestID = model.NewID()
	update.Review.Version = 1
	update.Review.FollowUp = "resolved"
	saveReview(t, mux, a, update)
	var detail struct {
		Analysis
		Revision int64
		History  []Review
	}
	query(t, mux, a, "/v1/incidents/east/"+id, &detail)
	if detail.Revision != 10 || !slices.Contains(detail.Affected, "gateway") || detail.Peak.Util != 90 || detail.Samples != 2 || len(detail.History) != 2 || detail.History[0].Version != 2 {
		t.Fatal(detail)
	}
	var page struct {
		Incidents []struct{ Alarm string }
		Next      string
	}
	query(t, mux, a, "/v1/incidents?cluster=east&alarm="+id, &page)
	if len(page.Incidents) != 1 || page.Incidents[0].Alarm != id {
		t.Fatal(page)
	}
	seen := map[string]bool{}
	for {
		query(t, mux, a, "/v1/incidents?after="+page.Next, &page)
		for _, it := range page.Incidents {
			if seen[it.Alarm] {
				t.Fatal("duplicate", it)
			}
			seen[it.Alarm] = true
		}
		if page.Next == "" {
			break
		}
	}
	if len(seen) != 81 {
		t.Fatal("incomplete index", len(seen))
	}
	review, err := store.Get[Review](ctx, s.DB, "review/"+domain+"east/"+id)
	if err != nil || review.Version != 2 || get() != 200 {
		t.Fatal(review, err, get())
	}
}

func query(t *testing.T, mux *http.ServeMux, a control.Identity, path string, dst any) {
	t.Helper()
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, platform.With(httptest.NewRequest("GET", path, nil), a, false))
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), dst) != nil {
		t.Fatal(w.Code, w.Body.String())
	}
}

func saveReview(t *testing.T, mux *http.ServeMux, a control.Identity, v Update) {
	t.Helper()
	req := httptest.NewRequest("POST", "/v1/incidents", bytes.NewReader(model.Canonical(v)))
	req.Header.Set("Idempotency-Key", v.RequestID)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("If-Match", fmt.Sprintf("\"%d\"", v.Review.Version))
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, platform.With(req, a, false))
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
}

func TestReadLegacyReviewWithoutAlarm(t *testing.T) {
	s := &control.Service{DB: &testutil.Memory{}, Now: time.Now}
	a := control.Identity{Tenant: "t", Scope: "s", Subject: "ops", Role: "operator"}
	if err := store.Update(t.Context(), s.DB, func(tx *store.Tx) error {
		v := Review{Version: 1, Author: "owner", Cause: "known"}
		tx.Put("review/t/s/legacy/event", v)
		tx.Put("review-log/t/s/legacy/event/initial", v)
		tx.Put("review/t/other/legacy/hidden", v)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	Register(mux, s)
	var detail struct {
		Review Review
		Legacy bool
	}
	query(t, mux, a, "/v1/incidents/legacy/event", &detail)
	if !detail.Legacy || detail.Review.Cause != "known" {
		t.Fatal(detail)
	}
	var page struct{ Incidents []struct{ Alarm string } }
	query(t, mux, a, "/v1/incidents", &page)
	if len(page.Incidents) != 1 || page.Incidents[0].Alarm != "event" {
		t.Fatal(page)
	}
	update := Update{RequestID: "again", Cluster: "legacy", Alarm: "event"}
	update.Review.Version = 1
	update.Review.Assignee = "owner"
	update.Review.FollowUp = "confirm"
	saveReview(t, mux, a, update)
	query(t, mux, a, "/v1/incidents/legacy/event", &detail)
	if detail.Review.Version != 2 {
		t.Fatal(detail)
	}
}
