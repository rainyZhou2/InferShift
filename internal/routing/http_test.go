package routing

import (
	"bytes"
	"context"
	"fmt"
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestPolicyAndPreviewIsolation(t *testing.T) {
	p, q, nodes := sampleSchedule()
	nodes[0].Target.Until = 102
	nodes[1].Target.Until = 105
	ctx := t.Context()
	s := &control.Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(100, 0) }}
	a := control.Identity{Tenant: "t", Scope: "business", Subject: "user", Role: "operator"}
	if err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		for _, n := range nodes {
			tx.Put("fleet/"+platform.Domain(a)+n.Cluster, fleet.Cluster{Config: fleet.Config{ID: n.Cluster, Region: n.Zone, Pool: n.Pool, Engine: n.Engine, Source: "sensor"}, State: "ACTIVE", History: []fleet.Sample{{At: 99, Healthy: true, TTFT: 20, TPOT: 5}}})
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	Register(mux, s, func(context.Context, *control.Service, string) ([]platform.Target, error) {
		return []platform.Target{nodes[0].Target, nodes[1].Target}, nil
	})
	call := func(endpoint, key string, body any, v int64, expect int) string {
		t.Helper()
		method := "POST"
		if body == nil {
			method = "GET"
		}
		r := httptest.NewRequest(method, "/v1/routing/"+endpoint, bytes.NewReader(model.Canonical(body)))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", key)
		r.Header.Set("If-Match", fmt.Sprintf("\"%d\"", v))
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, platform.With(r, a, false))
		if w.Code != expect {
			t.Fatalf("%s got %d want %d %s", endpoint, w.Code, expect, w.Body.String())
		}
		return w.Body.String()
	}
	p.Version = 0
	config := Change{RequestID: "id", Policy: p}
	a.Role = "auditor"
	call("policy", "id", config, 0, 403)
	a.Role = "operator"
	call("policy", "id", config, 1, 412)
	first := call("policy", "id", config, 0, 200)
	if got := call("policy", "id", config, 0, 200); got != first {
		t.Fatal("non-idempotent write")
	}
	config.Policy.MaxKV = 99
	call("policy", "id", config, 0, 409)
	config.RequestID = "next"
	call("policy", "next", config, 0, 412)
	recv := Observation{RequestID: "metric", Target: "east", Revision: 1, Signal: Signal{At: 100, Tokens: 10}}
	a.Role = "observer"
	call("signals", "metric", recv, 1, 403)
	a.Subject = "sensor"
	call("signals", "metric", recv, 1, 200)
	a.Role = "sre"
	a.Subject = "user"
	raw := call("preview", q.RequestID, q, 1, 200)
	var result Result
	if model.Decode([]byte(raw), &result) != nil || len(result.Paths) != 2 {
		t.Fatal(raw)
	}
	if got := call("preview", q.RequestID, q, 1, 200); got != raw {
		t.Fatal("changed preview")
	}
	var out View
	if model.Decode([]byte(call("", "", nil, 0, 200)), &out) != nil || len(out.History) != 1 {
		t.Fatalf("%+v", out)
	}
	if len(out.Nodes) != 2 || out.Nodes[0].Until != 102 || out.Nodes[1].Until != 105 {
		t.Fatal("readback validity extended", out.Nodes)
	}
	a.Scope = "other"
	if model.Decode([]byte(call("", "", nil, 0, 200)), &out) != nil || len(out.History) != 0 || out.Policy.Version != 0 {
		t.Fatal("scope leaked")
	}
	call("snapshot/plan", "", nil, 0, 403)
	a.Role = "executor"
	call("snapshot/plan", "", nil, 0, 403)
}
