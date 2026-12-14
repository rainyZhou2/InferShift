package main

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"infershift/internal/control"
	"infershift/internal/testutil"
	"infershift/internal/transport"
)

func TestProbesDistinguishReadinessAndStartup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	status := &healthState{mode: "planner", service: &control.Service{DB: &testutil.Memory{}, Now: time.Now, Queues: &control.QueueMetrics{}}}
	mux := status.probes(ctx, &transport.Metrics{})
	check := func(path string, expect int) {
		t.Helper()
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != expect {
			t.Fatalf("%s got %d", path, w.Code)
		}
	}
	check("/livez", 200)
	check("/startupz", 200)
	check("/workz", 503)
	check("/readyz", 503)
	status.mode = "api"
	check("/readyz", 200)
	cancel()
	check("/readyz", 503)
	check("/livez", 200)
}

func TestRecoveryRejectsGuardedAndPartialConfig(t *testing.T) {
	c := config{Endpoints: []string{"https://etcd.invalid"}, Issuer: "issuer", KeyID: "root", Trust: 2, Rate: 1, ClockErrorMS: 100, TokenIssuer: "issuer", RecoveryReviewer: "reviewer"}
	if c.validate("api") == nil {
		t.Fatal("missing report accepted")
	}
	c.RecoveryDigest = "sha256:" + strings.Repeat("a", 64)
	if err := c.validate("api"); err != nil {
		t.Fatal(err)
	}
	c.Guarded = true
	if c.validate("api") == nil {
		t.Fatal("guarded restore accepted")
	}
	c.Guarded = false
	if c.validate("share-import") == nil {
		t.Fatal("share import allowed during recovery")
	}
}

func TestEdgeFailsClosedByDefault(t *testing.T) {
	c := config{Endpoints: []string{"https://etcd.invalid"}, Issuer: "issuer", Trust: 1, Rate: 1, KeyID: "k", ClockErrorMS: 1}
	if c.validate("edge") == nil {
		t.Fatal("unconfigured edge accepted")
	}
	c.Guarded = true
	if c.validate("edge") == nil {
		t.Fatal("guarded alone does not authorize upstream")
	}
}
